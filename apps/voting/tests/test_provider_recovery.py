from datetime import timedelta
from unittest.mock import patch

import requests
from django.core.cache import cache
from django.test import TestCase, override_settings
from django.utils import timezone

from apps.voting.ai import provider_failure_reason
from apps.voting.models import RawVote, VoteJob, VoteMatchingDiagnostic
from apps.voting.services import VotingService
from apps.voting.worker import recover_provider_jobs


@override_settings(AI_ALL_VOTES=True)
class ProviderRecoveryTests(TestCase):
    def setUp(self):
        cache.delete("airvote:matching:outage-probe")
        self.addCleanup(cache.delete, "airvote:matching:outage-probe")

    def make_failed(self, label):
        VotingService("whatsapp", label, "radio_zimbabwe").handle_incoming_text("Artist - Song")
        vote = RawVote.objects.get(user__user_ref=label)
        VoteMatchingDiagnostic.objects.create(
            vote=vote, station=vote.station, decision="retry", api_status="error",
            model_used="model-a", verification_method="openai",
        )
        job = VoteJob.objects.get(vote=vote)
        VoteJob.objects.filter(pk=job.pk).update(state="failed", attempts=6, error="RuntimeError")
        return job

    def test_outage_probes_one_job_until_matching_service_recovers(self):
        first = self.make_failed("one")
        second = self.make_failed("two")
        other = self.make_failed("other")
        VoteMatchingDiagnostic.objects.filter(vote_id=other.vote_id).update(model_used="model-b")
        self.assertEqual(recover_provider_jobs(), 1)
        first.refresh_from_db()
        self.assertEqual((first.state, first.attempts), ("queued", 6))
        self.assertEqual(recover_provider_jobs(), 0)
        # A genuine later provider success reopens jobs using this same model.
        VoteMatchingDiagnostic.objects.filter(vote_id=first.vote_id).update(
            decision="approved", api_status="success", updated_at=timezone.now()+timedelta(seconds=1),
        )
        self.assertEqual(recover_provider_jobs(), 1)
        second.refresh_from_db()
        other.refresh_from_db()
        self.assertEqual((second.state, other.state), ("queued", "failed"))
        self.assertEqual(recover_provider_jobs(), 0)

    def test_diagnostic_reports_only_known_provider_codes(self):
        response = requests.Response()
        response.status_code = 429
        exc = requests.HTTPError(response=response)
        with patch.object(response, "json", return_value={"error": {"code": "insufficient_quota"}}):
            self.assertEqual(provider_failure_reason(exc), "insufficient_quota")
        with patch.object(response, "json", return_value={"error": {"code": "private detail"}}):
            self.assertEqual(provider_failure_reason(exc), "provider_http_429")
        self.assertEqual(provider_failure_reason(requests.Timeout()), "provider_unavailable")
