"""One bounded, resumable administrator run against the Power FM Top 40 backlog."""
import re
from collections import Counter
from datetime import timedelta

from django.db import transaction
from django.db.models import Count, Max, Q
from django.utils import timezone

from .adaptive_learning import allowed_in_edition, already_counted
from .ballot_learning import decision_for
from .channels import sender_block_key, vote_source
from .models import (BlockedVotingPhone, ChartShow, CleanedSong, InboundEvent,
                     RawVote, ReviewAudit, SuspectedSpamVote, UnassignedVote)
from .nfm_recovery import index_for
from .nfm_recovery_match import CODE as NATIONAL_CODE, FLOOR, NEGATION
from .pipeline import lock_station
from .services import VotingService
from .shared_catalogue import lock_catalogue
from .spam_detection import suspected_spam_reason
from .station_vote_policy import voting_rules_for_station
from .vote_review import set_ballot_outcome

STATION = "power_fm"
RUN = "power40_recovery_run"
QUEUES = ("review", "unassigned", "spam")
# P40 was the original Power FM Top 40 code. Match it as a complete token.
CODE = re.compile(r"(?<!\w)#?p(?:\s*f\s*m)?\s*[-_ ]?\s*40(?!\w)", re.I)


# Programme names and code-like tokens can survive a failed intake parse (e.g. PG2O).
OTHER_PROGRAMME = re.compile(
    r"\b(?:gospel|top[\s_-]*(?:20|50)|end[ -]of[ -]year|p\s*g\s*(?:2|5)\s*[0o]|"
    r"(?:p\s*f\s*m|p)\s*5\s*[0o]|[a-z]{1,12}\d{1,3}[a-z]?)\b", re.I)


def target_show():
    return ChartShow.objects.get(station=STATION, kind="weekly", code__iexact="PFM40",
                                 chart_size=40, is_archived=False)


def queue(name, show):
    if name == "review":
        return RawVote.objects.filter(station=STATION, chart_show=show, ai_status="review")
    model = UnassignedVote if name == "unassigned" else SuspectedSpamVote
    return model.objects.filter(station=STATION, state="pending")


def route(row, name, show, other_codes):
    routed = row.intended_show_id if name == "unassigned" else row.chart_show_id
    if routed not in (None, show.pk) or other_codes.search(row.text) or NATIONAL_CODE.search(row.text):
        return ""
    if row.submitted_code and not CODE.fullmatch(row.submitted_code.strip()):
        return ""
    if routed is None and not CODE.search(row.text) and not CODE.fullmatch(row.submitted_code or ""):
        if name != "unassigned" or OTHER_PROGRAMME.search(row.text):
            return ""
    return CODE.sub(" ", row.vote_text or row.text).strip(" #:-\n\t")


def trusted_matches(index, body):
    matches, unresolved = index.extract(body)
    if unresolved or not matches or NEGATION.search(body):
        return []
    return matches if all(score >= .90 for _, score, _ in matches) else []


def blocked(provider, sender):
    key = sender_block_key(provider, sender)
    return (not sender or (vote_source(provider) in ("whatsapp", "sms") and not key)
            or bool(key and BlockedVotingPhone.objects.filter(pk=key).exists()))


def review(vote, index, policy, actor, run, *, song_queue=False):
    provider = vote.user.channel
    if blocked(provider, vote.user.user_ref):
        return "blocked"
    rule, reason = decision_for(vote)
    body = CODE.sub(" ", vote.raw_input)
    if song_queue:
        matches, unresolved = index.extract(body)
        if unresolved:
            matches = []
    else:
        matches = trusted_matches(index, body)
    if reason:
        target = rule.target if rule and rule.target_id in index.records else None
    else:
        target = CleanedSong.objects.get(pk=matches[0][0]) if len(matches) == 1 else None
    if not target or NEGATION.search(vote.raw_input) or not allowed_in_edition(vote, target):
        return "unresolved_or_ineligible"
    same = Q(user_id=vote.user_id)
    fingerprint = vote.voter_fingerprint or sender_block_key(provider, vote.user.user_ref)
    if fingerprint:
        same |= Q(voter_fingerprint=fingerprint)
        if BlockedVotingPhone.objects.filter(pk=fingerprint).exists():
            return "blocked"
    counted = RawVote.objects.filter(same, station=STATION, vote_date=vote.vote_date,
                                     ai_status__in=("approved", "legacy")).exclude(pk=vote.pk)
    if (already_counted(vote, target) or counted.filter(chart_show=vote.chart_show).count() >= vote.chart_show.daily_limit
            or policy["station_daily_limit"] is not None and counted.count() >= policy["station_daily_limit"]):
        return "repeat_or_limit"
    previous = vote.match_key
    if not set_ballot_outcome(vote, target, automatic=True):
        return "mapping_conflict"
    ReviewAudit.objects.create(station=STATION, actor=actor, action="power40_ballot_review", details={
        "run_id": run.pk, "chart_show_id": vote.chart_show_id, "vote_id": vote.pk,
        "previous_key": previous, "song_id": target.pk, "status": vote.ai_status})
    return vote.ai_status


def programme_patterns(shows, top40):
    patterns = {}
    for show in shows:
        tokens = [re.escape(show.code), re.escape(show.name)]
        if show.pk == top40.pk:
            tokens.extend([CODE.pattern, r"top[ -]*40"])
        elif show.code.upper() in ("PG20", "PG50"):
            size = show.code[2]
            tokens.extend([rf"p\s*g\s*{size}\s*[0o]", rf"gospel(?:\s+top)?\s*{size}0"])
        elif show.code.upper() == "PFM50":
            tokens.append(r"p(?:\s*f\s*m)?\s*5[0o]")
        patterns[show.pk] = re.compile(r"(?<!\w)#?(?:" + "|".join(tokens) + r")(?!\w)", re.I)
    return patterns


def reconcile_route(row, top40, shows, patterns, foreign):
    if NATIONAL_CODE.search(row.text) or foreign.search(row.text):
        return None, ""
    indicated = {pk for pk, pattern in patterns.items() if pattern.search(row.text)}
    if row.intended_show_id:
        indicated.add(row.intended_show_id)
    if row.submitted_code:
        codes = {pk for pk, pattern in patterns.items() if pattern.fullmatch(row.submitted_code.strip())}
        if not codes:
            return None, ""
        indicated.update(codes)
    if len(indicated) > 1:
        return None, ""
    pk = next(iter(indicated), top40.pk)
    if pk not in shows:
        return None, ""
    body = patterns[pk].sub(" ", row.text).strip(" #:-\n\t")
    if OTHER_PROGRAMME.search(body) or NEGATION.search(row.text):
        return None, ""
    return shows[pk], body


def reconcile_receipt(row, top40, shows, patterns, foreign, index, actor, run, totals):
    show, body = reconcile_route(row, top40, shows, patterns, foreign)
    if show is None:
        result = "other_or_unclear_show"
    else:
        result = held(row, "unassigned", show, index, foreign, actor, run, totals, routed_body=body)
    if result != "assigned":
        row.state = ("auto_unmatched" if result in ("unresolved_song", "other_or_unclear_show")
                     else "auto_excluded")
        row.save(update_fields=["state"])
        ReviewAudit.objects.create(station=STATION, actor=actor, action="power_routing_disposition",
            details={"run_id": run.pk, "unassigned_id": row.pk, "chart_show_id": show.pk if show else None,
                     "reason": result, "original_reason": row.reason, "state": row.state, "ballot_ids": []})
    return result


def held(row, name, show, index, other_codes, actor, run, totals, *, routed_body=None):
    body = route(row, name, show, other_codes) if routed_body is None else routed_body
    if not body:
        return "other_or_unclear_show"
    if name == "unassigned" and row.reason != "missing_or_unknown_code":
        return "routing_hold"
    if not show.accepts_at(row.received_at) or row.received_at < show.created_at:
        return "outside_window"
    identity = dict(station=STATION, provider=row.provider, message_id=row.message_id)
    if blocked(row.provider, row.sender) or InboundEvent.objects.filter(**identity).exists():
        return "blocked_or_already_processed"
    if name == "unassigned" and (SuspectedSpamVote.objects.filter(**identity).exists()
            or suspected_spam_reason(STATION, row.provider, row.sender, body, row.received_at)):
        return "spam_hold"
    if name == "spam":
        if row.reason != "rapid_burst" or row.chart_show_id != show.pk:
            return "spam_hold"
        recent = InboundEvent.objects.filter(station=STATION, provider=row.provider, sender=row.sender,
            received_at__gt=row.received_at - timedelta(minutes=2), received_at__lte=row.received_at)
        if recent.filter(vote_text__iexact=row.vote_text).exists():
            return "spam_hold"
    unmatched_parts = 0
    if routed_body is None:
        matches = trusted_matches(index, body)
    else:
        matches, unmatched_parts = index.extract(body)
        if not matches and not NEGATION.search(body):
            # Voters often introduce themselves before explicitly naming their selection.
            intro = re.search(r"\b(?:i(?: am|['’]m) voting for|my vote (?:is |goes )?to|i vote for)\s+", body, re.I)
            if intro:
                selection = re.sub(r"\s+(?:the )?song\s+", " - ", body[intro.end():], flags=re.I)
                matches, unmatched_parts = index.extract(selection)
        matches = [m for m in matches if m[1] >= FLOOR]
    if not matches:
        return "unresolved_song"
    uncoded = (name == "unassigned" and row.intended_show_id is None
               and not row.submitted_code and not CODE.search(row.text))
    if routed_body is None and uncoded and any(basis not in ("artist_title_or_alias", "unique_title", "artist_title")
                       for _, _, basis in matches):
        return "unresolved_song"
    day = timezone.localdate(row.received_at)
    channel = vote_source(row.provider)
    service = VotingService(channel, row.sender, STATION, voter_fingerprint=row.sender if channel == "web" else "")
    ballots = []
    credited = []
    for song_id, score, basis in matches:
        song = CleanedSong.objects.get(pk=song_id)
        text = f"{song.artist} - {song.title}"
        candidate = RawVote(station=STATION, chart_show=show, vote_date=day,
                            created_at=row.received_at, raw_input=body)
        rule, reason = decision_for(candidate)
        if not allowed_in_edition(candidate, song) or reason and (not rule or rule.target_id != song.pk):
            continue
        event = InboundEvent.objects.create(
            **{**identity, "message_id": row.message_id if not ballots else f"pfm40:{name}:{row.pk}:{song_id}"},
            sender=row.sender, text=row.text, vote_text=text, chart_show=show, submitted_code=show.code,
            received_at=row.received_at, state="done")
        service.handle_incoming_text(text, day, chart_show=show, submitted_code=show.code, receipt=event)
        ballot = RawVote.objects.filter(receipt=event).first()
        if ballot is None:
            event.delete()
            continue
        ballots.append(ballot.pk)
        credited.append({"song_id": song_id, "score": score, "basis": basis})
    if not ballots:
        return "ineligible_repeat_or_limit"
    if name == "spam":
        row.state, row.resolved_by, row.resolved_at = "released", actor, timezone.now()
        row.save(update_fields=["state", "resolved_by", "resolved_at"])
    else:
        row.state, row.resolved_show = "assigned", show
        row.save(update_fields=["state", "resolved_show"])
    ReviewAudit.objects.create(station=STATION, actor=actor, action="power40_receipt_recovery", details={
        "run_id": run.pk, "queue": name, "receipt_id": row.pk, "chart_show_id": show.pk, "ballot_ids": ballots,
        "matches": credited, "unmatched_parts": unmatched_parts})
    if routed_body is not None:
        totals["ballots for " + show.name] += len(ballots)
    if uncoded and (routed_body is None or not (row.submitted_code or OTHER_PROGRAMME.search(row.text))):
        totals["uncoded_ballots_submitted"] += len(ballots)
    totals["ballots_submitted"] += len(ballots)
    return "released" if name == "spam" else "assigned"


@transaction.atomic
def batch(actor, run_id=None, *, reconcile=False):
    lock_catalogue(STATION)
    lock_station(STATION)
    show = target_show()
    if run_id is None:
        queues = ("unassigned",) if reconcile else QUEUES
        limits = {name: queue(name, show).aggregate(n=Max("pk"))["n"] or 0 for name in queues}
        run = ReviewAudit.objects.create(station=STATION, action=RUN, actor=actor, details={
            "chart_show_id": show.pk, "reconcile": reconcile, "limits": limits, "phase": 0, "cursor": 0, "counts": {}})
        return {"run_id": run.pk, **run.details}
    run = ReviewAudit.objects.select_for_update().get(pk=run_id, actor=actor, station=STATION, action=RUN)
    state = run.details
    if state["chart_show_id"] != show.pk:
        raise ValueError("The programme changed during recovery.")
    reconcile = state.get("reconcile", False)
    queues = ("unassigned",) if reconcile else QUEUES
    if state["phase"] < len(queues):
        name = queues[state["phase"]]
        rows = list(queue(name, show).select_for_update().filter(
            pk__gt=state["cursor"], pk__lte=state["limits"][name]).order_by("pk")[:50])
        if rows:
            index, _ = index_for(show)
            codes = ChartShow.objects.exclude(pk=show.pk).exclude(code="").values_list("code", flat=True)
            alternatives = "|".join(re.escape(code) for code in codes if code.upper() != "PFM40")
            other_codes = re.compile(r"(?<!\w)(?:" + (alternatives or r"(?!)") + r")(?!\w)", re.I)
            policy = voting_rules_for_station(STATION)
            totals = Counter(state["counts"])
            if reconcile:
                shows = {s.pk: s for s in ChartShow.objects.filter(station=STATION).exclude(code="")}
                patterns = programme_patterns(shows.values(), show)
                foreign_codes = ChartShow.objects.exclude(station=STATION).exclude(code="").values_list("code", flat=True)
                local_codes = {s.code.upper() for s in shows.values()} | {"P40"}
                alternatives = "|".join(re.escape(c) for c in foreign_codes if c.upper() not in local_codes)
                foreign = re.compile(r"(?<!\w)(?:" + (alternatives or r"(?!)") + r")(?!\w)", re.I)
            for row in rows:
                if reconcile:
                    result = reconcile_receipt(row, show, shows, patterns, foreign, index, actor, run, totals)
                else:
                    result = (review(row, index, policy, actor, run) if name == "review"
                          else held(row, name, show, index, other_codes, actor, run, totals))
                totals[name + " / " + result] += 1
            state.update(cursor=rows[-1].pk, counts=dict(totals))
        if len(rows) < 50:
            state.update(phase=state["phase"] + 1, cursor=0)
        run.save(update_fields=["details"])
    done = state["phase"] == len(queues)
    outcomes = {}
    if done:
        audited = ReviewAudit.objects.filter(station=STATION, action="power40_receipt_recovery",
                                             details__run_id=run.pk)
        ids = [pk for group in audited.values_list("details__ballot_ids", flat=True) for pk in group]
        outcomes = dict(RawVote.objects.filter(station=STATION, pk__in=ids)
                        .values("ai_status").annotate(n=Count("pk")).values_list("ai_status", "n"))
    return {"run_id": run.pk, "done": done, "intake_outcomes": outcomes, **state}
