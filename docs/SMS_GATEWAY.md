# AirVote SMS gateway · 1.0.0 candidate

The Android source is maintained in [dev-merit01/sms-gateway](https://github.com/dev-merit01/sms-gateway). This repository owns intake, queues, station provisioning, song verification and chart counts.

## Processing and privacy

1. The Android receiver validates the active receiving subscription and configured voting prefix before encrypting and queuing a new SMS. It uses a stable ID derived from the delivery PDUs and subscription, and retries over HTTPS with the same ID and receipt time.
2. Django authenticates the gateway, derives its station from registration, validates the message, then stores a receipt and a queued, routing-review or spam-review record in a single transaction. The reply confirms that transaction committed.
3. The intake worker splits choices and uses the existing `VotingService` for each song. Matching workers, catalogue and verification remain shared. Every raw SMS vote is keyed by receipt and choice position. Once verified, aliases that resolve to the same song count once per SMS, including on shows that allow repeat votes across different messages.
4. Incoming Votes exposes source filtering, receipt time, verification status and the original SMS to authorized chart staff. The sender is masked in the workspace. Channel reporting counts SMS messages separately from raw and verified song votes. Chart rankings still apply publication and eligibility rules.

`#` and line breaks mark boundaries. Comma and semicolon splitting requires an explicit artist/title pair in each part. The exact-count option checks distinct submitted text before matching. AirVote then applies individual matching, repeat and daily-limit rules. A valid choice can be processed while another choice awaits verification or is rejected.

Initial defaults are SMS disabled, `VOTE` voting prefix, up to five choices, and no outgoing replies. Keep the normal chart code after the voting prefix. Enable one station at a time.

The server keeps the acknowledgement digest and station-scoped delivery IDs for replay protection. Restrict database and backup access. The command `python manage.py purge_sms_receipt_content --days 30` previews redaction of completed SMS originals. Add `--apply` to apply the approved retention period. Unresolved review items, song vote data and the existing listener identity records stay available to the voting workflow. Pending contents stay encrypted on the phone until accepted or reviewed.

## HTTP API

All routes are under `/api/v1/sms-gateway/`. Send JSON and use HTTPS. Authenticated routes require `Authorization: Bearer <gateway_uuid>.<credential>`. The server derives source and station, so client-supplied station and source labels have no authority.

| POST route | Request | Success |
| --- | --- | --- |
| `pair/` | `code`, plus `gateway_id` when rotating an existing gateway | `201` with gateway ID, one-time credential response, station, logo URL, prefix and enabled configuration |
| `heartbeat/` | `app_version`, `sim_ready`, `pending`, `failed` and optional `device_model`, `android_sdk` | `200` with station configuration |
| `messages/` | `message_id` UUID, `sender`, original `message`, timezone-aware ISO 8601 `received_at` | `202` first durable acceptance or `200` for the same envelope retried |
| `unpair/` | Empty JSON object | `200` after gateway revocation is saved |

A message acknowledgement contains `accepted: true`, the identical `message_id`, `duplicate`, and the intake `disposition`: `queued`, `routing_review` or `spam_review`. It does not indicate how many songs will count. Authentication failures return `401`. A disabled station configuration returns `403`. Rate limits return `429`; `5xx` and transport failures can be retried. `409` indicates reuse of an existing delivery ID with different content. A message with an invalid timestamp or without the configured prefix returns `422`.

Receipts more than seven days old or two minutes in the future are rejected. Scheduled voting evaluates the original receipt time. Published editions and periods whose historical eligibility cannot be established are held for audit. Manually opened shows hold offline SMS older than five minutes because they do not have historical open and close timestamps.

## Validation, release and rollback

Run Django system checks, migration drift check, Python tests against PostgreSQL, and the workspace browser suite. Android checks include unit tests, lint, and assembly of the debug and instrumentation APKs. Use a release APK signed with the organization’s key for the physical pilot. Confirm permission grants and subscription reporting on exact Zimbabwean carrier and device combinations.

Use isolated staging web, worker, Redis and PostgreSQL services. Exercise WhatsApp and SMS from receipt through chart review, measure intake and matching queue depth in test bursts, then validate the private installation workflow. Deploy behind disabled station settings, apply migration 0033, and deploy matching web and worker revisions. Enable one verified pilot station after a staging run and explicit production approval.

For rollback, disable SMS at the station and stop accepting new SMS. Record or drain accepted SMS intake and matching work and preserve a verified database backup. Roll back application services with the additive schema left in place. Reversing the receipt foreign key to a one-to-one field after multi-song SMS has been recorded requires an archival/data remediation plan. Do not reverse migration 0033 while a receipt has several linked votes.

Physical station phone validation and release-key signing are release gates. Use the handset checklist in the Android repository. Production deployment requires separate authorization.

## Candidate validation results

- PostgreSQL 16.2 ran 437 tests and 179 subtests successfully. Django system checks and migration drift checks passed.
- The workspace browser suite passed, including saving SMS settings, generating a pairing code, and filtering Incoming Votes by SMS.
- A local PostgreSQL burst used eight concurrent request threads and one station gateway. AirVote accepted 120 five-song messages in 1.63 seconds, with a 141 ms request latency at the 95th percentile. Twenty-four retried deliveries did not add receipts or votes. A single intake worker created the 600 matching jobs in 9.92 seconds. These figures exclude the carrier, Android device, internet and matching API.
- The Android debug APK and instrumentation APK assembled, and Android unit tests and lint passed. APK signature verification passed for the debug key. Instrumentation tests still need to run on a device.
