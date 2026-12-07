# Station vote matching

The matching worker and the backlog command call the same Django service, `apps.voting.hybrid_matching.resolve_vote`. The original receipt retains its listener, date, channel, station and chart show. The matcher only assigns its canonical recording and adjudication status.

## Parser and catalogue

The exact system prompts, response schemas, and OpenAI SDK functions are in [vote_extraction.py](../apps/voting/vote_extraction.py). The user message for extraction is a JSON string containing the submitted song text. The SDK receives no database IDs or sender metadata. Successfully parsed expressions, including abstentions, are cached per station, normalized input, prompt version and model. Bump `VERSION` when changing the prompt or extraction semantics.

| Listener text | Extracted artist | Extracted title | Radio Zimbabwe recording |
|---|---|---|---|
| Kadiki Yadeuka Yadeuka | King Alpha Kadiki | Yadeuka Yadeuka | King Alpha Kadiki – Yadeuka Yadeuka |
| Yadeuka Yadeuka | null | Yadeuka Yadeuka | King Alpha Kadiki – Yadeuka Yadeuka |
| King Alfa - Yadeuka | King Alfa | Yadeuka | King Alpha Kadiki – Yadeuka Yadeuka |

All stations route ballots containing “Ndakainamatira” to Gracewave.Zw — Ndakainamatira Nyaya Iyoyi and the word “Daka” to JNR SPRAGGA — DAKA. These explicit recording assignments take priority over older aliases. Radio Zimbabwe also has its own Mudododo, Yadeuka and Isibindi rules. AirVote checks approved listener aliases before requesting extraction. Both can resolve a vote without a paid call. Otherwise the model extracts artist and title. The application checks the names against the submitted wording and compares them to verified recordings available to the station.

For a submitted pair, both artist and title must score above 0.85. Jaro-Winkler supplies the base similarity. The existing phonetic spelling rules can raise it by at most 0.025. Fuzzy winners need a lead of at least 0.035 over the next recording. For title-only votes, the title must resolve to exactly one verified recording after normalization. Multiple readings remain in review. Scores are string similarities, not calibrated probabilities. During a provider failure a conventional parse can still identify a verified recording. Unmatched fallback parses wait for another provider attempt.

## Storage and listener consensus

[Migration 0039](../apps/voting/migrations/0039_hybrid_vote_matching.py) creates four tables. Use Django migrations on both PostgreSQL and SQLite. To inspect the exact SQL for the configured database, run `python manage.py sqlmigrate voting 0039`. [PostgreSQL DDL](hybrid-vote-schema.sql) is provided for inspection.

| Table | Role |
|---|---|
| voting_learnedalias | One station and case/whitespace-normalized raw expression maps to one canonical recording. Punctuation is preserved. Authenticated review actions teach aliases and merges retarget them. |
| voting_voteextraction | Stores the parsed pair or abstention for each version of an expression. |
| voting_pendingnewsong | One row per unresolved receipt, with parsed fields, reason, catalogue revision, optional proposal and provider retry time. |
| voting_songproposal | Groups new artist/title pairs against a fixed anchor, stores adjudicated evidence and links the chosen recording. |

The three-listener check counts distinct AirVote user IDs and collapses IDs sharing a voter fingerprint. Repeated votes from one listener contribute one identity. Each spelling must score at least 0.92 against the anchor on both fields. Ambiguous groups and ballots lacking an artist cannot create a recording. Once three independent listeners qualify, the model chooses from observed spellings or abstains. A catalogue and station lock protect the final recheck and creation. Each receipt still passes the existing chart eligibility, protected-history and repeat-vote checks before counting. A spelling decision alone never increments a tally.

## Worker and backlog

`adaptive_learning.py` records human corrections and provides the common transactional approval path. `auto_review_songs --watch` invokes the hybrid backlog check every ten minutes across the registered stations. `automatic_review.py` also handles old catalogue placeholders with zero surviving listener receipts. Matching a placeholder merges catalogue metadata and adds zero votes. Sister stations share one canonical ID for each network-confirmed recording. Each station checks its own listener receipts, editions and repeat-vote rules. Use `--station SLUG` on the backlog command to inspect a single station.

A successful unmatched parse is parked. A new recording, alias, model or prompt version makes it eligible for another local comparison. Additional listeners can trigger consensus at the next sweep. A provider failure sets a retry time. A deliberate spelling abstention is reconsidered when proposal evidence changes. To recheck protected receipts after an edition or administrative mapping changes, use `--force`.

Install and migrate before starting workers:

```bash
pip install -r requirements.txt
python manage.py migrate --noinput
python manage.py clean_vote_backlog
```

The added libraries are `openai==3.65.0` and `jellyfish==1.3.0`. Set `OPENAI_API_KEY` in the service environment. Set `HYBRID_VOTE_MATCHING=True`, `AI_ALL_VOTES=True` and `ADAPTIVE_VOTE_LEARNING=True` on web and worker. The extraction model defaults to `gpt-4o-mini`. Keep the existing production worker supervisor running.

```bash
python manage.py clean_vote_backlog --apply --batch-size 100
```

The default command previews counts without writes or OpenAI calls. Apply processes a bounded snapshot of the entire review queue in pages and may incur provider charges. It reports individual receipts, distinct raw match-key groups, and metadata-only catalogue rows separately. PostgreSQL prepares at most four unique ballot expressions concurrently per page, then commits voting decisions in receipt order. Re-running it is safe. The error count produces a nonzero exit for operational monitoring. SQLite supports single-worker development. Use PostgreSQL for concurrent production workers.
