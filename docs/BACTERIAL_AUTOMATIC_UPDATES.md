# Bacterial Automatic Updates

The existing root-inventory worker runs the bacterial pipeline every 14 days
at 18:00 UTC (00:00 the following day in Bangladesh). Settings persist in
`app_settings` in the shared application database:

| Setting | Value |
| --- | --- |
| `canonical_pipeline_schedule_enabled` | `1` |
| `canonical_pipeline_interval_days` | `14` |
| `canonical_pipeline_schedule_hour_utc` | `18` |
| `canonical_pipeline_auto_publish_verified` | `1` |

Each run scans the current GenBank bacterial accession inventory with durable
page checkpoints. Existing standardized accession records are reused; full
metadata reports are fetched and standardized only for missing accessions.
Newly standardized rows receive the existing source/environment completion
and the five approved Semantic Closure Bucket A rules through the shared
transformers. Held environment rules are not applied.
The legacy discovery/catalog pipeline stays paused to avoid duplicate work.
No sequence files are downloaded by this pipeline.

An active canonical task prevents another scheduled run from starting. After
metadata coverage, taxonomy lineage and reconciliation checks pass, the new
snapshot is activated and Global Insights generation is queued. A blocked
release gate retains the active snapshot. Previous snapshot identifiers and
inventory memberships remain available for rollback.

The cadence is measured from the most recently requested inventory run, so
a manual catch-up run resets the next due date. A failed run needs operator
review; checkpointed inventory timeouts are retried automatically. Inspect
the canonical task history in Admin to confirm completion, rather than
assuming a healthy worker means the public data have advanced.

This efficient mode adds new accessions and accession versions. It does not
refetch every existing accession's BioSample metadata on each run; edits to
an unchanged accession require a separately requested metadata refresh.

Worker SQLite transaction contexts close their connections on exit, including
rollback, so the continuous scheduler does not accumulate database handles.

## Retrieval Performance

The accession inventory retains NCBI's 1,000-report page limit and opaque
page checkpoints. A single HTTP session is reused throughout a scan. Each
page is persisted with two PostgreSQL bulk statements rather than two
statements per accession. Duplicate reports keep the sequential writer's
nonempty-field merge policy and first membership fingerprint.

Missing full metadata reports are requested in batches of up to 100, with
the response page size explicitly matching the requested batch. This avoids
the API's smaller default report page. Missing reports share the original
batch's retry budget rather than starting recursive requests.

An isolated 1,000-record PostgreSQL benchmark measured 0.162 seconds for the
old writer and 0.037 seconds for the batch writer. These numbers describe
database persistence only; end-to-end inventory time also depends on NCBI
response latency. A read-only live check retrieved all 100 requested full
metadata reports in 2.116 seconds.

## Operations check: 2026-12-18

Public web and 37 workers: `2b678dafda4df9a66dae920ead8bd52d376a342e`.
Inventory scheduler only: `06b9b37eac1f59041177713da3b1cf23793f71f9`,
retaining the existing private scheduler functions. The web image does not
include those functions. Both builds are on maintenance branches, not main.
Keep the separate pinned builds, mounts and commit overrides on redeployment.
The database and proxy containers were not replaced.

- Polling connections close on normal exit, rollback and setup failure.
  Before rollout one job worker held 744 descriptors; Insights held 691.
  At 06:47 UTC all 38 workers held 7-8 descriptors, with zero restarts
  since replacement. This is a baseline, not a 48-hour stability result.
- Both REST clients use at most five attempts by default, exponential delays
  and Retry-After (stop if over five minutes). Inventory resumes completed
  pages; a fourth start of the same page stops for investigation. Interrupted
  inventory and incremental fetch claims can be reclaimed after 40 and 250
  minutes respectively, beyond the corresponding 30/240 minute process limits.
  Inconsistent totals, truncated inventories or incomplete coverage block
  automatic advancement. Admin flags failed stages, long-running updates
  and overdue schedules. Inspect failures before manually retrying.
- Public tests: 175 passed in isolated discovery, two PostgreSQL tests
  passed separately. Scheduler: 228 plus two respectively. Focused tests
  included 1,500 SQLite polling cycles. Disposable PostgreSQL checks confirmed
  active claims were not stolen, expired claims recovered once and incomplete
  membership failed. Compilation and whitespace checks passed.
- Public HTTPS checks using curl: health, taxon search (20 results), Insights
  and manifest passed. A separate Python urllib health request received 403.
  No user download job was started. Active snapshot
  `20261207T180035Z_genbank_bacteria_root` reconciled 3,704,577 assemblies,
  zero unaccounted or missing standardized records. Public Insights
  `20261207T205236Z_global_insights` matched. No canonical refresh was run.

Storage was reviewed only. Root was 92% occupied (145 GiB available).
Secondary storage was a separate writable ext4 mount with 1.5 TiB available;
no migration or cleanup was performed. Approximate job file usage by age
of the associated job record:

| Terminal job status | Age in days | Jobs | GiB |
| --- | ---: | ---: | ---: |
| Cancelled | over 90 | 9 | 37.65 |
| Completed | over 90 | 63 | 111.15 |
| Completed | 30-90 | 1 | 0.59 |

All 73 jobs had folders. Three unlinked entries occupied negligible space.
Two 5.15 GiB job files had identical SHA-256 checksums; these are included
in the figures, not additional savings. Older artifact candidates by top-level
mtime include 27.75 GiB of reports over 14 days old and 18.15 GiB of Insights
over 30 days old. Age does not establish that a file is disposable. Preserve
published snapshots, backups, history and user downloads pending review.

Pending checks (Bangladesh time): transient user timers sample workers at
six-hour intervals, check stability December 20 at 12:50, and verify the
December 22 midnight refresh at 08:00. Results append to
`fetchm-verify-20261218.log` in the local deployment workspace. Timers
require a running user manager and do not survive reboot. Check the log
for sustained descriptor growth, errors, restarts and the new public snapshot
before declaring the observation period complete.

## When something goes wrong

The refresh worker looks every ten minutes (`refresh_watch.py`).

| What happened | What it does |
|---|---|
| Reading the list failed | New list after 3 hours, then after 24 and 24 hours, then the ordinary date |
| A later step failed | The same step once more after 2 hours, then a new list as above |
| The server stopped in the middle | The step starts again when the worker starts, at most 3 times |
| The next step never began | It is asked for after 15 minutes |
| The checks before publishing failed | They run again every 6 hours; the site keeps the earlier data |

Only scheduled refreshes are repeated. What an administrator started by hand is left alone.

Messages go to the addresses in the administrator page ("E-mail for problems"): once when a problem appears, every three days while it lasts, once when it is over, and a summary of each published refresh. Without an address nothing is sent. No message can come when the whole machine is off or offline; that needs a check from outside.

## Older genomes

Before the taxonomy is built, `tools/reread_records.py` reads one of 26 parts of the older genomes again (setting `record_reread_parts`, 0 turns it off). A failure there never stops the refresh. Changes: `data/record_changes/*.csv.gz`.

## Old copies

Once a day, when no refresh runs (`housekeeping.py`; setting `housekeeping_enabled`). Genomes, labels, accounts, saved labels and backups are never removed. The accession numbers of a removed list stay in `data/genome_lists`.
