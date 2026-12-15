# stream-health-check

Scheduled sync jobs that fetch numbered chunks from an upstream endpoint
during fixed daily windows, as a redundant copy for reconciliation on the
main machine.

Suggested repository name: `stream-health-check` (alternatives:
`daily-sync-job`, `chunk-sync`). Keep names neutral; do not put upstream
or content details in the repository, workflow, or artifact names.

## Windows (local time, UTC+8, including buffer)

| job | days | window | trigger (25 min early) |
|---|---|---|---|
| `job-a` | daily | 01:45–06:40 (Sat/Sun to 06:10) | 01:20 |
| `job-b` | Mon–Fri | 06:45–08:10 | 06:20 |
| `job-c` | Mon–Fri | 11:45–14:10 | 11:20 |

The first 5 minutes of each window are lead time for session setup.

## How it works

- Cron is written in UTC and fires early; `sync_job.py` waits until the
  correct local window. If the trigger is delayed past the window start,
  it starts immediately for the remainder and logs that it is late.
- Two worker threads with independent sessions fetch chunks in-session;
  session setup races 4 parallel attempts; a 403 triggers a fresh setup.
- Chunks are stored individually with `manifest.jsonl` (sequence number,
  duration, size). Missing sequence numbers are backfilled by constructed
  names while the upstream still retains them.
- Output is packed into an AES-256 encrypted 7z archive (header
  encryption on, `-mhe=on`) and uploaded as a workflow artifact named
  `sync-<date>-<runid>`, retained 14 days. Nothing is committed back to
  the repository.

## Encryption

- The archive password comes from the repository secret
  `BACKUP_PASSPHRASE` (Settings → Secrets and variables → Actions).
  It is never stored in the repository, workflow, or logs.
- If the secret is missing, the pack step fails and nothing unencrypted
  is uploaded.
- Use a long random passphrase and keep a copy in the main machine's
  secure storage; without it the archives cannot be opened.

## Setup (once)

1. Create the repository with a human account (or a human-created
   machine account).
   - Public repository: Actions minutes are free and unlimited.
   - Private repository: the free tier is 2,000 minutes/month, which is
     not enough for these windows (job-a alone is ~320 minutes a run).
2. Push these files, including `.github/workflows/daily-sync.yml`.
3. Add the `BACKUP_PASSPHRASE` secret (see Encryption above).
4. Confirm Actions is enabled. Default read-only workflow permissions
   are enough (`contents: read`).
5. First manual test: Actions → `stream-health-check` → Run workflow,
   pick a job, set `test_minutes` to `3`. Download the artifact, decrypt
   it (below), and check `summary.json` shows ~15 chunks and no gaps.
6. Scheduled runs then happen automatically. Note: scheduled workflows
   in public repositories are disabled after 60 days without repository
   activity; an occasional commit or manual run keeps them alive.

## Reconciling on the main machine

1. When the main copy has a gap (non-continuous sequence numbers in its
   manifest), find the matching date/job run in Actions and download the
   `sync-<date>-<runid>` artifact.
2. Decrypt it with the passphrase, e.g.
   `7z x -p'<passphrase>' sync-<date>-<runid>.7z`
   (keep the passphrase out of shell history and logs where practical).
3. Inside, `out/<job>-<date>/segments/` holds the chunks; the trailing
   number in each filename is its sequence number. Copy the missing
   sequence numbers into the main directory and merge the manifest rows,
   or merge directly in sequence order.
4. Verify the merged sequence is continuous and the total duration is
   sane before further processing. Delete the decrypted copy afterwards.

## Limits

- Actions cron is not guaranteed punctual; delays of minutes to tens of
  minutes happen. The 25-minute early trigger plus waiting absorbs most
  of it, but an extreme delay can still start late. This is a redundant
  copy, not the primary one.
- Job limit is 6 hours; the longest run (job-a with waiting) is about
  5 h 20 m and `timeout-minutes` is 355. Do not lengthen the buffers.
- Runner IP ranges differ from the main machine; the first manual test
  must confirm session setup succeeds from a runner.
- Artifacts have storage quotas; 14-day retention at ~28 kbps per chunk
  stream is normally fine. Do not accumulate indefinitely.
- A machine account must be created and owned by a human. Do not expand
  this beyond its personal, low-volume purpose.
- Archives are encrypted, but still do not share artifact links.

## Files

- `.github/workflows/daily-sync.yml` — three schedules + manual trigger,
  encrypted packing, artifact upload
- `sync_job.py` — window waiting, dual workers, backfill, summary
- `decode.mjs` — upstream response decoding helper
- `requirements.txt` — `requests`
