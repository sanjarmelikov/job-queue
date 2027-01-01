# job-queue

A durable job queue in Python on PostgreSQL, with at-least-once delivery. Workers claim jobs with `FOR UPDATE SKIP LOCKED`; a claim is a lease (visibility timeout), so a crashed worker's job is re-delivered; failures retry with exponential backoff; jobs that keep failing go to a dead-letter table. Idempotency keys make duplicate deliveries harmless.

## Highlights

| Claim | Evidence |
|---|---|
| `FOR UPDATE SKIP LOCKED` claims, leases with heartbeats, backoff with jitter, dead letters; **at-least-once across 8 concurrent workers** | [Design](#design), `jobqueue/worker.py` |
| **Fault injection: 0 of 10,000 jobs lost** across 66 crashes (SIGKILLs + crashes between commit and ack); **54 duplicates absorbed** by idempotency keys | [Fault injection](#fault-injection-0-of-10000-jobs-lost), `results/fault_injection.jsonl` |
| Apple M2, commit `12527d4`: **24K jobs/s** drain; **p95 enqueue-to-start under 4 ms at 5,000 jobs/s**; batched acks **+43%** | [Throughput](#throughput), `results/load_test.jsonl` |
| Ack cost no longer grows with the backlog: **about 3× faster** draining 100,000 jobs (4,914 → 14,581 jobs/s, same machine) | [Acks that scanned the backlog](#acks-that-scanned-the-backlog) |

```python
from jobqueue import Queue, Worker
from jobqueue.examples import record_effect

Queue(dsn).enqueue({"value": 42}, idempotency_key="order-42")
Worker(dsn, record_effect, batch=10).run()
```

```bash
docker compose up --scale worker=8    # Postgres + schema + 8 workers
```

Checked end to end with `docker-compose` on Colima: 2,000 jobs enqueued from the host, one worker container `docker kill`ed mid-run. All 2,000 finished; the killed worker's 10 leased jobs were re-delivered when their 30 s lease expired, and the one duplicate delivery was absorbed (2,001 deliveries, 2,000 effects). Note: `restart: unless-stopped` brings back *crashed* workers; a manual `docker kill` counts as a deliberate stop.

## Design

| Concern | How |
|---|---|
| **Claiming** | One statement claims up to `batch` runnable jobs: `SELECT … ORDER BY run_at LIMIT n FOR UPDATE SKIP LOCKED`, then `UPDATE … SET status='running', run_at = now() + visibility_timeout`. Rows another worker is claiming are *skipped*, not waited on. |
| **Transactional enqueue** | `enqueue(..., conn=my_conn)` adds the job inside your own open transaction, so an order and its "send receipt" job commit together or not at all. |
| **Leases** | A running job's `run_at` is its lease expiry. If the worker dies, the job becomes claimable again when the lease runs out. That's what makes delivery **at-least-once**. |
| **Fencing** | Ack, retry and dead-letter updates only apply `WHERE locked_by = me AND attempts = my attempt`, so a worker whose lease expired can't overwrite a newer attempt. |
| **Retries** | Exponential backoff with full jitter (random in `[0, min(60 s, 0.5 s × 2^(attempt-1))]`), so failures don't come back as a synchronized burst. |
| **Dead letters** | After `max_attempts`, the job moves (in one statement) to `dead_letters` with its last error. `Queue.requeue_dead(id)` gives it fresh attempts once the bug is fixed. |
| **Poison jobs** | A job that *kills* its worker (out of memory, segfault) never raises an exception, so the attempt limit is also checked when an expired lease is re-claimed. Jobs with expired leases are claimed one at a time, so the culprit can't use up the attempts of healthy jobs in its batch. |
| **Idempotency** | Enqueue: an `idempotency_key`, unique per queue, makes re-enqueueing a no-op. Processing: handlers record their effect under the same key (`examples.record_effect`), so a re-delivered job can't apply its effect twice. |
| **Wake-ups** | `NOTIFY` on enqueue wakes idle workers immediately (`LISTEN`), with polling as a fallback for delayed retries. |
| **Heartbeats** | While a batch runs, a background thread (own connection) renews its leases every `visibility_timeout/3`, so a slow-but-healthy job isn't re-delivered; a dead worker's leases still expire normally. |
| **Batched acks** | Successful jobs in a claimed batch are acknowledged with one `UPDATE … FROM unnest(ids, attempts)`. `--ack-each` acks one at a time. |
| **Durability where it counts** | Enqueues and handler transactions wait for the disk. Claims, heartbeats and acks don't (`synchronous_commit=off`): if the database server crashes, its last moments of bookkeeping may be undone, which means another delivery, not a lost job. `--sync-commit` turns waiting back on. |
| **Shutdown** | SIGTERM/SIGINT finishes the current batch, then exits. |

The claim query is backed by a partial index `(queue, run_at) WHERE status <> 'done'`, so it stays small however many finished jobs accumulate.

## Testing

```bash
python3 -m venv .venv && .venv/bin/pip install -e '.[dev]'
.venv/bin/pytest          # starts a throwaway Postgres cluster (initdb + pg_ctl) and removes it afterwards
```

Tests run against real PostgreSQL (17 in CI; set `JOBQUEUE_TEST_DSN` to use a server you already have): claim/ack, idempotent enqueue, two workers never claiming the same job, retry with backoff, dead-lettering, an expired lease being re-claimed while the stale worker's late ack is refused, NOTIFY wake-up latency, graceful stop, batched vs per-job acks, poison jobs, lost heartbeat connections, rows read per ack, and fault injection (below).

## Fault injection: 0 of 10,000 jobs lost

`bench/fault_injection.py` runs 8 worker processes over 10,000 jobs while:
- **SIGKILLing a random worker every 0.5 s** (no cleanup, no ack) and starting a replacement, and
- **making workers crash right after committing a job's effect but before acking it** (`--crash-after-commit 0.005`). That's the worst moment, and random kills almost never land there.

| Run | Crashes | Lost | Re-delivered jobs | Duplicate effects absorbed by idempotency key |
|---|---:|---:|---:|---:|
| SIGKILL only (commit `cfed168`) | 11 | **0** | 24 | 0 |
| SIGKILL + crash-after-commit (commit `947b4f5`) | 13 + 53 | **0** | 206 | **54** |
| SIGKILL only (commit `c8f1473`) | 12 | **0** | 45 | 16 |
| SIGKILL + crash-after-commit (commit `c8f1473`) | 20 + 49 | **0** | 280 | **152** |

Every job finished, and every effect row exists exactly once. Results: `results/fault_injection.jsonl`.

## Throughput

All numbers use a handler that does nothing, so they measure the queue itself, not real work.

### Acks that scanned the backlog

Draining 100,000 jobs was much slower per job than draining 20,000. `auto_explain` showed why: acknowledging 10 jobs read about 29,000 rows. The ack filtered on `status = 'running'`, which let Postgres use the `jobs_claimable` index. That looks cheapest while the table is small, Postgres caches the plan, and once a backlog arrives every ack walks all of it.

The fix was to drop that redundant filter (`locked_by` is only set while a job runs) and turn sequential scans off on the worker's bookkeeping connections. Acks now look jobs up by id, and `test_ack_cost_does_not_grow_with_the_backlog` checks the number of rows read.

8 workers on a 4 vCPU Linux VM, PostgreSQL 16 on the same machine, claim batch 10, medians of 3 alternating runs:

| Backlog | Before (`8bf7fc7`) | After (`c8f1473`) | |
|---:|---:|---:|---:|
| 20,000 jobs | 7,128 jobs/s | 18,164 jobs/s | 2.5× |
| 100,000 jobs | 4,914 jobs/s | 15,768 jobs/s | **3.2×** |

"After" also includes asynchronous commit for bookkeeping. With `--sync-commit`, the 100,000-job drain runs at 14,581 jobs/s, so the ack fix accounts for about 3.0× of the 3.2×.

What each design choice is worth on that machine, after the fix:

| Turned off | Jobs/s without | Jobs/s with | Gain |
|---|---:|---:|---:|
| Batched acks (100,000 jobs, 3 runs) | 9,136 | 15,768 | **+73%** |
| `SKIP LOCKED` (20,000 jobs, 5 runs) | 14,338 | 16,842 | **+17%** |
| Asynchronous commit for bookkeeping (100,000 jobs, 3 runs) | 14,581 | 15,768 | +8%, within run-to-run noise |

At a steady 1,200 jobs/s, enqueue-to-start p95 was 3.4 and 3.5 ms in two runs; at 5,000 jobs/s it was 8.5 ms.

### Original Apple M2 runs

These predate heartbeats and the fix above, and have not been re-run on the M2 since.

8 workers on an Apple M2 (8 GB) with Postgres on the same machine, no-op handler, draining a 20,000-job burst, claim batch 10. Throughput is measured from the database's own timestamps (first job start to last job finish). Medians of 3 alternating runs, commit `12527d4`, rows in `results/load_test.jsonl`.

| Variant | Runs (jobs/s) | Median |
|---|---|---:|
| Per-job acks | 17,453 · 17,127 · 16,914 | 17,127 |
| **Batched acks** | 24,048 · 24,594 · 24,466 | **24,466 (+43%)** |
| Batched acks, plain `FOR UPDATE` (no SKIP LOCKED) | 6,996 · 6,074 · 43,400 | 6,996 |
| **Batched acks, `FOR UPDATE SKIP LOCKED`** | 23,685 · 24,276 · 24,253 | **24,253 (3.5×)** |

- **Lock contention:** without `SKIP LOCKED`, workers queue behind each other's row locks on the same head-of-queue jobs. With it, they each take different rows. The plain `FOR UPDATE` variant is also unstable (one run at 43K/s, the others 6–7K/s), which is why medians are reported. **The 3.5× did not reproduce** on the Linux machine, where the gain was 16% before the ack fix and 17% after it. Treat it as specific to those runs.
- **Batched acks:** with per-job acks, every job's acknowledgement was its own transaction and WAL flush. One `UPDATE` per batch removed most of those round trips. Tradeoff: if a worker dies mid-batch, the batch's finished-but-unacked jobs are re-delivered (absorbed by idempotency).

### Latency under steady load

Same setup, but a producer enqueues at a fixed rate for 15 s while the 8 workers run. "Wait" is enqueue-to-start time from the database's timestamps (`first_started_at - enqueued_at`), so it includes commit, NOTIFY wake-up and the claim query. Commit `12527d4`, run 2026-10-10 under `caffeinate` (an earlier attempt was discarded after `pmset -g log` showed the machine had slept mid-run).

| Enqueue rate | Throughput | Wait p50 | Wait p95 | Wait p99 |
|---:|---:|---:|---:|---:|
| 1,000 jobs/s | 1,002 | 1.1 ms | 2.1 ms | 6.2 ms |
| 2,000 jobs/s | 2,002 | 1.3 ms | 2.0 ms | 2.7 ms |
| 3,000 jobs/s | 3,004 | 1.6 ms | 3.0 ms | 8.6 ms |
| 4,000 jobs/s | 4,004 | 1.7 ms | 2.7 ms | 6.8 ms |
| 5,000 jobs/s | 5,005 | 1.6 ms | **4.0 ms** | 7.8 ms |
| 6,000 jobs/s | 6,010 | 3.1 ms | 25.7 ms | 51.3 ms |

Workers keep up at every rate. p95 stays under 4 ms up to 5,000 jobs/s, thanks to LISTEN/NOTIFY wake-ups; at 6,000 jobs/s the tail grows as the producer, Postgres and 8 workers compete for the same 8 cores (the burst drain above, with no producer competing, reaches about 24K jobs/s).

## Limitations

One queue table for all queues; no priorities or job dependencies; no scheduled/cron jobs beyond `run_at`. `done` rows accumulate until you call `Queue.purge_done(older_than)`, which also forgets their idempotency keys.

There is no time limit per job: a handler that hangs forever keeps its lease, because the heartbeat only proves the process is alive. A worker crash costs every job in its current batch one attempt, so a job with `max_attempts=1` can be dead-lettered without having run.
