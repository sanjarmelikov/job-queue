"""Load test: throughput and enqueue-to-start latency with N concurrent workers.

    python bench/load_test.py --dsn postgresql://... --workers 8 --rate 1000 --seconds 20
    python bench/load_test.py --dsn ... --workers 8 --burst 20000            # drain throughput
    python bench/load_test.py --dsn ... --workers 8 --burst 20000 --no-skip-locked --batch 1

Two modes:
  --rate R:   enqueue R jobs/second (in small batches) for --seconds; measures how long
              each job waited between enqueue and a worker starting it (p50/p95/p99).
  --burst N:  enqueue N jobs at once, then time how fast the workers drain them.
Latencies and throughput come from the database's own timestamps (enqueued_at,
first_started_at, finished_at), so they include everything (commit, NOTIFY/poll
wake-up, the claim query) and can't be skewed by when the producer finished.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

import psycopg

from jobqueue.queue import Queue

ROOT = Path(__file__).resolve().parents[1]


def start_workers(dsn: str, n: int, batch: int, skip_locked: bool, ack_each: bool = False,
                  sync_commit: bool = False) -> list[subprocess.Popen]:
    cmd = [sys.executable, "-m", "jobqueue", "worker", "--dsn", dsn, "--handler", "jobqueue.examples:noop",
           "--batch", str(batch), "--poll-interval", "0.1"]
    if not skip_locked:
        cmd.append("--no-skip-locked")
    if ack_each:
        cmd.append("--ack-each")
    if sync_commit:
        cmd.append("--sync-commit")
    return [subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) for _ in range(n)]


def wait_for_drain(q: Queue, total: int, timeout: float) -> float:
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        if q.stats()["done"] >= total:
            return time.monotonic() - start
        time.sleep(0.02)
    raise TimeoutError(f"only {q.stats()['done']} of {total} jobs done after {timeout}s")


def processing_throughput(dsn: str) -> float:
    """Jobs per second over the span from the first job start to the last job finish, from
    the database's own timestamps. Unlike a wall-clock timer around the test, this can't
    miss jobs drained while the producer was still enqueueing, and needs no polling."""
    with psycopg.connect(dsn) as conn:
        n, span = conn.execute(
            "SELECT count(*), extract(epoch FROM max(finished_at) - min(first_started_at)) "
            "FROM jobs WHERE status = 'done'"
        ).fetchone()
    return n / float(span)


def latency_stats(dsn: str) -> dict:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            """
            SELECT percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (
                       ORDER BY extract(epoch FROM first_started_at - enqueued_at) * 1000),
                   count(*)
            FROM jobs WHERE first_started_at IS NOT NULL
            """
        ).fetchone()
    p50, p95, p99 = row[0]
    return {"wait_p50_ms": round(p50, 2), "wait_p95_ms": round(p95, 2), "wait_p99_ms": round(p99, 2)}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dsn", required=True)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--batch", type=int, default=10, help="jobs claimed per query")
    parser.add_argument("--no-skip-locked", action="store_true")
    parser.add_argument("--ack-each", action="store_true")
    parser.add_argument("--sync-commit", action="store_true", help="workers wait for the disk on every claim and ack")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--rate", type=float, help="steady enqueue rate, jobs/second")
    mode.add_argument("--burst", type=int, help="enqueue this many at once, then drain")
    parser.add_argument("--seconds", type=float, default=20)
    parser.add_argument("--label", default="")
    parser.add_argument("--out", type=Path, default=ROOT / "results" / "load_test.jsonl")
    args = parser.parse_args()

    with psycopg.connect(args.dsn, autocommit=True) as conn:
        conn.execute("TRUNCATE jobs, dead_letters")
        conn.execute("VACUUM ANALYZE jobs")
    q = Queue(args.dsn)
    workers = start_workers(args.dsn, args.workers, args.batch, not args.no_skip_locked, args.ack_each,
                            args.sync_commit)
    time.sleep(1.0)  # let workers connect and start listening
    try:
        if args.burst:
            for start in range(0, args.burst, 1000):
                q.enqueue_many([{"i": i} for i in range(start, min(start + 1000, args.burst))])
            began = time.monotonic()
            total = args.burst
            elapsed = wait_for_drain(q, total, timeout=600)
            enqueue_rate = None
        else:
            chunk = max(1, int(args.rate / 50))  # enqueue in 50 small batches per second
            total, began = 0, time.monotonic()
            while time.monotonic() - began < args.seconds:
                q.enqueue_many([{"i": total + i} for i in range(chunk)])
                total += chunk
                next_at = began + total / args.rate
                time.sleep(max(0.0, next_at - time.monotonic()))
            enqueue_rate = total / (time.monotonic() - began)
            elapsed = (time.monotonic() - began) + wait_for_drain(q, total, timeout=600)
    finally:
        for w in workers:
            w.terminate()
        for w in workers:
            w.wait()

    result = {
        "mode": "burst" if args.burst else "rate",
        "workers": args.workers,
        "batch": args.batch,
        "skip_locked": not args.no_skip_locked,
        "ack": "each" if args.ack_each else "batch",
        "sync_commit": args.sync_commit,
        "jobs": total,
        "target_rate": args.rate,
        "achieved_enqueue_rate": round(enqueue_rate, 1) if enqueue_rate else None,
        "throughput_jobs_per_s": round(processing_throughput(args.dsn), 1),
        "wall_seconds": round(elapsed, 2),
        **latency_stats(args.dsn),
        "label": args.label,
        "commit": subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT,
                                 capture_output=True, text=True).stdout.strip(),
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S"),
    }
    q.close()
    print(json.dumps(result, indent=2))
    args.out.parent.mkdir(exist_ok=True)
    with open(args.out, "a") as f:
        f.write(json.dumps(result) + "\n")


if __name__ == "__main__":
    main()
