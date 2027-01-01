"""Consumer side: claim jobs, run handlers, acknowledge or retry.

Delivery is at-least-once. A job is leased to one worker for `visibility_timeout`
seconds; if the worker dies before acknowledging, the lease runs out and another
worker runs the job again. So handlers must be idempotent: running a job twice
must have the same effect as running it once. Idempotency keys (see
`examples.py`) are the standard way to get there.
"""

from __future__ import annotations

import logging
import os
import random
import select
import signal
import socket
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg import sql

from jobqueue.queue import connect, notify_channel

log = logging.getLogger(__name__)

# Fault injection (tests/benchmarks only): crash the process right after a job's
# side effects commit but before the ack, the worst possible moment. The job
# will be re-delivered, so this proves duplicates are harmless.
CRASH_AFTER_COMMIT = float(os.environ.get("JOBQUEUE_CRASH_AFTER_COMMIT", "0"))

# Claim up to `batch` runnable jobs and lease them to this worker, in one statement.
# FOR UPDATE SKIP LOCKED: rows another worker is claiming right now are skipped
# instead of waited on, so concurrent workers never block each other and never
# take the same job.
#
# A row that is still 'running' here has an expired lease: its last worker may have
# crashed *because of* this job. Such a job is claimed alone, so if it does kill its
# worker again, it can't use up the attempts of healthy jobs sharing its batch.
CLAIM_SQL = """
WITH next AS (
    SELECT id, status, run_at FROM jobs
    WHERE queue = %(queue)s AND status <> 'done' AND run_at <= now()
    ORDER BY run_at
    LIMIT %(batch)s
    FOR UPDATE SKIP LOCKED
), head AS (
    SELECT id, status FROM next ORDER BY run_at, id LIMIT 1
)
UPDATE jobs SET
    status = 'running',
    attempts = jobs.attempts + 1,
    run_at = now() + make_interval(secs => %(visibility)s),
    locked_by = %(worker)s,
    first_started_at = coalesce(jobs.first_started_at, now())
FROM next, head
WHERE jobs.id = next.id
  AND (next.id = head.id OR (next.status = 'queued' AND head.status = 'queued'))
RETURNING jobs.id, jobs.payload, jobs.attempts, jobs.max_attempts, jobs.idempotency_key
"""

# Variant without SKIP LOCKED, kept for the contention benchmark: workers queue
# up behind each other's row locks on the same head-of-queue rows.
CLAIM_SQL_BLOCKING = CLAIM_SQL.replace("FOR UPDATE SKIP LOCKED", "FOR UPDATE")

# Both guarded by (locked_by, attempts): a worker whose lease expired and whose job
# was re-claimed by someone else can't mark that newer attempt done or failed.
#
# locked_by is only set while a job is running, so there's no need to also check
# status = 'running', and doing so is a trap: it lets Postgres use the jobs_claimable
# index, which looks cheapest while the table is small. Postgres caches that plan, and
# once a backlog arrives every ack reads the *whole backlog* instead of looking up ids.
ACK_SQL = """
UPDATE jobs SET status = 'done', finished_at = now(), locked_by = NULL
WHERE id = %(id)s AND locked_by = %(worker)s AND attempts = %(attempts)s
"""
# Acknowledge a whole batch in one statement (one transaction, one WAL flush),
# with the same fencing per job as ACK_SQL.
ACK_MANY_SQL = """
UPDATE jobs SET status = 'done', finished_at = now(), locked_by = NULL
FROM unnest(%(ids)s::bigint[], %(attempts)s::int[]) AS a(id, attempts)
WHERE jobs.id = a.id AND jobs.attempts = a.attempts AND jobs.locked_by = %(worker)s
"""
# Extend the lease of jobs this worker is still running (same fencing as acks).
HEARTBEAT_SQL = """
UPDATE jobs SET run_at = now() + make_interval(secs => %(visibility)s)
FROM unnest(%(ids)s::bigint[], %(attempts)s::int[]) AS a(id, attempts)
WHERE jobs.id = a.id AND jobs.attempts = a.attempts AND jobs.locked_by = %(worker)s
"""
RETRY_SQL = """
UPDATE jobs SET status = 'queued', run_at = now() + make_interval(secs => %(delay)s),
    locked_by = NULL, last_error = %(error)s
WHERE id = %(id)s AND locked_by = %(worker)s AND attempts = %(attempts)s
"""
DEAD_SQL = """
WITH gone AS (
    DELETE FROM jobs
    WHERE id = %(id)s AND locked_by = %(worker)s AND attempts = %(attempts)s
    RETURNING id, queue, payload, idempotency_key, enqueued_at
)
INSERT INTO dead_letters (id, queue, payload, attempts, idempotency_key, last_error, enqueued_at)
SELECT id, queue, payload, %(ran)s, idempotency_key, %(error)s, enqueued_at FROM gone
"""


@dataclass
class Job:
    id: int
    payload: dict[str, Any]
    attempts: int
    max_attempts: int
    idempotency_key: str | None


Handler = Callable[[Job, psycopg.Connection], None]


def backoff_seconds(attempt: int, base: float = 0.5, cap: float = 60.0) -> float:
    """Exponential backoff with full jitter: random in [0, min(cap, base * 2^(attempt-1))].

    The randomness spreads retries out, so a burst of failures doesn't come back as a
    synchronized burst of retries (the "thundering herd").
    """
    # The exponent is capped too: 2 ** 5000 is too big to become a float.
    return random.uniform(0, min(cap, base * 2 ** min(attempt - 1, 60)))


def storable(text: str) -> str:
    """Make an error message safe for a TEXT column, which rejects NUL bytes and lone surrogates.

    Without this, a handler error quoting bad input would fail the "record this failure"
    UPDATE itself and crash the worker.
    """
    return text.encode("utf-8", "replace").decode().replace("\x00", "\ufffd")[:2000]


class Worker:
    def __init__(
        self,
        dsn: str,
        handler: Handler,
        queue: str = "default",
        batch: int = 1,
        visibility_timeout: float = 30.0,
        poll_interval: float = 1.0,
        skip_locked: bool = True,
        ack_batch: bool = True,
        name: str | None = None,
        reconnect_delay: float = 1.0,
        heartbeat: bool = True,
        sync_commit: bool = False,
    ):
        if batch < 1:
            raise ValueError("batch must be at least 1")
        if visibility_timeout <= 0 or poll_interval <= 0:
            raise ValueError("visibility_timeout and poll_interval must be positive")
        self.dsn = dsn
        self.handler = handler
        self.queue = queue
        self.batch = batch
        self.visibility_timeout = visibility_timeout
        self.poll_interval = poll_interval
        self.claim_sql = CLAIM_SQL if skip_locked else CLAIM_SQL_BLOCKING
        # True: ack a claimed batch with one UPDATE after running it (fewer round trips;
        # a crash mid-batch re-delivers the batch's finished jobs, which idempotency absorbs).
        self.ack_batch = ack_batch
        self.name = name or f"{socket.gethostname()}:{os.getpid()}"
        self.channel = notify_channel(queue)  # validates the queue name
        self.reconnect_delay = reconnect_delay
        # While a batch runs, a background thread keeps extending its jobs' leases, so a
        # healthy worker with a slow handler isn't mistaken for a dead one.
        self.heartbeat = heartbeat
        # False: claims, heartbeats and acks don't wait for the disk (synchronous_commit=off).
        # If the *database server* crashes, its last moments of these may be undone, which
        # puts a job back to "not done yet": another delivery, never a lost job. Enqueues and
        # handler transactions use other connections and always wait for the disk.
        self.sync_commit = sync_commit
        self._connect()
        self._stopping = False
        self.processed = 0

    def _connect(self) -> None:
        self.conn = self._connect_bookkeeping()  # claims, acks, retries
        self.handler_conn = psycopg.connect(self.dsn)  # handlers run their own transactions here
        self.listen_conn = connect(self.dsn)  # LISTEN for "new job" notifications
        self.listen_conn.execute(sql.SQL("LISTEN {}").format(sql.Identifier(self.channel)))
        self.heartbeat_conn = self._connect_bookkeeping()  # used only by the heartbeat thread

    def _connect_bookkeeping(self, **kwargs: Any) -> psycopg.Connection:
        conn = connect(self.dsn, **kwargs)
        # Everything here touches a handful of rows by index. Without this, a plan cached
        # while the table was nearly empty ("just read it all") could outlive that moment.
        conn.execute("SET enable_seqscan TO off")
        if not self.sync_commit:
            conn.execute("SET synchronous_commit TO off")
        return conn

    def _reconnect(self) -> None:
        """Database went away (restart, failover, network blip): back off and reconnect.

        Whatever was in flight is safe: an uncommitted handler transaction rolled back
        with the connection, and an un-acked job is re-delivered when its lease expires.
        """
        self.close()
        delay = self.reconnect_delay
        while not self._stopping:
            try:
                self._connect()
                log.warning("reconnected to the database")
                return
            except psycopg.OperationalError as exc:
                log.warning("database unavailable (%s); retrying in %.1fs", exc, delay)
                time.sleep(delay)
                delay = min(delay * 2, 30.0)

    def stop(self, *_: Any) -> None:
        """Finish the current batch, then exit (graceful shutdown on SIGTERM/SIGINT)."""
        self._stopping = True

    def claim(self) -> list[Job]:
        rows = self.conn.execute(
            self.claim_sql,
            {"queue": self.queue, "batch": self.batch, "visibility": self.visibility_timeout, "worker": self.name},
        ).fetchall()
        return [Job(*row) for row in rows]

    def process(self, job: Job, defer_ack: bool = False) -> bool:
        """Run one job. Returns True if it succeeded; with defer_ack the caller acks it later."""
        params = {"id": job.id, "worker": self.name, "attempts": job.attempts}
        if job.attempts > job.max_attempts:
            # Every allowed attempt was used and the last one never reported back, so its
            # worker died (or hung) mid-job. Running it again could kill this worker too.
            self._dead_letter(job, f"attempt {job.max_attempts} never reported back (worker crashed or lost its lease)")
            return False
        try:
            self.handler(job, self.handler_conn)
            self.handler_conn.commit()
            if CRASH_AFTER_COMMIT and random.random() < CRASH_AFTER_COMMIT:
                os._exit(137)  # like SIGKILL: effects are committed, the ack never happens
        except Exception as exc:  # noqa: BLE001 - any handler failure means retry or dead-letter
            self.handler_conn.rollback()
            error = storable(f"{type(exc).__name__}: {exc}")
            if job.attempts >= job.max_attempts:
                self._dead_letter(job, error)
            else:
                self.conn.execute(RETRY_SQL, params | {"delay": backoff_seconds(job.attempts), "error": error})
            return False
        if defer_ack:
            return True
        if self.conn.execute(ACK_SQL, params).rowcount == 0:
            # Our lease expired and someone else took the job: it will run (again) there.
            log.warning("job %d: lease lost before ack; another worker owns it now", job.id)
        else:
            self.processed += 1
        return True

    def _dead_letter(self, job: Job, error: str) -> None:
        ran = min(job.attempts, job.max_attempts)
        self.conn.execute(
            DEAD_SQL, {"id": job.id, "worker": self.name, "attempts": job.attempts, "ran": ran, "error": error}
        )
        log.warning("job %d dead after %d attempts: %s", job.id, ran, error)

    def _heartbeat_loop(self, jobs: list[Job], stop: threading.Event) -> None:
        params = {"ids": [j.id for j in jobs], "attempts": [j.attempts for j in jobs],
                  "worker": self.name, "visibility": self.visibility_timeout}
        while not stop.wait(self.visibility_timeout / 3):  # renew well before the lease runs out
            try:
                if self.heartbeat_conn.closed:  # lost on an earlier beat or batch
                    self.heartbeat_conn = self._connect_bookkeeping(connect_timeout=5)
                self.heartbeat_conn.execute(HEARTBEAT_SQL, params)
            except psycopg.Error as exc:
                # Try again on the next beat. There are two more before the lease runs out;
                # if they fail too, it expires and the job is re-delivered (at-least-once).
                log.warning("heartbeat failed: %s", exc)

    def process_batch(self, jobs: list[Job]) -> None:
        if not self.heartbeat:
            return self._ack(self._run_handlers(jobs))
        stop = threading.Event()
        beat = threading.Thread(target=self._heartbeat_loop, args=(jobs, stop), daemon=True)
        beat.start()
        try:
            done = self._run_handlers(jobs)
        finally:
            stop.set()
            beat.join()
        # Only after the heartbeat has stopped: two UPDATEs locking the same rows in
        # different orders from two connections could deadlock.
        self._ack(done)

    def _run_handlers(self, jobs: list[Job]) -> list[Job]:
        """Run each job; returns the ones that succeeded and still need an ack."""
        if not self.ack_batch:
            for job in jobs:
                self.process(job)
            return []
        return [job for job in jobs if self.process(job, defer_ack=True)]

    def _ack(self, done: list[Job]) -> None:
        if not done:
            return
        acked = self.conn.execute(
            ACK_MANY_SQL,
            {"ids": [j.id for j in done], "attempts": [j.attempts for j in done], "worker": self.name},
        ).rowcount
        if acked < len(done):
            log.warning("%d of %d jobs: lease lost before ack", len(done) - acked, len(done))
        self.processed += acked

    def wait_for_work(self) -> None:
        """Sleep until a NOTIFY arrives or poll_interval passes (delayed retries need the poll)."""
        select.select([self.listen_conn.fileno()], [], [], self.poll_interval)
        for _ in self.listen_conn.notifies(timeout=0):
            pass  # drain; we only care that something arrived

    def run(self, max_jobs: int | None = None, idle_exit: float | None = None) -> int:
        """Process jobs until stopped (or `max_jobs` done, or idle for `idle_exit` seconds)."""
        idle_since = time.monotonic()
        while not self._stopping and (max_jobs is None or self.processed < max_jobs):
            try:
                jobs = self.claim()
                if not jobs:
                    if idle_exit is not None and time.monotonic() - idle_since > idle_exit:
                        break
                    self.wait_for_work()
                    continue
                idle_since = time.monotonic()
                self.process_batch(jobs)
            except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
                log.warning("lost the database connection: %s", exc)
                self._reconnect()
                idle_since = time.monotonic()
        return self.processed

    def close(self) -> None:
        for c in (self.conn, self.handler_conn, self.listen_conn, self.heartbeat_conn):
            try:
                c.close()
            except Exception:  # noqa: BLE001 - closing a dead connection may fail; nothing to do
                pass


def run_worker(dsn: str, handler: Handler, **kwargs: Any) -> None:
    """Entry point for a worker process, with graceful shutdown on SIGTERM/SIGINT."""
    worker = Worker(dsn, handler, **kwargs)
    signal.signal(signal.SIGTERM, worker.stop)
    signal.signal(signal.SIGINT, worker.stop)
    try:
        worker.run()
    finally:
        worker.close()
