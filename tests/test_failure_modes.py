"""Regression tests for failure modes the original suite missed.

Each of these failed before the fix it covers.
"""

import threading
import time
from datetime import timedelta

import psycopg
import pytest

from jobqueue.examples import noop, record_effect
from jobqueue.queue import Queue
from jobqueue.worker import Worker, backoff_seconds


def status(dsn, key):
    with psycopg.connect(dsn) as conn:
        row = conn.execute("SELECT status FROM jobs WHERE idempotency_key = %s", (key,)).fetchone()
    return row and row[0]


def expire_leases(dsn):
    """Stand-in for "the worker died and its visibility timeout ran out"."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("UPDATE jobs SET run_at = now() - interval '1 second' WHERE status = 'running'")


# ---- jobs that kill their worker ----

def test_job_that_keeps_killing_its_worker_is_dead_lettered(dsn):
    # A crash (out of memory, segfault) never reaches the handler's except block, so the
    # attempt limit must also be enforced when an expired lease is claimed again.
    q = Queue(dsn)
    q.enqueue({"v": 1}, idempotency_key="poison", max_attempts=2)
    for _ in range(2):
        w = Worker(dsn, noop)
        assert len(w.claim()) == 1  # claimed, then the worker "dies" without acking
        w.close()
        expire_leases(dsn)
    ran = []
    w = Worker(dsn, lambda job, conn: ran.append(job.id), poll_interval=0.05)
    w.run(idle_exit=0.3)
    w.close()
    assert ran == []  # not handed to a third worker
    [dead] = q.dead_letters()
    assert dead["attempts"] == 2 and "never reported back" in dead["last_error"]


def test_poison_job_does_not_take_its_batch_down_with_it(dsn):
    # The five jobs share a batch, so the first crash costs each an attempt. After that
    # they're re-delivered one at a time, and only the real culprit keeps failing.
    q = Queue(dsn)
    keys = ["a", "poison", "b", "c", "d"]
    q.enqueue_many([{"v": k} for k in keys], idempotency_keys=keys, max_attempts=3)
    for _ in range(20):
        w = Worker(dsn, noop, batch=5)
        jobs = w.claim()
        if not jobs:
            break
        if not any(j.payload["v"] == "poison" and j.attempts <= j.max_attempts for j in jobs):
            w.process_batch(jobs)  # otherwise: the worker dies before acking anything
        w.close()
        expire_leases(dsn)
    assert q.stats() == {"queued": 0, "running": 0, "done": 4, "dead": 1}
    assert q.dead_letters()[0]["payload"] == {"v": "poison"}


# ---- a worker that must survive bad handlers and lost connections ----

@pytest.mark.parametrize("message", ["bad byte \x00 here", "lone surrogate \ud800"])
def test_error_text_postgres_cannot_store_does_not_crash_the_worker(dsn, message):
    def handler(job, conn):
        raise RuntimeError(message)

    q = Queue(dsn)
    q.enqueue({}, max_attempts=1)
    w = Worker(dsn, handler, poll_interval=0.05)
    w.run(idle_exit=0.3)
    w.close()
    assert q.stats()["dead"] == 1


def test_heartbeat_recovers_after_its_connection_is_lost(dsn):
    q = Queue(dsn)
    w = Worker(dsn, record_effect, visibility_timeout=0.6)
    with psycopg.connect(dsn, autocommit=True) as admin:
        admin.execute("SELECT pg_terminate_backend(%s)", (w.heartbeat_conn.info.backend_pid,))
    q.enqueue({"value": 1, "sleep": 1.5}, idempotency_key="long")
    other = Worker(dsn, noop)
    t = threading.Thread(target=w.process_batch, args=(w.claim(),))
    t.start()
    stolen = []
    while t.is_alive():
        stolen += other.claim()
        time.sleep(0.05)
    t.join()
    w.close()
    other.close()
    assert stolen == [] and status(dsn, "long") == "done"


def test_backoff_does_not_overflow_on_huge_attempt_numbers():
    assert 0 <= backoff_seconds(5000) <= 60


@pytest.mark.parametrize("bad", [{"batch": 0}, {"visibility_timeout": 0}, {"poll_interval": -1}])
def test_worker_rejects_nonsense_settings(dsn, bad):
    with pytest.raises(ValueError):
        Worker(dsn, noop, **bad)


# ---- enqueueing ----

def test_same_idempotency_key_in_two_queues_makes_two_jobs(dsn):
    q = Queue(dsn)
    assert q.enqueue({}, queue="emails", idempotency_key="order-42") is not None
    assert q.enqueue({}, queue="invoices", idempotency_key="order-42") is not None  # used to vanish
    assert q.enqueue({}, queue="emails", idempotency_key="order-42") is None


def test_key_count_must_match_payload_count(dsn):
    q = Queue(dsn)
    with pytest.raises(ValueError, match="idempotency_keys"):
        q.enqueue_many([{}, {}], idempotency_keys=["only-one"])
    assert q.stats()["queued"] == 0


def test_enqueue_inside_the_callers_transaction(dsn):
    # The job and the business row commit together or not at all.
    q = Queue(dsn)
    with psycopg.connect(dsn) as app:
        app.execute("CREATE TABLE orders (id INT)")
        app.commit()
        q.enqueue({}, idempotency_key="o1", conn=app)  # first statement of the transaction
        app.execute("INSERT INTO orders VALUES (1)")
        app.rollback()
        assert status(dsn, "o1") is None
        app.execute("INSERT INTO orders VALUES (1)")
        q.enqueue({}, idempotency_key="o1", conn=app)
        assert status(dsn, "o1") is None  # invisible until the caller commits
        app.commit()
    assert status(dsn, "o1") == "queued"


# ---- operating the queue ----

def test_dead_letter_can_be_requeued_once_fixed(dsn):
    q = Queue(dsn)
    job_id = q.enqueue({"value": "x"}, idempotency_key="k", max_attempts=1)
    w = Worker(dsn, record_effect, poll_interval=0.05)  # "x" is not a number: dead-lettered
    w.run(idle_exit=0.3)
    w.close()
    assert q.stats()["dead"] == 1
    assert q.requeue_dead(job_id) is True
    assert q.requeue_dead(job_id) is False  # nothing left to requeue
    w = Worker(dsn, noop, poll_interval=0.05)
    w.run(idle_exit=0.3)
    w.close()
    assert q.stats() == {"queued": 0, "running": 0, "done": 1, "dead": 0}


def test_requeue_keeps_the_dead_letter_if_its_key_was_reused(dsn):
    q = Queue(dsn)
    job_id = q.enqueue({"value": "x"}, idempotency_key="k", max_attempts=1)
    w = Worker(dsn, record_effect, poll_interval=0.05)
    w.run(idle_exit=0.3)
    w.close()
    q.enqueue({"value": 1}, idempotency_key="k")
    assert q.requeue_dead(job_id) is False
    assert q.stats()["dead"] == 1 and q.stats()["queued"] == 1


def test_purge_removes_only_old_finished_jobs(dsn):
    q = Queue(dsn)
    q.enqueue_many([{}, {}])
    w = Worker(dsn, noop, batch=2, poll_interval=0.05)
    w.run(idle_exit=0.2)
    w.close()
    q.enqueue({})
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("UPDATE jobs SET finished_at = now() - interval '8 days' "
                     "WHERE id = (SELECT min(id) FROM jobs)")
    assert q.purge_done(timedelta(days=7)) == 1
    assert q.stats() == {"queued": 1, "running": 0, "done": 1, "dead": 0}


def test_init_db_upgrades_a_database_created_by_the_old_schema(dsn):
    from jobqueue.queue import init_db

    with psycopg.connect(dsn, autocommit=True) as conn:  # recreate the old global constraint
        conn.execute("DROP INDEX IF EXISTS jobs_idempotency")
        conn.execute("ALTER TABLE jobs DROP CONSTRAINT IF EXISTS jobs_idempotency_key_key")
        conn.execute("ALTER TABLE jobs ADD CONSTRAINT jobs_idempotency_key_key UNIQUE (idempotency_key)")
    init_db(dsn)
    test_same_idempotency_key_in_two_queues_makes_two_jobs(dsn)


# ---- performance traps ----

def test_ack_cost_does_not_grow_with_the_backlog(dsn):
    # Postgres caches the plan of a repeated statement. An ack planned while the table was
    # small used to walk the jobs_claimable index, and kept doing so after a backlog arrived:
    # every ack then read the whole backlog to find its own few jobs.
    q = Queue(dsn)
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("ALTER TABLE jobs SET (autovacuum_enabled = false)")  # keep the cached plan
    q.enqueue_many([{}] * 1000)
    w = Worker(dsn, noop, batch=10)
    for _ in range(20):  # enough repeats for the plan to be cached
        w.process_batch(w.claim())
    q.enqueue_many([{}] * 20_000)
    jobs = w.claim()

    def rows_read():
        return w.conn.execute(
            "SELECT seq_tup_read + idx_tup_fetch FROM pg_stat_xact_user_tables WHERE relname = 'jobs'"
        ).fetchone()[0]

    with w.conn.transaction():
        before = rows_read()
        w.process_batch(jobs)
        read = rows_read() - before
    w.close()
    assert read < 100
