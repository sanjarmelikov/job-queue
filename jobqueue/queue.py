"""Producer side: create the schema, enqueue jobs, inspect the queue."""

from __future__ import annotations

import json
import re
from contextlib import nullcontext
from datetime import datetime, timedelta
from importlib import resources
from typing import Any

import psycopg
from psycopg.types.json import Jsonb


def connect(dsn: str, **kwargs) -> psycopg.Connection:
    return psycopg.connect(dsn, autocommit=True, **kwargs)


def init_db(dsn: str) -> None:
    sql = resources.files("jobqueue").joinpath("schema.sql").read_text()
    with connect(dsn) as conn:
        conn.execute(sql)


# Queue names end up in a LISTEN channel name, so they're restricted to a safe
# alphabet; anything else is rejected rather than escaped.
_QUEUE_NAME = re.compile(r"^[A-Za-z0-9_]{1,50}$")


def validate_queue(name: str) -> str:
    if not isinstance(name, str) or not _QUEUE_NAME.match(name):
        raise ValueError(f"invalid queue name {name!r}: use 1-50 letters, digits or underscores")
    return name


def notify_channel(queue: str) -> str:
    return f"jobs_{validate_queue(queue)}"


class Queue:
    def __init__(self, dsn: str):
        self.conn = connect(dsn)

    def close(self) -> None:
        self.conn.close()

    def enqueue(
        self,
        payload: dict[str, Any],
        queue: str = "default",
        idempotency_key: str | None = None,
        run_at: datetime | None = None,
        max_attempts: int = 5,
        conn: psycopg.Connection | None = None,
    ) -> int | None:
        """Add a job. Returns its id, or None if this queue already has a job with this idempotency key.

        Pass your own `conn` to enqueue inside your open transaction: the job then commits
        or rolls back together with your other writes (see enqueue_many).
        """
        ids = self.enqueue_many([payload], queue, [idempotency_key], run_at, max_attempts, conn)
        return ids[0] if ids else None

    def enqueue_many(
        self,
        payloads: list[dict[str, Any]],
        queue: str = "default",
        idempotency_keys: list[str | None] | None = None,
        run_at: datetime | None = None,
        max_attempts: int = 5,
        conn: psycopg.Connection | None = None,
    ) -> list[int]:
        """Add many jobs in one round trip. Keys already used in this queue are skipped (not errors).

        With `conn`, the jobs join the caller's transaction and the caller commits. That closes
        the gap where an app saves an order, crashes, and never enqueues the order's email.
        """
        channel = notify_channel(queue)  # validates the queue name
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        keys = [None] * len(payloads) if idempotency_keys is None else idempotency_keys
        if len(keys) != len(payloads):  # unnest would pad the shorter list with NULLs: no dedupe, no error
            raise ValueError(f"got {len(payloads)} payloads but {len(keys)} idempotency_keys")
        for p in payloads:  # serialize now, so a bad payload fails before any SQL runs
            json.dumps(p)
        wrapped = [Jsonb(p) for p in payloads]
        db = conn or self.conn
        with nullcontext() if conn else self.conn.transaction():
            rows = db.execute(
                """
                INSERT INTO jobs (queue, payload, idempotency_key, run_at, max_attempts)
                SELECT %s, p, k, coalesce(%s, now()), %s
                FROM unnest(%s::jsonb[], %s::text[]) AS t(p, k)
                ON CONFLICT (queue, idempotency_key) DO NOTHING
                RETURNING id
                """,
                (queue, run_at, max_attempts, wrapped, keys),
            ).fetchall()
            # Wake sleeping workers right away instead of waiting for their next poll.
            # pg_notify takes the channel as a parameter: no string-built SQL.
            # Postgres delivers it on commit, so a woken worker can always see the jobs.
            db.execute("SELECT pg_notify(%s, '')", (channel,))
        return [r[0] for r in rows]

    def requeue_dead(self, job_id: int, max_attempts: int = 5) -> bool:
        """Give a dead-lettered job a fresh set of attempts, for after its bug is fixed.

        Returns False if there is no such dead letter, or if its idempotency key has been
        enqueued again since (the dead letter is then kept).
        """
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        with self.conn.transaction():
            row = self.conn.execute(
                """
                WITH moved AS (
                    INSERT INTO jobs (id, queue, payload, idempotency_key, last_error, enqueued_at, max_attempts)
                    SELECT id, queue, payload, idempotency_key, last_error, enqueued_at, %s
                    FROM dead_letters WHERE id = %s
                    ON CONFLICT DO NOTHING
                    RETURNING id
                )
                DELETE FROM dead_letters USING moved WHERE dead_letters.id = moved.id
                RETURNING dead_letters.queue
                """,
                (max_attempts, job_id),
            ).fetchone()
            if row:
                self.conn.execute("SELECT pg_notify(%s, '')", (notify_channel(row[0]),))
        return row is not None

    def purge_done(self, older_than: timedelta) -> int:
        """Delete jobs that finished more than `older_than` ago. Returns how many.

        Their idempotency keys are forgotten too, so keep jobs for longer than a producer
        might still re-send the same key.
        """
        return self.conn.execute(
            "DELETE FROM jobs WHERE status = 'done' AND finished_at < now() - %s", (older_than,)
        ).rowcount

    def stats(self, queue: str = "default") -> dict[str, int]:
        counts = dict(
            self.conn.execute(
                "SELECT status, count(*) FROM jobs WHERE queue = %s GROUP BY status", (queue,)
            ).fetchall()
        )
        dead = self.conn.execute("SELECT count(*) FROM dead_letters WHERE queue = %s", (queue,)).fetchone()[0]
        return {s: counts.get(s, 0) for s in ("queued", "running", "done")} | {"dead": dead}

    def dead_letters(self, queue: str = "default") -> list[dict]:
        cur = self.conn.execute(
            "SELECT id, payload, attempts, last_error FROM dead_letters WHERE queue = %s ORDER BY id", (queue,)
        )
        return [dict(zip(("id", "payload", "attempts", "last_error"), row)) for row in cur.fetchall()]

