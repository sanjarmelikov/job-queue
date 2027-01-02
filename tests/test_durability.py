"""Which commits wait for the disk, and which don't have to."""

import psycopg
import pytest

from jobqueue.examples import noop
from jobqueue.queue import Queue
from jobqueue.worker import Worker


def setting(conn: psycopg.Connection) -> str:
    return conn.execute("SHOW synchronous_commit").fetchone()[0]


@pytest.mark.parametrize("sync_commit, expected", [(False, "off"), (True, "on")])
def test_only_bookkeeping_skips_the_disk_wait(dsn, sync_commit, expected):
    w = Worker(dsn, noop, sync_commit=sync_commit)
    assert setting(w.conn) == setting(w.heartbeat_conn) == expected
    assert setting(w.handler_conn) == "on"  # the handler's own effects: always durable
    assert setting(Queue(dsn).conn) == "on"  # an accepted job: always durable
    w.close()
