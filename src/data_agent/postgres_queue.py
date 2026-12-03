"""PostgreSQL queue: server-clock leases, SKIP LOCKED claims, no local fallback."""

import re
from contextlib import contextmanager
from time import time

from .common import DataAgentError, uid
from .postgres_store import connect, current_connection, ensure_schema, schema_name
from .task_queue import DDL, KINDS, LeaseLost, SQLiteTaskQueue


class PostgresTaskQueue(SQLiteTaskQueue):
    def __init__(self, settings, *, clock=time):
        self.settings = settings
        self.schema = schema_name(settings)
        self.path = None
        settings.initialize()
        ensure_schema(
            settings,
            re.sub(r"\bREAL\b", "DOUBLE", DDL)
            + "ALTER TABLE workers ADD COLUMN IF NOT EXISTS node_id TEXT NOT NULL DEFAULT ''; ",
        )

    def clock(self):
        active = current_connection.get()
        if active and active.schema == self.schema:
            return float(
                active.raw.execute("SELECT extract(epoch FROM clock_timestamp())").fetchone()[0]
            )
        with connect(self.settings) as connection:
            return float(
                connection.raw.execute("SELECT extract(epoch FROM clock_timestamp())").fetchone()[0]
            )

    @contextmanager
    def connect(self, *, write=False):
        with connect(self.settings, write=write) as connection:
            yield connection

    def _recover(self, connection, instant):
        rows = connection.execute(
            """SELECT * FROM jobs WHERE state='running' AND tenant=?
            AND lease_until<=extract(epoch FROM clock_timestamp()) FOR UPDATE SKIP LOCKED""",
            [self.settings.tenant],
        ).fetchall()
        for row in rows:
            state = (
                "cancelled"
                if row["cancel_requested"]
                else "retry_wait"
                if row["attempts"] < row["max_attempts"]
                else "dead"
            )
            connection.execute(
                """UPDATE jobs SET state=?,available_at=?,updated_at=?,error_code='lease_expired',
                lease_token=NULL,lease_until=NULL,worker_id=NULL WHERE job_id=?""",
                [state, instant, instant, row["job_id"]],
            )
            connection.execute(
                "UPDATE job_attempts SET finished_at=?,status='lost',error_code='lease_expired' WHERE job_id=? AND attempt=?",
                [instant, row["job_id"], row["attempts"]],
            )
            self._event(connection, row["job_id"], "lease_recovered", next_state=state)
        return len(rows)

    def claim(self, worker_id, lease_seconds=30, *, kinds=None):
        if not 3 <= lease_seconds <= 300:
            raise DataAgentError("任务租约须为 3 至 300 秒。")
        selected = sorted(KINDS if kinds is None else set(kinds))
        if not selected or not set(selected) <= KINDS:
            raise DataAgentError("Worker 领取类型无效。")
        predicate = " AND kind IN (" + ",".join("?" for _ in selected) + ")"
        with self.connect(write=True) as connection:
            self._recover(connection, self.clock())
            row = connection.execute(
                """SELECT * FROM jobs WHERE tenant=? AND state IN ('queued','retry_wait')
                AND available_at<=extract(epoch FROM clock_timestamp())""" + predicate + " ORDER BY available_at,created_at,job_id LIMIT 1 FOR UPDATE SKIP LOCKED",
                [self.settings.tenant, *selected],
            ).fetchone()
            if not row:
                return None
            token, attempt = uid("lease"), row["attempts"] + 1
            instant = self.clock()
            connection.execute(
                """UPDATE jobs SET state='running',attempts=?,worker_id=?,lease_token=?,
                lease_until=extract(epoch FROM clock_timestamp())+?,updated_at=?,error_code=NULL WHERE job_id=?""",
                [attempt, worker_id, token, lease_seconds, instant, row["job_id"]],
            )
            connection.execute(
                "INSERT INTO job_attempts VALUES (?,?,?,?,NULL,'running',NULL)",
                [row["job_id"], attempt, worker_id, instant],
            )
            self._event(
                connection,
                row["job_id"],
                "claimed",
                worker=worker_id,
                attempt=attempt,
                node=self.settings.node_id,
            )
            return self._decode(
                connection.execute("SELECT * FROM jobs WHERE job_id=?", [row["job_id"]]).fetchone(),
                internal=True,
            )

    def _leased(self, connection, job_id, token):
        row = connection.execute(
            """SELECT * FROM jobs WHERE job_id=? AND tenant=? AND lease_token=?
            AND state='running' AND lease_until>extract(epoch FROM clock_timestamp()) AND cancel_requested=0
            FOR UPDATE""",
            [job_id, self.settings.tenant, token],
        ).fetchone()
        if not row:
            raise LeaseLost("跨节点任务租约已失效，禁止继续发布。")
        return row

    def guard(self, job_id, token):
        # A business transaction locks the same authoritative lease row until commit.
        active = current_connection.get()
        if active and active.schema == self.schema and active.in_transaction:
            self._leased(active, job_id, token)
        else:
            with self.connect(write=True) as connection:
                self._leased(connection, job_id, token)

    def enqueue(self, kind, payload, key, resource, **kwargs):
        # Serialize only deduplication for a resource; independent claims use row locks.
        from .postgres_store import SharedLock

        with SharedLock(self.settings, "enqueue:" + resource):
            return super().enqueue(kind, payload, key, resource, **kwargs)

    def retry(self, job_id, *, reviewed=False, timeout=None, additional_attempts=3):
        import psycopg

        try:
            return super().retry(job_id, reviewed=reviewed, timeout=timeout, additional_attempts=additional_attempts)
        except psycopg.IntegrityError:
            raise DataAgentError("同一资源已有待执行任务。") from None

    def worker_state(self, worker_id, state, *, job_id=None, child_pid=None):
        super().worker_state(worker_id, state, job_id=job_id, child_pid=child_pid)
        with self.connect(write=True) as connection:
            connection.execute(
                "UPDATE workers SET node_id=? WHERE worker_id=?", [self.settings.node_id, worker_id]
            )
