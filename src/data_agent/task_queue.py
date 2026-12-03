"""Durable single-host queue. Claims, leases and attempt history live in SQLite WAL."""

import json
import os
import random
import sqlite3
from contextlib import contextmanager
from time import time

from .common import DataAgentError, dumps, uid

ACTIVE = ("queued", "running", "retry_wait")
TERMINAL = ("succeeded", "dead", "blocked", "cancelled", "needs_review")
KINDS = {
    "report",
    "report_delivery",
    "alert",
    "metadata",
    "feedback",
    "approval_expiry",
    "pipeline",
    "investigation",
}
DDL = """
CREATE TABLE IF NOT EXISTS jobs (
 job_id TEXT PRIMARY KEY, tenant TEXT NOT NULL, actor TEXT NOT NULL, kind TEXT NOT NULL,
 payload_json TEXT NOT NULL, idempotency_key TEXT NOT NULL, concurrency_key TEXT NOT NULL,
 system_task INTEGER NOT NULL, state TEXT NOT NULL, created_at REAL NOT NULL,
 updated_at REAL NOT NULL, available_at REAL NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
 max_attempts INTEGER NOT NULL, timeout_seconds REAL NOT NULL, worker_id TEXT,
 lease_token TEXT, lease_until REAL, cancel_requested INTEGER NOT NULL DEFAULT 0,
 error_code TEXT, result_json TEXT, UNIQUE(actor,idempotency_key));
CREATE UNIQUE INDEX IF NOT EXISTS one_active_resource ON jobs(concurrency_key)
 WHERE state IN ('queued','running','retry_wait');
CREATE INDEX IF NOT EXISTS due_jobs ON jobs(state,available_at,created_at);
CREATE TABLE IF NOT EXISTS job_attempts (
 job_id TEXT NOT NULL, attempt INTEGER NOT NULL, worker_id TEXT NOT NULL,
 started_at REAL NOT NULL, finished_at REAL, status TEXT NOT NULL, error_code TEXT,
 PRIMARY KEY(job_id,attempt));
CREATE TABLE IF NOT EXISTS queue_events (
 event_id TEXT PRIMARY KEY, job_id TEXT NOT NULL, actor TEXT NOT NULL,
 created_at REAL NOT NULL, action TEXT NOT NULL, details_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS workers (
 worker_id TEXT PRIMARY KEY, pid INTEGER NOT NULL, started_at REAL NOT NULL,
 heartbeat_at REAL NOT NULL, state TEXT NOT NULL, job_id TEXT, child_pid INTEGER);
"""


class LeaseLost(DataAgentError):
    pass


class TaskFailure(Exception):
    def __init__(self, code, *, state="retry_wait", result=None):
        if state not in ("retry_wait", "blocked", "needs_review", "cancelled", "dead"):
            raise ValueError("Invalid task failure state")
        self.code, self.state, self.result = code, state, result
        super().__init__(code)


class SQLiteTaskQueue:
    def __init__(self, settings, *, clock=time):
        if (settings.home/".ha-migrated.json").exists():
            raise DataAgentError("工作区已迁移到共享后端，本机队列已冻结。")
        self.settings, self.clock = settings, clock
        settings.initialize()
        self.path = settings.home / "tasks.sqlite3"
        if self.path.is_symlink():
            raise DataAgentError("任务存储不能使用符号链接。")
        with self.connect() as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.executescript(DDL)

    @contextmanager
    def connect(self, *, write=False):
        if write and (self.settings.home/".ha-migrated.json").exists():
            raise DataAgentError("工作区已迁移到共享后端，禁止领取或修改本机任务。")
        connection = sqlite3.connect(self.path, timeout=15, isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout=15000")
        connection.execute("PRAGMA synchronous=FULL")
        try:
            if write:
                connection.execute("BEGIN IMMEDIATE")
            yield connection
            if write:
                connection.commit()
        except BaseException:
            if write:
                connection.rollback()
            raise
        finally:
            connection.close()

    def _event(self, connection, job_id, action, *, actor=None, **details):
        connection.execute(
            "INSERT INTO queue_events VALUES (?,?,?,?,?,?)",
            [
                uid("qevent"),
                job_id,
                actor or self.settings.actor,
                self.clock(),
                action,
                dumps(details),
            ],
        )

    def enqueue(
        self,
        kind,
        payload,
        key,
        resource,
        *,
        actor=None,
        system=False,
        max_attempts=3,
        timeout=600,
        available_at=None,
    ):
        """Internal primitive. Public requests must pass BackgroundTasks.submit validation."""
        if kind not in KINDS or not isinstance(payload, dict) or len(dumps(payload)) > 16000:
            raise DataAgentError("任务类型或参数无效。")
        if not 1 <= max_attempts <= 10 or not 1 <= timeout <= 7200:
            raise DataAgentError("任务重试次数或超时无效。")
        instant, actor = self.clock(), actor or self.settings.actor
        with self.connect(write=True) as connection:
            previous = connection.execute(
                "SELECT job_id FROM jobs WHERE actor=? AND idempotency_key=?", [actor, key]
            ).fetchone()
            if previous:
                return previous[0]
            active = connection.execute(
                "SELECT job_id FROM jobs WHERE concurrency_key=? AND state IN ('queued','running','retry_wait')",
                [resource],
            ).fetchone()
            if active:
                return active[0]
            job_id = uid("job")
            connection.execute(
                """INSERT INTO jobs(job_id,tenant,actor,kind,payload_json,idempotency_key,
                concurrency_key,system_task,state,created_at,updated_at,available_at,max_attempts,timeout_seconds)
                VALUES (?,?,?,?,?,?,?,?,'queued',?,?,?,?,?)""",
                [
                    job_id,
                    self.settings.tenant,
                    actor,
                    kind,
                    dumps(payload),
                    key,
                    resource,
                    int(system),
                    instant,
                    instant,
                    instant if available_at is None else available_at,
                    max_attempts,
                    timeout,
                ],
            )
            self._event(connection, job_id, "enqueued", actor=actor, kind=kind)
        return job_id

    @staticmethod
    def _decode(row, *, internal=False):
        if row is None:
            return None
        result = dict(row)
        result["payload"] = json.loads(result.pop("payload_json"))
        result["result"] = json.loads(result.pop("result_json") or "null")
        if not internal:
            result.pop("lease_token", None)
        return result

    def get(self, job_id, *, internal=False):
        with self.connect() as connection:
            row = connection.execute(
                "SELECT * FROM jobs WHERE job_id=? AND tenant=?", [job_id, self.settings.tenant]
            ).fetchone()
        if (
            not row
            or not internal
            and self.settings.role != "admin"
            and row["actor"] != self.settings.actor
        ):
            raise DataAgentError("任务不存在或当前账号无权访问。")
        return self._decode(row, internal=internal)

    def list(self, limit=100):
        with self.connect() as connection:
            rows = connection.execute(
                """SELECT * FROM jobs WHERE tenant=? AND (? OR actor=?)
                ORDER BY created_at DESC,job_id DESC LIMIT ?""",
                [
                    self.settings.tenant,
                    self.settings.role == "admin",
                    self.settings.actor,
                    min(500, max(1, limit)),
                ],
            ).fetchall()
        return [self._decode(row) for row in rows]

    def history(self, job_id):
        self.get(job_id)
        with self.connect() as connection:
            return [
                dict(row)
                for row in connection.execute(
                    "SELECT * FROM job_attempts WHERE job_id=? ORDER BY attempt", [job_id]
                ).fetchall()
            ]

    def events(self, job_id):
        self.get(job_id)
        with self.connect() as connection:
            return [
                dict(row)
                for row in connection.execute(
                    "SELECT created_at,actor,action,details_json FROM queue_events WHERE job_id=? ORDER BY created_at,event_id",
                    [job_id],
                ).fetchall()
            ]

    def _recover(self, connection, instant):
        expired = connection.execute(
            "SELECT * FROM jobs WHERE state='running' AND tenant=? AND lease_until<=?",
            [self.settings.tenant, instant],
        ).fetchall()
        for row in expired:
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
        return len(expired)

    def recover(self):
        with self.connect(write=True) as connection:
            return self._recover(connection, self.clock())

    def claim(self, worker_id, lease_seconds=30, *, kinds=None):
        if not 3 <= lease_seconds <= 300:
            raise DataAgentError("任务租约须为 3 至 300 秒。")
        selected = sorted(KINDS if kinds is None else set(kinds))
        if not selected or not set(selected) <= KINDS:
            raise DataAgentError("Worker 领取类型无效。")
        predicate = " AND kind IN (" + ",".join("?" for _ in selected) + ")"
        instant = self.clock()
        with self.connect(write=True) as connection:
            self._recover(connection, instant)
            row = connection.execute(
                """SELECT * FROM jobs WHERE tenant=? AND state IN ('queued','retry_wait')
                AND available_at<=?""" + predicate + " ORDER BY available_at,created_at,job_id LIMIT 1",
                [self.settings.tenant, instant, *selected],
            ).fetchone()
            if not row:
                return None
            token, attempt = uid("lease"), row["attempts"] + 1
            connection.execute(
                """UPDATE jobs SET state='running',attempts=?,worker_id=?,lease_token=?,
                lease_until=?,updated_at=?,error_code=NULL WHERE job_id=?""",
                [attempt, worker_id, token, instant + lease_seconds, instant, row["job_id"]],
            )
            connection.execute(
                "INSERT INTO job_attempts VALUES (?,?,?,?,NULL,'running',NULL)",
                [row["job_id"], attempt, worker_id, instant],
            )
            self._event(connection, row["job_id"], "claimed", worker=worker_id, attempt=attempt)
            result = connection.execute(
                "SELECT * FROM jobs WHERE job_id=?", [row["job_id"]]
            ).fetchone()
        return self._decode(result, internal=True)

    def _leased(self, connection, job_id, token):
        row = connection.execute(
            """SELECT * FROM jobs WHERE job_id=? AND tenant=? AND lease_token=?
            AND state='running' AND lease_until>? AND cancel_requested=0""",
            [job_id, self.settings.tenant, token, self.clock()],
        ).fetchone()
        if not row:
            raise LeaseLost("任务租约已失效或已请求取消，禁止继续发布结果。")
        return row

    def guard(self, job_id, token):
        with self.connect() as connection:
            self._leased(connection, job_id, token)

    def heartbeat(self, job_id, token, lease_seconds):
        with self.connect(write=True) as connection:
            self._leased(connection, job_id, token)
            connection.execute(
                "UPDATE jobs SET lease_until=?,updated_at=? WHERE job_id=?",
                [self.clock() + lease_seconds, self.clock(), job_id],
            )

    def finish(self, job_id, token, result):
        with self.connect(write=True) as connection:
            row = self._leased(connection, job_id, token)
            connection.execute(
                """UPDATE jobs SET state='succeeded',result_json=?,updated_at=?,lease_token=NULL,
                lease_until=NULL,worker_id=NULL,error_code=NULL WHERE job_id=?""",
                [dumps(result), self.clock(), job_id],
            )
            connection.execute(
                "UPDATE job_attempts SET status='succeeded',finished_at=? WHERE job_id=? AND attempt=?",
                [self.clock(), job_id, row["attempts"]],
            )
            self._event(connection, job_id, "succeeded")

    def fail(self, job_id, token, failure, *, base_delay=5, max_delay=300):
        with self.connect(write=True) as connection:
            row = self._leased(connection, job_id, token)
            state = failure.state
            if state == "retry_wait" and row["attempts"] >= row["max_attempts"]:
                state = "dead"
            delay = min(max_delay, base_delay * 2 ** min(row["attempts"] - 1, 16))
            delay = min(max_delay, delay * random.uniform(0.8, 1.2))
            connection.execute(
                """UPDATE jobs SET state=?,error_code=?,result_json=?,available_at=?,updated_at=?,
                lease_token=NULL,lease_until=NULL,worker_id=NULL WHERE job_id=?""",
                [
                    state,
                    failure.code,
                    dumps(failure.result),
                    self.clock() + delay if state == "retry_wait" else self.clock(),
                    self.clock(),
                    job_id,
                ],
            )
            connection.execute(
                "UPDATE job_attempts SET status=?,error_code=?,finished_at=? WHERE job_id=? AND attempt=?",
                [state, failure.code, self.clock(), job_id, row["attempts"]],
            )
            self._event(connection, job_id, state, error_code=failure.code)

    def cancel(self, job_id):
        self.get(job_id)
        with self.connect(write=True) as connection:
            row = connection.execute("SELECT * FROM jobs WHERE job_id=?", [job_id]).fetchone()
            if row["state"] not in ACTIVE:
                raise DataAgentError("只能取消待执行或运行中的任务。")
            if row["kind"] == "report_delivery" and row["state"] == "running":
                raise DataAgentError("投递已开始，不能保证撤回；请等待结果或核对接收端。")
            state = "running" if row["state"] == "running" else "cancelled"
            connection.execute(
                "UPDATE jobs SET cancel_requested=1,state=?,updated_at=? WHERE job_id=?",
                [state, self.clock(), job_id],
            )
            self._event(connection, job_id, "cancel_requested")

    def settle_cancel(self, job_id, token):
        with self.connect(write=True) as connection:
            row = connection.execute(
                "SELECT * FROM jobs WHERE job_id=? AND lease_token=? AND state='running' AND cancel_requested=1",
                [job_id, token],
            ).fetchone()
            if not row:
                return
            connection.execute(
                "UPDATE jobs SET state='cancelled',lease_token=NULL,lease_until=NULL,worker_id=NULL,updated_at=? WHERE job_id=?",
                [self.clock(), job_id],
            )
            connection.execute(
                "UPDATE job_attempts SET status='cancelled',finished_at=? WHERE job_id=? AND attempt=?",
                [self.clock(), job_id, row["attempts"]],
            )
            self._event(connection, job_id, "cancelled")

    def retry(self, job_id, *, reviewed=False, timeout=None, additional_attempts=3):
        if (timeout is not None and not 1 <= timeout <= 7200) or not 1 <= additional_attempts <= 10:
            raise DataAgentError("重试超时或尝试次数无效。")
        self.get(job_id)
        with self.connect(write=True) as connection:
            row = connection.execute("SELECT * FROM jobs WHERE job_id=?", [job_id]).fetchone()
            if row["state"] not in ("dead", "blocked", "needs_review"):
                raise DataAgentError("仅可重试失败、受阻或已核对的任务。")
            if row["state"] == "needs_review" and not reviewed:
                raise DataAgentError("请先核对外部投递是否已接收。")
            try:
                connection.execute(
                    """UPDATE jobs SET state='queued',max_attempts=attempts+?,available_at=?,
                    updated_at=?,cancel_requested=0,error_code=NULL,timeout_seconds=coalesce(?,timeout_seconds) WHERE job_id=?""",
                    [additional_attempts, self.clock(), self.clock(), timeout, job_id],
                )
            except sqlite3.IntegrityError:
                raise DataAgentError("同一资源已有待执行任务。") from None
            self._event(connection, job_id, "manual_retry", reviewed=reviewed)

    def reviewed_success(self, job_id, result):
        self.get(job_id)
        with self.connect(write=True) as connection:
            changed = connection.execute(
                "UPDATE jobs SET state='succeeded',result_json=?,updated_at=?,error_code=NULL WHERE job_id=? AND state='needs_review'",
                [dumps(result), self.clock(), job_id],
            ).rowcount
            if not changed:
                raise DataAgentError("任务不在待核对状态。")
            self._event(connection, job_id, "delivery_confirmed")

    def worker_state(self, worker_id, state, *, job_id=None, child_pid=None):
        instant = self.clock()
        with self.connect(write=True) as connection:
            connection.execute(
                """INSERT INTO workers(worker_id,pid,started_at,heartbeat_at,state,job_id,child_pid) VALUES (?,?,?,?,?,?,?) ON CONFLICT(worker_id) DO UPDATE SET
                heartbeat_at=excluded.heartbeat_at,state=excluded.state,job_id=excluded.job_id,child_pid=excluded.child_pid""",
                [worker_id, os.getpid(), instant, instant, state, job_id, child_pid],
            )

    def workers(self):
        if self.settings.role != "admin":
            return []
        with self.connect() as connection:
            return [
                dict(row)
                for row in connection.execute(
                    "SELECT * FROM workers ORDER BY heartbeat_at DESC LIMIT 50"
                ).fetchall()
            ]


def TaskQueue(settings, *, clock=time):
    from .postgres_store import enabled
    if enabled(settings):
        from .postgres_queue import PostgresTaskQueue
        return PostgresTaskQueue(settings)
    return SQLiteTaskQueue(settings,clock=clock)
