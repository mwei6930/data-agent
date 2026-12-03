"""Queue adapter: private investigation object is the durable concurrency key."""

from .common import DataAgentError, uid
from .identity import require_role
from .investigations import InvestigationService
from .postgres_store import workspace_lock
from .task_queue import ACTIVE, TaskQueue


def linked_job(queue, run_id, *, active=False):
    # Store the relationship in the queue itself. There is no second, potentially
    # orphaned binding to update across the SQLite/DuckDB transaction boundary.
    with queue.connect() as con:
        row = con.execute(
            "SELECT * FROM jobs WHERE tenant=? AND kind='investigation' AND concurrency_key=? "
            + ("AND state IN ('queued','running','retry_wait') " if active else "")
            + "ORDER BY created_at DESC,job_id DESC LIMIT 1",
            [queue.settings.tenant, "investigation:" + run_id],
        ).fetchone()
    return queue._decode(row) if row else None


def effective_status(record, job):
    status = record["status"]
    if job and status not in ("completed", "blocked_quality"):
        return (
            "awaiting_approval"
            if status == "awaiting_approval" and job["state"] == "blocked"
            else "timed_out"
            if job["state"] == "dead" and job["error_code"] == "task_timeout"
            else job["state"]
        )
    return status


class InvestigationTasks:
    def __init__(self, settings):
        self.settings = settings
        self.service = InvestigationService(settings)
        self.queue = TaskQueue(settings)

    def submit(self, run_id, *, retry_failed=False, timeout=None, max_attempts=3):
        require_role(self.settings, "admin", "analyst")
        self.service.access.require(run_id, write=True)
        self.service.get(run_id)  # Validate the ID before constructing a lock path.
        requested_timeout = timeout
        timeout = self.settings.task_timeout if requested_timeout is None else requested_timeout
        if not 1 <= timeout <= 7200 or not 1 <= max_attempts <= 10:
            raise DataAgentError("调查任务超时须为 1–7200 秒，尝试次数须为 1–10。")
        active = linked_job(self.queue, run_id, active=True)
        if active:
            return active["job_id"]
        with workspace_lock(self.settings, f".{run_id}.lock", timeout=2):
            record = self.service.get(run_id)
            previous = linked_job(self.queue, run_id)
            if previous and previous["state"] in ACTIVE:
                return previous["job_id"]
            if record["status"] in ("completed", "blocked_quality"):
                raise DataAgentError("调查已完成或存在阻断性质量异常，请查看报告或修复后新建调查。")
            if record["status"] == "failed" and not retry_failed:
                raise DataAgentError("失败调查需要显式选择重试。")
            if previous and previous["state"] in ("blocked", "dead"):
                if not retry_failed and record["status"] != "awaiting_approval":
                    raise DataAgentError("受阻或重试耗尽的调查需要显式重试。")
                # Keep attempt history, including a pending SQL approval request.
                self.queue.retry(
                    previous["job_id"], timeout=requested_timeout, additional_attempts=max_attempts
                )
                return previous["job_id"]
            return self.queue.enqueue(
                "investigation",
                {"run_id": run_id, "retry_failed": bool(retry_failed)},
                uid("investigation_request"),
                "investigation:" + run_id,
                timeout=timeout,
                max_attempts=max_attempts,
            )

    def status(self, run_id):
        record = self.service.get(run_id)
        job = linked_job(self.queue, run_id)
        record["task"] = (
            None
            if not job
            else {
                key: job[key]
                for key in (
                    "job_id",
                    "state",
                    "attempts",
                    "max_attempts",
                    "timeout_seconds",
                    "cancel_requested",
                    "error_code",
                    "updated_at",
                )
            }
        )
        record["effective_status"] = effective_status(record, job)
        return record

    def list(self, dataset_id=None):
        records = self.service.list(dataset_id)
        if not records:
            return []
        keys = ["investigation:" + r["run_id"] for r in records]
        with self.queue.connect() as con:
            rows = con.execute(
                "SELECT concurrency_key,state,error_code FROM jobs WHERE tenant=? AND kind='investigation' "
                "AND concurrency_key IN ("
                + ",".join("?" for _ in keys)
                + ") ORDER BY created_at DESC,job_id DESC",
                [self.settings.tenant, *keys],
            ).fetchall()
        jobs = {}
        for row in rows:
            jobs.setdefault(row["concurrency_key"], dict(row))
        return [
            r | {"effective_status": effective_status(r, jobs.get("investigation:" + r["run_id"]))}
            for r in records
        ]

    def cancel(self, run_id):
        self.service.access.require(run_id, write=True)
        self.service.get(run_id)
        job = linked_job(self.queue, run_id, active=True)
        if not job:
            raise DataAgentError("该调查没有可以取消的活动任务。")
        self.queue.cancel(job["job_id"])
        return job["job_id"]
