"""Worker supervisor: each attempt has a killable subprocess and a renewable lease."""

import json
import os
import signal
import subprocess
import sys
from dataclasses import asdict
from pathlib import Path
from threading import Event
from time import monotonic

from .background import BackgroundTasks
from .common import DataAgentError, uid
from .identity import Accounts
from .operational_logging import observed
from .postgres_store import BackendUnavailable
from .task_queue import LeaseLost, TaskFailure


class TaskWorker:
    def __init__(self, root_settings, tenant=None, *, lease_seconds=None, stop=None, claim_kinds=None):
        self.root, self.tenant = root_settings, tenant
        if root_settings.team_mode:
            if not tenant:
                raise DataAgentError("团队 worker 需要明确的 --tenant。")
            settings = Accounts(root_settings).scope(tenant, "queue-worker", "admin")
        else:
            if tenant:
                raise DataAgentError("本机模式不接受租户参数。")
            settings = root_settings
        self.tasks = BackgroundTasks(settings)
        self.queue = self.tasks.queue
        self.lease_seconds = lease_seconds or root_settings.task_lease_seconds
        if not 3 <= self.lease_seconds <= 300:
            raise DataAgentError("任务租约须为 3 至 300 秒。")
        self.worker_id = uid("worker")
        self.stop = stop or Event()
        from .task_queue import KINDS
        if claim_kinds is not None and (not claim_kinds or not set(claim_kinds) <= KINDS):
            raise DataAgentError("Worker 领取类型无效。")
        self.claim_kinds = claim_kinds

    def _spawn(self, job):
        settings = asdict(self.root)
        # Backup operator credentials have no role in ordinary application task execution.
        settings["backup_dsn"] = ""
        settings["backup_key_file"] = ""
        settings["monitor_token"] = ""
        settings["home"] = str(self.root.home)
        launch = {
            "settings": settings,
            "tenant": self.tenant,
            "job_id": job["job_id"],
            "token": job["lease_token"],
        }
        serialized = json.dumps(launch, ensure_ascii=False).encode()
        if len(serialized) > 4_000_000:
            raise ValueError("Task runtime configuration exceeds the local pipe limit")
        environment = os.environ.copy()
        environment.pop("DATA_AGENT_BACKUP_DSN", None)
        environment.pop("DATA_AGENT_BACKUP_KEY_FILE", None)
        environment.pop("DATA_AGENT_MONITOR_TOKEN", None)
        environment["PYTHONPATH"] = (
            str(Path(__file__).resolve().parents[1])
            + os.pathsep
            + environment.get("PYTHONPATH", "")
        )
        process = subprocess.Popen(
            [sys.executable, "-X", "utf8", "-m", "data_agent.task_executor"],
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=environment,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)
            | (4 if os.name == "nt" else 0),
            start_new_session=os.name != "nt",
        )
        # Runtime credentials cross an anonymous local pipe, never command arguments or queue rows.
        try:
            if os.name == "nt":
                from .query_sandbox import windows_job
                from .task_process import resume_windows_process

                process._task_close_job = windows_job(process, None, None, kill_tree_only=True)
                resume_windows_process(process.pid)
            process.stdin.write(serialized)
            process.stdin.close()
        except BaseException:
            self._terminate(process)
            raise
        return process

    @staticmethod
    def _terminate(process):
        closer = getattr(process, "_task_close_job", None)
        if closer:
            closer()  # KILL_ON_JOB_CLOSE also terminates nested query processes.
            process._task_close_job = None
        if process.poll() is None:
            if os.name != "nt":
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
            else:
                process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)

    @observed("task_worker")
    def run_once(self):
        self.queue.worker_state(self.worker_id, "idle")
        job = self.queue.claim(self.worker_id, self.lease_seconds, kinds=self.claim_kinds)
        if job is None:
            return None
        process = None
        try:
            process = self._spawn(job)
            self.queue.worker_state(
                self.worker_id, "busy", job_id=job["job_id"], child_pid=process.pid
            )
            started, next_heartbeat = monotonic(), monotonic()
            stop_at = None
            while process.poll() is None:
                instant = monotonic()
                current = self.queue.get(job["job_id"], internal=True)
                if current["cancel_requested"]:
                    self._terminate(process)
                    self.queue.settle_cancel(job["job_id"], job["lease_token"])
                    break
                if self.stop.is_set():
                    stop_at = stop_at or instant + self.root.task_shutdown_grace
                reason = (
                    "task_timeout"
                    if instant - started >= job["timeout_seconds"]
                    else "worker_shutdown"
                    if stop_at is not None and instant >= stop_at
                    else None
                )
                if reason:
                    self._terminate(process)
                    self.queue.fail(job["job_id"], job["lease_token"], TaskFailure(reason))
                    break
                if instant >= next_heartbeat:
                    self.queue.heartbeat(job["job_id"], job["lease_token"], self.lease_seconds)
                    self.queue.worker_state(
                        self.worker_id, "busy", job_id=job["job_id"], child_pid=process.pid
                    )
                    next_heartbeat = instant + self.lease_seconds / 3
                # Do not spin when shutdown has been requested.
                Event().wait(0.15)
            current = self.queue.get(job["job_id"], internal=True)
            if current["state"] == "running" and current["lease_token"] == job["lease_token"]:
                if current["cancel_requested"]:
                    # The child may observe cancellation and exit before the
                    # supervisor's next poll. Settle it without waiting for expiry.
                    self.queue.settle_cancel(job["job_id"], job["lease_token"])
                else:
                    self.queue.fail(
                        job["job_id"], job["lease_token"], TaskFailure("attempt_process_lost")
                    )
        except (LeaseLost, BackendUnavailable):
            if process:
                self._terminate(process)
        except (OSError, ValueError, DataAgentError):
            if process:
                self._terminate(process)
            try:
                self.queue.fail(
                    job["job_id"], job["lease_token"], TaskFailure("worker_launch_failed")
                )
            except (LeaseLost, BackendUnavailable):
                pass
        finally:
            if process:
                self._terminate(process)
            try:
                self.queue.worker_state(self.worker_id, "idle")
            except BackendUnavailable:
                pass
        return self.queue.get(job["job_id"])

    def run(self, *, once=False, schedule=True, kinds=None, emit=None):
        try:
            while not self.stop.is_set():
                try:
                    self.queue.recover()
                    if schedule:
                        self.tasks.plan(
                            kinds=kinds, all_owners=self.root.team_mode, maintenance=True
                        )
                    result = self.run_once()
                except BackendUnavailable:
                    if once:
                        raise
                    if emit:
                        emit({"backend": "unavailable", "retrying": True})
                    self.stop.wait(self.root.task_poll_seconds)
                    continue
                except (DataAgentError, OSError, ValueError):
                    if emit:
                        emit({"scheduler": "configuration_or_storage_error"})
                    result = self.run_once()
                if result and emit:
                    emit(
                        {
                            key: result[key]
                            for key in (
                                "job_id",
                                "kind",
                                "state",
                                "attempts",
                                "error_code",
                                "result",
                            )
                        }
                    )
                if once:
                    return result
                if result is None:
                    self.stop.wait(self.root.task_poll_seconds)
        finally:
            try:
                self.queue.worker_state(self.worker_id, "stopped")
            except BackendUnavailable:
                pass
