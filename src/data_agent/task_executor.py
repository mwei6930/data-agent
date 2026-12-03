"""Private attempt process, launched only by the queue supervisor."""

import json
import sys
from pathlib import Path

from filelock import Timeout

from .common import DataAgentError
from .config import Settings
from .identity import Accounts
from .postgres_store import BackendUnavailable
from .task_handlers import TaskContext
from .task_queue import LeaseLost, TaskFailure, TaskQueue


def execute(root, queue, job):
    try:
        context = TaskContext(root, queue, job)
        result = context.execute()
        queue.finish(job["job_id"], job["lease_token"], result)
    except (LeaseLost,BackendUnavailable):
        return
    except TaskFailure as failure:
        try:
            queue.fail(job["job_id"], job["lease_token"], failure)
        except (LeaseLost, BackendUnavailable):
            pass
    except (Timeout, OSError):
        try:
            queue.fail(
                job["job_id"], job["lease_token"], TaskFailure("resource_temporarily_unavailable")
            )
        except (LeaseLost, BackendUnavailable):
            pass
    except DataAgentError:
        try:
            queue.fail(
                job["job_id"],
                job["lease_token"],
                TaskFailure("authorization_or_validation_failed", state="blocked"),
            )
        except (LeaseLost, BackendUnavailable):
            pass
    except Exception as exc:
        try:
            # Do not store vendor exception messages, URLs, payloads or credentials in the queue.
            queue.fail(
                job["job_id"],
                job["lease_token"],
                TaskFailure("handler_error_" + type(exc).__name__),
            )
        except (LeaseLost, BackendUnavailable):
            pass


def main():
    raw = sys.stdin.buffer.read(4_000_001)
    if len(raw) > 4_000_000:
        raise ValueError("Task runtime configuration exceeds the local pipe limit")
    launch = json.loads(raw)
    settings = launch["settings"]
    settings["home"] = Path(settings["home"])
    settings["skill_origins"] = tuple(settings["skill_origins"])
    root = Settings(**settings)
    scope = (
        Accounts(root).scope(launch["tenant"], "queue-worker", "admin") if root.team_mode else root
    )
    queue = TaskQueue(scope)
    job = queue.get(launch["job_id"], internal=True)
    if job["lease_token"] != launch["token"]:
        return
    execute(root, queue, job)


if __name__ == "__main__":
    main()
