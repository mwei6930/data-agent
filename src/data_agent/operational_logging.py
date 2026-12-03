"""Allowlisted JSON operation events and node-scoped counters; never records business payloads."""

import hashlib
import json
import logging
import math
import os
import re
import sqlite3
from contextvars import ContextVar
from functools import wraps
from logging.handlers import RotatingFileHandler
from pathlib import Path
from threading import Lock
from time import perf_counter, time_ns

from .common import uid

trace = ContextVar("data_agent_operation_trace", default=None)
job_context = ContextVar("data_agent_operation_job", default=None)
_guard = Lock()
_sinks = {}
_dropped = 0
STATUSES = {
    "succeeded",
    "failed",
    "queued",
    "running",
    "retry_wait",
    "dead",
    "blocked",
    "cancelled",
    "needs_review",
    "denied",
    "awaiting_approval",
    "noop",
    "verified",
    "quarantined",
    "error",
}
COMPONENTS = {
    "query",
    "model",
    "pipeline",
    "task_handler",
    "task_worker",
    "backup",
    "backup_verify",
    "restore",
    "monitor",
}


class SafeFileHandler(RotatingFileHandler):
    def handleError(self, record):
        global _dropped
        _dropped += 1  # Python logging must not print record/exception details to stderr.


class Sink:
    def __init__(self, settings):
        directory = Path(settings.log_dir) if settings.log_dir else settings.home / "logs"
        directory.mkdir(parents=True, exist_ok=True)
        self.scope = {
            "cluster": settings.cluster_id,
            "workspace": settings.tenant or "local",
            "node": settings.node_id,
        }
        digest = hashlib.sha256(json.dumps(self.scope, sort_keys=True).encode()).hexdigest()[:16]
        stem = "operations-" + digest + "-" + str(os.getpid())
        self.stats_path = directory / "operation-counters.sqlite3"
        self.lock = Lock()
        self.last_dropped = 0
        with sqlite3.connect(self.stats_path, timeout=0.1) as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("""CREATE TABLE IF NOT EXISTS counts (
                cluster TEXT,workspace TEXT,node TEXT,component TEXT,status TEXT,
                count INTEGER NOT NULL,duration REAL NOT NULL,input_tokens INTEGER NOT NULL,output_tokens INTEGER NOT NULL,
                PRIMARY KEY(cluster,workspace,node,component,status))""")
        # Python loggers are global: include directory identity so two isolated workspaces
        # with the same configured labels cannot attach handlers to one another's logger.
        location = hashlib.sha256(str(directory.resolve()).encode()).hexdigest()[:16]
        self.logger = logging.getLogger("data-agent.operations." + location + "." + stem)
        self.logger.setLevel(logging.INFO)
        self.logger.propagate = False
        handler = SafeFileHandler(
            directory / (stem + ".jsonl"),
            maxBytes=10 * 1024 * 1024,
            backupCount=5,
            encoding="utf-8",
            delay=True,
        )
        handler.setFormatter(logging.Formatter("%(message)s"))
        self.logger.addHandler(handler)

    def write(
        self,
        component,
        status,
        duration,
        *,
        query_id=None,
        job_id=None,
        tokens=None,
        error_type=None,
    ):
        global _dropped
        record = {
            "schema": 1,
            "timestamp_ns": str(time_ns()),
            "service": "data-agent",
            "event": "operation_finished",
            **self.scope,
            "component": component,
            "status": status,
            "trace_id": trace.get() or uid("trace"),
            "duration_ms": round(duration * 1000, 3),
        }
        for name, value, prefix in (("query_id", query_id, "query"), ("job_id", job_id, "job")):
            if isinstance(value, str) and re.fullmatch(prefix + r"_[0-9a-f]{20}", value):
                record[name] = value
        if error_type and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", error_type):
            record["error_type"] = error_type
        with self.lock:
            self.logger.info(json.dumps(record, separators=(",", ":"), ensure_ascii=False))
            observed_tokens = {}
            for name in ("input_tokens", "output_tokens"):
                value = (tokens or {}).get(name)
                if isinstance(value, int) and 0 <= value < 10**9:
                    observed_tokens[name] = value
            try:
                with sqlite3.connect(self.stats_path, timeout=0.05) as connection:
                    connection.execute("PRAGMA synchronous=NORMAL")
                    connection.execute(
                        """INSERT INTO counts VALUES (?,?,?,?,?,1,?,?,?)
                        ON CONFLICT(cluster,workspace,node,component,status) DO UPDATE SET
                        count=counts.count+1,duration=counts.duration+excluded.duration,
                        input_tokens=counts.input_tokens+excluded.input_tokens,output_tokens=counts.output_tokens+excluded.output_tokens""",
                        [
                            self.scope["cluster"],
                            self.scope["workspace"],
                            self.scope["node"],
                            component,
                            status,
                            duration,
                            observed_tokens.get("input_tokens", 0),
                            observed_tokens.get("output_tokens", 0),
                        ],
                    )
                    if _dropped > self.last_dropped:
                        connection.execute(
                            """INSERT INTO counts VALUES (?,?,?,'monitor','log_dropped',?,0,0,0)
                            ON CONFLICT(cluster,workspace,node,component,status) DO UPDATE SET count=counts.count+excluded.count""",
                            [
                                self.scope["cluster"],
                                self.scope["workspace"],
                                self.scope["node"],
                                _dropped - self.last_dropped,
                            ],
                        )
                        self.last_dropped = _dropped
            except (OSError, ValueError, sqlite3.Error):
                _dropped += 1


def record(settings, component, status, duration, **fields):
    """Only fixed operation enums and explicitly named non-payload fields reach disk."""
    global _dropped
    if not settings.log_enabled or not isinstance(component, str) or component not in COMPONENTS:
        return
    status = status if isinstance(status, str) and status in STATUSES else "error"
    if not isinstance(duration, (float, int)) or not math.isfinite(duration) or duration < 0:
        return
    identity = (
        str(Path(settings.log_dir or settings.home / "logs").resolve()),
        settings.cluster_id,
        settings.tenant,
        settings.node_id,
        os.getpid(),
    )
    try:
        with _guard:
            sink = _sinks.get(identity)
            if sink is None:
                if len(_sinks) >= 256:
                    _dropped += 1
                    return
                sink = _sinks[identity] = Sink(settings)
        allowed = {
            k: v for k, v in fields.items() if k in ("query_id", "job_id", "tokens", "error_type")
        }
        sink.write(component, status, float(duration), **allowed)
    except Exception:
        _dropped += (
            1  # Observability failure never changes the business result or logs raw exceptions.
        )


def observed(component, *, function=False):
    def decorate(method):
        @wraps(method)
        def run(owner, *args, **kwargs):
            settings = (
                owner if function else getattr(owner, "settings", None) or owner.tasks.settings
            )
            job = getattr(owner, "job", {})
            job_id = job.get("job_id") or job_context.get()
            identity = trace.get() or (
                (
                    "trace_"
                    + hashlib.sha256(
                        (job_id + ":" + str(job.get("attempts", 0))).encode()
                    ).hexdigest()[:20]
                )
                if job_id
                else uid("trace")
            )
            token, job_token = trace.set(identity), job_context.set(job_id)
            started = perf_counter()
            try:
                result = method(owner, *args, **kwargs)
                if component == "task_worker" and result is None:
                    return result
                value = result if isinstance(result, dict) else {}
                if component == "task_worker" and value.get("job_id"):
                    trace.set(
                        "trace_"
                        + hashlib.sha256(
                            (value["job_id"] + ":" + str(value.get("attempts", 0))).encode()
                        ).hexdigest()[:20]
                    )
                status = value.get("state") or value.get("status") or "succeeded"
                if isinstance(result, tuple) and len(result) == 2 and isinstance(result[1], dict):
                    tokens = result[1]
                else:
                    tokens = getattr(owner, "last_usage", {}) if component == "model" else {}
                record(
                    settings,
                    component,
                    status,
                    perf_counter() - started,
                    query_id=value.get("query_id"),
                    job_id=value.get("job_id") or job_id,
                    tokens=tokens,
                )
                return result
            except BaseException as exc:
                record(
                    settings,
                    component,
                    "failed",
                    perf_counter() - started,
                    job_id=job_id,
                    tokens=getattr(owner, "last_usage", {}) if component == "model" else {},
                    error_type=type(exc).__name__,
                )
                raise
            finally:
                trace.reset(token)
                job_context.reset(job_token)

        return run

    return decorate
