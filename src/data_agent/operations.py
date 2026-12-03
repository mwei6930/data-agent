"""Read-only monitoring snapshots, bounded-cardinality Prometheus metrics and internal HTTP."""

import hmac
import json
import math
import shutil
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Lock, Thread
from time import time

from .common import DataAgentError
from .operational_logging import COMPONENTS, STATUSES, record
from .postgres_store import connect, enabled

BUCKETS = (0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60)
JOB_KINDS = (
    "report",
    "report_delivery",
    "alert",
    "pipeline",
    "metadata",
    "feedback",
    "approval_expiry",
    "investigation",
)
JOB_STATES = (
    "queued",
    "running",
    "retry_wait",
    "succeeded",
    "dead",
    "blocked",
    "cancelled",
    "needs_review",
)


@contextmanager
def readonly(settings, *, queue=False):
    if enabled(settings) or (not queue and settings.control_backend == "postgres"):
        with connect(settings) as connection:
            connection.raw.timeout = 3
            connection.raw.execute("SET statement_timeout='3s'")
            connection.raw.execute("SET default_transaction_read_only=on")
            yield connection
    elif queue:
        path = settings.home / "tasks.sqlite3"
        if not path.is_file():
            raise DataAgentError("任务目录尚未初始化。")
        connection = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=1)
        try:
            yield connection
        finally:
            connection.close()
    else:
        import duckdb
        from filelock import FileLock

        path = settings.home / "catalog.duckdb"
        if not path.is_file():
            raise DataAgentError("目录库尚未初始化。")
        with (
            FileLock(str(settings.home / ".catalog.lock"), timeout=1),
            duckdb.connect(str(path), read_only=True) as connection,
        ):
            yield connection


class Metrics:
    def __init__(self, settings):
        from prometheus_client import CollectorRegistry

        self.registry = CollectorRegistry()
        self.scope = [settings.cluster_id, settings.tenant or "local"]
        self.node = self.scope + [settings.node_id]

    def gauge(self, name, help, value, *, extra=(), values=(), node=False):
        from prometheus_client.core import GaugeMetricFamily

        metric = GaugeMetricFamily(
            "data_agent_" + name,
            help,
            labels=["cluster", "workspace"] + (["node"] if node else []) + list(extra),
        )
        metric.add_metric((self.node if node else self.scope) + list(values), value)
        self.registry.register(type("C", (), {"collect": lambda _: iter([metric])})())

    def family(self, name, help, rows, labels, *, counter=False, node=False):
        from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily

        metric = (CounterMetricFamily if counter else GaugeMetricFamily)(
            "data_agent_" + name,
            help,
            labels=["cluster", "workspace"] + (["node"] if node else []) + list(labels),
        )
        for values, value in rows:
            metric.add_metric((self.node if node else self.scope) + list(values), value)
        self.registry.register(type("C", (), {"collect": lambda _: iter([metric])})())

    def render(self):
        from prometheus_client import generate_latest

        return generate_latest(self.registry)


class Operations:
    def __init__(self, settings, *, backup_repository=None, readiness_port=None):
        self.settings, self.backup_repository, self.readiness_port = (
            settings,
            backup_repository,
            readiness_port,
        )
        self.last_success = 0.0
        self.errors = {
            name: 0
            for name in ("catalog", "queue", "postgres", "logs", "backup", "resources", "readiness")
        }

    def _catalog(self, metrics):
        from prometheus_client.core import HistogramMetricFamily

        with readonly(self.settings) as connection:
            rows = connection.execute(
                "SELECT status,count(*) FROM queries GROUP BY status"
            ).fetchall()
            counts = {}
            for status, count in rows:
                key = status if status in STATUSES else "other"
                counts[key] = counts.get(key, 0) + count
            metrics.family(
                "query_requests_total",
                "Durable query ledger records by terminal or pending status",
                [([k], v) for k, v in counts.items()],
                ["status"],
                counter=True,
            )
            expressions = [
                f"sum(CASE WHEN duration_ms<={b * 1000} THEN 1 ELSE 0 END) AS bucket_{index}"
                for index, b in enumerate(BUCKETS)
            ]
            values = connection.execute(
                "SELECT "
                + ",".join(expressions)
                + ",count(*) AS sample_count,coalesce(sum(duration_ms),0)/1000 AS sample_sum FROM queries WHERE status IN ('succeeded','failed') AND duration_ms>=0"
            ).fetchone()
            histogram = HistogramMetricFamily(
                "data_agent_query_duration_seconds",
                "Execution duration recorded in the shared query ledger",
                labels=["cluster", "workspace"],
            )
            buckets = [(str(b), float(values[i] or 0)) for i, b in enumerate(BUCKETS)] + [
                ("+Inf", float(values[-2]))
            ]
            histogram.add_metric(metrics.scope, buckets, float(values[-1] or 0))
            metrics.registry.register(type("C", (), {"collect": lambda _: iter([histogram])})())
            cache = connection.execute(
                "SELECT count(*) FROM query_execution WHERE reused_query_id IS NOT NULL"
            ).fetchone()[0]
            metrics.family(
                "query_cache_hits_total",
                "Durable query cache reuse records",
                [([], cache)],
                [],
                counter=True,
            )

    def _queue(self, metrics):
        with readonly(self.settings, queue=True) as connection:
            instant = (
                float(
                    connection.raw.execute(
                        "SELECT extract(epoch FROM clock_timestamp())"
                    ).fetchone()[0]
                )
                if enabled(self.settings)
                else time()
            )
            rows = connection.execute(
                "SELECT kind,state,count(*) FROM jobs GROUP BY kind,state"
            ).fetchall()
            counts = {(kind, state): count for kind, state, count in rows}
            metrics.family(
                "queue_jobs",
                "Shared queue current states; use max across replica exporters",
                [([k, s], counts.get((k, s), 0)) for k in JOB_KINDS for s in JOB_STATES],
                ["kind", "state"],
            )
            ready = connection.execute(
                "SELECT kind,min(available_at),count(*) FROM jobs WHERE state IN ('queued','retry_wait') AND available_at<=? GROUP BY kind",
                [instant],
            ).fetchall()
            oldest = {kind: earliest for kind, earliest, count in ready}
            ready_counts = {kind: count for kind, earliest, count in ready}
            metrics.family(
                "queue_ready_jobs",
                "Jobs due now, excluding future scheduled work",
                [([k], ready_counts.get(k, 0)) for k in JOB_KINDS],
                ["kind"],
            )
            metrics.family(
                "queue_oldest_ready_age_seconds",
                "Age of oldest ready job by kind",
                [([k], max(0, instant - float(oldest.get(k, instant)))) for k in JOB_KINDS],
                ["kind"],
            )
            online = connection.execute(
                "SELECT count(*) FROM workers WHERE state IN ('idle','busy') AND heartbeat_at>=?",
                [instant - max(10, self.settings.task_lease_seconds * 2)],
            ).fetchone()[0]
            metrics.gauge("workers_online", "Workers with recent heartbeats; shared state", online)
            attempts = connection.execute(
                "SELECT j.kind,a.status,count(*) FROM job_attempts a JOIN jobs j ON a.job_id=j.job_id GROUP BY j.kind,a.status"
            ).fetchall()
            metrics.family(
                "task_attempts_total",
                "Durable attempt history, including lost leases",
                [
                    ([k, s if s in (*JOB_STATES, "lost") else "other"], n)
                    for k, s, n in attempts
                    if k in JOB_KINDS
                ],
                ["kind", "status"],
                counter=True,
            )

    def _postgres(self, metrics):
        metrics.gauge(
            "postgres_configured",
            "Whether this exporter uses the shared PostgreSQL backend",
            int(enabled(self.settings) or self.settings.control_backend == "postgres"),
            node=True,
        )
        if not enabled(self.settings) and self.settings.control_backend == "postgres":
            with readonly(self.settings) as connection:
                row = connection.raw.execute("SELECT NOT pg_is_in_recovery(), (SELECT count(*) FROM pg_stat_activity WHERE datname=current_database())").fetchone()
                metrics.gauge("postgres_writable", "Local control primary accepts writes", int(row[0]))
                metrics.gauge("postgres_connections", "Connections to the local control database", row[1])
            return
        if not enabled(self.settings):
            return
        with readonly(self.settings) as connection:
            sync = connection.execute(
                "SELECT count(*) FROM pg_stat_replication WHERE state='streaming' AND sync_state IN ('sync','quorum')"
            ).fetchone()[0]
            row = connection.raw.execute(
                "SELECT failed_count,extract(epoch FROM last_archived_time) FROM pg_stat_archiver"
            ).fetchone()
            pending = connection.raw.execute(
                "SELECT count(*) FROM pg_ls_archive_statusdir() WHERE name LIKE '%.ready'"
            ).fetchone()[0]
            lags = connection.raw.execute(
                "SELECT coalesce(max(pg_wal_lsn_diff(pg_current_wal_lsn(),replay_lsn)),0) FROM pg_stat_replication"
            ).fetchone()[0]
            metrics.gauge(
                "postgres_sync_replicas",
                "Streaming synchronous replicas on the writable primary",
                sync,
            )
            metrics.family(
                "postgres_archive_failures_total",
                "PostgreSQL archiver failure counter",
                [([], row[0])],
                [],
                counter=True,
            )
            metrics.gauge(
                "postgres_last_archive_unixtime",
                "Last archived WAL time, zero if none",
                float(row[1] or 0),
            )
            metrics.gauge(
                "postgres_wal_archive_pending",
                "WAL files awaiting archive acknowledgement",
                pending,
            )
            metrics.gauge(
                "postgres_replication_lag_bytes",
                "Largest observed replica replay lag in bytes",
                float(lags),
            )

    def _logs(self, metrics):
        directory = (
            Path(self.settings.log_dir) if self.settings.log_dir else self.settings.home / "logs"
        )
        counts, tokens, drops = {}, {"input": 0, "output": 0}, 0
        path = directory / "operation-counters.sqlite3"
        if path.is_file():
            connection = sqlite3.connect(
                path.resolve().as_uri() + "?mode=ro", uri=True, timeout=0.1
            )
            try:
                rows = connection.execute(
                    "SELECT component,status,count,input_tokens,output_tokens FROM counts WHERE cluster=? AND workspace=? AND node=?",
                    [
                        self.settings.cluster_id,
                        self.settings.tenant or "local",
                        self.settings.node_id,
                    ],
                ).fetchall()
            finally:
                connection.close()
            for component, status, count, in_tokens, out_tokens in rows:
                if component == "monitor" and status == "log_dropped":
                    drops += count
                elif component in COMPONENTS and status in STATUSES:
                    counts[component, status] = count
                    if component == "model":
                        tokens["input"] += in_tokens
                        tokens["output"] += out_tokens
        metrics.family(
            "operation_completions_total",
            "Node-local operation counters; survive ordinary process restart",
            [([c, s], n) for (c, s), n in counts.items()],
            ["component", "status"],
            counter=True,
            node=True,
        )
        metrics.family(
            "model_tokens_total",
            "Observed model response tokens; not a billing reconciliation",
            [([k], v) for k, v in tokens.items()],
            ["direction"],
            counter=True,
            node=True,
        )
        metrics.family(
            "log_dropped_total",
            "Operational events or stats writes dropped by local logging",
            [([], max(0, drops))],
            [],
            counter=True,
            node=True,
        )

    def _backup(self, metrics):
        metrics.gauge(
            "backup_configured",
            "Whether the operator provided a backup index repository",
            int(self.backup_repository is not None),
            node=True,
        )
        if self.backup_repository is None:
            return
        newest = 0.0
        repository = Path(self.backup_repository)
        for index, path in enumerate(repository.glob("backup_*/backup.json")):
            if index > 4096 or path.stat().st_size > 65536:
                raise ValueError("Backup index scan exceeds collector limits")
            row = json.loads(path.read_text(encoding="utf-8"))
            if (
                row.get("status") == "verified"
                and row.get("cluster") == self.settings.cluster_id
                and (path.parent / "payload.aesgcm").is_file()
            ):
                value = (
                    datetime.fromisoformat(row["created_at"]).astimezone(timezone.utc).timestamp()
                )
                if not math.isfinite(value) or value > time() + 300:
                    raise ValueError("Invalid backup publication time")
                newest = max(newest, value)
        metrics.gauge(
            "backup_last_verified_unixtime",
            "Newest published native-verified backup index; not a restore proof",
            newest,
            node=True,
        )

    def _resources(self, metrics):
        import psutil

        metrics.gauge(
            "exporter_rss_bytes",
            "Monitoring process RSS, not total application RSS",
            psutil.Process().memory_info().rss,
            node=True,
        )
        metrics.gauge(
            "host_available_memory_bytes",
            "Host available memory",
            psutil.virtual_memory().available,
            node=True,
        )
        metrics.gauge(
            "host_cpu_ratio",
            "Sampled host CPU busy fraction",
            psutil.cpu_percent() / 100,
            node=True,
        )
        directory = self.settings.home
        while not directory.exists() and directory != directory.parent:
            directory = directory.parent
        disk = shutil.disk_usage(directory)
        metrics.gauge(
            "disk_free_ratio",
            "Free fraction on the application data filesystem",
            disk.free / disk.total,
            node=True,
        )

    def sample(self):
        metrics, outcomes = Metrics(self.settings), {}
        for name, method in (
            ("catalog", self._catalog),
            ("queue", self._queue),
            ("postgres", self._postgres),
            ("logs", self._logs),
            ("backup", self._backup),
            ("resources", self._resources),
        ):
            try:
                method(metrics)
                outcomes[name] = 1
            except Exception as exc:
                outcomes[name] = 0
                self.errors[name] += 1
                record(self.settings, "monitor", "failed", 0, error_type=type(exc).__name__)
        if self.readiness_port is not None:
            try:
                import httpx

                response = httpx.get(
                    f"http://127.0.0.1:{self.readiness_port}/ready", timeout=3, trust_env=False
                )
                value = response.status_code == 200 and response.json().get("ready") is True
                metrics.gauge(
                    "write_ready", "Local application readiness probe result", int(value), node=True
                )
                outcomes["readiness"] = int(value)
            except Exception:
                outcomes["readiness"] = 0
                self.errors["readiness"] += 1
                metrics.gauge(
                    "write_ready", "Local application readiness probe result", 0, node=True
                )
        metrics.gauge(
            "write_probe_configured",
            "Whether app synchronous write readiness is probed",
            int(self.readiness_port is not None),
            node=True,
        )
        backend = bool(outcomes.get("catalog") and outcomes.get("queue"))
        if backend:
            self.last_success = time()
        metrics.gauge(
            "backend_up",
            "Both read-only catalog and queue collection succeeded",
            int(backend),
            node=True,
        )
        metrics.gauge(
            "collection_last_success_unixtime",
            "Last successful catalog and queue sample",
            self.last_success,
            node=True,
        )
        metrics.family(
            "collection_success",
            "Collection result per component",
            [([k], v) for k, v in outcomes.items()],
            ["component"],
            node=True,
        )
        metrics.family(
            "collection_errors_total",
            "Collector errors by bounded component",
            [([k], v) for k, v in self.errors.items()],
            ["component"],
            counter=True,
            node=True,
        )
        return metrics.render(), backend


def make_server(
    settings,
    *,
    bind="127.0.0.1",
    port=8503,
    interval=5,
    backup_repository=None,
    readiness_port=None,
):
    if not 0.2 <= interval <= 300:
        raise DataAgentError("采样周期须为 0.2 至 300 秒。")
    if bind not in ("127.0.0.1", "localhost", "::1") and not settings.monitor_token:
        raise DataAgentError("对非回环地址开放监控前，请设置 DATA_AGENT_MONITOR_TOKEN。")
    monitor = Operations(
        settings, backup_repository=backup_repository, readiness_port=readiness_port
    )
    initial = Metrics(settings)
    initial.gauge("backend_up", "Monitoring has not sampled yet", 0, node=True)
    state = {"payload": initial.render(), "ready": False, "at": 0.0}
    lock, stop = Lock(), Event()

    def collect():
        while not stop.is_set():
            payload, ready = monitor.sample()
            with lock:
                state.update(payload=payload, ready=ready, at=time())
            stop.wait(interval)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path not in ("/metrics", "/live", "/ready"):
                self.send_error(404)
                return
            if (
                self.path == "/metrics"
                and settings.monitor_token
                and not hmac.compare_digest(
                    self.headers.get("Authorization", "").encode("utf-8"),
                    ("Bearer " + settings.monitor_token).encode("utf-8"),
                )
            ):
                self.send_response(401)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            with lock:
                ready = state["ready"] and time() - state["at"] <= max(10, interval * 3)
                payload = (
                    state["payload"]
                    if self.path == "/metrics"
                    else json.dumps(
                        {
                            "live" if self.path == "/live" else "ready": True
                            if self.path == "/live"
                            else ready
                        }
                    ).encode()
                )
            self.send_response(503 if self.path == "/ready" and not ready else 200)
            self.send_header(
                "Content-Type",
                "text/plain; version=0.0.4; charset=utf-8"
                if self.path == "/metrics"
                else "application/json",
            )
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer((bind, port), Handler)
    server.daemon_threads = True
    server.monitor_stop = stop
    server.monitor_thread = Thread(target=collect, daemon=True)
    server.monitor_thread.start()
    return server
