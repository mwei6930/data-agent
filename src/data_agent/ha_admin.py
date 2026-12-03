"""Readiness and explicit, non-destructive migration into a new shared workspace."""

import sqlite3
from pathlib import Path

from filelock import FileLock

from .catalog import Catalog
from .common import DataAgentError, atomic_json, now
from .postgres_store import SharedLock, connect, enabled, schema_name
from .shared_artifacts import SharedArtifacts
from .task_queue import TaskQueue


def status(settings):
    if not enabled(settings):
        raise DataAgentError("当前不是共享后端，不能通过 HA 就绪检查。")
    with connect(settings, write=True) as connection:
        connection.raw.timeout = 2
        connection.raw.execute("SET LOCAL statement_timeout='2s'")
        if not connection.raw.execute(
            "SELECT to_regclass('ha_catalog_version'),to_regclass('jobs')"
        ).fetchone()[0:2] == ("ha_catalog_version", "jobs"):
            raise DataAgentError("共享目录库或队列尚未初始化。")
        version = connection.execute(
            "SELECT version FROM ha_catalog_version WHERE singleton=1"
        ).fetchone()
        if not version or version[0] != 1:
            raise DataAgentError("共享目录库尚未初始化或协议不兼容。")
        row = connection.raw.execute(
            "SELECT NOT pg_is_in_recovery(),inet_server_port(),current_setting('synchronous_standby_names'),extract(epoch FROM clock_timestamp())"
        ).fetchone()
        count = connection.execute(
            "SELECT count(*) FROM jobs WHERE state IN ('queued','running','retry_wait')"
        ).fetchone()[0]
        # A SELECT alone cannot prove that synchronous replication can acknowledge a write.
        connection.execute("UPDATE ha_catalog_version SET version=version WHERE singleton=1")
    return {
        "ready": bool(row[0]),
        "backend": "postgres",
        "cluster": settings.cluster_id,
        "node": settings.node_id,
        "tenant": settings.tenant,
        "server_port": row[1],
        "sync_standbys": row[2],
        "server_epoch": float(row[3]),
        "active_jobs": count,
    }


def import_local(settings, source, *, workers_stopped=False):
    import duckdb
    from psycopg import sql

    if not enabled(settings) or not workers_stopped:
        raise DataAgentError(
            "迁移要求共享后端，并明确使用 --workers-stopped 声明已停掉源工作区全部写入进程。"
        )
    source = Path(source).resolve()
    if not (source / "catalog.duckdb").exists() or source == settings.home.resolve():
        raise DataAgentError("请选择已有本机工作区，并为共享节点指定独立缓存目录。")
    if (source / ".ha-migrated.json").exists():
        raise DataAgentError("源工作区已有迁移标记，请先核对现有目标。")
    Catalog(settings)
    queue = TaskQueue(settings)
    with (
        FileLock(str(source / ".catalog.lock"), timeout=0),
        SharedLock(settings, "migration", timeout=0),
    ):
        with duckdb.connect(str(source / "catalog.duckdb"), read_only=True) as original:
            tables = [row[0] for row in original.execute("SHOW TABLES").fetchall()]
            with connect(settings) as connection:
                known = {
                    row[0]
                    for row in connection.raw.execute(
                        "SELECT table_name FROM information_schema.tables WHERE table_schema=%s",
                        [schema_name(settings)],
                    ).fetchall()
                }
            # Egress policy is initialized lazily in existing local workspaces.
            if "egress_policy" in tables and "egress_policy" not in known:
                from .egress import DDL

                with connect(settings) as connection:
                    connection.executescript(DDL)
                known.add("egress_policy")
            if set(tables) - known:
                raise DataAgentError("源目录存在当前共享版本不支持的业务表，迁移未执行。")
            for table in tables:
                with connect(settings) as connection:
                    if connection.raw.execute(
                        sql.SQL("SELECT 1 FROM {} LIMIT 1").format(sql.Identifier(table))
                    ).fetchone():
                        raise DataAgentError("目标工作区已有业务记录，禁止覆盖式迁移。")
            if queue.list():
                raise DataAgentError("目标队列非空，禁止覆盖式迁移。")
            # Freeze before the first target write. A lost commit acknowledgement must never
            # leave a second writable local queue. On failure the marker deliberately remains.
            atomic_json(
                source / ".ha-migrated.json",
                {
                    "status": "migration_in_progress",
                    "cluster": settings.cluster_id,
                    "tenant": settings.tenant,
                    "source_frozen": True,
                    "started_at": now(),
                },
            )
            store = SharedArtifacts(settings)
            files = 0
            for folder in ("snapshots", "raw", "batches", "reports"):
                base = source / folder
                if not base.exists():
                    continue
                for path in base.rglob("*"):
                    if (
                        path.is_file()
                        and not path.name.startswith(".")
                        and path.suffix not in (".tmp", ".building", ".lock")
                    ):
                        if not path.resolve().is_relative_to(source):
                            raise DataAgentError("源归档包含越界路径。")
                        # Stream from the source; do not require a shared filesystem or duplicate local cache.
                        relative = path.relative_to(source)
                        store.publish(path, relative=relative)
                        files += 1
            counts = {}
            with connect(settings, write=True) as connection:
                for table in tables:
                    if connection.raw.execute(
                        sql.SQL("SELECT 1 FROM {} LIMIT 1").format(sql.Identifier(table))
                    ).fetchone():
                        raise DataAgentError(
                            "迁移期间目标工作区被写入，已终止；源冻结标记保留待核对。"
                        )
                    columns = [
                        row[0] for row in original.execute('DESCRIBE "' + table + '"').fetchall()
                    ]
                    rows = original.execute('SELECT * FROM "' + table + '"').fetchall()
                    if rows:
                        command = sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
                            sql.Identifier(table),
                            sql.SQL(",").join(map(sql.Identifier, columns)),
                            sql.SQL(",").join(sql.Placeholder() for _ in columns),
                        )
                        with connection.raw.cursor() as cursor:
                            cursor.executemany(command, rows)
                    counts[table] = len(rows)
                jobs = 0
                if (source / "tasks.sqlite3").exists():
                    local = sqlite3.connect(
                        "file:" + str(source / "tasks.sqlite3") + "?mode=ro", uri=True
                    )
                    local.row_factory = sqlite3.Row
                    recovered = set()
                    recovered_at = queue.clock()
                    try:
                        for table in ("jobs", "job_attempts", "queue_events", "workers"):
                            rows = local.execute("SELECT * FROM " + table).fetchall()
                            for raw in rows:
                                record = dict(raw)
                                if table == "jobs":
                                    if record["tenant"] != settings.tenant:
                                        raise DataAgentError("源任务的工作区与目标不一致。")
                                    if record["state"] == "running":
                                        recovered.add(record["job_id"])
                                        record.update(
                                            state="retry_wait",
                                            lease_token=None,
                                            lease_until=None,
                                            worker_id=None,
                                            available_at=queue.clock(),
                                            error_code="migration_recovery",
                                        )
                                    jobs += 1
                                if (
                                    table == "job_attempts"
                                    and record["job_id"] in recovered
                                    and record["status"] == "running"
                                ):
                                    record.update(
                                        status="lost",
                                        finished_at=recovered_at,
                                        error_code="migration_recovery",
                                    )
                                if table == "workers":
                                    record.update(state="stopped", job_id=None, child_pid=None)
                                command = sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
                                    sql.Identifier(table),
                                    sql.SQL(",").join(map(sql.Identifier, record)),
                                    sql.SQL(",").join(sql.Placeholder() for _ in record),
                                )
                                connection.raw.execute(command, list(record.values()))
                        for job_id in recovered:
                            queue._event(
                                connection, job_id, "migration_recovered", next_state="retry_wait"
                            )
                    finally:
                        local.close()
        result = {
            "status": "completed",
            "migrated_at": now(),
            "cluster": settings.cluster_id,
            "tenant": settings.tenant,
            "tables": counts,
            "archived_files": files,
            "jobs": jobs,
            "source_frozen": True,
        }
        atomic_json(source / ".ha-migrated.json", result)
    return result
