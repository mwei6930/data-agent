"""Verified catalog-only migration: snapshots, accounts and the durable local queue stay put."""

import hashlib
import shutil
from decimal import Decimal
from pathlib import Path

import duckdb
from filelock import FileLock
from psycopg import sql

from .catalog import Catalog
from .common import DataAgentError, atomic_json, dumps, now
from .postgres_store import connect, schema_name


def fingerprint(columns, rows):
    def scalar(value):
        return (
            int(value)
            if isinstance(value, Decimal) and value == value.to_integral_value()
            else value
        )

    hashes = sorted(
        hashlib.sha256(dumps([scalar(v) for v in row]).encode()).digest() for row in rows
    )
    return {
        "rows": len(hashes),
        "sha256": hashlib.sha256(dumps(columns).encode() + b"".join(hashes)).hexdigest(),
    }


def fingerprints(connection, tables, *, postgres=False):
    result = {}
    for table in tables:
        command = (
            sql.SQL("SELECT * FROM {}").format(sql.Identifier(table))
            if postgres
            else 'SELECT * FROM "' + table + '"'
        )
        cursor = connection.execute(command)
        columns = [v.name if postgres else v[0] for v in cursor.description]
        result[table] = fingerprint(columns, cursor.fetchall())
    return result


def migrate(settings, backup, *, workers_stopped=False):
    if (
        settings.control_backend != "postgres"
        or settings.storage_backend != "local"
        or not workers_stopped
    ):
        raise DataAgentError("本机控制库迁移要求明确的维护窗口和 postgres 控制后端。")
    source = settings.home.resolve()
    backup = Path(backup).resolve()
    if not backup.is_relative_to(source.parent) or backup.is_relative_to(source):
        raise DataAgentError("迁移备份必须保存在项目内、数据目录之外。")
    marker = source / ".catalog-postgres.json"
    if marker.exists() or backup.exists():
        raise DataAgentError("迁移标记或备份已存在，禁止覆盖；请先核对已有迁移。")
    Catalog(settings)
    with FileLock(str(source / ".catalog.lock"), timeout=0):
        with duckdb.connect(str(source / "catalog.duckdb"), read_only=True) as original:
            tables = [r[0] for r in original.execute("SHOW TABLES").fetchall()]
            before = fingerprints(original, tables)
            with connect(settings) as c:
                known = {
                    r[0]
                    for r in c.raw.execute(
                        "SELECT table_name FROM information_schema.tables WHERE table_schema=%s",
                        [schema_name(settings)],
                    ).fetchall()
                }
                if "egress_policy" in tables and "egress_policy" not in known:
                    from .egress import DDL

                    c.executescript(DDL)
                    known.add("egress_policy")
                if set(tables) - known:
                    raise DataAgentError("存在当前版本未识别的源表，迁移未执行。")
                if any(
                    c.raw.execute(
                        sql.SQL("SELECT 1 FROM {} LIMIT 1").format(sql.Identifier(table))
                    ).fetchone()
                    for table in tables
                ):
                    raise DataAgentError("目标控制库已有业务记录，禁止覆盖。")
            backup.mkdir(parents=True)
            shutil.copy2(source / "catalog.duckdb", backup / "catalog.duckdb")
            if (source / "catalog.duckdb.wal").exists():
                shutil.copy2(source / "catalog.duckdb.wal", backup / "catalog.duckdb.wal")
            env = source.parent / ".env"
            if env.exists():
                shutil.copy2(env, backup / "private.env.before")
            state = {
                "state": "copying",
                "at": now(),
                "schema": schema_name(settings),
                "dsn_sha256": hashlib.sha256(settings.postgres_dsn.encode()).hexdigest(),
                "backup": str(backup),
            }
            atomic_json(marker, state)
            with connect(settings, write=True) as c:
                for table in tables:
                    cursor = original.execute('SELECT * FROM "' + table + '"')
                    columns = [x[0] for x in cursor.description]
                    command = sql.SQL("COPY {} ({}) FROM STDIN").format(
                        sql.Identifier(table), sql.SQL(",").join(map(sql.Identifier, columns))
                    )
                    with c.raw.cursor() as target, target.copy(command) as stream:
                        while batch := cursor.fetchmany(1000):
                            for row in batch:
                                stream.write_row(row)
                for command in [
                    "CREATE INDEX IF NOT EXISTS conversation_turns_history_idx ON conversation_turns(conversation_id,created_at,turn_id)",
                    "CREATE INDEX IF NOT EXISTS conversations_page_idx ON conversations(dataset_id,updated_at DESC,conversation_id)",
                ]:
                    c.raw.execute(command)
                copied = fingerprints(c.raw, tables, postgres=True)
                if before != copied:
                    raise DataAgentError("迁移行数或逻辑校验不一致，目标事务已回滚。")
            with connect(settings) as c:
                after = fingerprints(c.raw, tables, postgres=True)
            if before != after:
                raise DataAgentError("提交后校验失败；源冻结标记保留待核对。")
            state.update(
                state="completed",
                finished_at=now(),
                tables=after,
                local_queue_unchanged=True,
                local_files_unchanged=True,
                source_frozen=True,
            )
            atomic_json(marker, state)
            atomic_json(source / "reports/control-postgres-migration.json", state)
            return state
