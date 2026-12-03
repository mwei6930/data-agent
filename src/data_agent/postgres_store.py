"""Shared PostgreSQL control plane; immutable DuckDB files remain analytical caches."""

import hashlib
import re
from contextlib import contextmanager
from contextvars import ContextVar
from functools import lru_cache
from threading import Lock, Timer

from .common import DataAgentError

current_connection = ContextVar("data_agent_pg_transaction", default=None)
held_locks = ContextVar("data_agent_pg_locks", default=())
_primary_hosts = {}
_primary_lock = Lock()


def prefer_primary(config, identity):
    """Retain every failover address but try the last discovered writable host first."""
    hosts = config.get("host", "").split(",")
    ports = config.get("port", "5432").split(",")
    if len(hosts) < 2 or len(ports) not in (1, len(hosts)):
        return
    ports = ports * len(hosts) if len(ports) == 1 else ports
    with _primary_lock:
        preferred = _primary_hosts.get(identity)
    pairs = list(zip(hosts, ports, strict=True))
    if preferred not in pairs:
        return
    index = pairs.index(preferred)
    order = [index] + [i for i in range(len(hosts)) if i != index]
    config["host"] = ",".join(hosts[i] for i in order)
    config["port"] = ",".join(ports[i] for i in order)
    addresses = config.get("hostaddr", "").split(",")
    if len(addresses) == len(hosts):
        config["hostaddr"] = ",".join(addresses[i] for i in order)


class BackendUnavailable(DataAgentError):
    def __init__(self):
        super().__init__("共享 PostgreSQL 后端暂不可用；任务已保留，恢复连接后继续。")


class SafeConnection:
    """Bound synchronous-replication waits and reject locally committed but unconfirmed writes.

    PostgreSQL may return COMMIT success with a WARNING after cancelling a SyncRep wait.
    Server statement_timeout alone does not bound that wait. Treat both client deadlines
    and WARNING responses as unknown outcomes, preserving idempotent replay semantics.
    """

    def __init__(self, raw):
        self.raw, self.timeout = raw, 30
        self.warning = False
        self.poisoned = False
        raw.add_notice_handler(self._notice)

    def _notice(self, diagnostic):
        if diagnostic.severity_nonlocalized == "WARNING":
            self.warning = True

    def __getattr__(self, name):
        return getattr(self.raw, name)

    def execute(self, *args, **kwargs):
        import psycopg

        guard = Lock()
        state = {"done": False, "expired": False}
        self.warning = False

        def cancel():
            with guard:
                if state["done"]:
                    return
                state["expired"] = True
            try:
                self.raw.cancel_safe(timeout=2)
            except Exception:
                self.raw.close()

        timer = Timer(self.timeout, cancel)
        timer.daemon = True
        timer.start()
        try:
            result = self.raw.execute(*args, **kwargs)
            with guard:
                state["done"] = True
                expired = state["expired"]
            if expired or self.warning:
                self.poisoned = True
                raise BackendUnavailable()
            return result
        except (
            psycopg.OperationalError,
            psycopg.InterfaceError,
            psycopg.errors.ReadOnlySqlTransaction,
            psycopg.errors.LockNotAvailable,
            psycopg.errors.QueryCanceled,
        ):
            self.poisoned = True
            raise BackendUnavailable() from None
        finally:
            with guard:
                state["done"] = True
            timer.cancel()


def enabled(settings):
    if settings.storage_backend not in ("local", "postgres"):
        raise DataAgentError("DATA_AGENT_STORAGE_BACKEND 仅支持 local 或 postgres。")
    return settings.storage_backend == "postgres"


def schema_name(settings, tenant=None):
    if not re.fullmatch(r"[a-z][a-z0-9_-]{0,39}", settings.cluster_id):
        raise DataAgentError("共享集群标识无效。")
    scope = settings.tenant if tenant is None else tenant
    digest = hashlib.sha256((settings.cluster_id + "/" + scope).encode()).hexdigest()[:24]
    return "da_" + digest


def advisory_key(settings, name):
    return int.from_bytes(
        hashlib.sha256((schema_name(settings) + "/" + name).encode()).digest()[:8],
        "big",
        signed=True,
    )


def control_enabled(settings):
    if settings.control_backend not in ("local", "postgres"):
        raise DataAgentError("DATA_AGENT_CONTROL_BACKEND 仅支持 local 或 postgres。")
    return enabled(settings) or settings.control_backend == "postgres"


def connection_config(settings):
    from psycopg.conninfo import conninfo_to_dict

    config = conninfo_to_dict(settings.postgres_dsn)
    identity = hashlib.sha256(settings.postgres_dsn.encode()).hexdigest()
    hosts = config.get("host", "").split(",")
    local = all(h in ("127.0.0.1", "localhost", "::1") for h in hosts)
    if not config.get("dbname") or not config.get("user"):
        raise DataAgentError("共享后端需要明确数据库与服务账号。")
    if config.get("sslmode") != "verify-full" and not (local and settings.ha_allow_local_plaintext):
        raise DataAgentError("共享 PostgreSQL 必须使用 verify-full TLS；本机实验需显式允许回环明文。")
    config.update(target_session_attrs="read-write", connect_timeout="3",
                  application_name="data-agent/" + settings.node_id,
                  keepalives="1", keepalives_idle="5", keepalives_interval="2", keepalives_count="2")
    prefer_primary(config, identity)
    return config


def configure_raw(connection, settings, tenant=None):
    from psycopg import sql

    connection.timeout = 30
    connection.execute("SET statement_timeout='30s'; SET lock_timeout='5s'; "
                       "SET idle_in_transaction_session_timeout='60s'; SET synchronous_commit=on")
    if (settings.ha_require_sync_replication and
            not connection.execute("SHOW synchronous_standby_names").fetchone()[0].strip()):
        raise DataAgentError("共享高可用模式要求同步复制；实验单主须显式关闭同步复制要求。")
    connection.execute(sql.SQL("SET search_path TO {},pg_catalog").format(
        sql.Identifier(schema_name(settings, tenant))))
    identity = hashlib.sha256(settings.postgres_dsn.encode()).hexdigest()
    with _primary_lock:
        if len(_primary_hosts) >= 128:
            _primary_hosts.clear()
        _primary_hosts[identity] = (connection.info.host, str(connection.info.port))


def raw_connect(settings, *, tenant=None):
    import psycopg

    connection = None
    try:
        connection = SafeConnection(psycopg.connect(**connection_config(settings), autocommit=True))
        configure_raw(connection, settings, tenant)
        return connection
    except psycopg.Error:
        if connection is not None:
            connection.close()
        raise BackendUnavailable() from None
    except BaseException:
        if connection is not None:
            connection.close()
        raise


class Row:
    def __init__(self, items):
        items = tuple(items)
        self.data = dict(items)
        self._values = tuple(value for _, value in items)

    def __getitem__(self, key):
        return self._values[key] if isinstance(key, int) else self.data[key]

    def __iter__(self):
        return iter(self._values)

    def __len__(self):
        return len(self._values)

    def keys(self):
        return self.data.keys()

    def get(self, key, default=None):
        return self.data.get(key, default)


class Cursor:
    def __init__(self, cursor):
        self.cursor = cursor
        self.description = cursor.description
        self.rowcount = cursor.rowcount

    def _row(self, row):
        if row is None:
            return None
        return Row(zip((item.name for item in self.description), row, strict=True))

    def fetchone(self):
        return self._row(self.cursor.fetchone())

    def fetchall(self):
        return [self._row(row) for row in self.cursor.fetchall()]


@lru_cache(maxsize=1024)
def translate(statement):
    import sqlglot
    from sqlglot import exp

    tree = sqlglot.parse_one(statement, read="duckdb")
    # The existing catalog intentionally stores JSON as text, preserving its wire format.
    for node in tree.find_all(exp.JSONExtract, exp.JSONExtractScalar):
        node.set("this", exp.Cast(this=node.this.copy(), to=exp.DataType.build("json")))
    for node in list(tree.find_all(exp.Is)):
        if isinstance(node.this, exp.Placeholder) and isinstance(node.expression, exp.Null):
            node.set("this", exp.Cast(this=node.this.copy(), to=exp.DataType.build("text")))
    result = tree.sql(dialect="postgres").replace("INT128", "NUMERIC(38,0)")
    return result


class Connection:
    def __init__(self, raw, settings):
        self.raw, self.settings, self.schema = raw, settings, schema_name(settings)

    @property
    def in_transaction(self):
        from psycopg.pq import TransactionStatus

        return self.raw.info.transaction_status == TransactionStatus.INTRANS

    def execute(self, statement, parameters=None):
        import psycopg

        try:
            if parameters is None and ";" in statement:
                import sqlglot

                statements = [tree for tree in sqlglot.parse(statement, read="duckdb") if tree]
                if len(statements) > 1:
                    result = None
                    for tree in statements:
                        result = self.execute(tree.sql(dialect="duckdb"))
                    return result
            if statement.strip().upper() in ("COMMIT", "END"):
                check_locks()
            return Cursor(self.raw.execute(translate(statement), parameters or None))
        except (
            psycopg.OperationalError,
            psycopg.InterfaceError,
            psycopg.errors.ReadOnlySqlTransaction,
        ):
            raise BackendUnavailable() from None

    def executescript(self, script):
        import sqlglot

        for tree in sqlglot.parse(script, read="duckdb"):
            if tree:
                self.execute(tree.sql(dialect="duckdb"))

    def executemany(self, statement, rows):
        with self.raw.cursor() as cursor:
            cursor.executemany(translate(statement), rows)


    def copy_rows(self, table, rows):
        from psycopg import sql

        if not rows:
            return
        columns = list(rows[0])
        command = sql.SQL("COPY {} ({}) FROM STDIN").format(
            sql.Identifier(table), sql.SQL(",").join(map(sql.Identifier, columns)))
        with self.raw.cursor() as cursor, cursor.copy(command) as copy:
            for row in rows:
                copy.write_row([row[column] for column in columns])

    def register(self, name, table):
        import pyarrow as pa
        from psycopg import sql

        fields = []
        for field in table.schema:
            kind = ("BIGINT" if pa.types.is_integer(field.type) else
                    "DOUBLE PRECISION" if pa.types.is_floating(field.type) else
                    "BOOLEAN" if pa.types.is_boolean(field.type) else
                    "TEXT" if pa.types.is_string(field.type) or pa.types.is_large_string(field.type)
                    or pa.types.is_null(field.type) else None)
            if kind is None:
                raise DataAgentError("控制库临时表只接受标量元数据。")
            fields.append(sql.SQL("{} {}").format(sql.Identifier(field.name), sql.SQL(kind)))
        self.raw.execute(sql.SQL("CREATE TEMP TABLE {} ({})").format(sql.Identifier(name), sql.SQL(",").join(fields)))
        self.copy_rows(name, table.to_pylist())

    def unregister(self, name):
        from psycopg import sql

        self.raw.execute(sql.SQL("DROP TABLE {}").format(sql.Identifier(name)))


@contextmanager
def connect(settings, *, write=False):
    import psycopg

    from .postgres_pool import borrow

    with borrow(settings) as raw:
        wrapper = Connection(raw, settings)
        token = current_connection.set(wrapper)
        try:
            if write:
                raw.execute("BEGIN")
            yield wrapper
            if write:
                check_locks()
                raw.execute("COMMIT")
        except BaseException as exc:
            if not raw.closed:
                try:
                    raw.execute("ROLLBACK")
                except Exception:
                    pass
            if isinstance(
                exc,
                (
                    psycopg.OperationalError,
                    psycopg.InterfaceError,
                    psycopg.errors.ReadOnlySqlTransaction,
                    psycopg.errors.LockNotAvailable,
                    psycopg.errors.QueryCanceled,
                ),
            ):
                raise BackendUnavailable() from None
            raise
        finally:
            current_connection.reset(token)


def ensure_schema(settings, script):
    from psycopg import sql

    raw = raw_connect(settings)
    try:
        raw.execute("SELECT pg_advisory_lock(%s)", [advisory_key(settings, "schema")])
        raw.execute(
            sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema_name(settings)))
        )
        wrapper = Connection(raw, settings)
        wrapper.executescript(script)
    finally:
        raw.close()


def initialize_catalog(settings, script, migration):
    import psycopg
    from psycopg import sql

    with connect(settings) as connection:
        raw = connection.raw
        try:
            version = raw.execute("SELECT version FROM ha_catalog_version WHERE singleton=1").fetchone()
        except psycopg.errors.UndefinedTable:
            if (settings.home / ".catalog-postgres.json").exists():
                raise DataAgentError("已迁移控制库的版本表缺失，拒绝初始化空库或回退；请恢复已验证备份。") from None
            version = None
        if version == (1,):
            return
        if version is not None:
            raise DataAgentError("共享目录库版本不兼容，请升级应用；禁止自动降级。")
        raw.execute("SELECT pg_advisory_lock(%s)", [advisory_key(settings, "schema")])
        try:
            raw.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema_name(settings))))
            raw.execute("CREATE TABLE IF NOT EXISTS ha_catalog_version (singleton INTEGER PRIMARY KEY,version INTEGER NOT NULL)")
            version = raw.execute("SELECT version FROM ha_catalog_version WHERE singleton=1").fetchone()
            if version == (1,):
                return
            if version is not None:
                raise DataAgentError("共享目录库版本不兼容，请升级应用；禁止自动降级。")
            connection.executescript(script)
            migration(connection, settings)
            raw.execute("INSERT INTO ha_catalog_version VALUES(1,1) ON CONFLICT(singleton) DO UPDATE SET version=1")
        finally:
            raw.execute("SELECT pg_advisory_unlock(%s)", [advisory_key(settings, "schema")])


def check_locks():
    for lock in held_locks.get():
        lock.check()


class SharedLock:
    def __init__(self, settings, name, timeout=30):
        self.settings, self.name, self.timeout = settings, name, timeout
        self.raw = None

    def __enter__(self):
        from time import monotonic, sleep

        from filelock import Timeout

        self.raw = raw_connect(self.settings)
        key = advisory_key(self.settings, self.name)
        deadline = monotonic() + self.timeout
        try:
            while not self.raw.execute("SELECT pg_try_advisory_lock(%s)", [key]).fetchone()[0]:
                if monotonic() >= deadline:
                    raise Timeout(self.name)
                sleep(0.05)
            self.token = held_locks.set((*held_locks.get(), self))
            return self
        except BaseException:
            self.raw.close()
            raise

    def check(self):
        try:
            if not self.raw.execute("SELECT NOT pg_is_in_recovery()").fetchone()[0]:
                raise BackendUnavailable()
        except Exception:
            raise BackendUnavailable() from None

    def __exit__(self, *_):
        held_locks.reset(self.token)
        self.raw.close()


def workspace_lock(settings, name, timeout=30):
    if enabled(settings):
        return SharedLock(settings, name, timeout)
    from filelock import FileLock

    return FileLock(str(settings.home / name), timeout=timeout)
