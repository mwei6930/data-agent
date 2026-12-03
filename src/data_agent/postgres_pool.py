"""Bounded process/schema-scoped pools; every lease resets and checks the session."""

import atexit
import hashlib
import os
from contextlib import contextmanager
from threading import Lock

from .common import DataAgentError
from .latency import measure

_pools = {}
_guard = Lock()


def pool_for(settings):
    import psycopg
    from psycopg_pool import ConnectionPool

    from .postgres_store import SafeConnection, connection_config, schema_name

    identity = (
        os.getpid(),
        hashlib.sha256(settings.postgres_dsn.encode()).hexdigest(),
        schema_name(settings),
        settings.ha_require_sync_replication,
        settings.ha_allow_local_plaintext,
        settings.node_id,
    )
    with _guard:
        if identity in _pools:
            return _pools[identity]
        if len(_pools) >= 64:
            raise DataAgentError("当前进程连接池数量达到上限。")

        def configure(raw):
            raw._data_agent_safe = SafeConnection(raw)

        def check(raw):
            if not raw.execute("SELECT NOT pg_is_in_recovery()").fetchone()[0]:
                raise psycopg.OperationalError("Pooled endpoint is no longer writable")

        def reset(raw):
            # No role, search_path, advisory locks, temp tables or failed transaction
            # can leak to a subsequent caller. Automatic prepares are disabled.
            raw.execute("DISCARD ALL")

        pool = ConnectionPool(
            kwargs={**connection_config(settings), "autocommit": True, "prepare_threshold": None},
            min_size=0,
            max_size=2,
            max_waiting=32,
            timeout=5,
            max_idle=30,
            max_lifetime=300,
            reconnect_timeout=5,
            num_workers=1,
            configure=configure,
            check=check,
            reset=reset,
            name="da-" + hashlib.sha256(repr(identity).encode()).hexdigest()[:12],
            open=True,
        )
        _pools[identity] = pool
        return pool


@contextmanager
def borrow(settings):
    import psycopg
    from psycopg.pq import TransactionStatus
    from psycopg_pool import PoolTimeout, TooManyRequests

    from .postgres_store import BackendUnavailable, configure_raw

    pool = pool_for(settings)
    raw = None
    try:
        with measure("postgres.pool_wait"):
            raw = pool.getconn(timeout=5)
        safe = raw._data_agent_safe
        with measure("postgres.checkout"):
            configure_raw(safe, settings)
        yield safe
    except (psycopg.OperationalError, psycopg.InterfaceError, PoolTimeout, TooManyRequests):
        if raw is not None:
            raw.close()
        raise BackendUnavailable() from None
    except BackendUnavailable:
        if raw is not None:
            raw.close()  # Unconfirmed commit or cancelled operation is never reused.
        raise
    finally:
        if raw is not None:
            try:
                if not raw.closed and raw._data_agent_safe.poisoned:
                    raw.close()
                if not raw.closed and raw.info.transaction_status != TransactionStatus.IDLE:
                    raw.rollback()
            except psycopg.Error:
                raw.close()
            pool.putconn(raw)


def close_pools():
    with _guard:
        pools = list(_pools.values())
        _pools.clear()
    for pool in pools:
        pool.close(timeout=1)


atexit.register(close_pools)
