"""Serialize only aggregate reservations and optimistic writes, never catalog reads."""

from contextlib import contextmanager

from .postgres_store import advisory_key, control_enabled


@contextmanager
def reservation(catalog, key, *, transaction=False):
    with catalog.connect() as connection:
        postgres = control_enabled(catalog.settings)
        owned = bool(key and postgres and not connection.in_transaction) or (
            transaction and not postgres
        )
        if owned:
            connection.execute("BEGIN")
        try:
            if key and control_enabled(catalog.settings):
                connection.raw.execute(
                    "SELECT pg_advisory_xact_lock(%s)", [advisory_key(catalog.settings, key)]
                )
            yield connection
            if owned:
                connection.execute("COMMIT")
        except BaseException:
            if owned:
                connection.execute("ROLLBACK")
            raise
