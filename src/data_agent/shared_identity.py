"""One authoritative account directory per cluster, independent of node-local paths."""

import json
from dataclasses import replace

from .common import dumps
from .postgres_store import connect, ensure_schema

DDL = "CREATE TABLE IF NOT EXISTS ha_accounts (actor TEXT PRIMARY KEY,record_json TEXT NOT NULL);"


def scope(settings):
    return replace(settings, tenant="@identity")


def read_accounts(settings):
    settings = scope(settings)
    ensure_schema(settings, DDL)
    with connect(settings) as connection:
        return {
            row["actor"]: json.loads(row["record_json"])
            for row in connection.execute("SELECT * FROM ha_accounts").fetchall()
        }


def save_account(settings, actor, record):
    settings = scope(settings)
    ensure_schema(settings, DDL)
    with connect(settings, write=True) as connection:
        connection.execute(
            "INSERT INTO ha_accounts VALUES (?,?) ON CONFLICT(actor) DO UPDATE SET record_json=excluded.record_json",
            [actor, dumps(record)],
        )
