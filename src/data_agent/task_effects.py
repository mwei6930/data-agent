"""Domain receipts and a transactional report-delivery outbox in the business catalog."""

import json

from .common import dumps, now

DDL = """
CREATE TABLE IF NOT EXISTS task_receipts (
 task_key VARCHAR PRIMARY KEY, kind VARCHAR NOT NULL, result_json VARCHAR NOT NULL,
 completed_at VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS report_outbox (
 report_id VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, channel VARCHAR NOT NULL,
 config_hash VARCHAR NOT NULL, delivery_key VARCHAR NOT NULL, status VARCHAR NOT NULL,
 attempt_token VARCHAR, started_at VARCHAR, updated_at VARCHAR NOT NULL);
"""


def receipt(catalog, key):
    rows = catalog.select("SELECT result_json FROM task_receipts WHERE task_key=?", [key])
    return json.loads(rows[0]["result_json"]) if rows else None


def completed(connection, key, kind, result):
    connection.execute(
        "INSERT INTO task_receipts VALUES (?,?,?,?) ON CONFLICT DO NOTHING",
        [key, kind, dumps(result), now()],
    )
