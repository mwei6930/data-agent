"""Manifest-owned history replays for load tests; never fabricate model executions."""

import json
import math
import re
from datetime import datetime, timedelta, timezone

import pyarrow as pa

from .catalog import Catalog
from .common import DataAgentError, atomic_json, dumps, now, uid
from .conversation import ConversationService

DATASETS = {"olist", "asset_bike_hours"}


def insert_rows(connection, table, rows):
    if not rows:
        return
    if hasattr(connection, "copy_rows"):
        connection.copy_rows(table, rows)
        return
    columns = list(rows[0])
    connection.register("soak_insert", pa.Table.from_pylist(rows))
    try:
        connection.execute(
            f"INSERT INTO {table} ({','.join(columns)}) SELECT {','.join(columns)} FROM soak_insert"
        )
    finally:
        connection.unregister("soak_insert")


def seed(settings, reference, manifest_path, *, per_domain=500, turns=120):
    if not 1 <= per_domain <= 1000 or not 18 <= turns <= 240:
        raise DataAgentError("压测样本规模超出本机约定范围。")
    if manifest_path.exists():
        raise DataAgentError("样本清单已经存在，不能覆盖。")
    run_id = uid("soak_fixture")
    marker = f"[压测回放:{run_id}]"
    catalog = Catalog(settings)
    service = ConversationService(settings)
    report = {
        "run_id": run_id,
        "marker": marker,
        "created_at": now(),
        "actor": settings.actor,
        "per_domain": per_domain,
        "turns_per_conversation": turns,
        "conversations": [],
        "query_ids": [],
        "status": "seeding",
        "model_calls": 0,
        "note": "Public Olist/bike history replay, not new AI responses or query executions.",
    }
    atomic_json(manifest_path, report)
    for scenario, dataset in [("long_olist", "olist"), ("long_bike", "asset_bike_hours")]:
        record = next(r for r in reference["results"] if r["scenario"] == scenario)
        assert record["dataset"] == dataset and dataset in DATASETS
        original = service.restore(record["conversation_id"])
        templates = original["turns"]
        assert len(templates) == 18
        raw_templates = dumps(templates)
        ids = sorted(set(re.findall(r"query_[0-9a-f]{20}", raw_templates)))
        queries = catalog.select(
            "SELECT * FROM queries WHERE query_id IN (" + ",".join("?" for _ in ids) + ")", ids
        )
        assert queries and all(q["dataset_id"] == dataset for q in queries)
        maps, query_rows = [], []
        cycles = math.ceil(turns / 18)
        variants = min(12, per_domain)
        # Adjacent page entries have distinct query dependencies. Sharing one
        # dependency pool across a whole page would understate access-check cost.
        for _ in range(cycles * variants):
            mapping = {q["query_id"]: uid("query") for q in queries}
            maps.append(mapping)
            for q in queries:
                row = dict(q, query_id=mapping[q["query_id"]], duration_ms=0)
                context = json.loads(row["context_json"])
                context["_load_fixture"] = {
                    "run_id": run_id,
                    "original_query": q["query_id"],
                    "replay_only": True,
                }
                row["context_json"] = dumps(context)
                query_rows.append(row)
        report["query_ids"].extend(q["query_id"] for q in query_rows)
        atomic_json(manifest_path, report)
        with catalog.connect() as con:
            con.execute("BEGIN")
            insert_rows(con, "queries", query_rows)
            con.execute("COMMIT")
        # Bounded batches avoid retaining the entire enlarged corpus in Python.
        for start in range(0, per_domain, 10):
            conversations, acl, history = [], [], []
            for index in range(start, min(start + 10, per_domain)):
                chat = uid("chat")
                created = (datetime.now(timezone.utc) - timedelta(seconds=index + 1)).isoformat()
                last_state = None
                for number in range(turns):
                    template = templates[number % 18]
                    payload = dumps(template)
                    for old, new in maps[(index % variants) * cycles + number // 18].items():
                        payload = payload.replace(old, new)
                    payload = payload.replace(record["conversation_id"], chat)
                    turn = json.loads(payload)
                    turn.update(
                        turn_id=uid("turn"),
                        conversation_id=chat,
                        created_at=f"2026-01-01T{number // 60:02d}:{number % 60:02d}:00+00:00",
                        finished_at=created,
                    )
                    result = turn.pop("result")
                    if result:
                        result.update(
                            mode="load_fixture_replay", provider="replay", duration_ms=0, usage={}
                        )
                        result["_load_fixture"] = {
                            "run_id": run_id,
                            "original_turn": template["turn_id"],
                            "replay_only": True,
                        }
                    turn["result_json"] = dumps(result) if result else None
                    history.append(turn)
                    last_state = turn["state_after_json"]
                title = f"{marker} {dataset} {index:04d}"
                conversations.append(
                    {
                        "conversation_id": chat,
                        "dataset_id": dataset,
                        "title": title,
                        "created_at": created,
                        "updated_at": created,
                        "revision": turns,
                        "status": "ready",
                        "state_json": last_state,
                    }
                )
                acl.append(
                    {
                        "object_id": chat,
                        "kind": "conversation",
                        "owner": settings.actor,
                        "visibility": "private",
                        "updated_at": created,
                    }
                )
                report["conversations"].append(
                    {
                        "conversation_id": chat,
                        "dataset_id": dataset,
                        "title": title,
                        "updated_at": created,
                        "revision": turns,
                        "turns": turns,
                    }
                )
            atomic_json(manifest_path, report)
            with catalog.connect() as con:
                con.execute("BEGIN")
                insert_rows(con, "conversations", conversations)
                insert_rows(con, "object_acl", acl)
                insert_rows(con, "conversation_turns", history)
                con.execute("COMMIT")
    report.update(
        status="ready",
        finished_at=now(),
        conversation_count=len(report["conversations"]),
        replay_turns=len(report["conversations"]) * turns,
    )
    atomic_json(manifest_path, report)
    return report


def cleanup(settings, manifest_path):
    report = json.loads(manifest_path.read_text(encoding="utf-8"))
    if report.get("status") == "cleaned":
        return report["cleanup"]
    if report["actor"] != settings.actor or not report["marker"].startswith(
        "[压测回放:soak_fixture_"
    ):
        raise DataAgentError("压测清理清单与当前账号不匹配。")
    expected = {r["conversation_id"]: r for r in report["conversations"]}
    catalog = Catalog(settings)
    removed, retained = [], []
    with catalog.connect() as con:
        con.register("soak_cleanup_ids", pa.Table.from_pylist([{"id": q} for q in expected]))
        con.execute("BEGIN")
        rows = con.execute("""SELECT c.conversation_id,c.title,c.updated_at,c.revision,a.owner,a.visibility,
            coalesce(t.n,0) AS turn_count,coalesce(r.n,0) AS reader_count FROM conversations c JOIN soak_cleanup_ids i ON i.id=c.conversation_id
            LEFT JOIN object_acl a ON a.object_id=c.conversation_id
            LEFT JOIN (SELECT conversation_id,count(*) n FROM conversation_turns
                WHERE conversation_id IN (SELECT id FROM soak_cleanup_ids) GROUP BY conversation_id) t
                ON t.conversation_id=c.conversation_id
            LEFT JOIN (SELECT object_id,count(*) n FROM object_readers
                WHERE object_id IN (SELECT id FROM soak_cleanup_ids) GROUP BY object_id) r
                ON r.object_id=c.conversation_id""").fetchall()
        for chat, *actual in rows:
            item = expected[chat]
            match = [
                item["title"],
                item["updated_at"],
                item["revision"],
                settings.actor,
                "private",
                item["turns"],
                0,
            ]
            (
                removed if actual == match and actual[0].startswith(report["marker"]) else retained
            ).append(chat)
        if removed:
            con.register("soak_remove_ids", pa.Table.from_pylist([{"id": q} for q in removed]))
            for table, key in [
                ("conversation_turns", "conversation_id"),
                ("conversations", "conversation_id"),
                ("object_acl", "object_id"),
            ]:
                con.execute(f"DELETE FROM {table} WHERE {key} IN (SELECT id FROM soak_remove_ids)")
            con.unregister("soak_remove_ids")
        if not retained:
            con.register(
                "soak_query_ids", pa.Table.from_pylist([{"id": q} for q in report["query_ids"]])
            )
            con.execute(
                "DELETE FROM queries WHERE query_id IN (SELECT id FROM soak_query_ids) AND json_extract_string(context_json,'$._load_fixture.run_id')=?",
                [report["run_id"]],
            )
            con.unregister("soak_query_ids")
        con.execute("COMMIT")
        con.unregister("soak_cleanup_ids")
    report["cleanup"] = {
        "at": now(),
        "removed_conversations": len(removed),
        "already_absent": len(expected) - len(rows),
        "absent_manifest_conversations": len(expected) - len(retained),
        "retained_modified_conversations": retained,
        "replay_queries_removed": not retained,
        "method": "manifest IDs plus actor/title/revision/time/turn/share guards; bulk SQL",
    }
    report["status"] = "cleaned" if not retained else "retained_modified"
    atomic_json(manifest_path, report)
    return report["cleanup"]
