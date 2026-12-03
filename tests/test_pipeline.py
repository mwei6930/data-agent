import json

import duckdb
import pandas as pd
import pytest

from data_agent.catalog import Catalog
from data_agent.common import DataAgentError
from data_agent.config import Settings
from data_agent.ingestion import FIELDS, FILES, create_demo_source, prepare
from data_agent.pipeline import checked_path, run_pipeline, verify_snapshot
from data_agent.query import QueryService


def late_source(path):
    create_demo_source(path)
    data = {
        "orders": [["o5", "c5", "delivered", "2018-01-01 11:30:00"]],
        "customers": [["c5", "u5", "SP"]],
        "order_items": [["o5", "1", "p4", "10.00", "2.00"]],
        "products": [["p4", "books"]],
    }
    for table, values in data.items():
        pd.DataFrame(values, columns=FIELDS[table]).to_csv(path / FILES[table], index=False)
    return path


def metric(settings, name="merchandise_amount", snapshot=None):
    return QueryService(settings).execute(
        dataset_id="demo", snapshot_id=snapshot, metric={"metric": name}
    )


def test_full_load_correct_grain_and_money(sample):
    settings, _, result = sample
    assert result["row_counts"]["orders"] == 4
    assert metric(settings)["rows"] == [{"merchandise_amount": "430.00"}]
    assert metric(settings, "order_count")["rows"] == [{"order_count": 3}]
    assert metric(settings, "average_order_value")["rows"] == [{"average_order_value": "143.33"}]


def test_idempotent_import_and_publish(sample):
    settings, source, result = sample
    assert prepare(settings, source, "demo", source_kind="synthetic_demo")["prepared"] == []
    assert run_pipeline(settings, "demo")["status"] == "noop"
    assert Catalog(settings).latest("demo")["snapshot_id"] == result["snapshot_id"]
    assert len(Catalog(settings).snapshots("demo")) == 1


def test_incremental_late_data_preserves_history(sample, tmp_path):
    settings, _, old = sample
    before = metric(settings)
    source = late_source(tmp_path / "late")
    prepare(settings, source, "demo", source_kind="synthetic_demo")
    result = run_pipeline(settings, "demo")
    assert result["affected_dates"] == ["2018-01-01"]
    assert metric(settings)["rows"] == [{"merchandise_amount": "440.00"}]
    assert metric(settings, "order_count")["rows"] == [{"order_count": 4}]
    assert metric(settings, snapshot=old["snapshot_id"])["rows"] == before["rows"]
    assert QueryService(settings).get(before["query_id"])["snapshot_id"] == old["snapshot_id"]
    detail = QueryService(settings).drill(before["query_id"])
    assert {r["order_id"] for r in detail["rows"]} == {"o1", "o2", "o3"}
    assert verify_snapshot(settings, old["snapshot_id"])["status"] == "passed"
    assert verify_snapshot(settings, result["snapshot_id"])["status"] == "passed"


def test_incremental_and_full_are_equivalent(sample, tmp_path):
    settings, source, _ = sample
    other = Settings(tmp_path / "full")
    late = late_source(tmp_path / "late")
    prepare(settings, late, "demo", source_kind="synthetic_demo")
    increment = run_pipeline(settings, "demo")
    prepare(other, source, "demo", source_kind="synthetic_demo")
    prepare(other, late, "demo", source_kind="synthetic_demo")
    full = run_pipeline(other, "demo")
    assert increment["row_counts"] == full["row_counts"]
    for name in ("merchandise_amount", "order_count", "average_order_value"):
        assert metric(settings, name)["rows"] == metric(other, name)["rows"]
    for cfg in (settings, other):
        assert (
            verify_snapshot(cfg, Catalog(cfg).latest("demo")["snapshot_id"])["status"] == "passed"
        )


def test_batch_coverage_is_not_latest_date(tmp_path):
    settings = Settings(tmp_path / "data")
    source = create_demo_source(tmp_path / "source")
    prepare(settings, source, "demo", source_kind="synthetic_demo")
    run_pipeline(settings, "demo", "2018-02-01", "2018-02-28")
    state = Catalog(settings).status("demo")
    assert state["published_batches"] == 1
    assert state["periods"]["2018-01"]["published"] == 0
    assert state["pending_batches"]
    run_pipeline(settings, "demo", "2018-01-01", "2018-01-31")
    assert metric(settings)["rows"] == [{"merchandise_amount": "430.00"}]


@pytest.mark.parametrize(
    "table,column,value",
    [
        ("order_items", "price", "-1.00"),
        ("order_items", "price", "NaN"),
        ("order_items", "price", "1.001"),
        ("order_items", "price", "text"),
        ("order_items", "price", ""),
        ("order_items", "freight_value", "-2.00"),
        ("order_items", "freight_value", "inf"),
        ("order_items", "order_item_id", "0"),
        ("order_items", "order_item_id", "1.5"),
        ("order_items", "order_item_id", "not-an-id"),
        ("customers", "customer_state", "INVALID"),
        ("customers", "customer_state", "1A"),
        ("orders", "order_status", "mystery"),
    ],
)
def test_bad_batches_do_not_publish(sample, tmp_path, table, column, value):
    settings, _, old = sample
    source = late_source(tmp_path / "bad")
    frame = pd.read_csv(source / FILES[table], dtype=str, keep_default_na=False)
    frame.loc[0, column] = value
    frame.to_csv(source / FILES[table], index=False)
    prepare(settings, source, "demo", source_kind="synthetic_demo")
    with pytest.raises(DataAgentError):
        run_pipeline(settings, "demo")
    assert Catalog(settings).latest("demo")["snapshot_id"] == old["snapshot_id"]
    assert (
        Catalog(settings).select("SELECT status FROM runs ORDER BY started_at DESC LIMIT 1")[0][
            "status"
        ]
        == "failed"
    )
    assert metric(settings)["rows"] == [{"merchandise_amount": "430.00"}]


@pytest.mark.parametrize(
    "mutation",
    [
        "missing_file",
        "missing_column",
        "duplicate_order",
        "duplicate_item",
        "empty_key",
        "invalid_date",
        "orphan_customer",
        "orphan_order",
        "orphan_product",
    ],
)
def test_bad_sources_are_rejected(sample, tmp_path, mutation):
    settings, _, old = sample
    source = late_source(tmp_path / "bad_source")
    if mutation == "missing_file":
        (source / FILES["products"]).unlink()
    else:
        table = (
            "order_items"
            if mutation in ("duplicate_item", "orphan_order", "orphan_product")
            else "orders"
        )
        frame = pd.read_csv(source / FILES[table], dtype=str, keep_default_na=False)
        if mutation == "missing_column":
            frame = frame.drop(columns=["order_status"])
        elif mutation in ("duplicate_order", "duplicate_item"):
            frame = pd.concat([frame, frame])
        elif mutation == "empty_key":
            frame.loc[0, "order_id"] = ""
        elif mutation == "invalid_date":
            frame.loc[0, "order_purchase_timestamp"] = "not-a-date"
        elif mutation == "orphan_customer":
            frame.loc[0, "customer_id"] = "missing"
        elif mutation == "orphan_order":
            frame.loc[0, "order_id"] = "missing"
        elif mutation == "orphan_product":
            frame.loc[0, "product_id"] = "missing"
        frame.to_csv(source / FILES[table], index=False)
    with pytest.raises(DataAgentError):
        prepare(settings, source, "demo", source_kind="synthetic_demo")
    assert Catalog(settings).latest("demo")["snapshot_id"] == old["snapshot_id"]


@pytest.mark.parametrize("failure", ["parquet_tampered", "original_tampered", "before_publish"])
def test_integrity_and_atomic_publication(sample, tmp_path, failure):
    settings, _, old = sample
    source = late_source(tmp_path / "late")
    prepare(settings, source, "demo", source_kind="synthetic_demo")
    batch = Catalog(settings).batches("demo")[-1]
    manifest = json.loads(batch["manifest_json"])
    if failure == "parquet_tampered":
        checked_path(settings, manifest["files"]["orders"]["path"]).write_bytes(b"corrupt")
    elif failure == "original_tampered":
        sha = manifest["original_files"]["orders"]["sha256"]
        (settings.home / "raw" / f"{sha}.csv").write_bytes(b"corrupt")
    with pytest.raises(DataAgentError):
        run_pipeline(
            settings, "demo", _fail_at="before_publish" if failure == "before_publish" else None
        )
    assert Catalog(settings).latest("demo")["snapshot_id"] == old["snapshot_id"]
    assert metric(settings)["rows"] == [{"merchandise_amount": "430.00"}]


def test_conflicting_primary_key_fails(sample, tmp_path):
    settings, _, old = sample
    source = create_demo_source(tmp_path / "changed")
    frame = pd.read_csv(source / FILES["order_items"], dtype=str)
    frame.loc[0, "price"] = "999.00"
    frame.to_csv(source / FILES["order_items"], index=False)
    prepare(settings, source, "demo", source_kind="synthetic_demo")
    with pytest.raises(DataAgentError, match="冲突"):
        run_pipeline(settings, "demo")
    assert Catalog(settings).latest("demo")["snapshot_id"] == old["snapshot_id"]


def test_date_range_and_dataset_paths(sample):
    settings, _, _ = sample
    with pytest.raises(DataAgentError):
        run_pipeline(settings, "demo", "2019-01-01", "2018-01-01")
    with pytest.raises(DataAgentError):
        run_pipeline(settings, "demo", "2025-01-01", "2025-01-31")
    with pytest.raises(DataAgentError):
        checked_path(settings, "../../outside.csv")


def test_currency_uses_decimal(sample):
    settings, _, result = sample
    record = Catalog(settings).snapshot(result["snapshot_id"])
    with duckdb.connect(
        str(checked_path(settings, record["relative_path"])), read_only=True
    ) as con:
        assert "DECIMAL" in next(
            r[1] for r in con.execute("DESCRIBE order_items").fetchall() if r[0] == "price"
        )
