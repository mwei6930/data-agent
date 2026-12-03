import json
import shutil
from datetime import date
from pathlib import Path

import duckdb

from .catalog import Catalog
from .common import DataAgentError, code_version, digest, dumps, now, uid
from .config import Settings
from .ingestion import FIELDS, KEYS, SOURCE_FIELDS, dataset_name
from .operational_logging import observed
from .postgres_store import BackendUnavailable, workspace_lock
from .semantic import load_catalog

METRIC_VERSION = load_catalog().metric_version
ALLOWED_TABLES = (
    "orders",
    "order_items",
    "customers",
    "products",
    "fact_orders",
    "fact_order_items",
    "daily_metrics",
)

TRANSFORMS = {
    "orders": "SELECT order_id,customer_id,order_status,CAST(order_purchase_timestamp AS TIMESTAMP) order_purchase_timestamp,CAST(order_purchase_timestamp AS DATE) order_date",
    "order_items": "SELECT order_id,CAST(order_item_id AS INTEGER) order_item_id,product_id,CAST(price AS DECIMAL(18,2)) price,CAST(freight_value AS DECIMAL(18,2)) freight_value",
    "customers": "SELECT customer_id,customer_unique_id,upper(customer_state) customer_state",
    "products": "SELECT product_id,coalesce(nullif(product_category_name,''),'unknown') product_category_name",
}
FACT_ITEMS_SQL = """
SELECT i.order_id,i.order_item_id,i.product_id,i.price,i.freight_value,
 o.order_date,o.order_status,c.customer_state,p.product_category_name,
 i._source_record_id,i._source_file_sha256,i._source_row,i._source_batch_id,
 o._source_record_id AS order_source_record_id,c._source_record_id AS customer_source_record_id,
 p._source_record_id AS product_source_record_id
FROM order_items i JOIN orders o USING(order_id)
JOIN customers c ON o.customer_id=c.customer_id
JOIN products p ON i.product_id=p.product_id
"""
FACT_ORDERS_SQL = """
SELECT o.order_id,o.customer_id,o.order_date,o.order_status,c.customer_state,
 coalesce(i.merchandise_amount,0)::DECIMAL(18,2) merchandise_amount,
 coalesce(i.item_count,0) item_count,o._source_record_id,o._source_file_sha256,
 o._source_row,o._source_batch_id
FROM orders o JOIN customers c USING(customer_id)
LEFT JOIN (SELECT order_id,sum(price) merchandise_amount,count(*) item_count
 FROM order_items GROUP BY order_id) i USING(order_id)
"""
DAILY_SQL = (
    "SELECT order_date,customer_state,product_category_name,"
    + ",".join(f"{load_catalog().expression(m.id)} AS {m.id}" for m in load_catalog().metrics)
    + " FROM fact_order_items WHERE "
    + load_catalog().predicate
    + " GROUP BY order_date,customer_state,product_category_name"
)


def checked_path(settings, relative):
    path = (settings.home / relative).resolve()
    if not path.is_relative_to(settings.home.resolve()):
        raise DataAgentError("批次路径不在项目数据目录内。")
    from .postgres_store import enabled
    if enabled(settings):
        from .shared_artifacts import SharedArtifacts
        return SharedArtifacts(settings).ensure(relative)
    return path


@observed("pipeline", function=True)
def run_pipeline(
    settings: Settings,
    dataset_id="olist",
    start_date=None,
    end_date=None,
    force=False,
    _fail_at=None,
    *, before_commit=None, task_key=None,
):
    dataset_id = dataset_name(dataset_id)
    start = date.fromisoformat(start_date) if start_date else date.min
    end = date.fromisoformat(end_date) if end_date else date.max
    if start > end:
        raise DataAgentError("开始日期不能晚于结束日期。")
    settings.initialize()
    with workspace_lock(settings,".pipeline.lock",timeout=30):
        catalog = Catalog(settings)
        if task_key:
            from .task_effects import receipt
            if previous := receipt(catalog, task_key):
                return previous
        if before_commit:
            before_commit()
        batches = catalog.batches(dataset_id)
        selected = [
            b
            for b in batches
            if date.fromisoformat(b["end_date"]) >= start
            and date.fromisoformat(b["start_date"]) <= end
        ]
        if not selected:
            raise DataAgentError("指定范围没有已登记批次，请先准备数据。")
        latest = catalog.latest(dataset_id)
        old_ids = json.loads(latest["manifest_json"])["batch_ids"] if latest else []
        new_ids = [b["batch_id"] for b in selected if b["batch_id"] not in old_ids]
        if not new_ids and latest and not force:
            return {
                "status": "noop",
                "snapshot_id": latest["snapshot_id"],
                "new_batches": 0,
                "message": "输入已发布，幂等重跑未生成新版本。",
            }
        input_ids = sorted(set(old_ids + [b["batch_id"] for b in selected]))
        input_batches = [b for b in batches if b["batch_id"] in input_ids]
        run_id, snapshot_id = uid("run"), uid("snap")
        staging = settings.home / "snapshots" / f".building_{run_id}.duckdb"
        final = settings.home / "snapshots" / f"{snapshot_id}.duckdb"
        quality = []
        resolved_transforms = {}
        affected_dates = []
        catalog.execute(
            "INSERT INTO runs VALUES (?,?,?, ?,NULL,NULL,?,?,?,NULL)",
            [
                run_id,
                dataset_id,
                "running",
                now(),
                dumps(input_ids),
                dumps(new_ids),
                "[]",
            ],
        )
        con = None
        try:
            manifests = [json.loads(b["manifest_json"]) for b in input_batches]
            for manifest in manifests:
                for table, info in manifest["files"].items():
                    path = checked_path(settings, info["path"])
                    if not path.is_file() or digest(path.read_bytes()) != info["sha256"]:
                        raise DataAgentError(
                            f"输入批次文件缺失或被修改：{manifest['batch_id']} / {table}"
                        )
                for info in manifest["original_files"].values():
                    path = checked_path(settings, Path("raw") / f"{info['sha256']}.csv")
                    if not path.is_file() or digest(path.read_bytes()) != info["sha256"]:
                        raise DataAgentError("归档原始文件缺失或被修改。")
            quality.append({"name": "input_integrity", "passed": True})
            # A new immutable file isolates readers from ingestion and allows atomic publication.
            # Native tables are rebuilt from the complete input manifest; daily partitions are
            # copied and recomputed only for dates touched by new batches.
            if latest:
                shutil.copy2(checked_path(settings, latest["relative_path"]), staging)
            con = duckdb.connect(str(staging))
            con.execute("SET threads=2")
            for table, fields in FIELDS.items():
                chunks = []
                seen_paths = set()
                for manifest in manifests:
                    info = manifest["files"][table]
                    if info["path"] in seen_paths:
                        continue
                    seen_paths.add(info["path"])
                    path = str(checked_path(settings, info["path"])).replace("'", "''")
                    batch = manifest["batch_id"].replace("'", "''")
                    chunks.append(
                        f"SELECT *, '{batch}' AS _source_batch_id FROM read_parquet('{path}')"
                    )
                con.execute(
                    f"CREATE OR REPLACE TEMP VIEW raw_{table} AS " + " UNION ALL ".join(chunks)
                )
                if table == "order_items":
                    invalid = con.execute(
                        "SELECT count(*) FROM raw_order_items WHERE NOT regexp_full_match(order_item_id,'[0-9]+') OR NOT regexp_full_match(price,'[0-9]+([.][0-9]{1,2})?') OR NOT regexp_full_match(freight_value,'[0-9]+([.][0-9]{1,2})?')"
                    ).fetchone()[0]
                    if invalid:
                        raise DataAgentError(
                            "订单明细包含无效序号或金额格式；金额须为非负且至多两位小数。"
                        )
                group = ",".join(KEYS[table])
                payload = ",".join(fields)
                conflict = con.execute(
                    f"SELECT count(*) FROM (SELECT {group} FROM (SELECT DISTINCT {payload} FROM raw_{table}) GROUP BY {group} HAVING count(*)>1)"
                ).fetchone()[0]
                if conflict:
                    raise DataAgentError(
                        f"{table} 跨批次主键存在冲突内容，请使用独立数据集导入修订快照。"
                    )
                sources = ",".join(SOURCE_FIELDS + ["_source_batch_id"])
                sql = (
                    TRANSFORMS[table] + f",{sources} FROM raw_{table} "
                    f"QUALIFY row_number() OVER(PARTITION BY {group} ORDER BY _source_batch_id,_source_row)=1"
                )
                con.execute(f"CREATE OR REPLACE TABLE {table} AS {sql}")
                resolved_transforms[table] = sql
                quality.append({"name": f"{table}_keys_and_types", "passed": True})
            validations = {
                "positive_item_ids": "SELECT count(*) FROM order_items WHERE order_item_id<1",
                "nonnegative_money": "SELECT count(*) FROM order_items WHERE price<0 OR freight_value<0 OR price IS NULL OR freight_value IS NULL",
                "customer_states": "SELECT count(*) FROM customers WHERE NOT regexp_full_match(customer_state,'[A-Z]{2}')",
                "order_customer_fk": "SELECT count(*) FROM orders o LEFT JOIN customers c USING(customer_id) WHERE c.customer_id IS NULL",
                "item_order_fk": "SELECT count(*) FROM order_items i LEFT JOIN orders o USING(order_id) WHERE o.order_id IS NULL",
                "item_product_fk": "SELECT count(*) FROM order_items i LEFT JOIN products p USING(product_id) WHERE p.product_id IS NULL",
                "order_status": "SELECT count(*) FROM orders WHERE order_status NOT IN ('created','approved','invoiced','processing','shipped','delivered','canceled','unavailable')",
            }
            for name, sql in validations.items():
                bad = con.execute(sql).fetchone()[0]
                quality.append({"name": name, "passed": bad == 0, "violations": bad})
                if bad:
                    raise DataAgentError(f"质量检查失败：{name}，异常 {bad} 行。")
            con.execute(f"CREATE OR REPLACE TABLE fact_order_items AS {FACT_ITEMS_SQL}")
            con.execute(f"CREATE OR REPLACE TABLE fact_orders AS {FACT_ORDERS_SQL}")
            missing = con.execute(
                "SELECT count(*) FROM fact_orders WHERE order_status='delivered' AND item_count=0"
            ).fetchone()[0]
            if missing:
                raise DataAgentError(
                    f"存在 {missing} 个已送达但没有商品明细的订单，无法统一指标口径。"
                )
            quality.append({"name": "delivered_order_members", "passed": True})
            if latest and not force:
                date_values = []
                for manifest in manifests:
                    if manifest["batch_id"] in new_ids:
                        path = str(
                            checked_path(settings, manifest["files"]["orders"]["path"])
                        ).replace("'", "''")
                        date_values.extend(
                            r[0]
                            for r in con.execute(
                                f"SELECT DISTINCT CAST(order_purchase_timestamp AS DATE) FROM read_parquet('{path}')"
                            ).fetchall()
                        )
                affected_dates = sorted(set(d.isoformat() for d in date_values))
                if date_values:
                    con.execute("CREATE TEMP TABLE affected_dates(order_date DATE)")
                    con.executemany(
                        "INSERT INTO affected_dates VALUES (?)", [(d,) for d in set(date_values)]
                    )
                    con.execute(
                        "DELETE FROM daily_metrics WHERE order_date IN (SELECT order_date FROM affected_dates)"
                    )
                    con.execute(
                        f"INSERT INTO daily_metrics SELECT * FROM ({DAILY_SQL}) WHERE order_date IN (SELECT order_date FROM affected_dates)"
                    )
            else:
                con.execute(f"CREATE OR REPLACE TABLE daily_metrics AS {DAILY_SQL}")
                affected_dates = [
                    r[0].isoformat()
                    for r in con.execute(
                        "SELECT DISTINCT order_date FROM orders ORDER BY order_date"
                    ).fetchall()
                ]
            full_sum = con.execute(
                "SELECT sum(price) FROM fact_order_items WHERE order_status='delivered'"
            ).fetchone()[0]
            daily_sum = con.execute("SELECT sum(merchandise_amount) FROM daily_metrics").fetchone()[
                0
            ]
            if full_sum != daily_sum:
                raise DataAgentError("聚合与明细金额对账失败。")
            quality.append({"name": "metric_reconciliation", "passed": True})
            counts = {
                t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in ALLOWED_TABLES
            }
            coverage = con.execute("SELECT min(order_date),max(order_date) FROM orders").fetchone()
            manifest = {
                "batch_ids": input_ids,
                "new_batch_ids": new_ids,
                "inputs": manifests,
                "affected_dates": affected_dates,
                "coverage": [str(x) for x in coverage],
                "source_kind": input_batches[0]["source_kind"],
                "strategy": "native facts rebuilt from manifest; affected daily partitions recomputed",
                "transforms": {
                    **resolved_transforms,
                    "fact_orders": FACT_ORDERS_SQL,
                    "fact_order_items": FACT_ITEMS_SQL,
                    "daily_metrics": DAILY_SQL,
                },
            }
            con.execute("CHECKPOINT")
            con.close()
            con = None
            if _fail_at == "before_publish":
                raise DataAgentError("Injected publication failure")
            if before_commit:
                before_commit()
            staging.replace(final)
            from .shared_artifacts import publish_file
            publish_file(settings, final)
            # File may be orphaned by a crash before commit; only catalogued snapshots are visible.
            with catalog.connect() as db:
                db.execute("BEGIN")
                try:
                    db.execute(
                        "INSERT INTO snapshots VALUES (?,?,?,?,?,?,?,?,?,?)",
                        [
                            snapshot_id,
                            dataset_id,
                            run_id,
                            str(final.relative_to(settings.home)),
                            now(),
                            dumps(manifest),
                            METRIC_VERSION,
                            dumps(counts),
                            dumps(quality),
                            code_version(),
                        ],
                    )
                    db.execute(
                        "UPDATE runs SET status='succeeded',ended_at=?,snapshot_id=?,quality_json=? WHERE run_id=?",
                        [now(), snapshot_id, dumps(quality), run_id],
                    )
                    if before_commit:
                        before_commit()
                    if task_key:
                        from .task_effects import completed
                        completed(db, task_key, "pipeline", {"status": "succeeded", "run_id": run_id,
                            "snapshot_id": snapshot_id, "new_batches": len(new_ids)})
                    db.execute("COMMIT")
                except Exception:
                    db.execute("ROLLBACK")
                    raise
            return {
                "status": "succeeded",
                "run_id": run_id,
                "snapshot_id": snapshot_id,
                "new_batches": len(new_ids),
                "row_counts": counts,
                "coverage": manifest["coverage"],
                "affected_dates": affected_dates,
                "quality": quality,
            }
        except Exception as exc:
            if con:
                con.close()
            if staging.exists():
                staging.unlink()
            if isinstance(exc, BackendUnavailable):
                # A lost synchronous commit acknowledgement is an unknown outcome, not a
                # failed publication. The shared receipt is reconciled on task takeover.
                raise
            catalog.execute(
                "UPDATE runs SET status='failed',ended_at=?,quality_json=?,error=? WHERE run_id=?",
                [now(), dumps(quality), str(exc)[:2000], run_id],
            )
            raise DataAgentError(f"流水线失败；已发布快照保持不变。{exc}") from exc


def verify_snapshot(settings: Settings, snapshot_id):
    """Rebuild a historical snapshot from retained inputs and the recorded SQL, without publishing."""
    import tempfile

    catalog = Catalog(settings)
    snapshot = catalog.snapshot(snapshot_id)
    manifest = json.loads(snapshot["manifest_json"])
    report = {}
    with tempfile.TemporaryDirectory(
        prefix="snapshot-rebuild-", dir=settings.home / "reports"
    ) as temporary:
        with duckdb.connect(str(Path(temporary) / "rebuild.duckdb")) as rebuilt:
            for table in FIELDS:
                chunks, seen = [], set()
                for batch in manifest["inputs"]:
                    info = batch["files"][table]
                    path = checked_path(settings, info["path"])
                    if digest(path.read_bytes()) != info["sha256"]:
                        raise DataAgentError("历史输入校验失败。")
                    if info["path"] in seen:
                        continue
                    seen.add(info["path"])
                    escaped = str(path).replace("'", "''")
                    batch_id = batch["batch_id"].replace("'", "''")
                    chunks.append(
                        f"SELECT *, '{batch_id}' _source_batch_id FROM read_parquet('{escaped}')"
                    )
                rebuilt.execute(f"CREATE TEMP VIEW raw_{table} AS " + " UNION ALL ".join(chunks))
            for table in ALLOWED_TABLES:
                sql = manifest["transforms"][table]
                if table in FIELDS and "FROM raw_" not in sql:
                    raise DataAgentError(
                        "该早期快照未保存完整转换 SQL，请在当前版本强制重建新快照后验证。"
                    )
                rebuilt.execute(f"CREATE TABLE {table} AS {sql}")
            with duckdb.connect(
                str(checked_path(settings, snapshot["relative_path"])), read_only=True
            ) as original:
                for table in ALLOWED_TABLES:
                    columns = [r[0] for r in rebuilt.execute(f"DESCRIBE {table}").fetchall()]
                    projection = ",".join('"' + c + '"' for c in columns)
                    sql = f"SELECT count(*),bit_xor(hash({projection})) FROM {table}"
                    expected = original.execute(sql).fetchone()
                    actual = rebuilt.execute(sql).fetchone()
                    report[table] = {"rows": actual[0], "matches": actual == expected}
    return {
        "snapshot_id": snapshot_id,
        "status": "passed" if all(v["matches"] for v in report.values()) else "failed",
        "tables": report,
        "method": "Re-execute recorded SQL from retained manifests; compare row counts and row-hash XOR.",
    }
