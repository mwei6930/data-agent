import json
from collections import Counter
from math import isfinite
from statistics import median

from .charts import as_number
from .common import dumps


def historical_metric_check(connection, actor, snapshot, sql, fingerprint, spec, rows):
    previous = connection.execute(
        """SELECT q.rows_json FROM queries q
           JOIN query_execution e USING(query_id) JOIN snapshots s USING(snapshot_id)
           WHERE q.dataset_id=? AND s.created_at<? AND e.actor=? AND q.normalized_sql=?
             AND q.status='succeeded' AND NOT q.truncated
             AND json_extract_string(q.context_json,'$._semantic.catalog_hash')=?
           QUALIFY row_number() OVER (PARTITION BY q.snapshot_id ORDER BY q.created_at DESC)=1
           ORDER BY s.created_at DESC LIMIT 5""",
        [snapshot["dataset_id"], snapshot["created_at"], actor, sql, fingerprint],
    ).fetchall()
    if len(previous) < 3:
        return None

    def group_key(row):
        return dumps([row.get(column) for column in spec.group_by])

    baselines = [
        {group_key(row): as_number(row.get(spec.metric)) for row in json.loads(raw)}
        for (raw,) in previous
    ]
    changes = []
    compared = 0
    for row in rows:
        key = group_key(row)
        observed = as_number(row.get(spec.metric))
        values = [baseline[key] for baseline in baselines if baseline.get(key) is not None]
        if observed is None or len(values) < 3:
            continue
        compared += 1
        baseline = median(values)
        mad = median(abs(value - baseline) for value in values)
        threshold = max(6 * mad, abs(baseline) * 0.05, 0.01)
        if abs(observed - baseline) > threshold:
            changes.append(
                {
                    "group": json.loads(key),
                    "observed": observed,
                    "median": baseline,
                    "threshold": threshold,
                    "snapshots": len(values),
                }
            )
    changes.sort(key=lambda item: abs(item["observed"] - item["median"]), reverse=True)
    return {
        "dimensions": spec.group_by,
        "compared_groups": compared,
        "flagged_groups": len(changes),
        "largest_differences": changes[:10],
    }


def historical_sql_check(connection, actor, snapshot, sql, context, rows, columns):
    same_access = dumps(context.get("_access", []))
    version = context.get("_governed", {}).get("revision") or ""
    previous = connection.execute(
        """SELECT q.rows_json FROM queries q
           JOIN query_execution e USING(query_id) JOIN snapshots s USING(snapshot_id)
           WHERE q.dataset_id=? AND s.created_at<? AND e.actor=? AND q.normalized_sql=?
             AND q.status='succeeded' AND NOT q.truncated
             AND coalesce(json_extract(q.context_json,'$._access')::VARCHAR,'[]')=?
             AND coalesce(json_extract_string(q.context_json,'$._governed.revision'),'')=?
           QUALIFY row_number() OVER (PARTITION BY q.snapshot_id ORDER BY q.created_at DESC)=1
           ORDER BY s.created_at DESC LIMIT 5""",
        [
            snapshot["dataset_id"],
            snapshot["created_at"],
            actor,
            sql,
            json.dumps(json.loads(same_access), ensure_ascii=False, separators=(",", ":")),
            version,
        ],
    ).fetchall()
    if len(previous) < 3:
        return None
    old = [json.loads(raw) for (raw,) in previous]

    def summary(records):
        out = {"返回行数": len(records)}
        for name in columns:
            out[f"{name} 空值"] = sum(r.get(name) is None for r in records)
            values = [as_number(r.get(name)) for r in records]
            values = [v for v in values if v is not None and isfinite(v)]
            if values:
                out[f"{name} 数值中位数"] = median(values)
        return out

    baselines = [summary(r) for r in old]
    changes = []
    compared = 0
    for measure, observed in summary(rows).items():
        values = [r[measure] for r in baselines if measure in r]
        if len(values) < 3:
            continue
        compared += 1
        expected = median(values)
        threshold = max(6 * median(abs(v - expected) for v in values), abs(expected) * 0.05, 0.01)
        if abs(observed - expected) > threshold:
            changes.append(
                {
                    "measure": measure,
                    "observed": observed,
                    "median": expected,
                    "threshold": threshold,
                }
            )
    changes.sort(key=lambda r: abs(r["observed"] - r["median"]), reverse=True)
    return {
        "comparison": "distribution",
        "compared_groups": compared,
        "flagged_groups": len(changes),
        "largest_differences": changes[:10],
        "snapshots": len(old),
    }


def query_diagnostics(result):
    if result["status"] != "succeeded":
        return {
            "warnings": [result.get("error") or "查询失败。"],
            "建议": ["检查表列名称与条件；若触及预算，减少关联表或缩小时间范围。"],
        }
    rows, columns = result["rows"], result["columns"]
    nulls = Counter(column for row in rows for column in columns if row.get(column) is None)
    warnings, advice = [], []
    if not rows:
        warnings.append("返回为空。核对快照范围、过滤条件以及关联键。")
    if result.get("truncated"):
        warnings.append("已到行数上限。对账或统计前先缩小查询范围。")
    if metric := result.get("context", {}).get("metric"):
        if metric == "order_count" and any(
            value is not None and (value < 0 or not value.is_integer())
            for value in (as_number(row.get(metric)) for row in rows)
        ):
            warnings.append("订单数出现非整数或负值，请复核去重口径。")
    execution = result.get("execution") or {}
    operators = execution.get("operators") or []
    if any("SCAN" in op for op in operators) and (execution.get("estimated_rows") or 0) > 10_000:
        advice.append("存在较大扫描。可比较日期谓词和列投影，使用计划与耗时复核。")
    if any("JOIN" in op for op in operators):
        advice.append("复核关联键的唯一性与基数，避免一对多放大结果。")
    if any("ORDER_BY" in op for op in operators):
        advice.append("只在下游需要确定顺序时保留全量排序。")
    report = {"warnings": warnings, "null_counts": dict(nulls), "建议": advice}
    if history := result.get("context", {}).get("_history_check"):
        report["historical_comparison"] = history
        if history["flagged_groups"]:
            warnings.append("部分指标组偏离同口径的历史快照，建议结合批次和来源复核。")
    return report
