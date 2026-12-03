import json
from contextlib import closing
from datetime import date, timedelta
from math import isfinite
from statistics import linear_regression, mean, stdev
from threading import Timer

import duckdb
import pandas as pd

from .access import PolicyStore
from .association import RESULT_LABELS, AssociationService
from .catalog import Catalog
from .common import DataAgentError, now, uid
from .contributions import ContributionService
from .query import QueryService, validate_sql
from .query_policy import (
    charge_plan,
    enforce_plan,
    explain_plan,
    plan_risks,
    reserve_cpu,
    reserve_query,
    sandbox_config,
    settle_cpu,
)
from .query_sandbox import SandboxError, execute_isolated
from .semantic import metric_chart_metadata
from .skill_runtime import SkillService


def resolve_result(settings, result_id):
    if result_id.startswith("query_"):
        query_id, separator, selected = result_id.partition("~")
        result = QueryService(settings).get(query_id)
        if result["status"] == "succeeded":
            rows = result["rows"]
            if separator:
                try:
                    parts = selected.split(",")
                    if not all(p.isascii() and p.isdigit() and len(p) <= len(str(len(rows))) for p in parts):
                        raise ValueError
                    indices = list(map(int, parts))
                    if indices != sorted(set(indices)) or indices[-1] >= len(rows):
                        raise ValueError
                    rows = [rows[index] for index in indices]
                except (IndexError, ValueError):
                    raise DataAgentError("保存的筛选在原查询结果中不可用。") from None
            return {
                "columns": result["columns"],
                "rows": rows,
                "truncated": result["truncated"],
                "metric": result["context"].get("metric")
                or result["context"].get("_governed", {}).get("metric"),
                **metric_chart_metadata(result),
                "source": {
                    "query_id": query_id,
                    "snapshot_id": result["snapshot_id"],
                    "sql": result["normalized_sql"],
                    "access": result["context"].get("_access", []),
                    "semantic_revision": result["context"].get("_governed", {}).get("revision"),
                    **({"visible_rows": len(rows), "original_rows": len(result["rows"])} if separator else {}),
                },
            }
    elif result_id.startswith("trace_"):
        record = SkillService(settings)._get(result_id)
        if record["status"] == "succeeded":
            result = record["result"]
            if (
                settings.team_mode
                and result["source"].get("kind") == "api"
                and record["actor"] != settings.actor
            ):
                raise DataAgentError("API 结果仅可由原请求者引用。")
            return result
    elif result_id.startswith("federated_"):
        from .federation import FederationService

        return FederationService(settings).get(result_id)
    elif result_id.startswith("series_"):
        from .time_series import SeriesService

        return SeriesService(settings).get(result_id)
    elif result_id.startswith("assoc_"):
        return AssociationService(settings).get(result_id)
    elif result_id.startswith("contrib_"):
        return ContributionService(settings).get(result_id)
    elif result_id.startswith("invest_"):
        from .investigations import InvestigationService

        return InvestigationService(settings).result(result_id)
    raise DataAgentError("请选择已完成的查询或技能结果。")


def result_selection_ref(result, visible_rows):
    """Reference visible rows in the original, permission-checked query result."""
    query_id = result["query_id"]
    if visible_rows == result["rows"]:
        return query_id
    indices = []
    remaining = iter(enumerate(result["rows"]))
    for selected in visible_rows:
        index = next((index for index, row in remaining if row == selected), None)
        if index is None:
            raise DataAgentError("无法定位筛选后的行，请重新打开查询结果。")
        indices.append(str(index))
    if not indices:
        raise DataAgentError("当前筛选没有可保存的数据。")
    return query_id + "~" + ",".join(indices)


def result_index(settings):
    catalog = Catalog(settings)
    queries = catalog.select(
        """SELECT query_id, dataset_id, context_json FROM queries
           WHERE status='succeeded' ORDER BY created_at DESC LIMIT 100"""
    )
    skills = catalog.select(
        """SELECT trace_id, session_id, skill_id, created_at FROM skill_runs
           WHERE status='succeeded' ORDER BY created_at DESC LIMIT 100"""
    )
    policies = PolicyStore(catalog)
    rules = policies.rules()
    visible = {}
    for row in queries:
        try:
            policies.check_query(row["dataset_id"], json.loads(row["context_json"]), rules=rules)
        except DataAgentError:
            continue
        visible[row["query_id"]] = f"{row['dataset_id']} · {row['query_id']}"
    for row in catalog.select(
        "SELECT run_id,access_json FROM federated_runs WHERE actor=? ORDER BY created_at DESC LIMIT 100",
        [settings.actor],
    ):
        try:
            policies.check(json.loads(row["access_json"]), rules=rules)
        except DataAgentError:
            continue
        visible[row["run_id"]] = f"实时联邦 · {row['run_id']}"
    for row in catalog.select(
        "SELECT run_id,source_json FROM series_runs WHERE actor=? ORDER BY created_at DESC LIMIT 50",
        [settings.actor],
    ):
        try:
            policies.check_source(json.loads(row["source_json"]))
        except DataAgentError:
            continue
        visible[row["run_id"]] = f"时间序列 · {row['run_id']}"
    for row in catalog.select(
        "SELECT run_id,source_json FROM association_runs WHERE actor=? ORDER BY created_at DESC LIMIT 50",
        [settings.actor],
    ):
        source = json.loads(row["source_json"])
        try:
            policies.check_source(source)
        except DataAgentError:
            continue
        visible[row["run_id"]] = f"{RESULT_LABELS[source['kind']]} · {row['run_id']}"
    for row in catalog.select(
        "SELECT run_id,source_json FROM contribution_runs WHERE actor=? ORDER BY created_at DESC LIMIT 50",
        [settings.actor],
    ):
        source = json.loads(row["source_json"])
        try:
            policies.check_source(source)
        except DataAgentError:
            continue
        visible[row["run_id"]] = f"变化贡献 · {source['metric_label']} · {row['run_id']}"
    from .investigations import InvestigationService
    for row in InvestigationService(settings).list():
        if row["status"] == "completed":
            visible[row["run_id"]] = f"业务调查 · {row['metric_label']} · {row['run_id']}"
    from .object_access import ObjectAccess
    return visible | {r["trace_id"]: f"{r['skill_id']} · {r['trace_id']}" for r in skills
                      if ObjectAccess(catalog).visible(r["session_id"])}


def analyze_series(result, measure, dates=None, horizon=7):
    if result.get("truncated"):
        raise DataAgentError("结果已截断，请先缩小范围再做统计。")
    if measure not in result["columns"] or dates and dates not in result["columns"]:
        raise DataAgentError("请选择结果中的有效字段。")
    if not 1 <= horizon <= 30:
        raise DataAgentError("预测步数须在 1 至 30 之间。")
    points = []
    try:
        for row in result["rows"]:
            value = row.get(measure)
            if value is None:
                continue
            number = float(value)
            if not isfinite(number):
                raise ValueError
            points.append((date.fromisoformat(str(row[dates])[:10]) if dates else None, number))
    except (ValueError, TypeError, KeyError, OverflowError):
        raise DataAgentError("数值列或日期列中含无效值。") from None
    if not points:
        raise DataAgentError("选中字段没有可分析的数值。")
    if dates:
        points.sort()
    values = [value for _, value in points]
    center = mean(values)
    spread = stdev(values) if len(values) > 1 else 0
    anomalies = [
        {"position": index + 1, "date": day.isoformat() if day else None, "value": value}
        for index, (day, value) in enumerate(points)
        if len(points) >= 8 and spread and abs(value - center) / spread >= 2.5
    ]
    summary = {
        "count": len(values),
        "sum": sum(values),
        "mean": center,
        "min": min(values),
        "max": max(values),
        "anomalies": anomalies,
        "forecast": [],
        "method": "样本标准差阈值 2.5；等间隔时间序列采用线性趋势外推",
    }
    if dates and len(points) >= 5:
        steps = {(right[0] - left[0]).days for left, right in zip(points, points[1:])}
        if len(steps) == 1 and min(steps) > 0:
            step = next(iter(steps))
            fit = linear_regression(range(len(values)), values)
            summary["slope_per_step"] = fit.slope
            summary["forecast"] = [
                {
                    "date": (points[-1][0] + timedelta(days=step * index)).isoformat(),
                    "prediction": round(fit.intercept + fit.slope * (len(values) - 1 + index), 4),
                }
                for index in range(1, horizon + 1)
            ]
    return summary


def hybrid_query(settings, inputs, sql):
    if not 1 <= len(inputs) <= 4:
        raise DataAgentError("混合查询需要 1 至 4 个已保存结果。")
    names = [f"input_{i}" for i in range(1, len(inputs) + 1)]
    if any(item.get("truncated") for item in inputs):
        raise DataAgentError("参与混合查询的结果已截断，请先缩小范围。")
    catalog = Catalog(settings)
    for result in inputs:
        PolicyStore(catalog).check_source(result["source"])
    trace_id = uid("hybrid")
    day = now()[:10]
    reserve_query(catalog, trace_id, day, settings.query_daily_limit)
    frames = {
        name: pd.DataFrame(item["rows"], columns=item["columns"])
        for name, item in zip(names, inputs, strict=True)
    }
    result = execute_relations(catalog, frames, sql, trace_id, day)
    result["source"]["inputs"] = [r["source"] for r in inputs]
    PolicyStore(catalog).check_source(result["source"])
    catalog.event("hybrid_query", trace_id, {"estimated_rows": result["source"]["estimated_rows"]})
    return result


def execute_relations(catalog, frames, sql, trace_id, day):
    settings = catalog.settings
    normalized, _ = validate_sql(sql, frames)
    try:
        with closing(duckdb.connect(config=sandbox_config(settings))) as connection:
            for name, frame in frames.items():
                if not len(frame.columns):
                    raise DataAgentError("输入结果没有字段。")
                if frame.memory_usage(deep=True).sum() > 8_000_000:
                    raise DataAgentError("输入关系超过内存上限，请缩小读取范围。")
                connection.register(name, frame)
            timer = Timer(settings.query_timeout, connection.interrupt)
            timer.daemon = True
            timer.start()
            try:
                plan = explain_plan(connection, normalized)
                enforce_plan(plan.peak_rows, settings.query_max_estimated_rows)
                if risks := plan_risks(plan, settings):
                    raise DataAgentError("、".join(risks) + "；请先缩小或预聚合混合查询输入。")
                charge_plan(catalog, trace_id, plan, day)
                limit = reserve_cpu(catalog, trace_id, day)
                try:
                    output = execute_isolated(
                        settings, normalized, connection=connection, tables=frames, cpu_ms=limit
                    )
                except SandboxError as exc:
                    settle_cpu(catalog, trace_id, exc.cpu_ms, "stopped")
                    raise
                else:
                    settle_cpu(catalog, trace_id, output["cpu_ms"], "measured")
            finally:
                timer.cancel()
                timer.join()
    except (duckdb.Error, ValueError) as exc:
        raise DataAgentError("混合查询失败，请核对字段、类型和关联条件。") from exc
    source = {
        "trace_id": trace_id,
        "sql": normalized,
        "estimated_rows": plan.peak_rows,
        "estimated_scan_rows": plan.scan_rows,
        "operators": plan.operators,
    }
    source["cpu_ms"] = output.pop("cpu_ms")
    return output | {"source": source}
