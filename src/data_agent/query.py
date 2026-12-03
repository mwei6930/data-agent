import json
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from threading import Timer
from time import perf_counter
from typing import Literal

import duckdb
import sqlglot
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlglot import exp

from .access import PolicyStore, projected_asset
from .catalog import Catalog
from .catalog_sessions import catalog_operation, independent_operation
from .cohort_query import CohortRequest
from .common import DataAgentError, digest, dumps, now, uid
from .config import Settings
from .governed_semantics import GovernedSemantics, check_iso_dates, check_relationships
from .join_planner import JoinRequest, optimize_join_order
from .latency import timed
from .operational_logging import observed
from .pipeline import ALLOWED_TABLES, checked_path
from .query_diagnostics import historical_metric_check, historical_sql_check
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
from .query_reviews import ReviewRequired, enqueue_review
from .query_sandbox import SandboxError, execute_isolated
from .semantic import load_catalog
from .semantic_workspace import WorkspaceSemantics
from .sql_optimizer import search as optimize_sql


class MetricSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")
    metric: str = Field(min_length=1, max_length=80)
    group_by: list[Literal["order_date", "customer_state", "product_category_name"]] = Field(
        default_factory=list, max_length=3
    )
    start_date: str | None = None
    end_date: str | None = None
    state: str | None = Field(default=None, pattern=r"^[A-Za-z]{2}$")
    category: str | None = Field(default=None, max_length=100)

    @model_validator(mode="after")
    def validate_range(self):
        from datetime import date

        self.metric = load_catalog().metric(self.metric).id

        if self.start_date:
            date.fromisoformat(self.start_date)
        if self.end_date:
            date.fromisoformat(self.end_date)
        if self.start_date and self.end_date and self.start_date > self.end_date:
            raise ValueError("开始日期不能晚于结束日期。")
        if len(set(self.group_by)) != len(self.group_by):
            raise ValueError("分组字段不能重复。")
        return self


def quote(value):
    return "'" + str(value).replace("'", "''") + "'"


def metric_predicate(spec: MetricSpec, semantic=None):
    semantic = semantic or load_catalog()
    terms = [semantic.predicate]
    if spec.start_date:
        terms.append(f"order_date >= DATE {quote(spec.start_date)}")
    if spec.end_date:
        terms.append(f"order_date <= DATE {quote(spec.end_date)}")
    if spec.state:
        terms.append(f"customer_state={quote(spec.state.upper())}")
    if spec.category is not None:
        terms.append(f"product_category_name={quote(spec.category)}")
    return " AND ".join(terms)


def compile_metric(spec: MetricSpec, semantic=None, *, date_grain=None):
    semantic = semantic or load_catalog()
    if date_grain is not None and (
        date_grain not in ("year", "month", "day") or "order_date" not in spec.group_by
    ):
        raise DataAgentError("无效的日期分组粒度。")
    # The pipeline already uppercases state codes. Grouping by that expression also
    # avoids an inflated DuckDB estimate when SUM and COUNT(DISTINCT) are combined.
    expressions = {"customer_state": "upper(customer_state) AS customer_state"}
    if date_grain in ("year", "month"):
        expressions["order_date"] = (
            f"CAST(date_trunc('{date_grain}', order_date) AS DATE) AS order_date"
        )
    dimensions = ",".join(expressions.get(name, name) for name in spec.group_by)
    select = (
        (dimensions + "," if dimensions else "")
        + semantic.expression(spec.metric)
        + " AS "
        + spec.metric
    )
    sql = f"SELECT {select} FROM {semantic.source_table} WHERE {metric_predicate(spec, semantic)}"
    if dimensions:
        group = (
            ",".join(str(i) for i in range(1, len(spec.group_by) + 1))
            if any(name in expressions for name in spec.group_by)
            else dimensions
        )
        sql += f" GROUP BY {group} ORDER BY {group}"
    return sql


SAFE_ANONYMOUS_FUNCTIONS = {
    "isfinite",
    "strftime",
    "date_trunc",
    "date_part",
    "round",
    "ifnull",
    "nullif",
    "coalesce",
}
FORBIDDEN_NODES = {
    "Command",
    "Copy",
    "Attach",
    "Detach",
    "Pragma",
    "Set",
    "Create",
    "Insert",
    "Delete",
    "Update",
    "Merge",
    "Drop",
    "Alter",
    "Transaction",
    "Commit",
    "Rollback",
    "Into",
    "Lock",
}


def validate_sql(sql: str, allowed_tables=ALLOWED_TABLES):
    if not sql.strip() or len(sql) > 12000:
        raise DataAgentError("SQL 为空或超过 12000 字符上限。")
    try:
        parsed = sqlglot.parse(sql, read="duckdb")
    except sqlglot.errors.ParseError as exc:
        raise DataAgentError(f"SQL 解析失败：{exc}") from exc
    if len(parsed) != 1 or not isinstance(parsed[0], exp.Query):
        raise DataAgentError("仅允许单条 SELECT／WITH／UNION 查询。")
    tree = parsed[0]
    nodes = list(tree.walk())
    if len(nodes) > 1000:
        raise DataAgentError("SQL 过于复杂。")
    if any(type(n).__name__ in FORBIDDEN_NODES for n in nodes):
        raise DataAgentError("SQL 含有不允许的操作。")
    for cte in tree.find_all(exp.With):
        if cte.args.get("recursive"):
            raise DataAgentError("第一期不开放递归 CTE。")
    ctes = {cte.alias.lower() for cte in tree.find_all(exp.CTE)}
    for table in tree.find_all(exp.Table):
        if not isinstance(table.this, exp.Identifier) or table.db or table.catalog:
            raise DataAgentError("不允许表函数、外部文件或跨数据库访问。")
        if table.name.lower() not in set(allowed_tables) | ctes:
            raise DataAgentError(f"不允许访问表：{table.name}")
    for node in tree.find_all(exp.Anonymous):
        if node.name.lower() not in SAFE_ANONYMOUS_FUNCTIONS:
            raise DataAgentError(f"不允许函数：{node.name}")
    for join in tree.find_all(exp.Join):
        if (join.args.get("kind") or "").upper() == "CROSS":
            raise DataAgentError("第一期不开放 CROSS JOIN。")
        if not join.args.get("on") and not join.args.get("using"):
            raise DataAgentError("关联必须包含 ON 或 USING 条件。")
    return tree.sql(dialect="duckdb"), tree


class QueryService:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.catalog = Catalog(settings)

    @observed("query")
    @independent_operation
    def execute(
        self,
        *,
        dataset_id="olist",
        snapshot_id=None,
        sql=None,
        metric=None,
        semantic_revision=None,
        kpi=None,
        join=None,
        cohort=None,
    ):
        governed = None
        if any(item is not None for item in (kpi, join, cohort)):
            if (
                sql is not None
                or metric is not None
                or semantic_revision is not None
                or sum(item is not None for item in (kpi, join, cohort)) != 1
            ):
                raise DataAgentError("只能提供一种查询请求。")
            request = (JoinRequest.model_validate(join) if join is not None else
                       CohortRequest.model_validate(cohort) if cohort is not None else kpi)
            governed = GovernedSemantics(self.settings).plan(
                dataset_id, request, snapshot_id=snapshot_id
            )
        return self._execute(
            dataset_id=dataset_id,
            snapshot_id=snapshot_id,
            sql=sql,
            metric=metric,
            semantic_revision=semantic_revision,
            governed=governed,
        )

    @catalog_operation
    @timed("query.prepare")
    def _prepare(self, dataset_id, snapshot_id, sql, metric, semantic_revision, governed):
        semantic, revision, _, _ = (
            WorkspaceSemantics(self.settings).get(semantic_revision)
            if metric
            else (load_catalog(), "builtin", {}, [])
        )
        if isinstance(metric, dict) and metric.get("metric"):
            metric = metric | {"metric": semantic.metric(metric["metric"]).id}
        if not governed and (sql is None) == (metric is None):
            raise DataAgentError("请提供 SQL 或指标请求中的一种。")
        spec = (
            metric
            if isinstance(metric, MetricSpec)
            else MetricSpec.model_validate(metric)
            if metric
            else None
        )
        original = (
            governed.compiled.sql if governed else compile_metric(spec, semantic) if spec else sql
        )
        snapshot = (
            governed.bound.anchor
            if governed
            else self.catalog.snapshot(snapshot_id)
            if snapshot_id
            else self.catalog.latest(dataset_id)
        )
        if not snapshot:
            raise DataAgentError("尚无已发布数据，请先运行流水线。")
        if snapshot["dataset_id"] != dataset_id:
            raise DataAgentError("快照与当前数据集不匹配。")
        if spec and snapshot["metric_version"] != load_catalog().metric_version:
            raise DataAgentError("快照与当前指标定义版本不兼容，请使用匹配的语义目录。")
        allowed_tables = (
            tuple(governed.used)
            if governed
            else ("asset_data",)
            if snapshot["metric_version"] == "managed_v1"
            else ALLOWED_TABLES
        )
        access = (
            PolicyStore(self.catalog).authorize(dataset_id)
            if not governed and snapshot["metric_version"] == "managed_v1"
            else None
        )
        return semantic, revision, spec, original, snapshot, allowed_tables, access

    def _execute(
        self,
        *,
        dataset_id,
        snapshot_id=None,
        sql=None,
        metric=None,
        semantic_revision=None,
        reviewed=False,
        governed=None,
    ):
        semantic, revision, spec, original, snapshot, allowed_tables, access = self._prepare(
            dataset_id, snapshot_id, sql, metric, semantic_revision, governed)
        stack = ExitStack()
        query_id = uid("query")
        start = perf_counter()
        con, timer = None, None
        normalized, columns, rows, lineage, error = None, [], [], {}, None
        truncated = False
        status = "failed"
        estimated_rows, operators, reused, cache_key = None, [], None, None
        instant = datetime.now(timezone.utc)
        reserved = False
        join_plan = None
        rewrite = None
        risks = []
        worker_cpu = None
        try:
            normalized, _ = validate_sql(original, allowed_tables)
            reserve_query(
                self.catalog, query_id, instant.date().isoformat(), self.settings.query_daily_limit
            )
            reserved = True
            cache_key = digest(
                dumps([snapshot["snapshot_id"], normalized, self.settings.max_rows]).encode()
            )
            cached = []
            if spec and self.settings.query_cache_ttl > 0:
                cutoff = (instant - timedelta(seconds=self.settings.query_cache_ttl)).isoformat()
                cached = self.catalog.select(
                    """SELECT q.query_id,columns_json,rows_json,truncated
                       FROM queries q JOIN query_execution e USING(query_id)
                       WHERE e.cache_key=? AND q.status='succeeded' AND e.reused_query_id IS NULL
                         AND q.created_at>=? ORDER BY q.created_at DESC LIMIT 1""",
                    [cache_key, cutoff],
                )
            if governed:
                con = stack.enter_context(governed.bound.connect(self.settings, governed.used))
            elif access and access.grant:
                table = projected_asset(self.settings, snapshot, access.grant)
                con = duckdb.connect(config=sandbox_config(self.settings))
                con.register("asset_data", table)
            else:
                con = duckdb.connect(
                    str(checked_path(self.settings, snapshot["relative_path"])),
                    read_only=True,
                    config=sandbox_config(self.settings),
                )
            deadline = perf_counter() + self.settings.query_timeout
            timer = Timer(self.settings.query_timeout, con.interrupt)
            timer.daemon = True
            timer.start()
            if governed and isinstance(governed.request, JoinRequest):
                optimized, join_plan = optimize_join_order(
                    con, governed.request, governed.compiled.edges, governed.definition["join_kind"]
                )
                normalized, _ = validate_sql(optimized, allowed_tables)
            plan = explain_plan(con, normalized)
            if not spec and not reviewed:
                normalized, plan, rewrite = optimize_sql(con, normalized, plan)
                normalized, _ = validate_sql(normalized, allowed_tables)
            estimated_rows, operators = plan.peak_rows, plan.operators
            enforce_plan(estimated_rows, self.settings.query_max_estimated_rows)
            threshold = self.settings.query_review_estimated_rows
            risks = plan_risks(plan, self.settings)
            if threshold and self.settings.trust_approval:
                from .trust import Trust

                if Trust(self.settings).needs_additional_review() and estimated_rows > max(1, threshold // 2):
                    risks.append("低信任分账号的查询规模达到附加复核阈值")
            if plan.cartesian and not self.settings.team_mode:
                raise DataAgentError("计划包含笛卡尔积；请明确关联键。")
            if (
                self.settings.team_mode
                and not reviewed
                and (risks or (threshold and not spec and estimated_rows >= threshold))
            ):
                raise ReviewRequired(
                    "、".join(risks or ["预计处理行数达到审批阈值"]) + "。请在工作区审计查看申请。"
                )
            charge_plan(
                self.catalog, query_id, plan, instant.date().isoformat(), reused=bool(cached)
            )
            if governed:
                check_relationships(con, governed.compiled.edges)
                if governed.compiled.text_date:
                    check_iso_dates(con, governed.compiled.text_date)
            if cached:
                hit = cached[0]
                reused = hit["query_id"]
                columns = json.loads(hit["columns_json"])
                rows = json.loads(hit["rows_json"])
                truncated = hit["truncated"]
            else:
                limit = reserve_cpu(self.catalog, query_id, instant.date().isoformat())
                projected = (governed and governed.bound.managed) or (access and access.grant)
                try:
                    data = execute_isolated(
                        self.settings,
                        normalized,
                        path=None
                        if projected
                        else checked_path(self.settings, snapshot["relative_path"]),
                        connection=con if projected else None,
                        tables=allowed_tables if projected else (),
                        cpu_ms=limit,
                        timeout=deadline - perf_counter(),
                    )
                    worker_cpu = data["cpu_ms"]
                    columns, rows, truncated = data["columns"], data["rows"], data["truncated"]
                except SandboxError as exc:
                    worker_cpu = exc.cpu_ms
                    settle_cpu(self.catalog, query_id, worker_cpu, "stopped")
                    raise
                except Exception:
                    settle_cpu(self.catalog, query_id, None, "stopped")
                    raise
                else:
                    settle_cpu(self.catalog, query_id, worker_cpu, "measured")
            from .lineage import analyze_sql

            lineage = analyze_sql(con, normalized, query_id, allowed_tables)
            status = "succeeded"
        except ReviewRequired as exc:
            status, error = "awaiting_approval", str(exc)
        except Exception as exc:
            error = str(exc)[:1800]
        finally:
            if timer:
                timer.cancel()
                timer.join()
            if governed:
                stack.close()
            elif con:
                con.close()
        duration = round((perf_counter() - start) * 1000, 2)
        context = spec.model_dump() if spec else {}
        if access:
            context["_access"] = [access.stamp]
        if governed:
            context["_governed"] = governed.trace()
            context["_access"] = governed.bound.stamps
        if join_plan:
            context["_join_plan"] = join_plan
        if rewrite:
            context["_rewrite"] = rewrite
        if risks:
            context["_plan_risks"] = risks
        if worker_cpu is not None:
            context["_cpu_ms"] = worker_cpu
        if spec:
            context["_semantic"] = {
                "catalog_version": semantic.catalog_version,
                "catalog_hash": semantic.fingerprint,
                "revision": revision,
                "metric_version": semantic.metric_version,
                "skill_id": semantic.skill_for(spec.metric).id,
                "definition": semantic.metric(spec.metric).model_dump(),
            }
        with self.catalog.connect() as ledger:
            ledger.execute("BEGIN")
            if status == "succeeded" and spec and rows and not truncated:
                history = historical_metric_check(
                    ledger,
                    self.settings.actor,
                    snapshot,
                    normalized,
                    semantic.fingerprint,
                    spec,
                    rows,
                )
                if history is not None:
                    context["_history_check"] = history
            elif status == "succeeded" and not truncated:
                history = historical_sql_check(
                    ledger, self.settings.actor, snapshot, normalized, context, rows, columns
                )
                if history is not None:
                    context["_history_check"] = history
            ledger.execute(
                "INSERT INTO queries VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                [
                    query_id,
                    dataset_id,
                    snapshot["snapshot_id"],
                    now(),
                    original,
                    normalized,
                    status,
                    duration,
                    dumps(columns),
                    dumps(rows),
                    dumps(lineage),
                    dumps(context),
                    truncated,
                    error,
                ],
            )
            if reserved:
                ledger.execute(
                    """UPDATE query_execution SET cache_key=?,reused_query_id=?,estimated_rows=?,
                       plan_json=? WHERE query_id=?""",
                    [cache_key, reused, estimated_rows, dumps(operators), query_id],
                )
            if status == "awaiting_approval":
                enqueue_review(ledger, self.settings, query_id, instant)
            self.catalog.event("query", query_id, {"status": status}, connection=ledger)
            ledger.execute("COMMIT")
        return self.get(query_id)

    @catalog_operation
    @timed("query.get")
    def get(self, query_id):
        values = self.catalog.select("SELECT * FROM queries WHERE query_id=?", [query_id])
        if not values:
            raise DataAgentError("查询记录不存在。")
        row = values[0]
        row["context"] = json.loads(row.pop("context_json"))
        PolicyStore(self.catalog).check_query(row["dataset_id"], row["context"])
        for column in ("columns", "rows", "lineage"):
            row[column] = json.loads(row.pop(column + "_json"))
        row["metric_version"] = self.catalog.snapshot(row["snapshot_id"])["metric_version"]
        execution = self.catalog.select(
            """SELECT e.actor,reused_query_id,estimated_rows,plan_json,c.scan_rows,c.estimated_micros
               FROM query_execution e LEFT JOIN query_plan_charges c USING(query_id) WHERE query_id=?""",
            [query_id],
        )
        if execution:
            row["execution"] = execution[0]
            row["execution"]["operators"] = json.loads(row["execution"].pop("plan_json") or "[]")
        return row

    def drill(self, query_id, page=0, page_size=50, group_filters=None):
        query = self.get(query_id)
        if query["status"] != "succeeded" or not query["context"].get("metric"):
            raise DataAgentError("源记录钻取仅开放给三个核心指标模板的成功查询。")
        if not 0 <= page <= 100000 or not 1 <= page_size <= 200:
            raise DataAgentError("分页参数超出范围。")
        spec = MetricSpec.model_validate(
            {k: v for k, v in query["context"].items() if k in MetricSpec.model_fields}
        )
        if query["metric_version"] != load_catalog().metric_version:
            raise DataAgentError("历史查询的指标定义版本与当前目录不兼容。")
        terms = [metric_predicate(spec)]
        for field, value in (group_filters or {}).items():
            if field not in spec.group_by:
                raise DataAgentError("仅允许按本查询的分组维度进一步钻取。")
            terms.append(f"{field}={quote(value)}")
        sql = (
            "SELECT order_id,order_item_id,order_date,customer_state,product_category_name,"
            "price,freight_value,_source_record_id,_source_file_sha256,_source_row,"
            "_source_batch_id,order_source_record_id,customer_source_record_id,product_source_record_id "
            "FROM fact_order_items WHERE "
            + " AND ".join(terms)
            + f" ORDER BY order_id,order_item_id LIMIT {page_size + 1} OFFSET {page * page_size}"
        )
        result = self.execute(
            dataset_id=query["dataset_id"], snapshot_id=query["snapshot_id"], sql=sql
        )
        return {
            "query_id": query_id,
            "detail_query_id": result["query_id"],
            "snapshot_id": query["snapshot_id"],
            "rows": result["rows"][:page_size],
            "has_next": len(result["rows"]) > page_size,
            "page": page,
            "status": result["status"],
            "error": result["error"],
        }

    def source_record(self, file_sha256, row_number):
        import hashlib
        import re

        import pandas as pd

        if not re.fullmatch(r"[a-f0-9]{64}", file_sha256) or not 1 <= row_number <= 10_000_000:
            raise DataAgentError("无效源记录标识。")
        path = checked_path(self.settings,f"raw/{file_sha256}.csv")
        if not path.exists() or hashlib.sha256(path.read_bytes()).hexdigest() != file_sha256:
            raise DataAgentError("原始文件不可用或校验失败。")
        for chunk in pd.read_csv(path, dtype=str, keep_default_na=False, chunksize=10000):
            if row_number - 1 in chunk.index:
                return chunk.loc[row_number - 1].to_dict()
        raise DataAgentError("源记录行号不存在。")
