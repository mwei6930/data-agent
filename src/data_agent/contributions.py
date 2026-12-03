import json
from collections import defaultdict
from datetime import date
from fractions import Fraction
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from .access import PolicyStore
from .catalog import Catalog
from .common import DataAgentError, dumps, now, uid
from .query import QueryService, quote
from .semantic import load_catalog
from .semantic_workspace import WorkspaceSemantics

DIMENSIONS = ("customer_state", "product_category_name")
VALUE_COLUMNS = ("baseline", "current", "change", "contribution_pct")
DETAIL_COLUMNS = [*DIMENSIONS, *VALUE_COLUMNS, "within_state_pct", "within_category_pct"]
METHODS = {
    "merchandise_amount": "以各组的已送达商品金额计算贡献。",
    "order_count": "每单归给金额最高的品类，同额时按品类名排序。地区订单数仍为去重订单数。",
    "average_order_value": "各组对整体客单价的组成额等于组内金额除以当期全局去重订单数。",
}


class ContributionSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")
    metric: Literal["merchandise_amount", "order_count", "average_order_value"]
    baseline_start: date
    baseline_end: date
    current_start: date
    current_end: date
    state: str | None = Field(default=None, pattern=r"^[A-Za-z]{2}$")
    category: str | None = Field(default=None, max_length=100)

    @model_validator(mode="after")
    def ordered_periods(self):
        if not self.baseline_start <= self.baseline_end < self.current_start <= self.current_end:
            raise ValueError("请选择时间顺序正确、互不重叠的基期和对比期。")
        return self


def published_months(manifest, start, end):
    available = {batch["period"] for batch in manifest.get("inputs", [])}
    first = start.year * 12 + start.month - 1
    last = end.year * 12 + end.month - 1
    for month_index in range(first, last + 1):
        year, month = divmod(month_index, 12)
        if f"{year:04d}-{month + 1:02d}" not in available:
            raise DataAgentError(f"{year:04d}-{month + 1:02d} 尚未发布，请缩小日期区间。")


def compile_contribution(spec, semantic):
    baseline = (
        f"order_date BETWEEN DATE {quote(spec.baseline_start)} AND DATE {quote(spec.baseline_end)}"
    )
    current = (
        f"order_date BETWEEN DATE {quote(spec.current_start)} AND DATE {quote(spec.current_end)}"
    )
    amount = semantic.metric("merchandise_amount").column
    order = semantic.metric("order_count").column
    scope = ""
    if spec.state:
        scope += f" AND customer_state={quote(spec.state.upper())}"
    if spec.category is not None:
        scope += f" AND product_category_name={quote(spec.category)}"
    # Pack the category leaves into one row per state and period to fit the query row budget.
    return f"""
        WITH order_categories AS (
            SELECT CASE WHEN {baseline} THEN 'baseline' ELSE 'current' END AS phase,
                {order}, customer_state, product_category_name, SUM({amount}) AS amount
            FROM {semantic.source_table}
            WHERE ({semantic.predicate}) AND ({baseline} OR {current}) {scope}
            GROUP BY phase, {order}, customer_state, product_category_name
        ), ranked AS (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY phase, {order}
                ORDER BY amount DESC, product_category_name, customer_state
            ) AS category_rank
            FROM order_categories
        ), leaves AS (
            SELECT phase, customer_state, product_category_name, SUM(amount) AS amount,
                COUNT(*) FILTER (WHERE category_rank = 1) AS order_count
            FROM ranked
            GROUP BY phase, customer_state, product_category_name
        )
        SELECT phase, customer_state,
            LIST(product_category_name ORDER BY product_category_name) AS categories,
            LIST(amount ORDER BY product_category_name) AS amounts,
            LIST(order_count ORDER BY product_category_name) AS order_counts
        FROM leaves
        GROUP BY phase, customer_state
        ORDER BY phase, customer_state
    """


def share(delta, total):
    return float(100 * delta / total) if total else None


def measures(baseline, current, total_change):
    change = current - baseline
    return {
        "baseline": float(baseline),
        "current": float(current),
        "change": float(change),
        "contribution_pct": share(change, total_change),
    }


def sort_drivers(rows, *columns):
    return sorted(rows, key=lambda row: (-abs(row["change"]), *(row[col] for col in columns)))


def decompose(query_rows, metric):
    phases = {"baseline": {}, "current": {}}
    for row in query_rows:
        state = row["customer_state"] or "unknown"
        for category, amount, orders in zip(
            row["categories"], row["amounts"], row["order_counts"], strict=True
        ):
            phases[row["phase"]][state, category] = Fraction(amount), orders

    baseline, current = phases["baseline"], phases["current"]
    keys = baseline.keys() | current.keys()
    if not keys:
        raise DataAgentError("两个期间均没有符合指标口径的订单。")
    baseline_orders = sum(orders for _, orders in baseline.values())
    current_orders = sum(orders for _, orders in current.values())
    if metric == "average_order_value" and not (baseline_orders and current_orders):
        raise DataAgentError("两期都需要有已送达订单，才能分解客单价变化。")

    components = {}
    regions = defaultdict(lambda: (Fraction(0), Fraction(0)))
    categories = defaultdict(lambda: (Fraction(0), Fraction(0)))
    for state, category in keys:
        before_amount, before_orders = baseline.get((state, category), (Fraction(0), 0))
        after_amount, after_orders = current.get((state, category), (Fraction(0), 0))
        if metric == "order_count":
            before, after = Fraction(before_orders), Fraction(after_orders)
        elif metric == "average_order_value":
            before, after = before_amount / baseline_orders, after_amount / current_orders
        else:
            before, after = before_amount, after_amount
        components[state, category] = before, after
        previous, following = regions[state]
        regions[state] = previous + before, following + after
        previous, following = categories[category]
        categories[category] = previous + before, following + after

    before_total = sum(before for before, _ in regions.values())
    after_total = sum(after for _, after in regions.values())
    total_change = after_total - before_total
    total = measures(before_total, after_total, total_change) | {
        "change_pct": share(total_change, before_total),
        "baseline_orders": baseline_orders,
        "current_orders": current_orders,
    }
    groups = {
        dimension: sort_drivers(
            [
                {dimension: name, **measures(*values, total_change)}
                for name, values in parts.items()
            ],
            dimension,
        )
        for dimension, parts in zip(DIMENSIONS, (regions, categories), strict=True)
    }
    details = []
    for (state, category), (before, after) in components.items():
        region_before, region_after = regions[state]
        category_before, category_after = categories[category]
        details.append(
            {
                "customer_state": state,
                "product_category_name": category,
                **measures(before, after, total_change),
                "within_state_pct": share(after - before, region_after - region_before),
                "within_category_pct": share(after - before, category_after - category_before),
            }
        )
    return total, groups, sort_drivers(details, *DIMENSIONS)


class ContributionService:
    def __init__(self, settings):
        self.settings = settings
        self.catalog = Catalog(settings)
        self.policies = PolicyStore(self.catalog)

    def run(self, dataset_id, snapshot_id, spec, *, semantic_revision=None):
        snapshot = self.catalog.snapshot(snapshot_id)
        semantic, revision, _, _ = WorkspaceSemantics(self.settings).get(semantic_revision)
        if (
            snapshot["dataset_id"] != dataset_id
            or snapshot["metric_version"] != load_catalog().metric_version
        ):
            raise DataAgentError("请选择与当前 Olist 指标口径匹配的已发布快照。")
        manifest = json.loads(snapshot["manifest_json"])
        earliest, latest = (date.fromisoformat(day) for day in manifest["coverage"])
        if not earliest <= spec.baseline_start <= spec.current_end <= latest:
            raise DataAgentError(f"日期超出快照覆盖范围 {earliest} 至 {latest}。")
        published_months(manifest, spec.baseline_start, spec.baseline_end)
        published_months(manifest, spec.current_start, spec.current_end)
        query = QueryService(self.settings).execute(
            dataset_id=dataset_id, snapshot_id=snapshot_id, sql=compile_contribution(spec, semantic)
        )
        if query["status"] != "succeeded":
            raise DataAgentError(query["error"] or "贡献分解查询失败。")
        if query["truncated"]:
            raise DataAgentError("贡献分解需要完整分组，查询结果超出行数上限。")
        totals, groups, rows = decompose(query["rows"], spec.metric)
        run_id = uid("contrib")
        definition = semantic.metric(spec.metric)
        source = {
            "kind": "change_drivers",
            "owner": self.settings.actor,
            "run_id": run_id,
            "dataset_id": dataset_id,
            "snapshot_id": snapshot_id,
            "spec": spec.model_dump(mode="json"),
            "method_version": "change_drivers_v1",
            "metric_label": definition.label,
            "metric_version": semantic.metric_version,
            "semantic_revision": revision,
            "unit": definition.unit,
            "summary": totals,
            "method": METHODS[spec.metric],
            "input": {
                "query_id": query["query_id"],
                "snapshot_id": snapshot_id,
                "sql": query["normalized_sql"],
                "access": query["context"].get("_access", []),
            },
        }
        self.policies.check_source(source)
        result = {
            "columns": DETAIL_COLUMNS,
            "rows": rows,
            "truncated": False,
            "source": source,
            "groups": groups,
        }
        with self.catalog.connect() as ledger:
            ledger.execute("BEGIN")
            ledger.execute(
                "INSERT INTO contribution_runs VALUES (?,?,?,?,?)",
                [run_id, self.settings.actor, now(), dumps(source), dumps(result)],
            )
            self.catalog.event(
                "change_drivers", run_id, {"input_id": query["query_id"]}, connection=ledger
            )
            ledger.execute("COMMIT")
        return self.get(run_id)

    def get(self, run_id):
        rows = self.catalog.select(
            "SELECT result_json FROM contribution_runs WHERE run_id=? AND actor=?",
            [run_id, self.settings.actor],
        )
        if not rows:
            raise DataAgentError("当前账号无法查看此变化贡献结果。")
        result = json.loads(rows[0]["result_json"])
        self.policies.check_source(result["source"])
        return result
