"""Bounded, evidence-first change investigations over a pinned Olist snapshot.

The model chooses the business question; a deterministic LangGraph executes the
checks. Persisted query receipts make completed steps reusable after interruption.
No model-generated SQL, causal inference, or automatic approval is involved.
"""

import json
import math
import re
from contextlib import nullcontext
from datetime import date
from fractions import Fraction

from filelock import Timeout
from langgraph.graph import END, START, StateGraph
from pydantic import Field, model_validator

from .access import PolicyStore
from .catalog import Catalog
from .common import DataAgentError, dumps, now, uid
from .contributions import (
    DIMENSIONS,
    METHODS,
    ContributionSpec,
    compile_contribution,
    decompose,
    published_months,
)
from .identity import require_role
from .object_access import ObjectAccess
from .postgres_store import BackendUnavailable, workspace_lock
from .query import QueryService, quote
from .query_reviews import QueryReviews
from .semantic import load_catalog
from .semantic_model import Scalar
from .semantic_workspace import WorkspaceSemantics
from .task_queue import LeaseLost, TaskFailure

STAGES = ("quality", "comparison", "dimensions", "hypotheses", "report")
LABELS = dict(
    zip(STAGES, ("数据质量", "两期指标核对", "地区与品类下钻", "假设验证", "证据报告"), strict=True)
)
METRICS = ("merchandise_amount", "order_count", "average_order_value")
DIM_LABELS = {"customer_state": "地区", "product_category_name": "品类"}
LIMITATIONS = [
    "贡献、因素分解和分组复核属于描述性核算，不能证明因果关系；未执行统计显著性检验。",
    "Olist 为按购买日期归属的历史最终状态快照，不能还原当时的订单状态、发货或取消时点。",
    "快照检查不能证明上游业务系统没有漏数；无订单的日期不直接视为缺失或补零。",
    "未接入流量、促销、价格历史、退款或实验数据，相关解释需要补充证据。",
]


class InvestigationSpec(ContributionSpec):
    metric: str = Field(pattern=r"^[a-z][a-z0-9_]{0,62}$")
    profile_id: str | None = Field(default=None, pattern=r"^[a-z][a-z0-9_]{0,62}$")
    filters: dict[str, Scalar] = Field(default_factory=dict, max_length=4)
    max_drivers: int = Field(default=3, ge=1, le=3)

    @model_validator(mode="after")
    def bounded_windows(self):
        if any(
            isinstance(value, float) and not math.isfinite(value) for value in self.filters.values()
        ):
            raise ValueError("调查筛选不允许非有限数值。")
        if any((end - start).days >= 366 for start, end in periods(self)):
            raise ValueError("每个调查期间最多 366 天，请缩小范围。")
        return self


def periods(spec):
    return ((spec.baseline_start, spec.baseline_end), (spec.current_start, spec.current_end))


def scope_sql(spec, *, orders=False):
    terms = []
    if spec.state:
        terms.append(f"customer_state={quote(spec.state.upper())}")
    if spec.category is not None:
        if orders:
            terms.append(
                "order_id IN (SELECT order_id FROM fact_order_items WHERE "
                f"product_category_name={quote(spec.category)})"
            )
        else:
            terms.append(f"product_category_name={quote(spec.category)}")
    return " AND ".join(terms) or "TRUE"


def phase_sql(spec):
    start, end = periods(spec)[0]
    return f"CASE WHEN order_date BETWEEN DATE {quote(start)} AND DATE {quote(end)} THEN 'baseline' ELSE 'current' END"


def windows_sql(spec):
    return (
        "("
        + " OR ".join(
            f"order_date BETWEEN DATE {quote(start)} AND DATE {quote(end)}"
            for start, end in periods(spec)
        )
        + ")"
    )


def quality_sql(spec, table):
    orders = table == "fact_orders"
    fields = (
        "COUNT(*)-COUNT(DISTINCT order_id) AS duplicate_keys, "
        "COUNT(*) FILTER (WHERE order_status='delivered' AND item_count=0) AS missing_members, "
        "0 AS invalid_money, 0 AS unknown_category"
        if orders
        else "COUNT(*)-COUNT(DISTINCT (order_id,order_item_id)) AS duplicate_keys, "
        "0 AS missing_members, "
        "COUNT(*) FILTER (WHERE price IS NULL OR price<0 OR freight_value IS NULL OR freight_value<0) AS invalid_money, "
        "COUNT(*) FILTER (WHERE product_category_name IS NULL OR product_category_name IN ('','unknown')) AS unknown_category"
    )
    return f"""SELECT {phase_sql(spec)} AS phase, COUNT(*) AS records,
        COUNT(DISTINCT order_date) AS observed_days, MIN(order_date) AS first_day,
        MAX(order_date) AS last_day, {fields},
        COUNT(*) FILTER (WHERE customer_state IS NULL OR customer_state='') AS unknown_state
        FROM {table} WHERE {windows_sql(spec)} AND ({scope_sql(spec, orders=orders)})
        GROUP BY phase ORDER BY phase"""


def factor_effects(baseline, current):
    """Symmetric two-factor identity, calculated before any AOV rounding."""
    nb, nc = baseline["order_count"], current["order_count"]
    if not nb or not nc:
        return {
            "status": "not_testable",
            "reason": "两期都需要有已送达订单，才能分解订单量与客单价。",
        }
    ab = Fraction(str(baseline["merchandise_amount"])) / nb
    ac = Fraction(str(current["merchandise_amount"])) / nc
    volume = (nc - nb) * (ab + ac) / 2
    value = (ac - ab) * (nb + nc) / 2
    delta = Fraction(str(current["merchandise_amount"])) - Fraction(
        str(baseline["merchandise_amount"])
    )
    return {
        "status": "supported" if volume + value == delta else "refuted",
        "test_kind": "accounting_identity",
        "volume_effect": float(volume),
        "value_effect": float(value),
        "amount_change": float(delta),
        "residual": float(delta - volume - value),
        "method": "订单量因素=(Nc-Nb)×(Ab+Ac)/2；客单价因素=(Ac-Ab)×(Nb+Nc)/2；A 使用未舍入金额/订单数。",
    }


def verify_driver(expected, observed, total_change):
    # Money is exact to cents, while AOV components are rational values.
    reconciled = all(
        abs(float(expected[key]) - float(observed[key])) <= 1e-7
        for key in ("baseline", "current", "change")
    )
    aligned = expected["change"] * total_change > 0
    return {
        "status": "supported"
        if reconciled and aligned
        else "refuted"
        if reconciled and total_change
        else "inconclusive",
        "reconciled": reconciled,
        "interpretation": "同向拉动"
        if aligned
        else "反向抵消"
        if total_change
        else "净变化为零，存在组间抵消",
    }


class _Pause(Exception):
    pass


class InvestigationService:
    def __init__(self, settings):
        self.settings = settings
        self.catalog = Catalog(settings)
        self.access = ObjectAccess(self.catalog)
        self.policies = PolicyStore(self.catalog)
        self._before_commit = lambda: None
        self._commit_fence = nullcontext

    def start(self, dataset_id, spec, *, snapshot_id=None, semantic_revision=None):
        require_role(self.settings, "admin", "analyst")
        self.policies.authorize(dataset_id)
        snapshot = (
            self.catalog.snapshot(snapshot_id) if snapshot_id else self.catalog.latest(dataset_id)
        )
        from .investigation_rules import RuleStore

        configured = RuleStore(self.settings).active(dataset_id, spec.profile_id)
        if spec.profile_id and not configured:
            raise DataAgentError("没有已发布的对应调查规则。")
        rule_state = {}
        if configured:
            profile, revision = configured
            if not snapshot:
                raise DataAgentError("请先发布调查数据快照。")
            catalog_revision = RuleStore(self.settings).validate_source(profile, snapshot)
            if (
                spec.metric not in profile.metrics
                or not set(spec.filters) <= profile.dimensions.keys()
            ):
                raise DataAgentError("调查指标或筛选维度不在已发布规则中。")
            if spec.state or spec.category:
                filters = dict(spec.filters)
                for value, key in (
                    (spec.state.upper() if spec.state else None, "customer_state"),
                    (spec.category, "product_category_name"),
                ):
                    if value is not None:
                        if (
                            key not in profile.dimensions
                            or key in filters
                            and filters[key] != value
                        ):
                            raise DataAgentError(
                                "旧版筛选与当前调查规则不兼容或条件冲突，请使用 filters。"
                            )
                        filters[key] = value
                spec = spec.model_copy(update={"filters": filters, "state": None, "category": None})
            manifest = json.loads(snapshot["manifest_json"])
            coverage = profile.coverage or tuple(map(date.fromisoformat, manifest["coverage"]))
            if not coverage[0] <= spec.baseline_start <= spec.current_end <= coverage[1]:
                raise DataAgentError(f"日期超出调查规则覆盖范围 {coverage[0]} 至 {coverage[1]}。")
            if manifest.get("inputs") and all("period" in batch for batch in manifest["inputs"]):
                for start, end in periods(spec):
                    published_months(manifest, start, end)
            rule_state = {
                "engine": "configured_v1",
                "method_version": "configured_investigation_v1",
                "rule_profile": profile.model_dump(mode="json"),
                "rule_revision": revision,
                "catalog_semantic_revision": catalog_revision,
            }
            metric_label, metric_version = profile.metrics[spec.metric].label, "configured_v1"
        else:
            metric_label = metric_version = None
        if not configured:
            return self._start_legacy(
                dataset_id, spec, snapshot, semantic_revision=semantic_revision
            )
        return self._create(
            dataset_id, snapshot, spec, revision, metric_version, metric_label, rule_state
        )

    def _start_legacy(self, dataset_id, spec, snapshot, *, semantic_revision=None):
        if (
            not snapshot
            or snapshot["dataset_id"] != dataset_id
            or snapshot["metric_version"] != load_catalog().metric_version
        ):
            raise DataAgentError("变化调查仅支持已发布、与 Olist 固定口径匹配的快照。")
        semantic, revision, _, _ = WorkspaceSemantics(self.settings).get(semantic_revision)
        # The factor and allocation rules below require these specific definitions.
        original = load_catalog()
        for name in METRICS:
            if semantic.metric(name).model_dump(
                exclude={"label", "description", "aliases", "examples"}
            ) != original.metric(name).model_dump(
                exclude={"label", "description", "aliases", "examples"}
            ):
                raise DataAgentError("当前核心指标已改变计算定义，需适配调查核算规则后再执行。")
        manifest = json.loads(snapshot["manifest_json"])
        first, last = map(date.fromisoformat, manifest["coverage"])
        if not first <= spec.baseline_start <= spec.current_end <= last:
            raise DataAgentError(f"日期超出快照覆盖范围 {first} 至 {last}。")
        for start, end in periods(spec):
            published_months(manifest, start, end)
        if spec.filters:
            raise DataAgentError("旧版调查不接受配置维度筛选，请先发布调查规则。")
        return self._create(
            dataset_id,
            snapshot,
            spec,
            revision,
            semantic.metric_version,
            semantic.metric(spec.metric).label,
            {},
        )

    def _create(
        self, dataset_id, snapshot, spec, revision, metric_version, metric_label, rule_state
    ):
        run_id = uid("invest")
        state = {
            "run_id": run_id,
            "dataset_id": dataset_id,
            "snapshot_id": snapshot["snapshot_id"],
            "semantic_revision": revision,
            "metric_version": metric_version,
            "metric_label": metric_label,
            "spec": spec.model_dump(mode="json"),
            "status": "pending",
            "stage": "quality",
            "steps": {},
            "queries": {},
            "query_ids": [],
            "error": None,
            "created_at": now(),
            "method_version": "olist_investigation_v1",
        } | rule_state
        with self.catalog.connect() as con:
            con.execute("BEGIN")
            con.execute(
                "INSERT INTO investigation_runs VALUES (?,?,?,?,?,?)",
                [
                    run_id,
                    self.settings.actor,
                    state["created_at"],
                    now(),
                    state["status"],
                    dumps(state),
                ],
            )
            self.access.register(con, run_id, "investigation")
            self.catalog.event(
                "investigation_created",
                run_id,
                {"snapshot_id": snapshot["snapshot_id"]},
                connection=con,
            )
            con.execute("COMMIT")
        return state

    def get(self, run_id):
        if not re.fullmatch(r"invest_[a-f0-9]{20}", run_id):
            raise DataAgentError("调查标识无效。")
        self.access.require(run_id)
        rows = self.catalog.select(
            "SELECT state_json FROM investigation_runs WHERE run_id=?", [run_id]
        )
        if not rows:
            raise DataAgentError("调查不存在。")
        state = json.loads(rows[0]["state_json"])
        self.policies.authorize(state["dataset_id"])
        # A receipt may appear in multiple findings. Recheck each original query
        # once, using a single catalog read, instead of traversing duplicate copies.
        ids = state["query_ids"]
        if ids:
            placeholders = ",".join("?" for _ in ids)
            queries = self.catalog.select(
                f"SELECT query_id,dataset_id,context_json FROM queries WHERE query_id IN ({placeholders})",
                ids,
            )
            if len(queries) != len(ids):
                raise DataAgentError("调查证据记录缺失，不能读取该结果。")
            rules = self.policies.rules()
            for query in queries:
                self.policies.check_query(
                    query["dataset_id"], json.loads(query["context_json"]), rules=rules
                )
        return state

    def list(self, dataset_id=None):
        visible = []
        for row in self.catalog.select(
            "SELECT run_id FROM investigation_runs ORDER BY created_at DESC LIMIT 100"
        ):
            if not self.access.visible(row["run_id"]):
                continue
            try:
                state = self.get(row["run_id"])
                if dataset_id is None or state["dataset_id"] == dataset_id:
                    visible.append(
                        {
                            k: state[k]
                            for k in (
                                "run_id",
                                "created_at",
                                "status",
                                "stage",
                                "spec",
                                "metric_label",
                            )
                        }
                    )
            except DataAgentError:
                continue
        return visible

    def _save(self, state):
        self.access.require(state["run_id"], write=True)
        with self.catalog.connect() as con:
            con.execute("BEGIN")
            con.execute(
                "UPDATE investigation_runs SET updated_at=?,status=?,state_json=? WHERE run_id=?",
                [now(), state["status"], dumps(state), state["run_id"]],
            )
            if state["status"] == "completed":
                self.catalog.event(
                    "investigation_completed",
                    state["run_id"],
                    {"evidence_queries": len(state["steps"]["report"]["source"]["inputs"])},
                    connection=con,
                )
            with self._commit_fence():
                self._before_commit()
                con.execute("COMMIT")

    def run(
        self, run_id, *, retry_failed=False, task_id=None, before_commit=None, commit_fence=None
    ):
        self.access.require(run_id, write=True)
        self.get(run_id)  # Validate the identifier and historical access before acquiring a lock.
        try:
            with workspace_lock(self.settings, f".{run_id}.lock", timeout=0):
                from .investigation_tasks import linked_job
                from .task_queue import TaskQueue

                job = linked_job(TaskQueue(self.settings), run_id, active=True)
                if job and job["job_id"] != task_id:
                    raise DataAgentError("调查已由后台任务接管，请在调查页查看或取消任务。")
                state = self.get(run_id)
                if state.get("engine") == "configured_v1":
                    from .investigation_rules import InvestigationProfile, RuleStore

                    RuleStore(self.settings).validate_source(
                        InvestigationProfile.model_validate(state["rule_profile"]),
                        self.catalog.snapshot(state["snapshot_id"]),
                        check_semantics=False,
                    )
                if state["status"] in ("completed", "blocked_quality"):
                    return state
                if state["status"] == "failed" and not retry_failed:
                    return state
                if retry_failed:
                    service = QueryService(self.settings)
                    state["queries"] = {
                        k: v
                        for k, v in state["queries"].items()
                        if service.get(v)["status"] not in ("failed", "cancelled")
                    }
                self._before_commit = before_commit or (lambda: None)
                self._commit_fence = commit_fence or nullcontext
                try:
                    self._before_commit()
                    state.update(status="running", error=None)
                    self._save(state)
                    graph = StateGraph(dict)
                    for index, name in enumerate(STAGES):
                        graph.add_node(name, self._node(name))
                        if index == 0:
                            graph.add_edge(START, name)
                        next_node = STAGES[index + 1] if index + 1 < len(STAGES) else END
                        graph.add_conditional_edges(
                            name,
                            lambda s: "next" if s["status"] == "running" else "end",
                            {"next": next_node, "end": END},
                        )
                    graph.compile().invoke(state, {"recursion_limit": 12})
                finally:
                    self._before_commit = lambda: None
                    self._commit_fence = nullcontext
                return self.get(run_id)
        except Timeout:
            if task_id:
                raise
            raise DataAgentError("该调查正在执行，请稍后刷新。") from None

    def _node(self, name):
        def execute(state):
            if name in state["steps"]:
                return state
            state["stage"] = name
            self._save(state)
            try:
                if state.get("engine") == "configured_v1":
                    from .configured_investigation import ConfiguredInvestigation

                    state["steps"][name] = getattr(ConfiguredInvestigation(self, state), name)()
                else:
                    state["steps"][name] = getattr(self, "_" + name)(state)
                if state["status"] == "running" and name == "report":
                    state["status"] = "completed"
                self._save(state)
            except _Pause:
                self._save(state)
            except (LeaseLost, TaskFailure, BackendUnavailable):
                raise
            except Exception as exc:
                state.update(status="failed", error=str(exc)[:1800])
                self._save(state)
            return state

        return execute

    def _query(self, state, key, sql):
        self._before_commit()
        queries = QueryService(self.settings)
        query_id = state["queries"].get(key)
        if query_id:
            result = queries.get(query_id)
            if result["status"] == "awaiting_approval":
                QueryReviews(self.settings).expire()
                review = self.catalog.select(
                    "SELECT status,result_id FROM query_reviews WHERE request_id=?", [query_id]
                )[0]
                if review["result_id"] or review["status"] == "approved":
                    result = QueryReviews(self.settings).resume(query_id)
                elif review["status"] != "pending":
                    raise DataAgentError(f"查询审批状态为 {review['status']}，调查已停止。")
        else:
            if len(state["query_ids"]) >= 40:
                raise DataAgentError("达到单次调查 40 条查询尝试上限，请新建调查。")
            result = queries.execute(
                dataset_id=state["dataset_id"], snapshot_id=state["snapshot_id"], sql=sql
            )
        state["queries"][key] = result["query_id"]
        if result["query_id"] not in state["query_ids"]:
            state["query_ids"].append(result["query_id"])
        self._save(state)  # Persist each receipt before moving to another query or stage.
        if result["status"] == "awaiting_approval":
            state.update(
                status="awaiting_approval",
                error="调查查询需要审批，请由另一位审核人处理后继续。",
                pending_query_id=result["query_id"],
            )
            raise _Pause
        if result["status"] != "succeeded" or result["truncated"]:
            raise DataAgentError(
                result.get("error") or "证据查询失败或结果截断，不能生成完整调查结论。"
            )
        state.pop("pending_query_id", None)
        return result["rows"]

    def _quality(self, state):
        spec = InvestigationSpec.model_validate(state["spec"])
        snapshot = self.catalog.snapshot(state["snapshot_id"])
        published = json.loads(snapshot["quality_json"])
        failures = [row["name"] for row in published if not row.get("passed")]
        checks, warnings = [], []
        if failures:
            checks.append({"check": "发布质量", "status": "failed", "detail": ", ".join(failures)})
        for table in ("fact_orders", "fact_order_items"):
            rows = self._query(state, "quality_" + table, quality_sql(spec, table))
            for phase, (start, end) in zip(("baseline", "current"), periods(spec), strict=True):
                row = next((r for r in rows if r["phase"] == phase), {})
                bad = sum(
                    row.get(k, 0) for k in ("duplicate_keys", "missing_members", "invalid_money")
                )
                checks.append(
                    {
                        "check": table,
                        "phase": phase,
                        "status": "failed" if bad else "passed",
                        "observations": row,
                    }
                )
                if row.get("observed_days", 0) < (end - start).days + 1:
                    warnings.append(f"{table}/{phase} 有未观测到订单的日期；不能仅凭快照判定漏数。")
                if row.get("unknown_category", 0) or row.get("unknown_state", 0):
                    warnings.append(f"{table}/{phase} 包含未知分组，已保留在贡献中。")
        if (spec.baseline_end - spec.baseline_start) != (spec.current_end - spec.current_start):
            warnings.append("两期日历天数不同；总量同时受观察时长影响，应结合日均量。")
        if any(check["status"] == "failed" for check in checks):
            state.update(
                status="blocked_quality",
                error="发现阻断性质量异常，请修复源数据并发布新快照后新建调查。",
            )
        return {
            "checks": checks,
            "warnings": warnings,
            "published_checks": published,
            "query_ids": [
                state["queries"]["quality_" + t] for t in ("fact_orders", "fact_order_items")
            ],
        }

    def _comparison(self, state):
        spec = InvestigationSpec.model_validate(state["spec"])
        semantic, _, _, _ = WorkspaceSemantics(self.settings).get(state["semantic_revision"])
        result = {}
        for phase, (start, end) in zip(("baseline", "current"), periods(spec), strict=True):
            expressions = ", ".join(
                f"{semantic.expression(metric)} AS {metric}" for metric in METRICS
            )
            sql = f"SELECT {expressions} FROM {semantic.source_table} WHERE ({semantic.predicate}) AND ({scope_sql(spec)}) AND order_date BETWEEN DATE {quote(start)} AND DATE {quote(end)}"
            row = self._query(state, "comparison_" + phase, sql)[0]
            result[phase] = {
                k: int(row[k])
                if k == "order_count"
                else float(row[k])
                if row[k] is not None
                else None
                for k in METRICS
            }
        result["factors"] = factor_effects(result["baseline"], result["current"])
        metric = spec.metric
        before, after = result["baseline"][metric], result["current"][metric]
        result["summary"] = {
            "baseline": before,
            "current": after,
            "change": None
            if before is None or after is None
            else float(Fraction(str(after)) - Fraction(str(before))),
            "change_pct": 100 * (after - before) / before if before and after is not None else None,
        }
        result["calendar"] = {
            "baseline_days": (spec.baseline_end - spec.baseline_start).days + 1,
            "current_days": (spec.current_end - spec.current_start).days + 1,
        }
        if metric != "average_order_value":
            days = result["calendar"]
            bdays, cdays = days["baseline_days"], days["current_days"]
            days.update(
                baseline_daily=before / bdays,
                current_daily=after / cdays,
                duration_effect=before / bdays * (cdays - bdays),
                daily_rate_effect=(after / cdays - before / bdays) * cdays,
                method="固定基期日均量：时长因素 + 日均量因素 = 总量变化；此分解不与其他维度贡献相加。",
            )
        return result

    def _dimensions(self, state):
        spec = InvestigationSpec.model_validate(state["spec"])
        totals = state["steps"]["comparison"]["summary"]
        if totals["change"] is None or (totals["baseline"] == 0 and totals["current"] == 0):
            return {
                "status": "not_testable",
                "reason": "指标无定义或两期均为零，无法分解变化。",
                "groups": {},
                "rows": [],
            }
        semantic, _, _, _ = WorkspaceSemantics(self.settings).get(state["semantic_revision"])
        rows = self._query(state, "dimensions", compile_contribution(spec, semantic))
        summary, groups, leaves = decompose(rows, spec.metric)
        # AOV templates round at presentation, while the contribution uses exact ratios.
        tolerance = 0.011 if spec.metric == "average_order_value" else 1e-7
        if any(abs(summary[k] - totals[k]) > tolerance for k in ("baseline", "current")):
            raise DataAgentError("贡献总量与独立两期查询不一致，已停止调查。")
        return {
            "status": "completed",
            "summary": summary,
            "groups": groups,
            "rows": leaves,
            "method": METHODS[spec.metric],
        }

    def _driver_values(self, state, dimension, name):
        spec = InvestigationSpec.model_validate(state["spec"])
        semantic, _, _, _ = WorkspaceSemantics(self.settings).get(state["semantic_revision"])
        totals = state["steps"]["comparison"]
        values, query_ids = [], []
        for phase, (start, end) in zip(("baseline", "current"), periods(spec), strict=True):
            # Recompute from order/category aggregates. The category order-count
            # uses the published primary-category allocation, not overlapping counts.
            sql = f"""WITH grouped AS (
                SELECT order_id, customer_state, product_category_name, SUM(price) AS amount
                FROM fact_order_items WHERE ({semantic.predicate}) AND ({scope_sql(spec)})
                AND order_date BETWEEN DATE {quote(start)} AND DATE {quote(end)}
                GROUP BY order_id,customer_state,product_category_name
            ), ranked AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id
                ORDER BY amount DESC,product_category_name,customer_state) AS category_rank FROM grouped)
            SELECT coalesce(SUM(amount),0) AS amount,
                COUNT(*) FILTER (WHERE category_rank=1) AS orders
            FROM ranked WHERE {dimension}={quote(name)}"""
            key = f"verify_{dimension}_{name}_{phase}"
            row = self._query(state, key, sql)[0]
            value = float(row["amount"]) if spec.metric != "order_count" else row["orders"]
            if spec.metric == "average_order_value":
                value /= totals[phase]["order_count"]
            values.append(value)
            query_ids.append(state["queries"][key])
        return {
            "baseline": values[0],
            "current": values[1],
            "change": values[1] - values[0],
        }, query_ids

    def _hypotheses(self, state):
        spec = InvestigationSpec.model_validate(state["spec"])
        dimensional = state["steps"]["dimensions"]
        comparison = state["steps"]["comparison"]
        hypotheses = []
        for dimension in DIMENSIONS:
            rows = dimensional["groups"].get(dimension, [])
            gross = sum(abs(row["change"]) for row in rows)
            for row in rows[: spec.max_drivers]:
                name = row[dimension]
                observed, evidence = self._driver_values(state, dimension, name)
                delta = dimensional["summary"]["change"]
                checked = verify_driver(row, observed, delta)
                if not checked["reconciled"]:
                    raise DataAgentError("独立分组复核与贡献计算不一致，已停止调查。")
                hypotheses.append(
                    {
                        "hypothesis": f"{DIM_LABELS[dimension]} {name} 同向拉动整体指标变化",
                        "dimension": dimension,
                        "group": name,
                        "test_kind": "group_reconciliation",
                        "criterion": "独立重算两期分组值一致，且分组变化与总变化同号。",
                        **checked,
                        "observed": observed,
                        "gross_movement_pct": abs(row["change"]) / gross * 100 if gross else 0,
                        "share_of_net_change_pct": row["contribution_pct"],
                        "query_ids": evidence,
                    }
                )
        factor = comparison["factors"]
        hypotheses.append(
            {
                "hypothesis": "商品金额变化可由订单量与未舍入客单价核算解释",
                **factor,
                "query_ids": [state["queries"]["comparison_" + p] for p in ("baseline", "current")],
            }
        )
        hypotheses.append(
            {
                "hypothesis": "变化由促销、流量、退款或历史履约变化引起",
                "status": "not_testable",
                "test_kind": "missing_data",
                "reason": "当前快照缺少上述事件、曝光、时点或实验数据，不能验证因果解释。",
                "query_ids": [],
            }
        )
        return {
            "items": hypotheses,
            "selection": "每个维度按绝对变化取前 K 组；保留反向抵消项；占比以绝对变化之和为分母。地区、品类及因素拆解是不同视角，不能相加。",
        }

    def _report(self, state):
        spec = state["spec"]
        summary = state["steps"]["comparison"]["summary"]
        hypotheses = state["steps"]["hypotheses"]["items"]
        inputs = []
        for query_id in state["query_ids"]:
            query = QueryService(self.settings).get(query_id)
            if query["status"] != "succeeded":
                continue  # Original approval requests are retained in history, not used as evidence.
            inputs.append(
                {
                    "query_id": query_id,
                    "snapshot_id": state["snapshot_id"],
                    "sql": query["normalized_sql"],
                    "access": query["context"].get("_access", []),
                }
            )
        source = {
            "kind": "metric_investigation",
            "object_id": state["run_id"],
            "run_id": state["run_id"],
            "dataset_id": state["dataset_id"],
            "snapshot_id": state["snapshot_id"],
            "semantic_revision": state["semantic_revision"],
            "metric_version": state["metric_version"],
            "spec": spec,
            "metric_label": state["metric_label"],
            "summary": summary,
            "method_version": state["method_version"],
            "inputs": inputs,
        }
        self.policies.check_source(source)
        result = {
            "columns": ["hypothesis", "status", "evidence"],
            "rows": [
                {
                    "hypothesis": h["hypothesis"],
                    "status": h["status"],
                    "evidence": ", ".join(h["query_ids"]),
                }
                for h in hypotheses
            ],
            "source": source,
            "truncated": False,
            "investigation": {
                "quality": state["steps"]["quality"],
                "comparison": state["steps"]["comparison"],
                "dimensions": state["steps"]["dimensions"],
                "hypotheses": state["steps"]["hypotheses"],
                "limitations": LIMITATIONS,
            },
        }
        result["investigation"]["markdown"] = render_markdown(state, result)
        return result

    def result(self, run_id):
        state = self.get(run_id)
        if state["status"] != "completed":
            raise DataAgentError("调查尚未完成，不能作为完整报告引用。")
        return state["steps"]["report"]


def render_markdown(state, result):
    spec = state["spec"]
    info = result["investigation"]
    summary = result["source"]["summary"]
    lines = [
        f"# {state['metric_label']}变化调查",
        "",
        f"调查：`{state['run_id']}`；快照：`{state['snapshot_id']}`；口径：`{state['semantic_revision']}`。",
        f"基期 {spec['baseline_start']}—{spec['baseline_end']}；对比期 {spec['current_start']}—{spec['current_end']}。",
        f"筛选：地区 {spec.get('state') or '全部'}；品类 {spec.get('category') if spec.get('category') is not None else '全部'}。",
        "",
        "## 已核对的指标",
        "",
        f"基期 {summary['baseline']} → 对比期 {summary['current']}；净变化 {summary['change']}；变化率 {summary['change_pct']}%（基期为零时无定义）。",
        "",
        "## 数据质量与可比性",
        "",
    ]
    lines += [
        f"- {c['check']} {c.get('phase', '')}：{c['status']}。" for c in info["quality"]["checks"]
    ]
    lines += [f"- 注意：{w}" for w in info["quality"]["warnings"]]
    lines += ["", "## 分组下钻与复核", "", info["hypotheses"]["selection"], ""]
    for hypothesis in info["hypotheses"]["items"]:
        lines.append(f"- {hypothesis['hypothesis']}：{hypothesis['status']}。")
        if hypothesis.get("observed"):
            observed = hypothesis["observed"]
            lines.append(
                f"  {observed['baseline']:.6f} → {observed['current']:.6f}；变化 {observed['change']:+.6f}；{hypothesis['interpretation']}。"
            )
        if hypothesis.get("method"):
            lines.append(
                f"  {hypothesis['method']} 订单量因素 {hypothesis.get('volume_effect')}；客单价因素 {hypothesis.get('value_effect')}。"
            )
        if hypothesis.get("reason"):
            lines.append(f"  {hypothesis['reason']}")
        lines.append(
            "  证据：" + ("、".join(f"`{q}`" for q in hypothesis["query_ids"]) or "缺少可验证数据")
        )
    lines += [
        "",
        "## 方法与后续调查",
        "",
        info["dimensions"].get("method", info["dimensions"].get("reason", "")),
        "",
        f"日历可比性：{dumps(info['comparison']['calendar'])}",
        "",
    ]
    lines += [f"- {limitation}" for limitation in info["limitations"]]
    lines += ["", "## 证据目录", ""]
    lines += [
        f"- `{item['query_id']}`；快照 `{item['snapshot_id']}`；质量、汇总与复核均使用同一快照。"
        for item in result["source"]["inputs"]
    ]
    return "\n".join(lines)
