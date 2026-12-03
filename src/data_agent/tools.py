import json
import re
from typing import Any

import duckdb
from pydantic import BaseModel, ConfigDict, Field, model_validator

from .access import PolicyStore, sql_identifier
from .catalog import Catalog
from .catalog_sessions import suspend_render
from .cohort_query import CohortRequest
from .common import DataAgentError
from .config import Settings
from .conversation import ClarificationRequired
from .federation import FederationPlan, LiveTable, SavedResult
from .governed_semantics import GovernedSemantics
from .investigation_rules import RuleStore
from .investigations import InvestigationService, InvestigationSpec
from .join_planner import JoinRequest
from .latency import timed
from .lineage import get_lineage
from .pipeline import ALLOWED_TABLES, checked_path, run_pipeline
from .query import MetricSpec, QueryService
from .query_diagnostics import query_diagnostics
from .query_policy import sandbox_config
from .semantic_model import KPIRequest, Ref, family, normalized
from .semantic_workspace import WorkspaceSemantics
from .trust import require_pipeline


class Args(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ContextArgs(Args):
    search: str | None = Field(default=None, max_length=300)
    values_for: str | None = Field(default=None, max_length=100)


class StatusArgs(Args):
    pass


class PipelineArgs(Args):
    start_date: str | None = None
    end_date: str | None = None


class MetricPatch(Args):
    metric: str | None = None
    group_by: list[str] | None = None
    start_date: str | None = None
    end_date: str | None = None
    state: str | None = None
    category: str | None = None


class QueryArgs(Args):
    sql: str | None = Field(default=None, max_length=12000)
    metric: MetricPatch | None = None
    kpi: KPIRequest | None = None
    join: JoinRequest | None = None
    cohort: CohortRequest | None = None
    skill_id: str | None = None
    snapshot_id: str | None = None
    inputs: list[LiveTable | SavedResult] = Field(default_factory=list, max_length=4)
    clear_filter_fields: list[Ref] = Field(default_factory=list, max_length=12)

    @model_validator(mode="after")
    def exactly_one(self):
        if self.clear_filter_fields and self.kpi is None:
            raise ValueError("clear_filter_fields 仅适用于通用 KPI。固定 metric 模板请保留 metric 请求并删除 clear_filter_fields，明确撤销已由会话 explicit_clears 处理；不要改用 kpi。")
        if self.inputs and self.sql is None:
            raise ValueError("混合输入需要只读 SQL。")
        if (
            sum(
                [
                    self.sql is not None,
                    self.metric is not None or self.skill_id is not None,
                    self.kpi is not None,
                    self.join is not None,
                    self.cohort is not None,
                ]
            )
            != 1
        ):
            raise ValueError("提供 SQL、固定指标、通用 KPI 或 JOIN 中的一种。")
        return self


class LineageArgs(Args):
    query_id: str | None = None
    snapshot_id: str | None = None


class InvestigationArgs(Args):
    spec: InvestigationSpec | None = None
    investigation_id: str | None = Field(default=None, pattern=r"^invest_[a-f0-9]{20}$")

    @model_validator(mode="after")
    def start_or_resume(self):
        if (self.spec is None) == (self.investigation_id is None):
            raise ValueError("新调查提供 spec；继续已有调查只提供 investigation_id。")
        return self


TOOL_TYPES = {
    "get_context": ContextArgs,
    "get_data_status": StatusArgs,
    "run_pipeline": PipelineArgs,
    "query_data": QueryArgs,
    "get_lineage": LineageArgs,
    "investigate_change": InvestigationArgs,
}
DESCRIPTIONS = {
    "investigate_change": "异步调查指标为何变化。先用 get_context.investigation_profiles 读取当前授权规则；spec 提供其 metric ID、profile_id、明确的两期起止日期，可选 filters(维度ID→值)和max_drivers。按登记规则检查质量、下钻、复核假设并生成证据报告。无配置的原生Olist兼容旧state/category。贡献不是因果。缺日期先澄清。已有调查用investigation_id；取消或耗尽后需显式恢复。",
    "get_context": "读取授权表结构及指标。search 检索术语；values_for 提供当前托管资产的维度 ID 或字段引用，按当前行列权限列出最多50个真实筛选值及是否完整。不能猜测原始编码。生成自由 SQL 前先调用。",
    "get_data_status": "查看当前数据集覆盖日期、待处理批次和最新快照。",
    "run_pipeline": "更新已经登记的批次。仅在用户授权更新且 allow_pipeline=true 时可用。不能下载文件或执行任意代码。",
    "query_data": "多表明细用 join；跨表实体交集、差集、并集用 cohort，自动关联两组条件；通用语义模型用 kpi 对象（含 kpi、group_by、filters 等）；固定 Olist 指标用 skill_id 或 metric。固定指标只传明确变更的会话条件。自由 SQL 先读取表结构。用户明确指定混合输入时，用 inputs 指定有权访问的保存结果或实时表，SQL 中按顺序使用 input_1 至 input_4。",
    "get_lineage": "读取已记录的查询／快照血缘，不生成推测的来源。默认最近一次查询。",
}


class Tools:
    def __init__(
        self,
        settings: Settings,
        dataset_id="olist",
        allow_pipeline=False,
        last_query_id=None,
        binding=None,
    ):
        self.settings = settings
        self.dataset_id = dataset_id
        self.allow_pipeline = allow_pipeline
        self.last_query_id = last_query_id
        self.binding = binding
        self.semantic, self.semantic_revision, self.concepts, self.relations = WorkspaceSemantics(
            settings
        ).get(binding.semantic_revision if binding else None)
        self.catalog = Catalog(settings)
        self.queries = QueryService(settings)

    def definitions(self):
        definitions = []
        for name, cls in TOOL_TYPES.items():
            if name == "investigate_change" and self.dataset_id.startswith("asset_") and not RuleStore(self.settings).available(self.dataset_id):
                continue
            schema = cls.model_json_schema()
            if name == "query_data":
                if self.binding and not hasattr(self.binding, "resolve_kpi"):
                    # Native metric slots are cleared by explicit user intent;
                    # do not advertise the unrelated managed-KPI clear protocol.
                    schema["properties"].pop("clear_filter_fields", None)
                schema["properties"]["skill_id"] = {
                    "anyOf": [
                        {"type": "string", "enum": [s.id for s in self.semantic.skills]},
                        {"type": "null"},
                    ],
                    "default": None,
                }
            definitions.append(
                {"name": name, "description": DESCRIPTIONS[name], "parameters": schema}
            )
        return definitions

    def filter_values(self, name):
        """Bounded discovery through the same pinned, authorized query transport."""
        snapshot = self.catalog.snapshot(self.binding.context.snapshot_id) if self.binding and self.binding.context.snapshot_id else self.catalog.latest(self.dataset_id)
        model = GovernedSemantics(self.settings).summary(self.dataset_id, snapshot["snapshot_id"] if snapshot else None)
        if not model or not snapshot or snapshot["metric_version"] != "managed_v1":
            raise DataAgentError("筛选取值查询需要当前已发布托管语义资产。")
        concept = next((item for key, item in model["concepts"].items()
                        if normalized(name) in {normalized(v) for v in (key, item["field"], item["label"], *item.get("aliases", []))}), None)
        if not concept:
            raise DataAgentError("请选择当前授权目录中的维度查询取值。")
        alias, column = concept["field"].split(".")
        if model["tables"][alias] != self.dataset_id:
            raise DataAgentError("跨表维度取值请切换到对应资产；本入口只读取当前数据集。")
        cache = self.__dict__.setdefault("_filter_value_cache", {})
        if concept["field"] not in cache:
            field = sql_identifier(column)
            result = self.queries.execute(dataset_id=self.dataset_id, snapshot_id=snapshot["snapshot_id"],
                sql=f"SELECT DISTINCT {field} AS filter_value FROM asset_data WHERE {field} IS NOT NULL ORDER BY 1 LIMIT 51")
            if result["status"] != "succeeded":
                raise DataAgentError("授权筛选取值查询未完成，请检查查询审批或资源限制。")
            cache[concept["field"]] = {
                "field": concept["field"], "label": concept["label"],
                "values": [r["filter_value"] for r in result["rows"][:50]],
                "complete": not result["truncated"] and len(result["rows"]) <= 50,
                "query_id": result["query_id"], "snapshot_id": snapshot["snapshot_id"],
                "dataset_id": self.dataset_id,
            }
        return cache[concept["field"]]

    def validate_filter_values(self, request):
        concepts = self.binding.model.get("concepts", {})
        fields = {v["field"] for v in concepts.values()}
        for item in request.filters:
            if item.field not in fields or item.op not in ("eq", "ne", "in"):
                continue
            values = item.value if isinstance(item.value, list) else [item.value]
            if not all(isinstance(v, str) for v in values):
                continue
            alias = item.field.split(".")[0]
            if self.binding.model["tables"].get(alias) != self.dataset_id:
                continue
            known = self.filter_values(item.field)
            if known["complete"] and any(v not in known["values"] for v in values):
                raise DataAgentError(f"筛选值不是该维度当前授权范围内的原始编码；{known['label']} 可用值：{known['values']}。请使用真实取值纠正，不能把中文描述当作数据编码。")

    def context(self, search=None, values_for=None):
        snapshot = (
            self.catalog.snapshot(self.binding.context.snapshot_id)
            if self.binding and self.binding.context.snapshot_id
            else self.catalog.latest(self.dataset_id)
        )
        schema = {}
        managed = bool(snapshot and snapshot["metric_version"] == "managed_v1")
        allowed_tables = ("asset_data",) if managed else ALLOWED_TABLES
        access = PolicyStore(self.catalog).authorize(self.dataset_id) if managed else None
        if snapshot:
            with duckdb.connect(
                str(checked_path(self.settings, snapshot["relative_path"])),
                read_only=True,
                config=sandbox_config(self.settings),
            ) as con:
                for table in allowed_tables:
                    schema[table] = [
                        {"name": r[0], "type": r[1]}
                        for r in con.execute(f"DESCRIBE {table}").fetchall()
                        if not r[0].startswith("_")
                        and (not access or not access.grant or r[0] in access.grant.columns)
                    ]
        if access:
            PolicyStore(self.catalog).check([access.stamp])
        model = GovernedSemantics(self.settings).summary(
            self.dataset_id, snapshot["snapshot_id"] if snapshot else None
        )
        if model:
            word = normalized(search or "")
            for section in ("concepts", "kpis"):
                entries = model[section]

                def match(entry):
                    key, item = entry
                    names = [normalized(v) for v in [key, item["label"], *item["aliases"]]]
                    return max(
                        (len(v) for v in names if word and (v in word or word in v)), default=0
                    )

                model[section] = {
                    key: {
                        k: item[k]
                        for k in ("label", "aliases", "field", "parent", "date_field", "unit")
                        if k in item
                    }
                    for key, item in sorted(entries.items(), key=match, reverse=True)[:12]
                }
        # Concepts define business grouping; filters may also use visible physical
        # fields. Publish exact semantic aliases so the model need not invent them.
        filter_fields = {}
        if managed and model:
            for alias, dataset in model["tables"].items():
                if dataset != self.dataset_id:
                    continue
                for column in schema.get("asset_data", []):
                    kind = family(column["type"])
                    if kind in ("nested", "other"):
                        continue
                    filter_fields[f"{alias}.{column['name']}"] = {
                        "type": column["type"], "value_type": kind,
                        "operators": ["eq", "ne", "in", "is_null", "not_null"]
                        + (["gt", "gte", "lt", "lte"] if kind in ("number", "date", "string") else []),
                    }
        return {
            "dataset_id": self.dataset_id,
            "filter_fields": filter_fields,
            "filter_values": self.filter_values(values_for) if values_for else None,
            "investigation_profiles": RuleStore(self.settings).available(self.dataset_id),
            "tables": schema,
            "allowed_tables": allowed_tables,
            "metrics": {} if managed else {m.id: m.description for m in self.semantic.metrics},
            "semantic_catalog": None if managed else self.semantic.summary(),
            "business_hierarchy": {} if managed else self.concepts,
            "join_relationships": [] if managed else self.relations,
            "governed_model": model,
            "analysis_context": self.binding.describe() if self.binding else None,
            "dimensions": [] if managed else [d.id for d in self.semantic.dimensions],
            "recommended_table": "asset_data"
            if managed
            else "fact_order_items (item grain, use COUNT DISTINCT order_id)",
            "category_note": None
            if managed
            else "品类值使用数据中的原始葡萄牙语；未明确品类时不要自行翻译猜测。",
            "dataset_note": (
                "已发布资产快照；业务粒度、单位和时间覆盖以来源说明及当前语义模型为准。"
                "没有配置时间字段的静态名录不支持按月分析。"
                if managed else
                "历史最终快照按购买日期回放。并非实时数据；先检查覆盖范围。"
            ),
            "snapshot_id": snapshot["snapshot_id"] if snapshot else None,
            "allow_pipeline": self.allow_pipeline,
        }

    @timed("tools.call")
    def call(self, name: str, arguments: dict[str, Any]):
        # Pipelines and live federation may perform slow I/O; never hold the local catalog there.
        if name == "run_pipeline" or (name == "query_data" and arguments.get("inputs")):
            with suspend_render():
                return self._call(name, arguments)
        with self.catalog.session():
            return self._call(name, arguments)

    def _call(self, name: str, arguments: dict[str, Any]):
        if name not in TOOL_TYPES:
            raise DataAgentError("未知工具。")
        if name == "query_data" and self.binding:
            self.binding.validate_dates()
        args = TOOL_TYPES[name].model_validate(arguments)
        if name == "investigate_change":
            if self.dataset_id.startswith("asset_") and not RuleStore(self.settings).available(self.dataset_id):
                raise DataAgentError("当前数据集没有已发布且当前账号可用的时间调查规则。")
            service = InvestigationService(self.settings)
            if args.investigation_id:
                record = service.get(args.investigation_id)
                if record["dataset_id"] != self.dataset_id:
                    raise DataAgentError("调查不属于当前数据集。")
            else:
                if self.binding:
                    if "metric" in self.binding.missing or not self.binding.context.metric:
                        raise ClarificationRequired("请先明确调查指标，不能为缺少指标的比较自动选择一个口径。", ["metric"])
                    periods = re.findall(r"\d{4}-\d{2}-\d{2}", self.binding.question)
                    months = re.findall(r"\d{1,2}\s*月", self.binding.question)
                    if len(periods) < 4 and len(months) < 2:
                        raise ClarificationRequired("请明确基期、对比期的起止日期或两个明确月份。", ["start_date", "end_date"])
                spec = args.spec
                if self.binding:
                    spec = spec.model_copy(update={"metric": self.binding.context.metric})
                    count = re.search(r"(?:前|top)\s*(\d+)\s*组", self.binding.question, re.I)
                    if count:
                        if not 1 <= int(count[1]) <= 3:
                            raise ClarificationRequired("每个维度支持复核前 1 至 3 组，请明确数量。", ["group_by"])
                        spec = spec.model_copy(update={"max_drivers": int(count[1])})
                profiles = RuleStore(self.settings).available(self.dataset_id)
                if spec.profile_id is None and len(profiles) == 1:
                    spec = spec.model_copy(update={"profile_id": profiles[0]["profile_id"]})
                record = service.start(
                    self.dataset_id, spec,
                    snapshot_id=self.binding.context.snapshot_id if self.binding else None,
                    semantic_revision=self.semantic_revision,
                )
            from .investigation_tasks import InvestigationTasks

            tasks = InvestigationTasks(self.settings)
            if record["status"] not in ("completed", "blocked_quality"):
                tasks.submit(record["run_id"])
            record = tasks.status(record["run_id"])
            report = record["steps"].get("report")
            return {
                "investigation_id": record["run_id"], "status": record["effective_status"],
                "job_id": record["task"]["job_id"] if record["task"] else None,
                "execution_status": record["status"],
                "message": "调查在后台执行；未完成时不得生成本次调查结论，请打开调查页查看进度。",
                "error": record["error"], "snapshot_id": record["snapshot_id"],
                "query_ids": record["query_ids"], "spec": record["spec"],
                "source": {"object_id": record["run_id"], "dataset_id": record["dataset_id"]},
                "summary": report["source"]["summary"] if report else None,
                "quality_warnings": record["steps"].get("quality", {}).get("warnings", []),
                "findings": [
                    {key: value for key, value in item.items() if key != "gross_movement_pct"}
                    for item in record["steps"].get("hypotheses", {}).get("items", [])
                ],
                "share_definition": "share_of_net_change_pct 是分组变化/整体净变化，可能为负或超过100%；基期为零时变化率无定义。地区、品类和因素分解不能相加。",
                "limitations": (record.get("rule_profile") or {}).get("limitations", []),
                "limitation": (
                    "贡献和因素拆解是描述性核算，不能作因果判断；具体业务和数据边界以当前调查固定规则的 limitations 为准。"
                    if record.get("rule_profile") else
                    "贡献和因素拆解是描述性核算；缺少促销、流量、退款及历史状态数据，不能作因果判断。"
                ),
            }
        if name == "get_context":
            return self.context(args.search, args.values_for)
        if name == "get_data_status":
            status = self.catalog.status(self.dataset_id)
            if status["latest_snapshot"]:
                s = status["latest_snapshot"]
                restricted = (
                    s["metric_version"] == "managed_v1"
                    and PolicyStore(self.catalog).authorize(self.dataset_id).grant is not None
                )
                status["latest_snapshot"] = {
                    "snapshot_id": s["snapshot_id"],
                    "metric_version": s["metric_version"],
                    "row_counts": None if restricted else json.loads(s["row_counts_json"]),
                }
            return status
        if name == "run_pipeline":
            require_pipeline(self.settings)
            if not self.allow_pipeline:
                raise DataAgentError(
                    "本次会话未授权数据更新；请在界面启用受控更新，或使用数据管理页面。"
                )
            return run_pipeline(self.settings, self.dataset_id, args.start_date, args.end_date)
        if name == "query_data":
            if self.binding and hasattr(self.binding, "resolve_kpi") and not self.binding.free_sql:
                if self.binding.missing:
                    raise ClarificationRequired("请先明确当前目录中的指标及日期，再查询；不能替换未登记口径。", sorted(set(self.binding.missing)))
                if args.sql is not None and (self.binding.context.kpi_request or self.binding.forced.get("metric")):
                    raise DataAgentError("本轮已绑定通用 KPI 条件，请使用 kpi 请求继承并确认条件；明确要求自由 SQL 时再使用 SQL。")
            if args.inputs:
                if self.binding and not self.binding.free_sql and self.binding.forced.get("metric"):
                    raise DataAgentError("已匹配固定口径指标，请使用指标模板或明确请求混合查询。")
                from .analysis import hybrid_query, resolve_result
                from .federation import FederationService

                if any(isinstance(item, LiveTable) for item in args.inputs):
                    result = FederationService(self.settings).execute(
                        FederationPlan(inputs=args.inputs, sql=args.sql)
                    )
                else:
                    result = hybrid_query(
                        self.settings,
                        [resolve_result(self.settings, item.result_id) for item in args.inputs],
                        args.sql,
                    )
                return result | {"rows": result["rows"][:20], "returned_rows": len(result["rows"])}
            requested_snapshot = args.snapshot_id
            if self.binding:
                if (
                    args.kpi is None
                    and args.join is None
                    and args.cohort is None
                    and not self.dataset_id.startswith("asset_")
                    and self.binding.missing
                    and not self.binding.free_sql
                ):
                    raise ClarificationRequired(
                        "请明确本轮指标或筛选条件后继续；指标可选择商品金额、订单数或客单价。",
                        self.binding.missing,
                    )
                pinned = self.binding.context.snapshot_id
                if requested_snapshot and requested_snapshot != pinned:
                    raise DataAgentError("会话已绑定快照，请通过会话的切换快照操作选择版本。")
                requested_snapshot = pinned
            if args.cohort is not None:
                return self._query_output(self.queries.execute(dataset_id=self.dataset_id, snapshot_id=requested_snapshot, cohort=args.cohort))
            if args.join is not None:
                return self._query_output(
                    self.queries.execute(
                        dataset_id=self.dataset_id, snapshot_id=requested_snapshot, join=args.join
                    )
                )
            if args.kpi is not None:
                request = (
                    self.binding.resolve_kpi(args.kpi, clear_filter_fields=args.clear_filter_fields)
                    if self.binding and hasattr(self.binding, "resolve_kpi") else args.kpi
                )
                if self.binding and hasattr(self.binding, "resolve_kpi"):
                    self.validate_filter_values(request)
                result = self.queries.execute(
                    dataset_id=self.dataset_id,
                    snapshot_id=requested_snapshot,
                    kpi=request,
                )
                return self._query_output(result, kpi=request)
            if args.sql is not None:
                if self.binding and self.binding.forced.get("metric") and not self.binding.free_sql:
                    raise DataAgentError(
                        "请求已匹配业务技能，请使用 skill_id 或 metric 模板保留已确认条件。"
                    )
                spec = None
            else:
                patch = args.metric.model_dump(exclude_unset=True) if args.metric else {}
                if self.binding:
                    if (
                        patch.get("state")
                        and "state" not in self.binding.forced
                        and "state" not in self.binding.clear
                    ):
                        if patch["state"].upper() != self.binding.context.state:
                            raise ClarificationRequired(
                                "请明确州代码，例如 SP 或 RJ；未登记的地区别名不会自动替换当前条件。",
                                ["state"],
                            )
                    if (
                        patch.get("group_by")
                        and "group_by" not in self.binding.forced
                        and "group_by" not in self.binding.clear
                    ):
                        if patch["group_by"] != self.binding.context.group_by:
                            raise ClarificationRequired(
                                "请明确按日期、州或品类分组。", ["group_by"]
                            )
                    if self.binding.relative_to_today:
                        from datetime import datetime
                        from zoneinfo import ZoneInfo

                        coverage = self.catalog.status(self.dataset_id)["coverage_end"]
                        if (
                            coverage
                            and datetime.now(ZoneInfo("Australia/Sydney")).date().isoformat()
                            > coverage
                        ):
                            raise ClarificationRequired(
                                "当前只有历史数据，请明确指定历史日期；相对当前日期的请求不能按历史最后月份代替。",
                                ["start_date", "end_date"],
                            )
                    if (
                        patch.get("category")
                        and "category" not in self.binding.clear
                        and patch["category"] != self.binding.context.category
                    ):
                        if patch["category"] not in self.binding.question:
                            raise ClarificationRequired(
                                "请使用明确的原始品类值，暂不自动猜测中文品类映射。", ["category"]
                            )
                        self.binding.allowed.add("category")
                    spec = self.binding.resolve_metric(patch, args.skill_id)
                else:
                    if args.skill_id:
                        selected_metric = self.semantic.skill(args.skill_id).metric
                        if (
                            patch.get("metric")
                            and self.semantic.metric(patch["metric"]).id != selected_metric
                        ):
                            raise DataAgentError("技能与指标不一致。")
                        patch["metric"] = selected_metric
                    if patch.get("metric"):
                        patch["metric"] = self.semantic.metric(patch["metric"]).id
                    spec = MetricSpec.model_validate(patch)
            result = self.queries.execute(
                dataset_id=self.dataset_id,
                snapshot_id=requested_snapshot,
                sql=args.sql,
                metric=spec,
                semantic_revision=self.semantic_revision,
            )
            return self._query_output(result, spec)
        if name == "get_lineage":
            query_id = args.query_id or (None if args.snapshot_id else self.last_query_id)
            if query_id:
                record = self.queries.get(query_id)
                if record["dataset_id"] != self.dataset_id:
                    raise DataAgentError("查询不属于当前数据集。")
            elif (
                args.snapshot_id
                and self.catalog.snapshot(args.snapshot_id)["dataset_id"] != self.dataset_id
            ):
                raise DataAgentError("快照不属于当前数据集。")
            full = get_lineage(self.catalog, query_id=query_id, snapshot_id=args.snapshot_id)
            return {
                "query_id": full["query_id"],
                "snapshot_id": full["snapshot_id"],
                "metric_version": full["metric_version"],
                "batch_count": full["batch_count"],
                "nodes": [
                    {k: n[k] for k in ("id", "label", "kind", "status")} for n in full["nodes"]
                ],
                "edges": full["edges"],
                "sql_lineage": full["sql_lineage"],
            }
        raise DataAgentError("工具未实现。")

    def _query_output(self, result, spec=None, kpi=None):
        if result["status"] == "succeeded":
            self.last_query_id = result["query_id"]
            if self.binding:
                if kpi is not None and hasattr(self.binding, "confirm_kpi"):
                    self.binding.confirm_kpi(result, kpi)
                else:
                    self.binding.confirm(result, spec)
        return {k: v for k, v in result.items() if k not in ("lineage", "rows")} | {
            "rows": result["rows"][:20],
            "returned_rows": len(result["rows"]),
            "model_preview_rows": min(20, len(result["rows"])),
            "note": "工具只向模型展示前20行；完整受限结果保存在查询记录中。",
            "diagnostics": query_diagnostics(result),
        }
