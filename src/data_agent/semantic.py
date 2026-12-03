from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from .common import DataAgentError, digest

CATALOG_PATH = Path(__file__).with_name("semantic_catalog.json")
IDENTIFIER = r"^[a-z][a-z0-9_]{0,63}$"
DIMENSIONS = ("order_date", "customer_state", "product_category_name")


class Definition(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Dimension(Definition):
    id: Literal["order_date", "customer_state", "product_category_name"]
    label: str
    aliases: list[str]


class Metric(Definition):
    id: str = Field(pattern=IDENTIFIER)
    label: str
    description: str
    aliases: list[str]
    unit: str
    precision: int = Field(ge=0, le=6)
    operation: Literal["sum", "count_distinct", "ratio"]
    column: Literal["price", "freight_value", "order_id", "product_id"] | None = None
    numerator: str | None = None
    denominator: str | None = None
    examples: list[str] = Field(min_length=1)

    @model_validator(mode="after")
    def valid_operation(self):
        if self.operation == "ratio":
            if not self.numerator or not self.denominator or self.column is not None:
                raise ValueError("比值指标必须指定分子与分母指标。")
        elif not self.column or self.numerator or self.denominator:
            raise ValueError("聚合指标必须指定允许的字段。")
        if self.operation == "sum" and self.column not in ("price", "freight_value"):
            raise ValueError("求和只开放给金额字段。")
        return self


class Skill(Definition):
    id: str = Field(pattern=IDENTIFIER)
    metric: str
    name: str
    description: str


class SemanticCatalog(Definition):
    catalog_version: str
    metric_version: str
    source_table: Literal["fact_order_items"]
    grain: str
    date_basis: str
    base_filters: dict[Literal["order_status"], Literal["delivered"]]
    default_scope: dict[str, str]
    clarify_terms: list[str]
    dimensions: list[Dimension]
    state_aliases: dict[str, str]
    metrics: list[Metric]
    skills: list[Skill]

    @model_validator(mode="after")
    def consistency(self):
        if self.default_scope != {
            "dates": "所有已发布历史",
            "state": "全部",
            "category": "全部",
            "group_by": "不分组",
        }:
            raise ValueError("当前缺省范围为全部已发布历史、不限州或品类、不分组。")
        if self.base_filters != {"order_status": "delivered"}:
            raise ValueError("当前语义口径要求已送达状态过滤。")
        if self.metric_version == "olist_delivered_v1":
            original = {
                "merchandise_amount": ("sum", "price", None, None, 2),
                "order_count": ("count_distinct", "order_id", None, None, 0),
                "average_order_value": ("ratio", None, "merchandise_amount", "order_count", 2),
            }
            for metric in self.metrics:
                actual = (
                    metric.operation,
                    metric.column,
                    metric.numerator,
                    metric.denominator,
                    metric.precision,
                )
                if metric.id in original and actual != original[metric.id]:
                    raise ValueError("修改现有计算口径必须升级 metric_version。")
        ids = [m.id for m in self.metrics]
        if len(ids) != len(set(ids)) or not {
            "merchandise_amount",
            "order_count",
            "average_order_value",
        } <= set(ids):
            raise ValueError("指标 ID 重复或缺少核心指标。")
        if {d.id for d in self.dimensions} != set(DIMENSIONS) or len(self.dimensions) != 3:
            raise ValueError("维度目录必须唯一覆盖三个受支持维度。")
        names = [s.id for s in self.skills]
        if len(names) != len(set(names)) or any(s.metric not in ids for s in self.skills):
            raise ValueError("技能 ID 重复或引用未知指标。")
        if {s.metric for s in self.skills} != set(ids) or len(self.skills) != len(ids):
            raise ValueError("每个指标必须对应唯一的业务技能。")
        aliases = {}
        for metric in self.metrics:
            for alias in [metric.id, *metric.aliases]:
                key = alias.casefold()
                if key in aliases and aliases[key] != metric.id:
                    raise ValueError("指标别名存在歧义。")
                aliases[key] = metric.id
        for metric in self.metrics:
            self.expression(metric.id)
        return self

    def metric(self, id):
        for metric in self.metrics:
            if id == metric.id or id.casefold() in {a.casefold() for a in metric.aliases}:
                return metric
        raise DataAgentError("未知业务指标，请查看业务技能目录。")

    def skill(self, id):
        for skill in self.skills:
            if skill.id == id:
                return skill
        raise DataAgentError("未知业务技能，请查看技能目录。")

    def skill_for(self, metric):
        return next(s for s in self.skills if s.metric == metric)

    def expression(self, id, stack=()):
        if id in stack:
            raise ValueError("指标依赖形成循环。")
        metric = self.metric(id)
        if metric.operation == "sum":
            return f"CAST(coalesce(sum({metric.column}),0) AS DECIMAL(18,{metric.precision}))"
        if metric.operation == "count_distinct":
            return f"count(DISTINCT {metric.column})"
        numerator = self.expression(metric.numerator, (*stack, id))
        denominator = self.expression(metric.denominator, (*stack, id))
        return f"CAST(({numerator})/nullif(({denominator}),0) AS DECIMAL(18,{metric.precision}))"

    @property
    def predicate(self):
        return " AND ".join(f"{key}='{value}'" for key, value in self.base_filters.items())

    @property
    def fingerprint(self):
        return digest(self.model_dump_json().encode())

    def summary(self):
        return {
            "catalog_version": self.catalog_version,
            "metric_version": self.metric_version,
            "catalog_hash": self.fingerprint,
            "grain": self.grain,
            "date_basis": self.date_basis,
            "base_filters": self.base_filters,
            "default_scope": self.default_scope,
            "clarify_terms": self.clarify_terms,
            "dimensions": [d.model_dump() for d in self.dimensions],
            "metrics": [m.model_dump() for m in self.metrics],
            "skills": [s.model_dump() | {"tool": "query_data"} for s in self.skills],
        }


def metric_chart_metadata(query, catalog=None):
    context = query["context"]
    if governed := context.get("_governed"):
        return {
            "labels": governed["labels"],
            "precision": {governed["metric"]: governed["definition"]["precision"]},
        }
    metric = context.get("metric")
    if metric not in query["columns"]:
        return {}
    catalog = catalog or load_catalog()
    definition = context.get("_semantic", {}).get("definition")
    if not definition and query.get("metric_version") == catalog.metric_version:
        definition = catalog.metric(metric).model_dump()
    if not definition:
        return {}
    labels = {item.id: item.label for item in catalog.dimensions if item.id in query["columns"]}
    labels[metric] = f"{definition['label']}（{definition['unit']}）"
    return {"labels": labels, "precision": {metric: definition["precision"]}}


def load_catalog(path=CATALOG_PATH):
    try:
        return SemanticCatalog.model_validate_json(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise DataAgentError("业务语义目录无效，请检查配置和指标依赖。") from exc
