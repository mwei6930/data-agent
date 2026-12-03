"""Versioned, declarative investigation rules. No SQL/Python expressions in profiles."""

import json
from datetime import date
from pathlib import Path
from typing import Annotated, Literal

import duckdb
from pydantic import Field, model_validator

from .access import PolicyStore, sql_identifier
from .catalog import Catalog
from .common import DataAgentError, digest, dumps, now
from .identity import require_role
from .pipeline import ALLOWED_TABLES, checked_path
from .query_policy import sandbox_config
from .semantic_model import Definition, Id, Scalar, family

Column = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{0,127}$")]


class RuleMetric(Definition):
    label: str = Field(min_length=1, max_length=100)
    unit: str = Field(default="", max_length=30)
    operation: Literal["sum", "count_rows", "count_distinct", "ratio"]
    field: Column | None = None
    numerator: Id | None = None
    denominator: Id | None = None
    precision: int = Field(default=2, ge=0, le=6)

    @model_validator(mode="after")
    def valid(self):
        if self.operation == "ratio":
            valid = self.field is None and self.numerator and self.denominator
        else:
            valid = (
                not self.numerator
                and not self.denominator
                and ((self.field is None) == (self.operation == "count_rows"))
            )
        if not valid:
            raise ValueError("指标聚合字段或比值组成不完整。")
        return self


class RuleDimension(Definition):
    field: Column
    label: str = Field(min_length=1, max_length=100)


class Allocation(Definition):
    entity: Column
    weight: Column


class QualityRule(Definition):
    id: Id
    label: str = Field(min_length=1, max_length=100)
    kind: Literal[
        "not_null",
        "unique",
        "range",
        "values",
        "not_values",
        "row_identity",
        "functional_dependency",
    ]
    columns: list[Column] = Field(min_length=1, max_length=6)
    severity: Literal["block", "warn"] = "block"
    minimum: float | None = None
    maximum: float | None = None
    values: list[Scalar] = Field(default_factory=list, max_length=40)
    tolerance: float = Field(default=0, ge=0, le=1)

    @model_validator(mode="after")
    def valid(self):
        if self.kind == "range" and (
            len(self.columns) != 1 or self.minimum is None and self.maximum is None
        ):
            raise ValueError("范围检查需要一个字段和至少一个边界。")
        if self.minimum is not None and self.maximum is not None and self.minimum > self.maximum:
            raise ValueError("范围下界不能大于上界。")
        if self.kind in ("values", "not_values") and (len(self.columns) != 1 or not self.values):
            raise ValueError("枚举检查需要一个字段及允许值。")
        if self.kind in ("row_identity", "functional_dependency") and len(self.columns) < 2:
            raise ValueError("恒等式和函数依赖需要至少两个字段。")
        return self


class HypothesisRule(Definition):
    id: Id
    label: str = Field(min_length=1, max_length=160)
    kind: Literal["dimension_driver", "component_identity", "ratio_factors", "missing_evidence"]
    dimensions: list[Id] = Field(default_factory=list, max_length=4)
    total: Id | None = None
    parts: list[Id] = Field(default_factory=list, max_length=6)
    ratio: Id | None = None
    expected_direction: Literal["same", "opposite"] = "same"
    minimum_gross_share_pct: float = Field(default=0, ge=0, le=100)
    note: str = Field(default="", max_length=800)


class InvestigationProfile(Definition):
    profile_id: Id
    dataset_id: str = Field(pattern=r"^[a-z][a-z0-9_-]{0,63}$")
    label: str = Field(min_length=1, max_length=100)
    source_table: Column
    time_field: Column
    frequency: Literal["day", "hour"] | None = None
    coverage: tuple[date, date] | None = None
    base_filters: dict[Column, Scalar] = Field(default_factory=dict, max_length=12)
    metrics: dict[Id, RuleMetric] = Field(min_length=1, max_length=10)
    dimensions: dict[Id, RuleDimension] = Field(min_length=1, max_length=4)
    allocation: Allocation | None = None
    quality: list[QualityRule] = Field(min_length=1, max_length=20)
    hypotheses: list[HypothesisRule] = Field(min_length=1, max_length=8)
    limitations: list[str] = Field(min_length=1, max_length=8)
    max_groups: int = Field(default=5000, ge=1, le=10000)

    @model_validator(mode="after")
    def consistent(self):
        if self.coverage and self.coverage[0] > self.coverage[1]:
            raise ValueError("覆盖区间无效。")
        if len({r.id for r in self.quality}) != len(self.quality) or len(
            {r.id for r in self.hypotheses}
        ) != len(self.hypotheses):
            raise ValueError("质量或假设规则 ID 重复。")
        if len({d.field for d in self.dimensions.values()}) != len(self.dimensions):
            raise ValueError("维度不能重复映射同一字段。")
        for metric in self.metrics.values():
            if metric.operation == "count_distinct" and (
                not self.allocation or metric.field != self.allocation.entity
            ):
                raise ValueError(
                    "去重计数需要登记同一实体的最大权重叶子分配规则，避免维度重复计数。"
                )
            if metric.operation == "ratio" and any(
                key not in self.metrics or self.metrics[key].operation == "ratio"
                for key in (metric.numerator, metric.denominator)
            ):
                raise ValueError("比值只允许引用已定义的可加总基础指标。")
        for rule in self.hypotheses:
            if not set(rule.dimensions) <= self.dimensions.keys():
                raise ValueError("假设引用未知维度。")
            if rule.kind == "component_identity":
                if not rule.parts or any(
                    key not in self.metrics or self.metrics[key].operation == "ratio"
                    for key in [rule.total, *rule.parts]
                ):
                    raise ValueError("组成恒等式需要可加总的整体及组成指标。")
            if rule.kind == "ratio_factors" and (
                rule.ratio not in self.metrics or self.metrics[rule.ratio].operation != "ratio"
            ):
                raise ValueError("因素规则必须引用比值指标。")
        queries = 5 + sum(
            6 * len(rule.dimensions or self.dimensions)
            if rule.kind == "dimension_driver"
            else 2
            if rule.kind == "component_identity"
            else 0
            for rule in self.hypotheses
        )
        if queries > 40:
            raise ValueError("规则的最坏查询规模超过单次调查 40 条上限，请减少假设或维度。")
        return self

    def columns(self):
        fields = {self.time_field, *self.base_filters}
        fields.update(d.field for d in self.dimensions.values())
        fields.update(m.field for m in self.metrics.values() if m.field)
        for rule in self.quality:
            fields.update(rule.columns)
        if self.allocation:
            fields.update((self.allocation.entity, self.allocation.weight))
        return fields


class RuleStore:
    def __init__(self, settings):
        self.settings, self.catalog = settings, Catalog(settings)

    def validate_source(self, profile, snapshot, *, check_semantics=True):
        if snapshot["dataset_id"] != profile.dataset_id:
            raise DataAgentError("规则与快照数据集不一致。")
        grant = PolicyStore(self.catalog).authorize(profile.dataset_id)
        if snapshot["metric_version"] == "managed_v1":
            if not profile.coverage:
                raise DataAgentError("资产调查规则需要声明历史日期覆盖范围。")
            if profile.source_table != "asset_data":
                raise DataAgentError("资产调查只允许已发布资产自身的表。")
            fields = set(json.loads(snapshot["manifest_json"])["columns"])
            if grant.grant:
                fields &= set(grant.grant.columns)
            if not profile.columns() <= fields:
                raise DataAgentError("调查规则需要的字段不存在或当前账号无权使用。")
        else:
            if profile.source_table not in ALLOWED_TABLES:
                raise DataAgentError("调查表不在原生快照的允许范围。")
            with duckdb.connect(
                str(checked_path(self.settings, snapshot["relative_path"])),
                read_only=True,
                config=sandbox_config(self.settings),
            ) as con:
                fields = {
                    row[0]
                    for row in con.execute(
                        "DESCRIBE " + sql_identifier(profile.source_table)
                    ).fetchall()
                }
            if not profile.columns() <= fields:
                raise DataAgentError("调查规则引用了快照中不存在的字段。")
        with duckdb.connect(
            str(checked_path(self.settings, snapshot["relative_path"])),
            read_only=True,
            config=sandbox_config(self.settings),
        ) as con:
            types = {
                row[0]: row[1]
                for row in con.execute(
                    "DESCRIBE " + sql_identifier(profile.source_table)
                ).fetchall()
            }
        numeric = {m.field for m in profile.metrics.values() if m.operation == "sum"}
        if profile.allocation:
            numeric.add(profile.allocation.weight)
        for rule in profile.quality:
            if rule.kind in ("range", "row_identity"):
                numeric.update(rule.columns)
        if any(family(types[column]) != "number" for column in numeric):
            raise DataAgentError("调查计算或数值检查字段没有发布为数值类型，请先调整数据资产类型。")
        return self.check_semantics(profile) if check_semantics else None

    def check_semantics(self, profile):
        if not profile.dataset_id.startswith("asset_"):
            return None
        from .governed_semantics import GovernedSemantics

        governance = GovernedSemantics(self.settings)
        revision = governance.active(profile.dataset_id)
        if not revision:
            return None  # Standalone profiles can precede a general semantic model.
        model = governance._model(profile.dataset_id, revision)
        for key, metric in profile.metrics.items():
            kpi = model.kpis.get(key)
            if kpi is None or model.tables.get(kpi.root) != profile.dataset_id:
                raise DataAgentError("调查指标尚未在当前资产语义目录中登记，需先对齐 KPI 定义。")
            expected_field = kpi.root + "." + metric.field if metric.field else None
            operands = (
                (metric.numerator, metric.denominator) if metric.operation == "ratio" else None
            )
            expected_filters = (
                sorted(
                    (kpi.root + "." + k, "eq", dumps(v)) for k, v in profile.base_filters.items()
                )
                if metric.operation != "ratio"
                else []
            )
            actual_filters = sorted((f.field, f.op, dumps(f.value)) for f in kpi.filters)
            if (
                kpi.operation,
                kpi.field,
                kpi.operands,
                kpi.unit,
                kpi.precision,
                actual_filters,
            ) != (
                metric.operation,
                expected_field,
                operands,
                metric.unit,
                metric.precision,
                expected_filters,
            ):
                raise DataAgentError(
                    "调查指标与当前资产语义目录的计算、单位或筛选不一致，不能静默发布。"
                )
        return revision

    def publish(self, profile):
        require_role(self.settings, "admin")
        profile = InvestigationProfile.model_validate(profile)
        snapshot = self.catalog.latest(profile.dataset_id)
        if not snapshot:
            raise DataAgentError("请先发布对应的数据资产。")
        self.validate_source(profile, snapshot)
        payload = dumps(profile.model_dump(mode="json"))
        revision = "rules_" + digest(payload.encode())[:20]
        with self.catalog.connect() as con:
            con.execute("BEGIN")
            con.execute(
                "INSERT INTO investigation_rule_versions VALUES (?,?,?,?,?,?) ON CONFLICT DO NOTHING",
                [
                    profile.dataset_id,
                    profile.profile_id,
                    revision,
                    self.settings.actor,
                    now(),
                    payload,
                ],
            )
            con.execute(
                "INSERT INTO investigation_rule_releases VALUES (?,?,?) ON CONFLICT(dataset_id,profile_id) DO UPDATE SET revision=excluded.revision",
                [profile.dataset_id, profile.profile_id, revision],
            )
            self.catalog.event(
                "investigation_rules_published",
                revision,
                {"dataset": profile.dataset_id, "profile": profile.profile_id},
                connection=con,
            )
            con.execute("COMMIT")
        return revision

    def active(self, dataset, profile_id=None):
        rows = self.catalog.select(
            "SELECT v.revision,v.document_json FROM investigation_rule_releases r JOIN investigation_rule_versions v "
            "ON r.dataset_id=v.dataset_id AND r.profile_id=v.profile_id AND r.revision=v.revision "
            "WHERE r.dataset_id=?"
            + (" AND r.profile_id=?" if profile_id else "")
            + " ORDER BY r.profile_id",
            [dataset, profile_id] if profile_id else [dataset],
        )
        if not rows:
            return None
        if len(rows) != 1:
            raise DataAgentError("当前数据集有多个调查规则，请指定 profile_id。")
        return InvestigationProfile.model_validate_json(rows[0]["document_json"]), rows[0][
            "revision"
        ]

    def available(self, dataset):
        rows = self.catalog.select(
            "SELECT profile_id FROM investigation_rule_releases WHERE dataset_id=? ORDER BY profile_id",
            [dataset],
        )
        visible = []
        snapshot = self.catalog.latest(dataset)
        if not snapshot:
            return visible
        for row in rows:
            try:
                profile, revision = self.active(dataset, row["profile_id"])
                self.validate_source(profile, snapshot)
                visible.append(
                    {
                        "profile_id": profile.profile_id,
                        "label": profile.label,
                        "revision": revision,
                        "time_field": profile.time_field,
                        "frequency": profile.frequency,
                        "limitations": profile.limitations,
                        "coverage": profile.model_dump(mode="json")["coverage"],
                        "metrics": {
                            k: m.model_dump(mode="json") for k, m in profile.metrics.items()
                        },
                        "dimensions": {k: d.model_dump() for k, d in profile.dimensions.items()},
                    }
                )
            except DataAgentError:
                continue
        return visible


def load_profile(path):
    path = Path(path)
    if path.stat().st_size > 128_000:
        raise DataAgentError("调查规则配置超过 128 KB。")
    return InvestigationProfile.model_validate_json(path.read_text(encoding="utf-8-sig"))
