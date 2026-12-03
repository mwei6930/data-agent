"""Typed definitions and compilation for governed, snapshot-based analytics."""

import heapq
import math
import re
from dataclasses import dataclass
from datetime import date
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from .access import sql_identifier as ident
from .common import DataAgentError

Id = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{0,62}$")]
Ref = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{0,62}\.[a-z_][a-z0-9_]{0,127}$")]
SourceId = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_-]{0,63}$")]
Text = Annotated[str, Field(min_length=1, max_length=100)]
Scalar = Annotated[str, Field(max_length=200)] | bool | int | float


class Definition(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class Concept(Definition):
    field: Ref
    label: Text
    aliases: list[Text] = Field(default_factory=list, max_length=12)
    parent: Id | None = None
    description: str = Field(default="", max_length=400)


class Filter(Definition):
    field: Ref
    op: Literal["eq", "ne", "gt", "gte", "lt", "lte", "in", "is_null", "not_null"] = "eq"
    value: Scalar | list[Scalar] | None = None

    @model_validator(mode="after")
    def check_value(self):
        if self.op in ("is_null", "not_null"):
            valid = self.value is None
        elif self.op == "in":
            valid = isinstance(self.value, list) and 1 <= len(self.value) <= 40
        else:
            valid = self.value is not None and not isinstance(self.value, list)
        values = self.value if isinstance(self.value, list) else [self.value]
        if not valid or any(
            (isinstance(v, float) and not math.isfinite(v))
            or (type(v) is int and abs(v) > 2**63 - 1)
            for v in values
        ):
            raise ValueError("过滤条件与比较值不匹配。")
        return self


class Relationship(Definition):
    left: Id
    right: Id
    keys: list[tuple[Id, Id]] = Field(min_length=1, max_length=4)
    cardinality: Literal["many_to_one", "one_to_one"] = "many_to_one"
    cost: int = Field(default=1, ge=1, le=100)

    @model_validator(mode="after")
    def check_keys(self):
        if self.left == self.right or any(
            len({pair[i] for pair in self.keys}) != len(self.keys) for i in (0, 1)
        ):
            raise ValueError("关联两端必须是不同的表，每侧不能重复引用关联键。")
        return self

    def reverse(self):
        return self.model_copy(
            update={"left": self.right, "right": self.left, "keys": [(b, a) for a, b in self.keys]}
        )


Aggregate = Literal[
    "sum",
    "avg",
    "min",
    "max",
    "count",
    "count_distinct",
    "count_rows",
    "add",
    "subtract",
    "multiply",
    "ratio",
]
MATH = {"add": "+", "subtract": "-", "multiply": "*", "ratio": "/"}


class KPI(Definition):
    label: Text
    aliases: list[Text] = Field(default_factory=list, max_length=12)
    description: str = Field(default="", max_length=400)
    unit: str = Field(default="", max_length=24)
    root: Id
    operation: Aggregate
    field: Ref | None = None
    operands: tuple[Id, Id] | None = None
    filters: list[Filter] = Field(default_factory=list, max_length=12)
    date_field: Ref | None = None
    precision: int = Field(default=2, ge=0, le=6)

    @model_validator(mode="after")
    def check_operation(self):
        if self.operation in MATH:
            if self.operands is None or self.field is not None or self.filters:
                raise ValueError("复合 KPI 需指定两个指标；条件写在组成指标中。")
        elif self.operands is not None or (self.field is None) != (self.operation == "count_rows"):
            raise ValueError("聚合 KPI 需指定字段；行数统计无需指定字段。")
        return self


def normalized(term):
    return " ".join(term.casefold().split())


class SemanticModel(Definition):
    tables: dict[Id, SourceId] = Field(min_length=1, max_length=12)
    concepts: dict[Id, Concept] = Field(default_factory=dict, max_length=80)
    relationships: list[Relationship] = Field(default_factory=list, max_length=24)
    kpis: dict[Id, KPI] = Field(default_factory=dict, max_length=40)

    @model_validator(mode="after")
    def check_definitions(self):
        names = {}
        for key, item in [*self.concepts.items(), *self.kpis.items()]:
            for term in [key, item.label, *item.aliases]:
                name = normalized(term)
                if not name or (name in names and names[name] != key):
                    raise ValueError(f"语义名称或同义词有冲突：{term}")
                names[name] = key
        if self.concepts.keys() & self.kpis.keys():
            raise ValueError("术语和 KPI 不能使用同一个 ID。")
        for key in self.concepts:
            seen = set()
            while key:
                if key in seen or key not in self.concepts:
                    raise ValueError("业务层级有循环或引用未知父级。")
                seen.add(key)
                key = self.concepts[key].parent
        endpoints = [frozenset((r.left, r.right)) for r in self.relationships]
        if len(set(endpoints)) != len(endpoints):
            raise ValueError("同一对表仅允许一条治理关系；组合键请写在同一条关系中。")
        for key in self.kpis:
            self.dependencies(key)
        return self

    def dependencies(self, key, stack=()):
        if key in stack or key not in self.kpis or len(stack) >= 8:
            raise ValueError("KPI 依赖未知、形成循环或嵌套过深。")
        item = self.kpis[key]
        used = {key}
        for child in item.operands or ():
            used.update(self.dependencies(child, (*stack, key)))
            if self.kpis[child].root != item.root:
                raise ValueError("组成指标必须使用相同事实表粒度。")
        return used

    def resolve(self, term, kind):
        entries = self.kpis if kind == "kpi" else self.concepts
        word = normalized(term)
        for key, item in entries.items():
            if word in {normalized(v) for v in [key, item.label, *item.aliases]}:
                return key
        raise DataAgentError("未知 KPI 或业务术语，请使用已发布模型中的名称。")

    def check_schema(self, schema):
        def check(ref):
            alias, column = ref.split(".")
            if column not in schema.get(alias, {}):
                raise DataAgentError(f"字段 {ref} 不存在或当前账号无权访问。")
            return family(schema[alias][column])

        for concept in self.concepts.values():
            check(concept.field)
        for edge in self.relationships:
            for left, right in edge.keys:
                a, b = check(f"{edge.left}.{left}"), check(f"{edge.right}.{right}")
                if a != b or a in ("nested", "other"):
                    raise DataAgentError("关联键类型不兼容。")
        types = {}
        for key, kpi in self.kpis.items():
            if kpi.root not in schema:
                raise DataAgentError(f"KPI 的事实表 {kpi.root} 不存在。")
            if kpi.field:
                kind = check(kpi.field)
                if kpi.operation in ("sum", "avg") and kind != "number":
                    raise DataAgentError("求和与平均值要求数值字段。")
                if kind in ("nested", "other"):
                    raise DataAgentError("此字段类型不支持 KPI 聚合。")
                types[key] = kind if kpi.operation in ("min", "max") else "number"
            else:
                types[key] = "number"
            if kpi.date_field and check(kpi.date_field) not in ("date", "string"):
                raise DataAgentError("时间窗口需要日期、时间戳或 ISO 日期文本。")
            for filt in kpi.filters:
                check_filter(filt, check(filt.field))
        for kpi in self.kpis.values():
            if kpi.operands and any(types[key] != "number" for key in kpi.operands):
                raise DataAgentError("复合 KPI 的组成指标必须输出数值。")


def family(kind):
    if "[" in kind or kind.startswith(("STRUCT", "MAP", "UNION")):
        return "nested"
    if re.match(r"^(U?(TINY|SMALL|BIG|HUGE)?INT\b|DECIMAL\b|DOUBLE\b|FLOAT\b|REAL\b)", kind):
        return "number"
    if kind.startswith(("DATE", "TIMESTAMP")):
        return "date"
    if kind.startswith(("VARCHAR", "CHAR", "ENUM", "UUID")):
        return "string"
    if kind == "BOOLEAN":
        return "boolean"
    return "other"


def check_filter(filt, kind):
    if kind in ("nested", "other"):
        raise DataAgentError("此字段类型不支持 KPI 条件。")
    if filt.value is None:
        return
    values = filt.value if isinstance(filt.value, list) else [filt.value]
    accepted = {
        "number": (int, float),
        "string": (str,),
        "date": (str,),
        "boolean": (bool,),
    }[kind]
    if any(type(value) not in accepted for value in values):
        raise DataAgentError(f"{filt.field} 的筛选值与字段类型不匹配。")


class KPIRequest(Definition):
    kpi: Text
    group_by: list[Text] = Field(default_factory=list, max_length=6)
    filters: list[Filter] = Field(default_factory=list, max_length=12)
    start_date: date | None = None
    end_date: date | None = None
    date_grain: Literal["day", "week", "month", "quarter", "year"] | None = None

    @model_validator(mode="after")
    def check_dates(self):
        if self.start_date and self.end_date and self.start_date > self.end_date:
            raise ValueError("开始日期不能晚于结束日期。")
        if self.end_date == date.max:
            raise ValueError("截止日期超出范围。")
        return self


def shortest_path(edges, root, target):
    """Return the sole cheapest fanout-safe path, never guessing an ambiguous path."""
    if root == target:
        return []
    queue = [(0, 0, root, [], {root})]
    sequence, best, winners, distances = 0, None, [], {}
    while queue:
        cost, _, node, path, seen = heapq.heappop(queue)
        if best is not None and cost > best:
            break
        if cost > distances.get(node, cost):
            continue
        distances[node] = cost
        if node == target:
            best = cost
            winners.append(path)
            if len(winners) > 1:
                raise DataAgentError(f"{root} 到 {target} 存在等成本路径，请调整关联成本。")
            continue
        for relation in edges:
            edge = relation
            if relation.right == node and relation.cardinality == "one_to_one":
                edge = relation.reverse()
            if edge.left == node and edge.right not in seen:
                sequence += 1
                heapq.heappush(
                    queue,
                    (cost + edge.cost, sequence, edge.right, [*path, edge], seen | {edge.right}),
                )
    if not winners:
        raise DataAgentError(f"{root} 到 {target} 没有可保持事实表粒度的关联路径。")
    return winners[0]


def sql_field(ref):
    return ".".join(ident(p) for p in ref.split("."))


def literal(value):
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    return str(value)


def filter_sql(filt):
    ref = sql_field(filt.field)
    if filt.op in ("is_null", "not_null"):
        return ref + (" IS NULL" if filt.op == "is_null" else " IS NOT NULL")
    if filt.op == "in":
        return ref + " IN (" + ", ".join(map(literal, filt.value)) + ")"
    op = {"eq": "=", "ne": "<>", "gt": ">", "gte": ">=", "lt": "<", "lte": "<="}[filt.op]
    return f"{ref} {op} {literal(filt.value)}"


@dataclass(frozen=True)
class CompiledKPI:
    sql: str
    key: str
    metrics: set[str]
    concepts: set[str]
    fields: set[str]
    edges: list[Relationship]
    labels: dict[str, str]
    text_date: str | None


def compile_kpi(model, request, schema):
    key = model.resolve(request.kpi, "kpi")
    main = model.kpis[key]
    deps = model.dependencies(key)
    concepts = [model.resolve(term, "concept") for term in request.group_by]
    if len(set(concepts)) != len(concepts) or "period" in concepts and request.date_grain:
        raise DataAgentError("分组维度重复，或与时间分组列 period 冲突。")
    if key in concepts or key == "period" and request.date_grain:
        raise DataAgentError("KPI 输出名与分组列冲突。")
    groups = [(sql_field(model.concepts[c].field), c) for c in concepts]
    fields = {model.concepts[c].field for c in concepts}
    labels = {c: model.concepts[c].label for c in concepts}
    labels[key] = f"{main.label}（{main.unit}）" if main.unit else main.label
    predicates = []
    text_date = None
    if request.start_date or request.end_date or request.date_grain:
        if not main.date_field:
            raise DataAgentError("该 KPI 未配置时间字段。")
        fields.add(main.date_field)
        timestamp = sql_field(main.date_field)
        alias, column = main.date_field.split(".")
        if family(schema.get(alias, {}).get(column, "")) == "string":
            text_date = main.date_field
            timestamp = f"CAST({timestamp} AS DATE)"
        if request.start_date:
            predicates.append(f"{timestamp} >= DATE '{request.start_date}'")
        if request.end_date:
            predicates.append(f"{timestamp} < DATE '{request.end_date}' + INTERVAL 1 DAY")
        if request.date_grain:
            groups.append(
                (f"CAST(date_trunc('{request.date_grain}', {timestamp}) AS DATE)", "period")
            )
            labels["period"] = "时间周期"
    for filt in request.filters:
        alias, column = filt.field.split(".")
        if column not in schema.get(alias, {}):
            raise DataAgentError(f"字段 {filt.field} 不存在或当前账号无权访问。")
        check_filter(filt, family(schema[alias][column]))
        fields.add(filt.field)
        predicates.append(filter_sql(filt))

    def expr(metric):
        item = model.kpis[metric]
        if item.operands:
            a, b = [expr(child) for child in item.operands]
            if item.operation == "ratio":
                b = f"nullif(({b}), 0)"
            return f"(({a}) {MATH[item.operation]} ({b}))"
        if item.field:
            fields.add(item.field)
        value = sql_field(item.field) if item.field else "*"
        if item.operation == "count_distinct":
            op = f"count(DISTINCT {value})"
        elif item.operation == "count_rows":
            op = "count(*)"
        else:
            op = f"{item.operation}({value})"
        if item.filters:
            fields.update(f.field for f in item.filters)
            op += " FILTER (WHERE " + " AND ".join(filter_sql(f) for f in item.filters) + ")"
        return op

    aggregate = expr(key)
    if main.operation in {"sum", "avg", *MATH}:
        aggregate = f"round(({aggregate}), {main.precision})"
    for ref in fields:
        table, name = ref.split(".")
        if name not in schema.get(table, {}):
            raise DataAgentError(f"字段 {ref} 不存在或当前账号无权访问。")
    planned = {}
    for target in sorted({ref.split(".")[0] for ref in fields}):
        for edge in shortest_path(model.relationships, main.root, target):
            if edge.right in planned and planned[edge.right] != edge:
                raise DataAgentError("多条路径到达同一表，请调整模型关联成本。")
            planned[edge.right] = edge
    selects = [f"{expression} AS {ident(alias)}" for expression, alias in groups]
    sql = f"SELECT {', '.join([*selects, f'{aggregate} AS {ident(key)}'])} FROM {ident(main.root)}"
    for edge in planned.values():
        on = " AND ".join(
            f"{sql_field(edge.left + '.' + a)} = {sql_field(edge.right + '.' + b)}"
            for a, b in edge.keys
        )
        sql += f" LEFT JOIN {ident(edge.right)} ON {on}"
    if predicates:
        sql += " WHERE " + " AND ".join(predicates)
    if groups:
        ordinal = ", ".join(str(i + 1) for i in range(len(groups)))
        sql += f" GROUP BY {ordinal} ORDER BY {ordinal}"
    return CompiledKPI(
        sql, key, deps, set(concepts), fields, list(planned.values()), labels, text_date
    )
