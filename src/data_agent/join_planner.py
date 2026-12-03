"""Build explicit joins from the active catalog without guessing join keys."""

from itertools import islice
from typing import Literal

from pydantic import Field

from .access import sql_identifier as ident
from .common import DataAgentError
from .query_policy import explain_plan
from .semantic_model import (
    CompiledKPI,
    Definition,
    Filter,
    Id,
    Ref,
    SemanticModel,
    check_filter,
    family,
    filter_sql,
    shortest_path,
    sql_field,
)


class JoinRequest(Definition):
    root: Id
    columns: dict[Id, Ref] = Field(min_length=1, max_length=25)
    filters: list[Filter] = Field(default_factory=list, max_length=12)
    kind: Literal["auto", "inner", "left", "right", "full"] = "auto"
    retain: Literal["matched", "root", "target", "all"] = "root"
    limit: int = Field(default=100, ge=1, le=10000)


def native_joins(relations):
    return SemanticModel(
        tables={name: name for edge in relations for name in (edge[0], edge[2])},
        relationships=[{"left": a, "right": b, "keys": [(x, y)]} for a, x, b, y in relations],
    )


def compile_join(model, request, schema):
    if request.root not in schema:
        raise DataAgentError("未知根表。")
    fields = set(request.columns.values()) | {f.field for f in request.filters}
    for field in fields:
        table, col = field.split(".")
        if col not in schema.get(table, {}):
            raise DataAgentError(f"未知或未授权的字段：{field}")
    for filt in request.filters:
        table, col = filt.field.split(".")
        check_filter(filt, family(schema[table][col]))
    joined = {}
    for table in sorted({field.split(".")[0] for field in fields}):
        for edge in shortest_path(model.relationships, request.root, table):
            if edge.right in joined and joined[edge.right] != edge:
                raise DataAgentError("关联路径冲突，请调整成本。")
            joined[edge.right] = edge
    if not joined:
        raise DataAgentError("请选择至少两个表的字段。")
    kind = (
        {"matched": "inner", "root": "left", "target": "right", "all": "full"}[request.retain]
        if request.kind == "auto"
        else request.kind
    )
    if len(joined) > 1 and kind in ("right", "full"):
        raise DataAgentError("保留右侧或两侧时须明确一对表；多跳保留根表使用 LEFT。")
    sql = render_join(request, joined.values(), kind)
    return CompiledKPI(
        sql,
        "join_result",
        set(),
        set(),
        fields,
        list(joined.values()),
        dict(request.columns),
        None,
    ), kind


def render_join(request, edges, kind):
    projections = ", ".join(
        f"{sql_field(field)} AS {ident(label)}" for label, field in request.columns.items()
    )
    sql = f"SELECT {projections} FROM {ident(request.root)}"
    for edge in edges:
        on = " AND ".join(
            f"{ident(edge.left)}.{ident(a)}={ident(edge.right)}.{ident(b)}" for a, b in edge.keys
        )
        sql += f" {kind.upper()} JOIN {ident(edge.right)} ON {on}"
    if request.filters:
        sql += " WHERE " + " AND ".join(map(filter_sql, request.filters))
    return sql + f" LIMIT {request.limit}"


def optimize_join_order(con, request, edges, kind):
    def schedules(known, remaining):
        if not remaining:
            yield []
        for index, edge in enumerate(remaining):
            if edge.left in known:
                for rest in schedules(
                    known | {edge.right}, remaining[:index] + remaining[index + 1 :]
                ):
                    yield [edge, *rest]

    best = None
    # LIMIT without ORDER BY can change the visible subset on a reorder. Add a stable
    # output ordering for generated plans before comparing equivalent alternatives.
    base, limit = render_join(request, edges, kind).rsplit(" LIMIT ", 1)
    order = " ORDER BY " + ", ".join(str(i + 1) for i in range(len(request.columns)))
    original = base + order + " LIMIT " + limit
    if kind != "inner":
        return original, {"join_kind": kind, "evaluated_orders": 1}
    count = 0
    for schedule in islice(schedules({request.root}, list(edges)), 12):
        head, n = render_join(request, schedule, kind).rsplit(" LIMIT ", 1)
        sql = head + order + " LIMIT " + n
        plan = explain_plan(con, sql)
        key = (plan.peak_rows + plan.scan_rows, sum(edge.cost for edge in schedule), count)
        if best is None or key < best[0]:
            best = key, sql, schedule
        count += 1
    return best[1], {
        "join_kind": kind,
        "evaluated_orders": count,
        "join_order": [request.root, *(edge.right for edge in best[2])],
    }
