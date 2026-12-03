"""Entity-set reasoning over authorized relations."""

from typing import Literal

from pydantic import Field

from .access import sql_identifier as ident
from .common import DataAgentError
from .semantic_model import (
    CompiledKPI,
    Definition,
    Filter,
    Id,
    Ref,
    check_filter,
    family,
    filter_sql,
    shortest_path,
    sql_field,
)


class CohortRequest(Definition):
    root: Id
    entity: Ref
    left: list[Filter] = Field(min_length=1, max_length=8)
    right: list[Filter] = Field(min_length=1, max_length=8)
    operation: Literal["overlap", "left_only", "either"] = "overlap"


def compile_cohorts(model, spec, schema):
    if spec.root not in schema:
        raise DataAgentError("未知事实表。")
    fields, all_edges = {spec.entity}, {}

    def cohort(filters):
        used = {spec.entity, *(f.field for f in filters)}
        fields.update(used)
        edges = {}
        for field in sorted(used):
            table, column = field.split(".")
            if column not in schema.get(table, {}):
                raise DataAgentError(f"未知或未授权字段：{field}")
            for edge in shortest_path(model.relationships, spec.root, table):
                if edge.right in edges and edges[edge.right] != edge:
                    raise DataAgentError("关联路径冲突，请先明确分析关系。")
                edges[edge.right] = edge
                if edge.right in all_edges and all_edges[edge.right] != edge:
                    raise DataAgentError("两侧条件需要不一致的关联路径。")
                all_edges[edge.right] = edge
        for f in filters:
            table, column = f.field.split(".")
            check_filter(f, family(schema[table][column]))
        entity = sql_field(spec.entity)
        sql = f"SELECT DISTINCT {entity} AS entity_id FROM {ident(spec.root)}"
        for edge in edges.values():
            key = " AND ".join(
                f"{ident(edge.left)}.{ident(a)}={ident(edge.right)}.{ident(b)}"
                for a, b in edge.keys
            )
            sql += f" LEFT JOIN {ident(edge.right)} ON {key}"
        sql += f" WHERE {entity} IS NOT NULL AND " + " AND ".join(map(filter_sql, filters))
        return sql

    left, right = cohort(spec.left), cohort(spec.right)
    match = {"overlap": "in_a=1 AND in_b=1", "left_only": "in_a=1 AND in_b=0",
             "either": "in_a=1 OR in_b=1"}[spec.operation]
    sql = (
        f"WITH cohort_a AS ({left}), cohort_b AS ({right}), "
        "tagged AS (SELECT entity_id, 1 AS in_a, 0 AS in_b FROM cohort_a "
        "UNION ALL SELECT entity_id, 0 AS in_a, 1 AS in_b FROM cohort_b), "
        "entities AS (SELECT entity_id, max(in_a) AS in_a, max(in_b) AS in_b "
        "FROM tagged GROUP BY entity_id) "
        "SELECT count(*) FILTER (WHERE in_a=1) AS left_count, "
        "count(*) FILTER (WHERE in_b=1) AS right_count, "
        f"count(*) FILTER (WHERE {match}) AS entity_count FROM entities"
    )
    return CompiledKPI(
        sql, "entity_count", set(), set(), fields, list(all_edges.values()),
        {"left_count": "条件 A 的去重实体", "right_count": "条件 B 的去重实体", "entity_count": "集合运算结果"},
        None,
    )
