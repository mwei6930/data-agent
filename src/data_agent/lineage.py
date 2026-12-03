import json

import sqlglot
from sqlglot import exp
from sqlglot.lineage import lineage
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import build_scope

from .access import PolicyStore, sql_identifier
from .catalog import Catalog
from .common import DataAgentError
from .pipeline import ALLOWED_TABLES

TABLE_PARENTS = {
    "fact_order_items": ["orders", "order_items", "customers", "products"],
    "fact_orders": ["orders", "order_items", "customers"],
    "daily_metrics": ["fact_order_items"],
}


def analyze_sql(con, sql, query_id, allowed_tables=ALLOWED_TABLES):
    schema = {
        table: {r[0]: r[1] for r in con.execute(f"DESCRIBE {sql_identifier(table)}").fetchall()}
        for table in allowed_tables
    }
    tree = sqlglot.parse_one(sql, read="duckdb")
    fields, controls, unknown = [], [], []
    tables = []
    try:
        qualified = qualify(tree.copy(), dialect="duckdb", schema=schema)
        root_scope = build_scope(qualified)
        used_scopes, physical_tables, visited = [], set(), set()

        def visit(scope):
            if id(scope) in visited:
                return
            visited.add(id(scope))
            used_scopes.append(scope)
            for _, source in scope.selected_sources.values():
                if isinstance(source, exp.Table):
                    physical_tables.add(source.name)
                else:
                    visit(source)
            for union_scope in scope.set_operation_scopes:
                visit(union_scope)

        if root_scope:
            visit(root_scope)
        tables = sorted(physical_tables)
        for projection in qualified.selects:
            name = projection.alias_or_name
            try:
                node = lineage(name, qualified, schema=schema, dialect="duckdb")
                sources = set()
                for item in node.walk():
                    if not item.downstream and isinstance(item.expression, exp.Table):
                        column = item.name.rsplit(".", 1)[-1].strip('"')
                        sources.add((item.expression.name, column))
                dependencies = [
                    {"table": t, "column": c, "type": "value"} for t, c in sorted(sources)
                ]
                rowset = not dependencies and any(
                    isinstance(n, exp.AggFunc) for n in projection.walk()
                )
                if rowset:
                    dependencies = [{"table": t, "column": "*", "type": "rowset"} for t in tables]
                fields.append(
                    {
                        "output": name,
                        "status": "registered" if rowset else "verified",
                        "dependencies": dependencies,
                        "expression": projection.sql(dialect="duckdb"),
                    }
                )
            except Exception as exc:
                fields.append(
                    {
                        "output": name,
                        "status": "unknown",
                        "dependencies": [],
                        "reason": type(exc).__name__,
                    }
                )
        for scope in used_scopes:
            for clause in list(scope.expression.find_all(exp.Where)) + list(
                scope.expression.find_all(exp.Join)
            ):
                # Nested scopes and CTE-derived filters are deliberately marked unknown.
                if any(isinstance(n, exp.Select) for n in clause.walk()):
                    unknown.append("含子查询的过滤／关联条件，第一期未解析其控制依赖。")
                    continue
                kind = "filter" if isinstance(clause, exp.Where) else "join"
                for col in clause.find_all(exp.Column):
                    source = scope.sources.get(col.table)
                    if isinstance(source, exp.Table):
                        item = {"table": source.name, "column": col.name, "type": kind}
                        if item not in controls:
                            controls.append(item)
                    else:
                        unknown.append(f"{kind} 依赖 {col.sql()} 涉及派生作用域，未展开。")
    except Exception as exc:
        unknown.append(f"字段依赖解析失败：{type(exc).__name__}")
    return {
        "query_id": query_id,
        "tables": tables,
        "fields": fields,
        "control_dependencies": controls,
        "unknown": sorted(set(unknown)),
        "method": "SQLGlot with full schema; pipeline table mappings explicitly registered",
    }


def get_lineage(catalog: Catalog, *, query_id=None, snapshot_id=None):
    query = None
    if query_id:
        rows = catalog.select("SELECT * FROM queries WHERE query_id=?", [query_id])
        if not rows:
            raise DataAgentError("查询记录不存在。")
        query = rows[0]
        snapshot_id = query["snapshot_id"]
    if not snapshot_id:
        raise DataAgentError("请提供 query_id 或 snapshot_id。")
    snapshot = catalog.snapshot(snapshot_id)
    manifest = json.loads(snapshot["manifest_json"])
    sql_lineage = json.loads(query["lineage_json"]) if query else {}
    if snapshot["metric_version"] == "managed_v1":
        policies = PolicyStore(catalog)
        access = policies.authorize(snapshot["dataset_id"])
        context = json.loads(query["context_json"]) if query else {}
        if query:
            policies.check_query(snapshot["dataset_id"], context)
        if trace := context.get("_governed"):
            qid = "query:" + query_id
            nodes = [
                {
                    "id": qid,
                    "label": trace["definition"]["label"],
                    "kind": "query",
                    "layer": 1,
                    "status": query["status"],
                    "details": {
                        "query_id": query_id,
                        "sql": query["sql"],
                        "semantic_revision": trace["revision"],
                    },
                }
            ]
            edges = []
            for alias in trace["used_tables"]:
                source = catalog.snapshot(trace["sources"][alias])
                current = policies.authorize(source["dataset_id"])
                source_fields = (
                    current.grant.columns
                    if current.grant
                    else list(json.loads(source["manifest_json"])["columns"])
                )
                node_id = f"semantic:{alias}:{source['snapshot_id']}"
                nodes.append(
                    {
                        "id": node_id,
                        "label": f"{alias} · {source['dataset_id']}",
                        "kind": "snapshot",
                        "layer": 0,
                        "status": "verified",
                        "details": {"snapshot_id": source["snapshot_id"], "columns": source_fields},
                    }
                )
                edges.append({"source": node_id, "target": qid, "type": "data"})
            policies.check_query(snapshot["dataset_id"], context)
            return managed_lineage(snapshot, query, sql_lineage, []) | {
                "nodes": nodes,
                "edges": edges,
            }
        fields = access.grant.columns if access.grant else list(manifest["columns"])
        return managed_lineage(snapshot, query, sql_lineage, fields)
    counts = json.loads(snapshot["row_counts_json"])
    nodes, edges = {}, []

    def add_node(id, label, kind, layer, details, status="registered"):
        nodes[id] = {
            "id": id,
            "label": label,
            "kind": kind,
            "layer": layer,
            "status": status,
            "details": details,
        }

    def add_edge(source, target, kind="data"):
        item = {"source": source, "target": target, "type": kind}
        if item not in edges:
            edges.append(item)

    group_id = f"batches:{snapshot_id}"
    add_node(
        group_id,
        f"输入批次集合 ({len(manifest['batch_ids'])})",
        "batch_group",
        1,
        {"batch_ids": manifest["batch_ids"], "inputs": manifest["inputs"]},
    )
    for batch in manifest["inputs"]:
        for table, file in batch["original_files"].items():
            id = f"file:{file['sha256']}"
            add_node(id, file["filename"], "source_file", 0, file)
            add_edge(id, group_id)
    tables = set(sql_lineage.get("tables", ALLOWED_TABLES))
    pending = list(tables)
    while pending:
        for parent in TABLE_PARENTS.get(pending.pop(), []):
            if parent not in tables:
                tables.add(parent)
                pending.append(parent)
    for table in sorted(tables):
        parents = TABLE_PARENTS.get(table, [])
        layer = 4 if table == "daily_metrics" else 3 if parents else 2
        add_node(
            f"table:{table}",
            table,
            "table",
            layer,
            {
                "table": table,
                "snapshot_id": snapshot_id,
                "rows": counts.get(table),
                "sql": manifest["transforms"].get(table),
                "code_version": snapshot["code_version"],
                "note": "流水线依赖显式登记；字段依赖在查询中另行解析。",
            },
        )
        if not parents:
            add_edge(group_id, f"table:{table}")
        for parent in parents:
            add_edge(f"table:{parent}", f"table:{table}")
    sid = f"snapshot:{snapshot_id}"
    add_node(
        sid,
        "已发布快照",
        "snapshot",
        5,
        {
            "snapshot_id": snapshot_id,
            "run_id": snapshot["run_id"],
            "created_at": snapshot["created_at"],
            "metric_version": snapshot["metric_version"],
            "coverage": manifest["coverage"],
            "quality": json.loads(snapshot["quality_json"]),
            "manifest": manifest,
        },
        "verified",
    )
    for table in sql_lineage.get("tables", ALLOWED_TABLES):
        add_edge(f"table:{table}", sid)
    if query:
        qid = f"query:{query_id}"
        add_node(
            qid,
            "查询与结果",
            "query",
            6,
            {
                "query_id": query_id,
                "snapshot_id": snapshot_id,
                "sql": query["sql"],
                "context": json.loads(query["context_json"]),
                "status": query["status"],
                "duration_ms": query["duration_ms"],
                "columns": json.loads(query["columns_json"]),
                "metric_version": snapshot["metric_version"],
            },
            "verified" if query["status"] == "succeeded" else "unknown",
        )
        add_edge(sid, qid)
    return {
        "snapshot_id": snapshot_id,
        "query_id": query_id,
        "dataset_id": snapshot["dataset_id"],
        "nodes": list(nodes.values()),
        "edges": edges,
        "sql_lineage": sql_lineage,
        "batch_count": len(manifest["batch_ids"]),
        "metric_version": snapshot["metric_version"],
    }


def managed_lineage(snapshot, query, sql_lineage, fields):
    snapshot_id = snapshot["snapshot_id"]
    sid = f"snapshot:{snapshot_id}"
    nodes = [
        {
            "id": sid,
            "label": "资产快照",
            "kind": "snapshot",
            "layer": 0,
            "status": "verified",
            "details": {"snapshot_id": snapshot_id, "columns": fields},
        }
    ]
    edges = []
    query_id = query["query_id"] if query else None
    if query:
        qid = f"query:{query_id}"
        nodes.append(
            {
                "id": qid,
                "label": "授权查询",
                "kind": "query",
                "layer": 1,
                "status": query["status"],
                "details": {"query_id": query_id, "sql": query["sql"]},
            }
        )
        edges.append({"source": sid, "target": qid, "type": "data"})
    return {
        "snapshot_id": snapshot_id,
        "query_id": query_id,
        "dataset_id": snapshot["dataset_id"],
        "nodes": nodes,
        "edges": edges,
        "sql_lineage": sql_lineage,
        "batch_count": 0,
        "metric_version": snapshot["metric_version"],
    }


def column_graph(sql_lineage):
    """A separate column view keeps value and filter/join dependencies distinguishable."""
    nodes, edges = {}, []
    for field in sql_lineage.get("fields", []):
        out = "output:" + field["output"]
        nodes[out] = {
            "id": out,
            "label": field["output"],
            "layer": 1,
            "kind": "output",
            "status": field["status"],
            "details": field,
        }
        for dep in field["dependencies"]:
            id = dep["table"] + "." + dep["column"]
            nodes[id] = {
                "id": id,
                "label": id,
                "layer": 0,
                "kind": "column",
                "status": "verified",
                "details": dep,
            }
            edges.append({"source": id, "target": out, "type": "value"})
    for dep in sql_lineage.get("control_dependencies", []):
        id = dep["table"] + "." + dep["column"]
        nodes[id] = {
            "id": id,
            "label": id,
            "layer": 0,
            "kind": "column",
            "status": "verified",
            "details": dep,
        }
        control_id = "control:" + dep["type"]
        nodes[control_id] = {
            "id": control_id,
            "label": "过滤条件" if dep["type"] == "filter" else "关联条件",
            "layer": 1,
            "kind": "control",
            "status": "verified",
            "details": {"type": dep["type"]},
        }
        edges.append({"source": id, "target": control_id, "type": dep["type"]})
    return {"nodes": list(nodes.values()), "edges": edges}
