import json
from collections import deque

from .catalog import Catalog
from .common import DataAgentError, digest, dumps, now, uid
from .identity import require_role
from .semantic import SemanticCatalog, load_catalog

BASE = "builtin"
DEFAULT_RELATIONS = [
    ["order_items", "order_id", "orders", "order_id"],
    ["orders", "customer_id", "customers", "customer_id"],
    ["order_items", "product_id", "products", "product_id"],
]
KEYS = {"orders": "order_id", "customers": "customer_id", "products": "product_id"}


def suggested_joins(schema):
    return [
        [table, key, target, key]
        for target, key in KEYS.items()
        if key in schema.get(target, ())
        for table, columns in schema.items()
        if table != target and key in columns
    ]


def join_path(relations, start, end):
    queue = deque([(start, [])])
    seen = {start}
    while queue:
        table, path = queue.popleft()
        if table == end:
            return path
        for left, lhs, right, rhs in relations:
            edge = [left, lhs, right, rhs] if left == table else [right, rhs, left, lhs]
            if edge[0] == table and edge[2] not in seen:
                seen.add(edge[2])
                queue.append((edge[2], [*path, edge]))
    return []


def validate_concepts(concepts):
    if not isinstance(concepts, dict) or len(concepts) > 100:
        raise DataAgentError("业务层级须为不超过 100 项的子级到父级映射。")
    if any(
        not isinstance(value, str) or not 1 <= len(value) <= 80
        for pair in concepts.items()
        for value in pair
    ):
        raise DataAgentError("业务层级名称无效。")
    for name in concepts:
        seen = set()
        while name in concepts:
            if name in seen:
                raise DataAgentError("业务层级不能循环。")
            seen.add(name)
            name = concepts[name]


class WorkspaceSemantics:
    def __init__(self, settings):
        self.settings = settings
        self.catalog = Catalog(settings)

    def release(self):
        rows = self.catalog.select(
            "SELECT stable,canary,percent FROM semantic_release WHERE singleton"
        )
        return rows[0] if rows else {"stable": BASE, "canary": BASE, "percent": 0}

    def get(self, revision=None):
        if revision is None:
            release = self.release()
            cohort = int(digest(self.settings.actor.encode())[:8], 16) % 100
            revision = release["canary"] if cohort < release["percent"] else release["stable"]
        if revision == BASE:
            return load_catalog(), BASE, {}, DEFAULT_RELATIONS
        rows = self.catalog.select("SELECT * FROM semantic_versions WHERE revision=?", [revision])
        if not rows:
            raise DataAgentError("找不到语义版本。")
        item = rows[0]
        return (
            SemanticCatalog.model_validate_json(item["model_json"]),
            revision,
            json.loads(item["concepts_json"]),
            json.loads(item["relations_json"]),
        )

    def save(self, model, concepts, relations, allowed_relations):
        require_role(self.settings, "admin")
        base = load_catalog()
        if {m.id for m in model.metrics} != {m.id for m in base.metrics} or [
            (s.id, s.metric) for s in model.skills
        ] != [(s.id, s.metric) for s in base.skills]:
            raise DataAgentError("当前工作区模型须保留三项指标 ID 与技能映射。")
        for name in ("order_count", "average_order_value"):
            metric, standard = model.metric(name), base.metric(name)
            fields = ("operation", "column", "numerator", "denominator", "precision")
            if any(getattr(metric, field) != getattr(standard, field) for field in fields):
                raise DataAgentError("订单去重和客单价依赖须与贡献分解口径兼容。")
        amount = model.metric("merchandise_amount")
        if amount.operation != "sum" or amount.precision != 2:
            raise DataAgentError("商品金额支持选择金额字段，须保留两位小数求和。")
        validate_concepts(concepts)
        if len(relations) > 50 or any(item not in allowed_relations for item in relations):
            raise DataAgentError("请选择根据当前快照发现的关联候选。")
        revision = uid("semantic")
        self.catalog.execute(
            "INSERT INTO semantic_versions VALUES (?,?,?,?,?,?)",
            [
                revision,
                self.settings.actor,
                model.model_dump_json(),
                dumps(concepts),
                dumps(relations),
                now(),
            ],
        )
        return revision

    def publish(self, revision, percent):
        require_role(self.settings, "admin")
        self.get(revision)
        if not 1 <= percent <= 100:
            raise DataAgentError("请选择 1 至 100 的发布比例。")
        release = self.release()
        stable, canary, rollout = (
            (revision, BASE, 0) if percent == 100 else (release["stable"], revision, percent)
        )
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            connection.execute(
                """INSERT INTO semantic_release VALUES (TRUE,?,?,?)
                   ON CONFLICT(singleton) DO UPDATE SET stable=excluded.stable,
                     canary=excluded.canary,percent=excluded.percent""",
                [stable, canary, rollout],
            )
            self.catalog.event(
                "publish_semantics", revision, {"percent": percent}, connection=connection
            )
            connection.execute("COMMIT")

    def impact(self, revision):
        current, _, _, _ = self.get()
        candidate, _, _, _ = self.get(revision)
        changed = [m.id for m in candidate.metrics if m != current.metric(m.id)]
        rows = self.catalog.select(
            """SELECT query_id,dataset_id,created_at,
                      json_extract_string(context_json,'$.metric') AS metric
               FROM queries WHERE status='succeeded' ORDER BY created_at DESC"""
        )
        affected = [row for row in rows if row["metric"] in changed]
        return {"metrics": changed, "previous_queries": len(affected), "queries": affected}


def show_semantic_workspace(settings, dataset):
    import duckdb
    import streamlit as st
    from pydantic import ValidationError

    from .pipeline import ALLOWED_TABLES, checked_path

    service = WorkspaceSemantics(settings)
    model, revision, concepts, relations = service.get()
    st.title("语义版本与关联")
    st.caption(f"当前版本 {revision} · {model.metric_version}")
    st.json(service.release(), expanded=False)
    snapshot = service.catalog.latest(dataset)
    schema = {}
    if snapshot and snapshot["metric_version"] == load_catalog().metric_version:
        with duckdb.connect(
            str(checked_path(settings, snapshot["relative_path"])), read_only=True
        ) as connection:
            schema = {
                table: [row[0] for row in connection.execute(f"DESCRIBE {table}").fetchall()]
                for table in ALLOWED_TABLES
            }
    suggestions = suggested_joins(schema) or DEFAULT_RELATIONS
    if settings.role == "admin":
        with st.form("semantic_draft"):
            source = st.text_area("语义模型 JSON", model.model_dump_json(indent=2), height=300)
            tree = st.text_area("业务层级 JSON", dumps(concepts))
            options = {f"{a}.{b} → {c}.{d}": [a, b, c, d] for a, b, c, d in suggestions}
            chosen = st.multiselect(
                "关联关系",
                list(options),
                default=[key for key, value in options.items() if value in relations],
            )
            if st.form_submit_button("保存语义草案"):
                try:
                    draft = service.save(
                        SemanticCatalog.model_validate_json(source),
                        json.loads(tree),
                        [options[key] for key in chosen],
                        suggestions,
                    )
                    st.success(f"草案 {draft} 已保存。")
                except (DataAgentError, ValidationError, ValueError) as exc:
                    st.error(str(exc))
        versions = [
            row["revision"]
            for row in service.catalog.select(
                "SELECT revision FROM semantic_versions ORDER BY created_at DESC LIMIT 100"
            )
        ]
        target = st.selectbox("发布或回滚到版本", [BASE, *versions])
        st.json(service.impact(target), expanded=False)
        percent = st.slider("发布比例", 1, 100, 100)
        if st.button("发布所选语义版本"):
            service.publish(target, percent)
            st.rerun()
    st.subheader("关联路径")
    tables = sorted({item[0] for item in relations} | {item[2] for item in relations})
    if tables:
        left, right = st.columns(2)
        start = left.selectbox("起始表", tables)
        end = right.selectbox("目标表", tables, index=len(tables) - 1)
        st.dataframe(join_path(relations, start, end), hide_index=True)
    st.json({"层级": concepts, "当前关联": relations}, expanded=False)
