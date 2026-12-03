"""Streamlit entry points for semantic drafts, relationship review and KPI execution."""

import json

from pydantic import ValidationError

from .common import DataAgentError
from .governed_semantics import GovernedSemantics
from .query import QueryService
from .semantic_model import KPIRequest, Relationship, SemanticModel, normalized, shortest_path


def starter_model(dataset, managed=False):
    if managed:
        return {
            "tables": {"data": dataset},
            "concepts": {},
            "relationships": [],
            "kpis": {
                "row_count": {
                    "label": "记录数",
                    "aliases": ["多少条"],
                    "root": "data",
                    "operation": "count_rows",
                    "precision": 0,
                }
            },
        }
    return {
        "tables": {"orders": "orders", "customers": "customers"},
        "concepts": {
            "region": {
                "field": "customers.customer_state",
                "label": "客户所在州",
                "aliases": ["州", "客户地区"],
            },
            "buyer": {
                "field": "customers.customer_id",
                "label": "客户档案",
                "aliases": ["客户档案编号"],
                "parent": "region",
            },
        },
        "relationships": [
            {
                "left": "orders",
                "right": "customers",
                "keys": [["customer_id", "customer_id"]],
            }
        ],
        "kpis": {
            "purchase_orders": {
                "label": "购买订单总量",
                "root": "orders",
                "operation": "count_rows",
                "date_field": "orders.order_date",
                "precision": 0,
            },
            "delivered_orders": {
                "label": "送达订单量",
                "root": "orders",
                "operation": "count_rows",
                "filters": [{"field": "orders.order_status", "value": "delivered"}],
                "date_field": "orders.order_date",
                "precision": 0,
            },
            "delivery_rate": {
                "label": "订单送达率",
                "aliases": ["履约率", "送达率"],
                "description": "同一范围内送达订单量除以购买订单总量。",
                "unit": "比率",
                "root": "orders",
                "operation": "ratio",
                "operands": ["delivered_orders", "purchase_orders"],
                "date_field": "orders.order_date",
                "precision": 4,
            },
        },
    }


def show_governed_semantics(settings, dataset, display, *, edit=True):
    import streamlit as st

    service = GovernedSemantics(settings)
    snapshot = service.catalog.latest(dataset)
    st.title("业务口径" if edit else "指标分析")
    st.caption("业务术语与指标按数据集发布。模型使用已发布快照和当前账号的行列权限。")
    if not snapshot:
        st.info("先发布数据，再登记字段、业务术语和 KPI。")
        return
    suffix = f"semantic_{settings.tenant}_{dataset}"
    active = service.summary(dataset, snapshot["snapshot_id"])
    st.caption(f"当前可用版本：{active['revision']}" if active else "当前没有可用的通用模型。")
    if edit and settings.role == "admin":
        _edit_and_release(st, service, dataset, snapshot, suffix)
    if active:
        search = st.text_input("检索业务术语或 KPI", key=f"{suffix}_search")
        word = normalized(search)
        found = []
        for kind, entries in (("术语", active["concepts"]), ("KPI", active["kpis"])):
            for key, item in entries.items():
                if not word or any(
                    word in normalized(v) for v in [key, item["label"], *item["aliases"]]
                ):
                    found.append(
                        {
                            "类型": kind,
                            "名称": item["label"],
                            "ID": key,
                            "同义词": "、".join(item["aliases"]),
                            "父级": item.get("parent"),
                            "字段": item.get("field"),
                            "说明": item.get("description"),
                        }
                    )
        st.dataframe(found, hide_index=True)
        _run_kpi(st, settings, dataset, active, suffix, display)


def _edit_and_release(st, service, dataset, snapshot, suffix):
    errors = (DataAgentError, ValidationError, ValueError)
    with st.expander("编辑草案与关联"):
        versions = service.versions(dataset)
        options = [None, *[v["revision"] for v in versions]]
        template = st.selectbox(
            "复制来源",
            options,
            format_func=lambda v: v or "本数据集的示例",
            key=f"{suffix}_template",
        )
        example = starter_model(dataset, snapshot["metric_version"] == "managed_v1")
        editor = f"{suffix}_json"
        pending = f"{suffix}_pending"
        if pending in st.session_state:
            st.session_state[editor] = st.session_state.pop(pending)
        if st.button("复制到编辑器", key=f"{suffix}_load"):
            text = service.draft(dataset, template).model_dump(mode="json") if template else example
            st.session_state[editor] = json.dumps(text, ensure_ascii=False, indent=2)
        source = st.text_area(
            "模型 JSON：表、术语、KPI、关联",
            value=json.dumps(example, ensure_ascii=False, indent=2)
            if editor not in st.session_state
            else None,
            key=editor,
            height=345,
        )
        st.caption(
            "资产模型的 tables 写逻辑名到 asset_… 的映射；术语可设置父级；KPI 可聚合或引用两个组成指标。"
        )
        if st.button("校验并保存草案", type="primary", key=f"{suffix}_save"):
            try:
                revision = service.save(dataset, SemanticModel.model_validate_json(source))
                st.success(f"草案 {revision} 已保存。")
                versions = service.versions(dataset)
            except errors as exc:
                st.error(str(exc))
        try:
            model = SemanticModel.model_validate_json(source or "")
        except errors:
            model = None
        if model:
            _relationships(st, service, dataset, model, suffix, pending, errors)

    st.subheader("发布与影响")
    st.json(service.release(dataset), expanded=False)
    if not versions:
        return
    targets = [v["revision"] for v in versions] + [None]
    target = st.selectbox(
        "选择草案或历史版本",
        targets,
        format_func=lambda v: v or "停用通用模型",
        key=f"{suffix}_release",
    )
    impact = service.impact(dataset, target)
    st.caption(
        f"以当前全量版本为基准，找到 {impact['query_count']} 条可能受影响的历史 KPI 查询。历史结果保持原口径。"
    )
    st.json({k: v for k, v in impact.items() if k not in ("queries", "downstream")}, expanded=False)
    if impact["queries"]:
        st.dataframe(impact["queries"], hide_index=True)
    if impact["downstream"]:
        st.caption("引用受影响查询的已保存产物")
        st.dataframe(impact["downstream"], hide_index=True)
    percent = st.slider("按账号灰度比例", 1, 100, 100, key=f"{suffix}_percent") if target else 100
    if st.button("发布或回滚到所选版本", key=f"{suffix}_publish"):
        try:
            service.publish(dataset, target, percent)
            st.rerun()
        except errors as exc:
            st.error(str(exc))


def _relationships(st, service, dataset, model, suffix, pending, errors):
    st.subheader("关联治理")
    aliases = list(model.tables)
    if model.relationships:
        labels = [f"{r.left} → {r.right}" for r in model.relationships]
        st.dataframe(
            [
                {
                    "来源": r.left,
                    "目标": r.right,
                    "键": "，".join(f"{a} = {b}" for a, b in r.keys),
                    "基数": r.cardinality,
                    "成本": r.cost,
                }
                for r in model.relationships
            ],
            hide_index=True,
        )
        removed = st.selectbox("移除一条关系", labels, key=f"{suffix}_remove_select")
        if st.button("从编辑器移除", key=f"{suffix}_remove"):
            doc = model.model_copy(
                update={
                    "relationships": [
                        r
                        for r, label in zip(model.relationships, labels, strict=True)
                        if label != removed
                    ]
                }
            )
            st.session_state[pending] = doc.model_dump_json(indent=2)
            st.rerun()
    if len(aliases) < 2:
        return
    schema_key = f"{suffix}_relation_schema"
    if st.button("检查字段并建议关联", key=f"{suffix}_discover"):
        try:
            schema, candidates = service.inspect(dataset, model.tables, suggestions=True)
            st.session_state[schema_key] = (model.tables, schema, candidates)
        except errors as exc:
            st.error(str(exc))
    memo = st.session_state.get(schema_key)
    if memo and memo[0] == model.tables:
        _, schema, candidates = memo
        st.caption("建议同时核对键名、类型、目标键唯一性和至少 95% 的非空源键匹配。可人工调整。")
        if candidates:
            st.dataframe(
                [
                    {
                        "来源": c["relationship"].left,
                        "目标": c["relationship"].right,
                        "键": str(c["relationship"].keys),
                        "依据": "外键声明" if c["source"] == "declared" else "实际匹配",
                        "匹配行": c["matched"],
                        "非空源键": c["non_null"],
                    }
                    for c in candidates
                ],
                hide_index=True,
            )
            idx = st.selectbox(
                "建议",
                list(range(len(candidates))),
                format_func=lambda i: (
                    f"{candidates[i]['relationship'].left} → {candidates[i]['relationship'].right}"
                    f" {candidates[i]['relationship'].keys}"
                ),
                key=f"{suffix}_suggestion",
            )
            if st.button("采纳建议", key=f"{suffix}_adopt"):
                _put_edge(st, model, candidates[idx]["relationship"], pending)
        a, b = st.columns(2)
        left = a.selectbox("关系源表", aliases, key=f"{suffix}_lhs")
        right = b.selectbox("关系目标表", [v for v in aliases if v != left], key=f"{suffix}_rhs")
        lk = a.multiselect(
            "源键（按顺序）", list(schema[left]), max_selections=4, key=f"{suffix}_lk_{left}"
        )
        rk = b.multiselect(
            "目标键（按相同顺序）",
            list(schema[right]),
            max_selections=4,
            key=f"{suffix}_rk_{right}",
        )
        cardinality = a.selectbox("关联基数", ["many_to_one", "one_to_one"], key=f"{suffix}_card")
        cost = b.number_input("路径成本", 1, 100, 1, key=f"{suffix}_cost")
        if st.button("写入或替换关联", disabled=not lk or len(lk) != len(rk), key=f"{suffix}_edge"):
            try:
                _put_edge(
                    st,
                    model,
                    Relationship(
                        left=left,
                        right=right,
                        keys=list(zip(lk, rk, strict=True)),
                        cardinality=cardinality,
                        cost=cost,
                    ),
                    pending,
                )
            except errors as exc:
                st.error(str(exc))
    a, b = st.columns(2)
    start = a.selectbox("路径起点", aliases, key=f"{suffix}_path_start")
    end = b.selectbox("路径终点", [v for v in aliases if v != start], key=f"{suffix}_path_end")
    if st.button("预览最低成本路径", key=f"{suffix}_path"):
        try:
            path = shortest_path(model.relationships, start, end)
            st.write(" → ".join([start, *(r.right for r in path)]))
            st.caption(f"路径成本：{sum(r.cost for r in path)}")
        except DataAgentError as exc:
            st.warning(str(exc))


def _put_edge(st, model, edge, pending):
    nodes = {edge.left, edge.right}
    relationships = [r for r in model.relationships if {r.left, r.right} != nodes]
    updated = model.model_copy(update={"relationships": [*relationships, edge]})
    st.session_state[pending] = updated.model_dump_json(indent=2)
    st.rerun()


def _run_kpi(st, settings, dataset, active, suffix, display):
    if not active["kpis"]:
        return
    st.subheader("运行已发布 KPI")
    temporal = any(item.get("date_field") for item in active["kpis"].values())
    if not temporal:
        st.caption("当前指标没有时间字段，按已发布静态快照分析；日期筛选和时间分组不适用。")
    with st.form(f"{suffix}_query"):
        kpi = st.selectbox(
            "指标", list(active["kpis"]), format_func=lambda key: active["kpis"][key]["label"]
        )
        groups = st.multiselect(
            "业务分组",
            list(active["concepts"]),
            format_func=lambda key: active["concepts"][key]["label"],
            max_selections=6,
        )
        a, b = st.columns(2)
        start = a.date_input("开始日期（可选）", value=None, format="YYYY-MM-DD", disabled=not temporal)
        end = b.date_input("结束日期（可选）", value=None, format="YYYY-MM-DD", disabled=not temporal)
        grain = st.selectbox(
            "时间分组",
            [None, "day", "week", "month", "quarter", "year"],
            format_func=lambda v: v or "不分组",
            disabled=not temporal,
        )
        filters = st.text_input("过滤条件 JSON", "[]")
        submitted = st.form_submit_button("运行 KPI")
    key = f"{suffix}_last_query"
    try:
        if submitted:
            request = KPIRequest(
                kpi=kpi,
                group_by=groups,
                start_date=start,
                end_date=end,
                date_grain=grain,
                filters=json.loads(filters),
            )
            result = QueryService(settings).execute(dataset_id=dataset, kpi=request)
            st.session_state[key] = result["query_id"]
        if last := st.session_state.get(key):
            display(QueryService(settings).get(last), f"{suffix}_result")
    except (DataAgentError, ValidationError, ValueError) as exc:
        st.error(str(exc))
