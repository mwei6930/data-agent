import json
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent / "src"))

import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st

from data_agent.access import PolicyStore
from data_agent.analysis import resolve_result, result_index, result_selection_ref
from data_agent.approval_inbox import show_approval_inbox
from data_agent.bi_exports import bi_package
from data_agent.board_views import BoardViews
from data_agent.catalog import Catalog
from data_agent.chart_drill import render_chart_drill
from data_agent.common import DataAgentError
from data_agent.config import Settings
from data_agent.conversation import ConversationService
from data_agent.dashboard import render_result_charts
from data_agent.feedback import FeedbackStore, confidence_evidence, feedback_panel
from data_agent.governance_ui import show_alerts, show_federation, show_policies
from data_agent.ingestion import create_demo_source, fetch_olist, prepare
from data_agent.lineage import column_graph, get_lineage
from data_agent.metadata_sync import MetadataStore, show_metadata
from data_agent.model import ModelClient
from data_agent.personal_dashboards import PersonalDashboards, show_personal_dashboards
from data_agent.pipeline import checked_path, run_pipeline, verify_snapshot
from data_agent.product_ui import (
    hybrid_tab,
    reports_tab,
    schedules_tab,
    show_activity,
    show_analysis,
    show_assets,
    show_saved_views,
    show_workflows,
    workspace_identity,
)
from data_agent.query import QueryService
from data_agent.query_diagnostics import query_diagnostics
from data_agent.query_reviews import show_query_reviews
from data_agent.reporting import ReportService
from data_agent.semantic import metric_chart_metadata
from data_agent.semantic_ui import show_governed_semantics
from data_agent.semantic_workspace import WorkspaceSemantics, show_semantic_workspace
from data_agent.skill_exports import export_csv, export_xlsx
from data_agent.skill_runtime import SkillService
from data_agent.skill_ui import show_skill_approvals, skill_admin, skill_audit, skill_chat
from data_agent.trust import show_trust
from data_agent.visuals import lineage_figure
from data_agent.workspace_ui import page_navigation, request_page, workspace_navigation

st.set_page_config(page_title="QueryTrail · 问数溯源", page_icon="◈", layout="wide")
# All application exports use server-side policy checks; hide unguarded browser controls.
st.set_option("client.disableDataExport", True)
st.markdown(
    """<style>
.block-container{padding-top:3.35rem;max-width:1260px}
h1{letter-spacing:-.035em;font-weight:650!important}
[data-testid="stMetric"]{background:var(--secondary-background-color);border:1px solid var(--border-color);border-radius:12px;padding:16px}
[data-testid="stSidebar"]{border-right:1px solid var(--border-color)}
[data-testid="stSidebar"] [role="radiogroup"] label{padding:.3rem .5rem;border-radius:.5rem}
[data-testid="stSidebar"] [role="radiogroup"] label:has(input:checked){background:color-mix(in srgb,var(--primary-color) 13%,transparent)}
@media(min-width:960px){
  [data-testid="stSidebar"][aria-expanded="true"]{width:220px!important;min-width:220px!important;max-width:220px!important}
}
.st-key-workspace_context,.st-key-workspace_page_bar{border-bottom:1px solid var(--border-color);padding-bottom:.55rem}
.st-key-workspace_page_bar [data-baseweb="radio"]{margin-right:.8rem}
.st-key-workspace_page_bar [role="radiogroup"]{flex-wrap:wrap}
.intro{color:var(--text-color);opacity:.82;max-width:780px;margin-bottom:12px;line-height:1.65}
</style>""",
    unsafe_allow_html=True,
)

settings = workspace_identity(Settings.from_env())
catalog = Catalog(settings)
with catalog.session():
    queries = QueryService(settings)
    semantic, _, _, _ = WorkspaceSemantics(settings).get()
    datasets = [
        r["dataset_id"]
        for r in catalog.select("SELECT DISTINCT dataset_id FROM batches ORDER BY dataset_id")
    ] or ["olist"]
    asset_datasets = []
    dataset_policies = PolicyStore(catalog)
    dataset_rules = dataset_policies.rules()
    for row in catalog.select(
        "SELECT DISTINCT dataset_id FROM snapshots WHERE metric_version='managed_v1' ORDER BY dataset_id"
    ):
        try:
            dataset_policies.authorize(row["dataset_id"], rules=dataset_rules)
        except DataAgentError:
            continue
        asset_datasets.append(row["dataset_id"])
    datasets += [asset for asset in asset_datasets if asset not in datasets]


    def navigate(page):
        request_page(page)
        st.rerun()


    def remember(result):
        st.session_state["selected_query"] = result["query_id"]


    def queue_lineage(query_id, result_view=None):
        try:
            query = queries.get(query_id)
        except DataAgentError as exc:
            st.warning(str(exc))
            return False
        if result_view:
            st.session_state["_restored_result_view"] = result_view
        st.session_state["_evidence_return"] = (
            st.session_state["_workspace_route"], dataset, st.session_state.get("selected_query"),
            st.query_params.get("board_view"),
        )
        st.session_state["_select_dataset"] = query["dataset_id"]
        st.session_state["_evidence_query"] = query_id
        request_page("数据溯源")
        return True


    def open_lineage(query_id):
        if queue_lineage(query_id):
            st.rerun()


    def return_from_evidence():
        route, original_dataset, original_query, linked_board = st.session_state.pop("_evidence_return")
        st.session_state["_select_dataset"] = original_dataset
        if original_query:
            st.session_state["_evidence_query"] = original_query
        if linked_board:
            st.query_params["board_view"] = linked_board
        request_page(route)


    def select_graph_node(key):
        st.session_state.graph_node = st.session_state[key]


    def snapshot_query(cfg, snapshot_id, sql):
        # Keep the resolved backend and principal; a path alone loses PostgreSQL configuration.
        # Read afresh so a process-wide result cache cannot outlive authorization changes.
        record = Catalog(cfg).snapshot(snapshot_id)
        with duckdb.connect(
            str(checked_path(cfg, record["relative_path"])),
            read_only=True,
            config={
                "enable_external_access": False,
                "threads": 2,
                "memory_limit": cfg.query_memory,
                "allow_unsigned_extensions": False,
                "autoinstall_known_extensions": False,
                "autoload_known_extensions": False,
            },
        ) as con:
            return con.execute(sql).df()


    def title(label, description):
        st.title(label)
        st.markdown(f"<div class='intro'>{description}</div>", unsafe_allow_html=True)


    def query_result(result, prefix):
        try:
            dataset_policies.check_query(result["dataset_id"], result["context"])
        except DataAgentError as exc:
            st.warning(str(exc))
            return
        if result["status"] == "awaiting_approval":
            st.warning(result["error"])
            if st.button("查看 SQL 审批", key=prefix + "_review"):
                st.session_state["_approval_query"] = result["query_id"]
                navigate("审批")
            return
        if result["status"] != "succeeded":
            st.error(result["error"])
            return
        st.caption(f"{result['query_id']} · {result['snapshot_id']} · {result['duration_ms']:.0f} ms")
        displayed = result
        if restored := st.session_state.get("_restored_result_view"):
            saved_prefix, saved_id = restored
            if saved_prefix == prefix and saved_id.partition("~")[0] == result["query_id"]:
                try:
                    displayed = result | {"rows": resolve_result(settings, saved_id)["rows"]}
                    st.caption("已恢复离开前显示的数据行。")
                    if st.button("恢复完整结果", key=prefix + "_unfreeze"):
                        st.session_state.pop("_restored_result_view", None)
                        st.rerun()
                except DataAgentError as exc:
                    st.warning(str(exc))
        summary = st.container()
        actions = st.container(horizontal=True, gap="small")
        with st.container():
            visible_rows = render_result_charts(
                displayed | metric_chart_metadata(displayed, semantic), prefix + "_chart", settings=settings
            )
        frame = pd.DataFrame(visible_rows, columns=result["columns"])
        if not result["context"].get("_governed"):
            for metric in semantic.metrics:
                if metric.id in frame:
                    frame[metric.id] = pd.to_numeric(frame[metric.id], errors="coerce")
        if frame.shape == (1, 1):
            value = frame.iloc[0, 0]
            if pd.api.types.is_scalar(value):
                summary.metric(
                    frame.columns[0],
                    "无数据"
                    if pd.isna(value)
                    else f"{value:,}"
                    if pd.api.types.is_integer(value)
                    else f"{value:,.2f}"
                    if pd.api.types.is_float(value)
                    else str(value),
                )
        st.dataframe(frame, hide_index=True, width="stretch")
        if result["truncated"]:
            st.warning(
                f"结果超过 {settings.max_rows} 行，仅保存前 {settings.max_rows} 行；请缩小范围或先聚合。"
            )
        with actions:
            with st.popover("保存为成果", type="primary", disabled=bool(result["rows"] and not visible_rows)):
                st.caption(f"保留查询快照与当前显示的 {len(visible_rows)} 行。")
                with st.form(prefix + "_save_result"):
                    name = st.text_input("成果名称", "查询结果 " + result["query_id"][-6:], max_chars=120)
                    kind = st.radio("保存为", ["看板", "报告"], horizontal=True, key=prefix + "_artifact")
                    save = st.form_submit_button("保存并打开", type="primary")
                if save:
                    try:
                        reference = result_selection_ref(result, visible_rows)
                        if kind == "看板":
                            target = PersonalDashboards(settings).save(name, [reference], 1)
                            st.session_state["_select_personal_dashboard"] = target
                            navigate("个人看板")
                        else:
                            target = ReportService(settings).save(name, [reference])
                            st.session_state["_select_report"] = target
                            navigate("报告")
                    except DataAgentError as exc:
                        st.error(str(exc))
            view = (
                (prefix, result_selection_ref(result, visible_rows))
                if visible_rows and visible_rows != result["rows"]
                else None
            )
            st.button(
                "查证来源", key=prefix + "_source", on_click=queue_lineage,
                args=(result["query_id"], view),
            )
            if st.button("继续分析", key=prefix + "_continue", disabled=not bool(visible_rows)):
                try:
                    reference = result_selection_ref(result, visible_rows)
                    st.session_state["_analysis_reference"] = reference
                    if "~" in reference:
                        st.session_state["_restored_result_view"] = (prefix, reference)
                    st.session_state["_analysis_return"] = st.session_state["_workspace_route"]
                    st.session_state.pop("series_input", None)
                    st.session_state.pop("assoc_input", None)
                    navigate("分析方法")
                except DataAgentError as exc:
                    st.warning(str(exc))
        with st.expander("SQL、口径和执行证据"):
            st.code(result["normalized_sql"] or result["sql"], language="sql")
            if result["context"].get("metric"):
                definition = result["context"].get("_semantic", {}).get("definition")
                st.write(
                    (definition or semantic.metric(result["context"]["metric"]).model_dump())[
                        "description"
                    ]
                )
            elif governed := result["context"].get("_governed"):
                st.write(governed["definition"].get("description") or governed["definition"]["label"])
                st.caption("通用语义版本：" + governed["revision"])
            else:
                st.write("自由 SQL 的分析范围与计算方式以本次 SQL 为准。")
            st.json(result["context"], expanded=False)
            if result.get("execution"):
                st.json(result["execution"], expanded=False)
            st.json(query_diagnostics(result), expanded=False)
        def authorized_export(export):
            PolicyStore(catalog).check_query(result["dataset_id"], result["context"])
            from data_agent.egress import EgressPolicy
            EgressPolicy(settings).download({"query_id": result["query_id"],
                **({"object_id": result["object_id"]} if result.get("object_id") else {})})
            return export(result["columns"], visible_rows)

        with actions, st.popover("导出"):
            st.download_button(
                "下载 Excel", lambda: authorized_export(export_xlsx),
                result["query_id"] + ".xlsx", key=prefix + "_xlsx",
            )
            st.download_button(
                "下载查询结果 CSV", lambda: authorized_export(export_csv),
                file_name=result["query_id"] + ".csv", mime="text/csv", key=prefix + "_download",
            )
            st.download_button(
                "下载 BI 数据包", lambda: authorized_export(bi_package),
                result["query_id"] + "-bi.zip", mime="application/zip", key=prefix + "_bi",
            )
        with st.expander("下钻与反馈"):
            render_chart_drill(settings, result, prefix)
            st.json(confidence_evidence(result), expanded=False)
            feedback_panel(settings, result["query_id"], prefix)


    requested_board = st.query_params.get("board_view")
    if requested_board and st.session_state.get("_opened_board_link") != requested_board:
        st.session_state["_opened_board_link"] = requested_board
        request_page("联动视图")
        try:
            saved_view, _ = BoardViews(settings).get(requested_board)
            st.session_state["_select_dataset"] = queries.get(saved_view["query_id"])["dataset_id"]
        except DataAgentError:
            pass
    requested_skill_session = st.query_params.get("skill_session")
    requested_conversation = st.query_params.get("conversation")
    restored_conversation = None
    if not requested_board and "_workspace_route" not in st.session_state:
        try:
            if requested_skill_session:
                restored = SkillService(settings).session(requested_skill_session)
                request_page("技能工作台")
            elif requested_conversation:
                restored_conversation = ConversationService(settings).restore(requested_conversation)
                restored = restored_conversation["conversation"]
            else:
                restored = None
            if restored:
                st.session_state["_select_dataset"] = restored["dataset_id"]
        except DataAgentError:
            st.info("链接中的会话不可用。请选择当前工作区的历史会话。")

    pending_dataset = st.session_state.pop("_select_dataset", None)
    if pending_dataset in datasets:
        st.session_state["dataset"] = pending_dataset
    if st.session_state.get("dataset") not in datasets:
        st.session_state["dataset"] = "olist" if "olist" in datasets else datasets[0]

    dataset_labels = {
        item["dataset_id"]: item["name"] for item in MetadataStore(settings).local_entries()
    }

    with st.container(key="workspace_context", horizontal=True, vertical_alignment="center"):
        dataset = st.selectbox(
            "数据集", datasets, key="dataset", width=230, label_visibility="collapsed",
            format_func=lambda name: "Olist 电商" if name == "olist" else dataset_labels.get(name, name),
        )
        status = catalog.status(dataset)
        snapshot = status["latest_snapshot"]
        sid = snapshot["snapshot_id"] if snapshot else None
        if snapshot:
            with st.popover("最新已发布快照"):
                st.code(sid, language=None)
                if status["coverage_start"]:
                    st.caption(f"{status['coverage_start']} → {status['coverage_end']}")
                st.caption(f"指标版本 {snapshot['metric_version']}")
            if status["source_kind"] == "synthetic_demo":
                st.caption("合成演示数据")
        else:
            st.caption("暂无已发布快照")

    managed_dataset = dataset in asset_datasets
    if st.session_state.get("_last_dataset") != dataset:
        if not pending_dataset and st.session_state.get("_workspace_route") in ("数据溯源", "联动视图"):
            request_page("SQL 工作台" if st.session_state["_workspace_route"] == "数据溯源" else "个人看板")
        for key in ("selected_query", "chat_conversation", "_analysis_reference"):
            st.session_state.pop(key, None)
        if not pending_dataset:
            for key in ("metric_result", "sql_result", "_evidence_return"):
                st.session_state.pop(key, None)
        st.session_state["_last_dataset"] = dataset
    evidence_query = st.session_state.pop("_evidence_query", None)
    if evidence_query:
        st.session_state["selected_query"] = evidence_query
    page, section, page_label = workspace_navigation(settings, managed=managed_dataset)
    if requested_board and page != "联动视图":
        del st.query_params["board_view"]
        st.session_state.pop("_opened_board_link", None)
    page_navigation(section, page_label)

if page == "总览" and managed_dataset:
    title("已发布数据资产", "可在语义治理配置和查询 KPI，或在 SQL 工作台查看授权数据。")
    if st.button("打开语义治理", type="primary"):
        navigate("语义治理")
elif page == "总览":
    title(
        "让每一次分析都有据可查",
        "用自然语言探索 Olist 历史数据，从指标追溯到 SQL、数据快照和原始记录。",
    )
    if st.button("返回资产"):
        navigate("数据资产")
    if not sid:
        st.info("前往数据管理下载并准备 Olist 数据，或创建明确标记的演示数据。")
        if st.button("配置数据", type="primary"):
            navigate("数据管理")
    else:
        summary = snapshot_query(
            settings,
            sid,
            "SELECT "
            + semantic.expression("merchandise_amount")
            + " amount,"
            + semantic.expression("order_count")
            + " orders,"
            + semantic.expression("average_order_value")
            + " aov FROM fact_order_items WHERE "
            + semantic.predicate,
        ).iloc[0]
        a, b, c = st.columns(3)
        a.metric("已送达商品金额 · BRL", f"{summary.amount:,.2f}")
        b.metric("已送达订单数", f"{int(summary.orders):,}")
        c.metric("客单价 · BRL", f"{summary.aov:,.2f}")
        st.caption("金额不含运费，按最终快照已送达状态统计；这些历史数据不表示当前经营状况。")
        trend = snapshot_query(
            settings,
            sid,
            "SELECT date_trunc('month',order_date) AS purchase_month,sum(price)::DOUBLE AS amount FROM fact_order_items WHERE order_status='delivered' GROUP BY 1 ORDER BY 1",
        )
        fig = px.area(
            trend,
            x="purchase_month",
            y="amount",
            labels={"purchase_month": "订单购买月份", "amount": "商品金额 BRL"},
            color_discrete_sequence=["#526fcb"],
        )
        fig.update_layout(
            height=350, margin={"t": 20, "b": 20}, paper_bgcolor="white", plot_bgcolor="white"
        )
        st.plotly_chart(fig, width="stretch")
        left, right = st.columns([3, 2])
        with left:
            st.subheader("数据就绪情况")
            counts = json.loads(snapshot["row_counts_json"])
            st.dataframe(
                pd.DataFrame([{"表": k, "行数": v} for k, v in counts.items()]),
                hide_index=True,
                width="stretch",
            )
        with right:
            st.subheader("继续探索")
            st.write("按日期、州或品类计算三个核心指标。所有查询绑定快照，后续补跑不会改写旧结果。")
            if st.button("开始指标分析", type="primary"):
                navigate("指标分析")
            if st.button("检查数据与运行记录"):
                navigate("数据管理")
            st.caption(f"指标版本：{snapshot['metric_version']}")

elif page == "指标分析":
    if managed_dataset:
        show_governed_semantics(settings, dataset, query_result, edit=False)
        st.stop()
    title("指标分析", "使用固定口径查询。执行后可查看来源，并钻取组成该指标的订单明细。")
    if st.button("打开分析方法", key="metric_methods"):
        st.session_state.pop("_analysis_reference", None)
        st.session_state["_analysis_return"] = page
        navigate("分析方法")
    if not sid:
        st.info("请先发布数据快照。")
    else:
        with st.form("metrics"):
            a, b, c = st.columns(3)
            labels = {m.label: m.id for m in semantic.metrics}
            metric = a.selectbox("指标", list(labels))
            dims = {"不分组": [], **{f"按{d.label}": [d.id] for d in semantic.dimensions}}
            group = b.selectbox("分组", list(dims), index=2)
            snapshots = catalog.snapshots(dataset)
            selected_sid = c.selectbox("数据快照", [s["snapshot_id"] for s in snapshots])
            a, b, c = st.columns(3)
            period = a.date_input(
                "订单购买日期范围",
                value=(
                    date.fromisoformat(status["coverage_start"]),
                    date.fromisoformat(status["coverage_end"]),
                ),
            )
            states = snapshot_query(
                settings,
                selected_sid,
                "SELECT DISTINCT customer_state FROM customers ORDER BY 1",
            ).customer_state.tolist()
            categories = snapshot_query(
                settings,
                selected_sid,
                "SELECT DISTINCT product_category_name FROM products ORDER BY 1",
            ).product_category_name.tolist()
            state = b.selectbox("客户所在州", ["全部"] + states)
            category = c.selectbox("商品品类", ["全部"] + categories)
            submitted = st.form_submit_button("执行分析", type="primary")
        if submitted:
            if len(period) != 2:
                st.error("请选择开始和结束日期。")
            else:
                with st.spinner("计算指标并记录来源…"):
                    result = queries.execute(
                        dataset_id=dataset,
                        snapshot_id=selected_sid,
                        metric={
                            "metric": labels[metric],
                            "group_by": dims[group],
                            "start_date": period[0].isoformat(),
                            "end_date": period[1].isoformat(),
                            "state": None if state == "全部" else state,
                            "category": None if category == "全部" else category,
                        },
                    )
                    st.session_state["metric_result"] = result
                    remember(result)
        if st.session_state.get("metric_result", {}).get("dataset_id") == dataset:
            query_result(st.session_state.metric_result, "metrics")

elif page == "语义治理":
    show_governed_semantics(settings, dataset, query_result)
    if snapshot and snapshot["metric_version"] != "managed_v1":
        with st.expander("原有 Olist 固定指标治理"):
            show_semantic_workspace(settings, dataset)

elif page == "业务技能":
    title(
        "业务技能与指标口径",
        "查看可以提问的业务技能、统一指标定义和示例。每次分析都会记录所使用的目录版本。",
    )
    service = SkillService(settings)
    if st.button("打开技能对话"):
        navigate("技能工作台")
    external = [skill for skill, enabled in service.list_skills() if skill.origin and enabled]
    if external:
        st.subheader("已登记的 API 技能")
        st.dataframe(
            [{"技能": item.title, "用途": item.intent or item.description} for item in external],
            hide_index=True,
        )
    if settings.role == "admin":
        with st.expander("管理 API 技能"):
            skill_admin(service)
    if not managed_dataset:
        st.caption(f"语义目录 {semantic.catalog_version} · 指标口径 {semantic.metric_version}")
        st.write(f"数据粒度：{semantic.grain}。{semantic.date_basis}。")
    for skill in (() if managed_dataset else semantic.skills):
        definition = semantic.metric(skill.metric)
        with st.container(border=True):
            st.subheader(skill.name)
            st.write(definition.description)
            st.caption(f"单位：{definition.unit} · 展示精度：{definition.precision} 位小数")
            st.write("常用说法：" + "、".join(definition.aliases))
            for index, example in enumerate(definition.examples):
                st.write(example)
                if st.button(
                    "使用示例开始新会话", key=f"example_{skill.id}_{index}", disabled=not sid
                ):
                    st.session_state["skill_example"] = example
                    navigate("Agent 对话")
            with st.expander("查看技能定义"):
                st.json(
                    skill.model_dump()
                    | {
                        "metric_definition": definition.model_dump(),
                        "source_table": semantic.source_table,
                        "filters": semantic.base_filters,
                    },
                    expanded=False,
                )

elif page == "技能工作台":
    title("技能对话", "按已登记的业务口径调用数据技能。")
    if st.button("返回 AI 对话"):
        navigate("Agent 对话")
    skill_chat(SkillService(settings), dataset, open_lineage)

elif page == "Agent 对话":
    with catalog.session():
        if "skill_session" in st.query_params:
            del st.query_params["skill_session"]
        title(
            "AI 对话",
            "用自然语言问数。继续追问时，会话会沿用已确认的指标、筛选和数据快照。",
        )
        with st.container(horizontal=True, gap="small"):
            if managed_dataset:
                if st.button("查看业务指标"):
                    navigate("指标分析")
            elif st.button("使用已登记技能"):
                navigate("技能工作台")
            from data_agent.investigation_rules import RuleStore
            if (not managed_dataset or RuleStore(settings).available(dataset)) and st.button("调查指标变化", key="chat_investigate"):
                navigate("变化调查")
            if st.button("打开分析方法", key="chat_methods"):
                st.session_state.pop("_analysis_reference", None)
                st.session_state["_analysis_return"] = page
                navigate("分析方法")
        if not sid:
            st.info("请先发布数据快照，再开始 AI 对话。")
            if st.button("配置数据", type="primary"):
                navigate("数据管理" if settings.role == "admin" and not managed_dataset else "数据资产")
            st.stop()
        if settings.metadata_sources:
            warnings = MetadataStore(settings).quality_warnings(dataset)
            if warnings:
                st.warning("源表有质量告警：" + "、".join(warnings))
        conversations = ConversationService(settings)
        history_key = f"chat_history_offset_{dataset}"
        history_offset = st.session_state.get(history_key, 0)
        history_page = conversations.list_page(dataset, offset=history_offset)
        options = history_page["items"]
        example = st.session_state.pop("skill_example", None)
        selected = st.session_state.pop("_next_conversation", None)
        if example or (not options and history_offset == 0 and history_page["next_offset"] is None):
            selected = conversations.create(dataset)
            st.session_state[history_key] = history_offset = 0
            history_page = conversations.list_page(dataset)
            options = history_page["items"]
        older, newer, page_note = st.columns([1, 1, 4])
        if newer.button("较新会话", disabled=history_offset == 0, key="chat_history_newer"):
            st.session_state[history_key] = max(0, history_offset - 12)
            st.session_state.pop("chat_conversation", None)
            st.query_params.pop("conversation", None)
            st.rerun()
        if older.button("更早会话", disabled=history_page["next_offset"] is None, key="chat_history_older"):
            st.session_state[history_key] = history_page["next_offset"]
            st.session_state.pop("chat_conversation", None)
            st.query_params.pop("conversation", None)
            st.rerun()
        page_note.caption(f"历史会话 · 第 {history_offset // 12 + 1} 页")
        requested = selected or st.session_state.get("chat_conversation") or st.query_params.get("conversation")
        loaded_conversation = None
        if requested:
            try:
                loaded_conversation = (
                    restored_conversation
                    if restored_conversation and restored_conversation["conversation"]["conversation_id"] == requested
                    else conversations.restore(requested)
                )
                linked = loaded_conversation["conversation"]
                if linked["dataset_id"] != dataset:
                    loaded_conversation = None
                elif requested not in {item["conversation_id"] for item in options}:
                    options.append({key: linked[key] for key in ("conversation_id", "title", "updated_at", "status", "revision")})
            except DataAgentError:
                st.info("所选会话不可用，请选择其他会话。")
        if not options:
            st.info("本页没有当前可读取的会话，可以切换页面。")
            if st.button("新建问数", key="chat_empty_new"):
                st.session_state["_next_conversation"] = conversations.create(dataset)
                st.rerun()
            st.stop()
        ids = [item["conversation_id"] for item in options]
        if selected:
            st.session_state["chat_conversation"] = selected
        elif "chat_conversation" not in st.session_state and requested in ids:
            st.session_state["chat_conversation"] = requested
        if st.session_state.get("chat_conversation") not in ids:
            st.session_state["chat_conversation"] = ids[0]
        labels = {
            item["conversation_id"]: item["title"] + " · " + item["conversation_id"][-6:]
            for item in options
        }
        a, b = st.columns([4, 1], vertical_alignment="bottom")
        conversation_id = a.selectbox("历史会话", ids, format_func=labels.get, key="chat_conversation")
        if b.button("新建问数"):
            st.session_state["_next_conversation"] = conversations.create(dataset)
            st.rerun()
        if st.session_state.get("_permission_conversation") != conversation_id:
            st.session_state["allow_session_updates"] = False
            st.session_state["_permission_conversation"] = conversation_id
        st.query_params["conversation"] = conversation_id
        if not loaded_conversation or loaded_conversation["conversation"]["conversation_id"] != conversation_id:
            loaded_conversation = conversations.restore(conversation_id)
        record = loaded_conversation["conversation"]
        document = record["state"]
        from data_agent.object_access import sharing_ui
        editable = sharing_ui(settings, conversation_id)
        st.caption(f"会话快照 {document.active.snapshot_id or sid}")
        with st.popover("会话设置"):
            if st.button("清空分析条件", disabled=not editable):
                try:
                    conversations.reset(conversation_id)
                    st.rerun()
                except DataAgentError as exc:
                    st.error(str(exc))
            if st.button("用最新快照新建会话", disabled=document.active.snapshot_id == sid):
                st.session_state["_next_conversation"] = conversations.create(dataset)
                st.rerun()
            if st.session_state.pop("_consume_update_authorization", False):
                st.session_state["allow_session_updates"] = False
            allow = st.checkbox("允许本轮按明确指令更新已登记数据", key="allow_session_updates", disabled=not editable)
            st.caption(f"{settings.model} · 最多 {settings.max_calls} 次工具调用")

        if managed_dataset:
            from data_agent.governed_semantics import GovernedSemantics

            chat_semantics = GovernedSemantics(settings).summary(dataset, document.active.snapshot_id) or {}

        def display_context(context):
            if managed_dataset:
                request = context.kpi_request
                label = chat_semantics.get("kpis", {}).get(context.metric, {}).get("label", context.metric or "尚未选择")
                st.write(f"指标：{label} · 日期：{context.start_date or '不限'} → {context.end_date or '不限'}")
                if request:
                    field_labels = {item["field"]: item["label"] for item in chat_semantics.get("concepts", {}).values()}
                    operators = {"eq": "=", "ne": "≠", "gt": ">", "gte": "≥", "lt": "<", "lte": "≤", "in": "属于", "is_null": "为空", "not_null": "非空"}
                    st.write("筛选：" + ("；".join(f"{field_labels.get(f.field, f.field)} {operators.get(f.op, f.op)} {f.value}" for f in request.filters) or "无"))
                    groups = [chat_semantics.get("concepts", {}).get(key, {}).get("label", key) for key in request.group_by]
                    grains = {"day": "日", "week": "周", "month": "月", "quarter": "季度", "year": "年"}
                    st.write("分组：" + ("、".join(groups) or "不分组") + (f" · 时间粒度：{grains.get(request.date_grain, request.date_grain)}" if request.date_grain else ""))
                elif context.last_sql:
                    st.code(context.last_sql, language="sql")
                st.caption(f"绑定快照：{context.snapshot_id or '尚无数据'}")
                return
            if context.query_kind == "sql":
                st.info("上次执行的是 SQL 或通用 KPI；筛选和粒度以本次查询记录为准。")
                st.code(context.last_sql, language="sql")
                st.caption(f"绑定快照：{context.snapshot_id}")
                return
            metric = semantic.metric(context.metric).label if context.metric else "尚未选择"
            dimensions = {d.id: d.label for d in semantic.dimensions}
            st.write(
                f"指标：{metric} · 日期：{context.start_date or '不限'} → {context.end_date or '不限'}"
            )
            st.write(
                f"州：{context.state or '全部'} · 品类：{context.category or '全部'} · 分组：{'、'.join(dimensions.get(d, d) for d in context.group_by) or '不分组'}"
            )
            st.caption(
                f"绑定快照：{context.snapshot_id or '尚无数据'} · 口径：{context.metric_version or '未绑定'}"
            )

        with st.expander("已确认的分析条件"):
            display_context(document.active)
        if document.pending:
            with st.expander("待补充或待重试的条件", expanded=True):
                display_context(document.pending)
                if document.clarification_question:
                    st.info(document.clarification_question)
        turns = loaded_conversation["turns"]
        if not turns:
            st.caption(
                "试试问「有哪些字段可以分析？」" if managed_dataset
                else "试试问「2018 年 3 月有多少订单？」接着追问「只看 SP 州呢？」"
            )
        message_key = f'chat_visible_turns_{conversation_id}'
        visible_turns = min(len(turns), st.session_state.get(message_key, 30))
        if turns:
            st.caption(f'显示最近 {visible_turns} / {len(turns)} 轮对话')
        if visible_turns < len(turns) and st.button('显示更早消息', key='chat_messages_older'):
            st.session_state[message_key] = visible_turns + 30
            st.rerun()
        for turn in turns[-visible_turns:] if visible_turns else []:
            with st.chat_message("user"):
                st.write(turn["question"])
            with st.chat_message("assistant"):
                st.write(
                    turn["result"]["answer"] if turn["result"] else "该轮运行未完成，可重新提交请求。"
                )
                suggested = (turn["result"] or {}).get("suggested_skills", [])
                if suggested:
                    st.caption("可以尝试以下已登记技能：")
                    for suggestion in suggested:
                        st.text(f"{suggestion['title']} · {suggestion['intent']}")
                    st.button("打开技能工作台", key=f"suggest_skills_{turn['turn_id']}",
                              on_click=request_page, args=("技能工作台",))
        favorites = FeedbackStore(settings).preferences(dataset)
        if favorites:
            with st.expander("常用指标和维度"):
                dimensions = {item.id: item.label for item in semantic.dimensions}
                for favorite in favorites:
                    label = semantic.metric(favorite["metric"]).label
                    group = [
                        dimensions.get(name, name)
                        for name in json.loads(favorite["dimensions"] or "[]")
                    ]
                    st.caption(f"{label} · {'、'.join(group) or '不分组'} · {favorite['uses']} 次")
        question = st.chat_input(
            "例如：按已发布业务维度查看指标，或调查两个明确历史区间为何变化。" if managed_dataset else "例如：2018年1月 SP 州的已送达商品金额是多少？",
            disabled=not sid or not editable,
        )
        question = example or question
        if question:
            st.session_state["_consume_update_authorization"] = True
            try:
                with st.spinner("读取会话条件，调用模型与数据工具…"):
                    conversations.run(
                        conversation_id,
                        question,
                        allow_pipeline=allow,
                        expected_revision=record["revision"],
                    )
                st.rerun()
            except Exception as exc:
                st.error(str(exc))
        if document.active.last_query_id:
            st.subheader("查询结果")
            try:
                query_result(queries.get(document.active.last_query_id) | {"object_id": conversation_id}, "agent")
            except DataAgentError as exc:
                st.warning(str(exc))
        if turns and turns[-1]["result"]:
            result = turns[-1]["result"]
            for investigation_id in result.get("investigation_ids", []):
                if st.button("打开调查报告 · " + investigation_id[-8:], key="open_"+investigation_id):
                    st.session_state["_investigation_id"] = investigation_id
                    navigate("变化调查")
            if result["status"] == "awaiting_approval" and result.get("query_ids"):
                if st.button("查看本轮审批", type="primary"):
                    st.session_state["_approval_query"] = result["query_ids"][-1]
                    navigate("审批")
            st.caption(
                f"状态 {result['status']} · 工具调用 {result.get('tool_calls', 0)} · {result.get('duration_ms', 0) / 1000:.1f}s"
            )
            with st.expander("本轮工具执行与条件记录"):
                st.json(
                    {
                        "state_before": json.loads(turns[-1]["state_before_json"]),
                        "state_after": json.loads(turns[-1]["state_after_json"])
                        if turns[-1]["state_after_json"]
                        else None,
                        "trace": result.get("trace", []),
                        "usage": result.get("usage", {}),
                    },
                    expanded=False,
                )

elif page == "SQL 工作台":
    title("SQL 工作台", "只读查询允许的数据表。记录 SQL、结果和版本，支持回看历史查询。")
    with st.container(horizontal=True, gap="small"):
        with st.popover("高级输入"):
            if st.button("实时联邦"):
                navigate("实时联邦")
            if st.button("混合查询"):
                navigate("混合查询")
        if st.button("查询证据库"):
            st.session_state.pop("_evidence_return", None)
            navigate("数据溯源")
        if st.button("打开分析方法", key="sql_methods"):
            st.session_state.pop("_analysis_reference", None)
            st.session_state["_analysis_return"] = page
            navigate("分析方法")
    with st.form("sql_editor"):
        sql = st.text_area(
            "SQL",
            "SELECT * FROM asset_data LIMIT 100"
            if managed_dataset
            else "SELECT customer_state, SUM(price) AS merchandise_amount, COUNT(DISTINCT order_id) AS order_count\nFROM fact_order_items WHERE order_status='delivered'\nGROUP BY customer_state ORDER BY merchandise_amount DESC",
            height=190,
        )
        submit = st.form_submit_button("运行只读查询", type="primary", disabled=not bool(sid))
    if submit:
        with st.spinner("执行查询…"):
            st.session_state.sql_result = queries.execute(dataset_id=dataset, sql=sql)
            remember(st.session_state.sql_result)
    if st.session_state.get("sql_result", {}).get("dataset_id") == dataset:
        query_result(st.session_state.sql_result, "sql")
    with st.expander("最近查询"):
        recent = catalog.select(
            """SELECT query_id,snapshot_id,created_at,status,duration_ms,context_json
               FROM queries WHERE dataset_id=? ORDER BY created_at DESC LIMIT 20""",
            [dataset],
        )
        visible = []
        for item in recent:
            try:
                dataset_policies.check_query(dataset, json.loads(item.pop("context_json")), rules=dataset_rules)
                visible.append(item)
            except DataAgentError:
                continue
        st.dataframe(visible, hide_index=True, width="stretch")

elif page == "数据溯源":
    title(
        "查询证据",
        "查看结果使用的 SQL、业务口径、快照和原始来源。点击血缘节点查看详情。",
    )
    if st.session_state.get("_evidence_return"):
        st.button("返回原结果", on_click=return_from_evidence)
    elif st.button("返回 SQL 工作台"):
        navigate("SQL 工作台")
    recent = catalog.select(
        """SELECT query_id,context_json FROM queries WHERE dataset_id=?
           ORDER BY created_at DESC LIMIT 100""",
        [dataset],
    )
    ids = []
    for row in recent:
        try:
            dataset_policies.check_query(dataset, json.loads(row["context_json"]), rules=dataset_rules)
            ids.append(row["query_id"])
        except DataAgentError:
            continue
    current = st.session_state.get("selected_query")
    if current and current not in ids:
        try:
            if queries.get(current)["dataset_id"] == dataset:
                ids.insert(0, current)
        except DataAgentError as exc:
            st.warning(str(exc))
    if not ids:
        st.info("先执行一个指标或 SQL 查询，再查看它的来源。")
    else:
        qid = st.selectbox(
            "查询记录", ids, index=ids.index(current) if current in ids else 0,
            key=f"evidence_pick_{current or dataset}",
        )
        try:
            query = queries.get(qid)
            lineage = get_lineage(catalog, query_id=qid)
        except DataAgentError as exc:
            st.warning(str(exc))
            st.stop()
        st.caption(
            f"快照 {query['snapshot_id']} · 指标版本 {query['metric_version']} · 查询状态 {query['status']}"
        )
        view = st.radio("血缘粒度", ["表级与发布链路", "字段与控制依赖"], horizontal=True)
        data = lineage if view == "表级与发布链路" else column_graph(lineage["sql_lineage"])
        if data["nodes"]:
            by_id = {n["id"]: n for n in data["nodes"]}
            inspector_key = f"inspector_{qid}_{view}"
            selected = st.session_state.get("graph_node")
            if selected not in by_id:
                selected = next(iter(by_id))
            event = st.plotly_chart(
                lineage_figure(data, selected),
                width="stretch",
                key=f"graph_{qid}_{view}",
                on_select="rerun",
                selection_mode="points",
            )
            points = event.selection.points
            if points:
                clicked = points[-1].get("customdata")
                if isinstance(clicked, list):
                    clicked = clicked[0]
                selection_token = f"{qid}:{view}:{clicked}"
                if clicked in by_id and selection_token != st.session_state.get("_selection_token"):
                    st.session_state.graph_node = clicked
                    st.session_state._selection_token = selection_token
                    st.session_state[inspector_key] = clicked
                    st.rerun()
            node = st.selectbox(
                "节点详情",
                list(by_id),
                index=list(by_id).index(selected),
                format_func=lambda x: by_id[x]["label"],
                key=inspector_key,
                on_change=select_graph_node,
                args=(inspector_key,),
            )
            details = by_id[node]
            st.caption(f"类型 {details['kind']} · 证据状态 {details['status']}")
            st.json(details["details"], expanded=False)
        for warning in lineage["sql_lineage"].get("unknown", []):
            st.warning(warning)
        with st.expander("查询 SQL"):
            st.code(query["sql"], language="sql")
        st.subheader("组成指标的源记录")
        if not query["context"].get("metric") or query["status"] != "succeeded":
            st.info("源记录钻取开放给三个核心指标模板的成功查询。自由 SQL 可查看字段与表级血缘。")
        else:
            filters = {}
            for dim in query["context"].get("group_by", []):
                values = sorted({str(r[dim]) for r in query["rows"]})
                value = st.selectbox(
                    f"钻取分组 {dim}", ["所有分组"] + values, key=f"drill_{qid}_{dim}"
                )
                if value != "所有分组":
                    filters[dim] = value
            detail_page = st.number_input(
                "明细页码（从0开始）", min_value=0, step=1, value=0, key=f"detail_page_{qid}"
            )
            drill_key = (qid, detail_page, tuple(sorted(filters.items())))
            if st.button("读取源记录", key=f"load_{qid}"):
                try:
                    st.session_state["_evidence_rows"] = (drill_key, queries.drill(qid, int(detail_page), 50, filters))
                except DataAgentError as exc:
                    st.warning(str(exc))
            saved_drill = st.session_state.get("_evidence_rows")
            if not saved_drill or saved_drill[0] != drill_key:
                st.stop()
            details = saved_drill[1]
            if details["status"] != "succeeded":
                st.warning(details["error"])
                st.stop()
            st.dataframe(pd.DataFrame(details["rows"]), hide_index=True, width="stretch")
            st.caption(
                f"快照 {details['snapshot_id']} · {'还有下一页' if details['has_next'] else '本页已到末尾'}"
            )
            if details["rows"]:
                chosen = st.selectbox(
                    "查看一条原始商品明细",
                    range(len(details["rows"])),
                    format_func=lambda i: (
                        f"{details['rows'][i]['order_id']} / {details['rows'][i]['order_item_id']}"
                    ),
                )
                row = details["rows"][chosen]
                st.json(queries.source_record(row["_source_file_sha256"], int(row["_source_row"])))

elif page == "数据资产":
    with st.container(horizontal=True, gap="small"):
        if st.button("浏览目录"):
            navigate("元数据目录")
        if not managed_dataset and st.button("数据概览"):
            navigate("总览")
        if settings.role == "admin":
            if not managed_dataset and st.button("接入与发布"):
                navigate("数据管理")
            if st.button("行列权限"):
                navigate("行列权限")
    if snapshot and not managed_dataset:
        with st.expander("当前数据集的已发布表"):
            st.dataframe(
                [{"表": name, "行数": count} for name, count in json.loads(snapshot["row_counts_json"]).items()],
                hide_index=True,
            )
    show_assets(settings, current_dataset=dataset, open_query=query_result)

elif page == "元数据目录":
    if st.button("返回资产"):
        navigate("数据资产")
    show_metadata(settings)

elif page == "行列权限":
    if st.button("返回资产"):
        navigate("数据资产")
    show_policies(settings)

elif page == "实时联邦":
    if st.button("返回 SQL 工作台"):
        navigate("SQL 工作台")
    show_federation(settings)

elif page == "混合查询":
    if st.button("返回 SQL 工作台"):
        navigate("SQL 工作台")
    title("混合查询", "组合已有查询结果。")
    hybrid_tab(settings, result_index(settings))

elif page == "告警中心":
    show_alerts(settings, dataset)

elif page == "联动视图":
    if st.button("返回看板"):
        navigate("个人看板")
    show_saved_views(settings, open_lineage)

elif page == "个人看板":
    if st.button("已保存的联动视图"):
        navigate("联动视图")
    show_personal_dashboards(settings, open_lineage)

elif page == "报告":
    st.title("报告")
    if st.button("报告调度与消息"):
        navigate("报告调度")
    reports_tab(settings, result_index(settings), open_lineage=open_lineage)

elif page == "报告调度":
    if st.button("返回报告"):
        navigate("报告")
    st.title("报告调度与消息")
    schedules_tab(settings, dataset)

elif page == "变化调查":
    from data_agent.investigation_ui import show_investigations

    if st.button("返回 AI 对话"):
        navigate("Agent 对话")
    show_investigations(settings, dataset)

elif page == "分析方法":
    reference = st.session_state.get("_analysis_reference")
    return_page = st.session_state.get("_analysis_return", "Agent 对话")
    if st.button("返回原结果" if reference else "返回分析工作台"):
        navigate(return_page)
    show_analysis(settings, dataset, reference=reference)

elif page == "工作流":
    show_workflows(settings, dataset)

elif page == "审批":
    st.title("审批与通知")
    show_approval_inbox(settings)
    show_query_reviews(settings, query_result, selected=st.session_state.pop("_approval_query", None))
    show_skill_approvals(SkillService(settings), dataset)

elif page == "工作区审计":
    show_activity(settings)
    with st.expander("技能调用审计"):
        skill_audit(SkillService(settings), dataset)
    show_trust(settings)

elif page == "数据管理":
    if st.button("返回资产"):
        navigate("数据资产")
    title(
        "数据管理",
        "下载 Olist 数据、登记批次并发布新快照。旧报告保留原有版本，失败运行不会替换已发布数据。",
    )
    a, b = st.columns(2)
    if a.button("下载并登记 Olist 数据", type="primary"):
        try:
            with st.spinner("下载官方 CSV 并按月登记…"):
                downloaded = fetch_olist(settings)
                result = prepare(settings, Path(downloaded["path"]))
            st.success(
                f"登记完成：新增 {len(result['prepared'])} 批，已有 {len(result['reused'])} 批。请发布快照。"
            )
        except Exception as exc:
            st.error(str(exc))
    if b.button("创建独立演示数据集"):
        source = create_demo_source(settings.home / "demo_source")
        prepare(settings, source, "demo_olist", source_kind="synthetic_demo")
        run_pipeline(settings, "demo_olist")
        st.success("已创建 demo_olist。请在顶部选择该数据集。")
    with st.form("pipeline"):
        st.write("选择当前数据集已登记批次的日期范围。发布包含相交的完整批次。")
        a, b = st.columns(2)
        start = a.text_input("开始日期（可留空）", placeholder="2018-01-01")
        end = b.text_input("结束日期（可留空）", placeholder="2018-01-31")
        publish = st.form_submit_button(
            "运行更新与发布", disabled=not bool(catalog.batches(dataset))
        )
    if publish:
        try:
            from data_agent.background import BackgroundTasks
            job_id = BackgroundTasks(settings).submit_pipeline(dataset, start or None, end or None)
            st.success("发布任务已加入后台队列：" + job_id)
        except Exception as exc:
            st.error(str(exc))
    st.button("查看后台任务", on_click=request_page, args=("后台任务",))
    st.subheader("批次覆盖")
    st.caption(status["coverage_note"])
    st.dataframe(
        pd.DataFrame([{"月份": k, **v} for k, v in status["periods"].items()]),
        hide_index=True,
        width="stretch",
    )
    st.subheader("流水线运行记录")
    runs = catalog.select(
        "SELECT run_id,status,started_at,ended_at,snapshot_id,error FROM runs WHERE dataset_id=? ORDER BY started_at DESC LIMIT 30",
        [dataset],
    )
    st.dataframe(pd.DataFrame(runs), hide_index=True, width="stretch")
    if snapshot:
        with st.expander("最新快照质量检查"):
            st.dataframe(
                pd.DataFrame(json.loads(snapshot["quality_json"])), hide_index=True, width="stretch"
            )
        snapshots = catalog.snapshots(dataset)
        chosen = st.selectbox("历史快照复建验证", [s["snapshot_id"] for s in snapshots])
        if st.button("用归档输入和已记录 SQL 验证快照"):
            try:
                with st.spinner("重建历史数据并核对行数与内容…"):
                    st.json(verify_snapshot(settings, chosen))
            except Exception as exc:
                st.error(str(exc))

elif page == "后台任务":
    from data_agent.task_ui import show_tasks
    show_tasks(settings)

elif page == "模型配置":
    title(
        "工作区设置",
        "管理模型连接、工作区权限和运行预算。",
    )
    if st.button("查看工作区权限"):
        navigate("行列权限")
    from data_agent.egress import security_ui
    security_ui(settings)
    st.subheader("模型配置")
    st.write(f"模型：`{settings.model}`")
    st.write(f"适配器：`{settings.provider}`")
    st.write(f"服务地址：`{settings.model_url}`")
    if settings.provider == "deepseek":
        st.write(f"思考模式：`{settings.model_thinking}`")
        st.caption("本机密钥已配置。" if settings.api_key else "请先在本机 .env 填写 API 密钥。")
    if st.button("检查模型服务连接", type="primary"):
        health = ModelClient(settings).health()
        if health["reachable"]:
            st.success(
                "模型服务已连接。"
                if health["model_found"]
                else "服务可连接，但配置的模型名未出现在模型列表中。"
            )
        else:
            st.info(health["message"])
        st.json(health)
    st.subheader("DeepSeek 官方 API")
    st.code(
        "DATA_AGENT_MODEL_PROVIDER=deepseek\nDATA_AGENT_MODEL=deepseek-flash\nDATA_AGENT_MODEL_URL=https://api.deepseek.com\nDATA_AGENT_MODEL_THINKING=disabled\nDATA_AGENT_API_KEY=仅在本机.env填写",
        language="dotenv",
    )
    st.subheader("后续：远程 vLLM 或兼容服务")
    st.code(
        "DATA_AGENT_MODEL_PROVIDER=openai_compatible\nDATA_AGENT_MODEL=你的服务实际提供的模型名\nDATA_AGENT_MODEL_URL=https://你的推理网关/v1\nDATA_AGENT_API_KEY=如果服务需要鉴权则填写",
        language="dotenv",
    )
    st.subheader("Ollama 服务")
    st.code(
        "DATA_AGENT_MODEL_PROVIDER=ollama\nDATA_AGENT_MODEL=deepseek-r1:8b\nDATA_AGENT_MODEL_URL=https://你的推理网关",
        language="dotenv",
    )
    st.write("修改项目本机 .env 后重启应用。密钥只保存在本机配置中，不写入运行报告。")
