import json
from calendar import monthrange
from datetime import date, timedelta
from pathlib import Path
from time import monotonic

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from pydantic import ValidationError

from .access import PolicyStore
from .analysis import analyze_series, hybrid_query, resolve_result, result_index
from .api_asset_sources import configured_apis
from .assets import AssetPolicy, AssetService, configured_databases, excel_sheets
from .association import RESULT_LABELS, AssociationService, BasketSpec, CorrelationSpec
from .bi_exports import bi_package
from .board_views import BoardViews, board_link
from .catalog import Catalog
from .chart_drill import render_chart_drill
from .common import DataAgentError
from .contributions import DIMENSIONS, VALUE_COLUMNS, ContributionService, ContributionSpec
from .dashboard import render_result_charts
from .feedback import feedback_panel, show_feedback_summary
from .identity import Accounts
from .query import QueryService
from .report_content import TEMPLATES, story
from .report_delivery import channels
from .report_exports import FORMATS, render_document
from .reporting import FREQUENCIES, ReportService, render_report, utc_now
from .semantic import load_catalog
from .skill_exports import export_csv, export_xlsx
from .time_series import SeriesService, SeriesSpec
from .workflows import Workflow, WorkflowService


def workspace_identity(settings):
    if not settings.team_mode:
        return settings
    accounts = Accounts(settings)
    if settings.team_login == "oidc":
        return oidc_identity(accounts)
    if settings.team_login != "password":
        st.error("团队登录方式需配置为 password 或 oidc。")
        st.stop()
    login = st.session_state.get("_team_identity")
    if login and monotonic() - login["issued"] < 8 * 3600:
        scoped = accounts.resolve(login["name"], login["proof"])
        if scoped:
            if st.sidebar.button("退出团队工作区"):
                st.session_state.clear()
                st.query_params.clear()
                st.rerun()
            st.sidebar.caption(f"{scoped.tenant} · {scoped.actor} · {scoped.role}")
            return scoped
    if login:
        st.session_state.clear()
        st.query_params.clear()
    st.title("登录 Data Agent 团队工作区")
    with st.form("team_login"):
        name = st.text_input("用户名", max_chars=40)
        password = st.text_input("密码", type="password", max_chars=128)
        if st.form_submit_button("登录", type="primary"):
            now = monotonic()
            if now < st.session_state.get("_login_after", 0):
                st.error("请稍后再试。")
            else:
                proof = accounts.authenticate(name, password)
                if proof:
                    links = {
                        key: st.query_params[key]
                        for key in ("board_view", "conversation", "skill_session")
                        if key in st.query_params
                    }
                    st.session_state.clear()
                    st.query_params.clear()
                    st.query_params.update(links)
                    st.session_state["_team_identity"] = {
                        "name": name,
                        "proof": proof,
                        "issued": now,
                    }
                    st.rerun()
                st.session_state["_login_after"] = now + 2
                st.error("用户名或密码无效。")
    st.stop()


def oidc_identity(accounts):
    if not st.user.is_logged_in:
        st.title("登录 Data Agent 团队工作区")
        if st.button("企业身份登录", type="primary"):
            st.login()
        st.stop()
    settings = accounts.oidc_scope(st.user.to_dict())
    if st.sidebar.button("退出企业登录"):
        st.session_state.clear()
        st.query_params.clear()
        st.logout()
    if not settings:
        st.error("企业身份已过期或未分配工作区。")
        st.stop()
    st.sidebar.caption(f"{settings.tenant} · {settings.actor} · {settings.role}")
    return settings


def result_panel(settings, result, key, column_config=None, *, auto_chart=False, saved_view=None):
    rows = (
        render_result_charts(result, key + "_chart", settings=settings, saved_view=saved_view)
        if auto_chart
        else result["rows"]
    )
    frame = pd.DataFrame(rows, columns=result["columns"])
    st.dataframe(frame, hide_index=True, width="stretch", column_config=column_config)
    if (original := result.get("source", {}).get("original_rows")) is not None:
        st.caption(f"已保存的筛选 · 原查询返回 {original} 行")
    if result.get("truncated"):
        st.warning("结果达到行数上限。")
    with st.expander("来源和执行证据"):
        st.json(result.get("source", {}), expanded=False)

    def file_data(export):
        def generate():
            from .egress import EgressPolicy
            EgressPolicy(settings).download(result.get("source", {}))
            return export(result["columns"], rows)

        return generate

    left, right = st.columns(2)
    left.download_button("下载 CSV", file_data(export_csv), f"{key}.csv", key=f"{key}_csv")
    right.download_button(
        "下载 Excel",
        file_data(export_xlsx),
        f"{key}.xlsx",
        key=f"{key}_xlsx",
    )
    if auto_chart:
        st.download_button(
            "下载 BI 数据包",
            file_data(bi_package),
            f"{key}-bi.zip",
            mime="application/zip",
            key=f"{key}_bi",
        )
        render_chart_drill(settings, result, key)
        reference = result.get("query_id") or result.get("source", {}).get("query_id")
        if reference:
            feedback_panel(settings, reference, key)


def show_assets(settings, *, current_dataset=None, open_query=None):
    assets = AssetService(settings)
    st.title("数据资产与质量")
    st.caption("发布规则对入库数据生效，账号行列权限在每次查询时检查。")
    if settings.role == "admin":
        try:
            databases = configured_databases(settings)
            apis = configured_apis(settings)
        except DataAgentError as exc:
            st.error(str(exc))
            databases, apis = {}, {}
        with st.expander("导入并发布资产"):
            mode = st.radio("来源", ["文件", "数据库", "API"], horizontal=True)
            name = st.text_input("资产标识", value="orders_demo", max_chars=40)
            if mode == "文件":
                source = st.file_uploader(
                    "数据文件", type=["csv", "xlsx", "xls", "json", "jsonl", "parquet"]
                )
                sheets = None
                if source and Path(source.name).suffix.lower() in (".xls", ".xlsx"):
                    try:
                        names = excel_sheets(source.name, source.getvalue())
                        sheets = st.multiselect("Excel 工作表", names, default=names[:1])
                    except DataAgentError as exc:
                        st.warning(str(exc))
                        sheets = []
            elif mode == "数据库":
                selected = st.selectbox("已配置数据库", list(databases) or ["暂无配置"])
                configured = databases.get(selected, {})
                tables = configured.get("tables", []) + (
                    list(configured.get("procedures", {}))
                    if configured.get("engine") == "oracle"
                    else []
                )
                table = st.selectbox("已允许的数据表", tables or ["暂无表"])
            else:
                api = st.selectbox("已配置的只读 API", list(apis) or ["暂无配置"])
                api_params = st.text_area("API 参数 JSON", "{}")
            ready = (
                source and sheets != []
                if mode == "文件"
                else tables
                if mode == "数据库"
                else api in apis
            )
            policy = st.text_area(
                "发布规则 JSON",
                value='{"deduplicate": true, "trim_text": true}',
                height=95,
                help="支持 columns、where_equals、mask、deduplicate、trim_text。字段使用导入前名称。",
            )
            if st.button("导入并发布", disabled=not ready):
                try:
                    rules = AssetPolicy.model_validate_json(policy)
                    if mode == "文件":
                        source.seek(0)
                    version = (
                        assets.import_stream(name, source.name, source, rules, sheets=sheets)
                        if mode == "文件"
                        else assets.import_database(name, selected, table, rules)
                        if mode == "数据库"
                        else assets.import_api(name, api, json.loads(api_params), rules)
                    )
                    st.success(f"已发布 {version['snapshot_id']}")
                except (DataAgentError, ValidationError, ValueError) as exc:
                    st.error(
                        str(exc)
                        if isinstance(exc, DataAgentError)
                        else "发布规则或参数 JSON 无效。"
                    )
    keyword = st.text_input("搜索资产名称、来源或字段").casefold()
    versions = {
        item["snapshot_id"]: item
        for item in assets.versions()
        if keyword in (item["dataset_id"] + item["manifest_json"]).casefold()
    }
    if not versions:
        st.info("没有匹配的数据资产版本。")
        return
    snapshot_id = st.selectbox(
        "资产版本",
        list(versions),
        index=next((i for i, item in enumerate(versions.values()) if item["dataset_id"] == current_dataset), 0),
        format_func=lambda key: versions[key]["dataset_id"] + " · " + key,
    )
    record = versions[snapshot_id]
    manifest = json.loads(record["manifest_json"])
    st.json(manifest, expanded=False)
    if manifest.get("json_schema"):
        def schema_data():
            from .egress import EgressPolicy
            EgressPolicy(settings).download({"snapshot_id": snapshot_id})
            return json.dumps(manifest["json_schema"], ensure_ascii=False, indent=2)
        st.download_button("下载发布数据的 JSON Schema", schema_data,
                           file_name=f"{snapshot_id}.schema.json", mime="application/schema+json")
    with st.form("asset_query"):
        sql = st.text_area("对发布版本查询", "SELECT * FROM asset_data LIMIT 50")
        if st.form_submit_button("执行只读查询"):
            try:
                result = QueryService(settings).execute(
                    dataset_id=record["dataset_id"], snapshot_id=snapshot_id, sql=sql
                )
                st.session_state["_asset_query_id"] = result["query_id"]
            except DataAgentError as exc:
                st.error(str(exc))
    with st.form("asset_question"):
        question = st.text_input("用自然语言查询此资产", max_chars=1000)
        st.caption("问题和发布字段名会发送给配置的模型。")
        if st.form_submit_button("生成并执行只读 SQL"):
            try:
                result = assets.ask(snapshot_id, question)
                st.session_state["_asset_query_id"] = result["query_id"]
            except DataAgentError as exc:
                st.error(str(exc))
    query_id = st.session_state.get("_asset_query_id")
    if not query_id:
        return
    try:
        result = QueryService(settings).get(query_id)
    except DataAgentError as exc:
        st.session_state.pop("_asset_query_id", None)
        st.warning(str(exc))
        return
    if result["snapshot_id"] == snapshot_id:
        if open_query:
            open_query(result, "asset_" + result["query_id"])
            return
        if result["status"] == "succeeded":
            result["source"] = {
                "query_id": result["query_id"],
                "snapshot_id": snapshot_id,
                "asset": manifest["source"],
                "sql": result["normalized_sql"],
                "plan": result.get("execution"),
            }
            result_panel(settings, result, "asset_" + result["query_id"], auto_chart=True)
        else:
            st.error(result["error"])


def analysis_tab(settings, labels):
    if not labels:
        st.info("先在分析、技能或数据资产页面执行一个查询。")
        return
    result_id = st.selectbox("选择已完成的结果", list(labels), format_func=labels.get)
    try:
        result = resolve_result(settings, result_id)
    except DataAgentError as exc:
        st.warning(str(exc))
        return
    if result["columns"]:
        a, b = st.columns(2)
        measure = a.selectbox("数值字段", result["columns"])
        dates = b.selectbox("日期字段（可选）", [None, *result["columns"]])
        if st.button("统计、异常与趋势"):
            try:
                summary = analyze_series(result, measure, dates)
                forecast = summary.pop("forecast")
                st.json(summary, expanded=True)
                if forecast:
                    st.line_chart(pd.DataFrame(forecast), x="date", y="prediction")
                elif dates:
                    st.caption("预测需要至少五条等间隔且日期唯一的记录。")
            except DataAgentError as exc:
                st.error(str(exc))
    feedback_panel(settings, result_id, "statistics")
    show_feedback_summary(settings)


SERIES_FREQUENCIES = {"daily": "日", "weekly": "周", "monthly": "月"}
SERIES_MODELS = {
    "last_value": "末值基线",
    "seasonal_naive": "沿用上一周期",
    "linear_trend": "线性趋势",
    "damped_trend": "阻尼趋势平滑",
}


def series_tab(settings, labels):
    st.caption("使用已保存的查询或技能结果。每期一行且日期连续，月序列使用月初日期。")
    inputs = [key for key in labels if not key.startswith("series_")]
    if not inputs:
        st.info("请先保存一份连续的时间序列查询结果。")
        return
    input_id = st.selectbox("时间序列来源", inputs, format_func=labels.get, key="series_input")
    service = SeriesService(settings)
    try:
        columns = resolve_result(settings, input_id)["columns"]
        if len(columns) >= 2:
            with st.form("time_series_run"):
                first, second = st.columns(2)
                default_date = next(
                    (i for i, col in enumerate(columns) if "date" in col.lower()), 0
                )
                dates = first.selectbox("日期字段", columns, index=default_date)
                values = second.selectbox("观测值字段", columns, index=int(default_date == 0))
                frequency = first.selectbox(
                    "频率", list(SERIES_FREQUENCIES), format_func=SERIES_FREQUENCIES.get
                )
                horizon = second.number_input("预测期数", 1, 30, 7)
                minimum_delta = st.number_input(
                    "异常最小变化量（原始单位）", min_value=0.0, value=0.0
                )
                if st.form_submit_button("回测并生成预测", type="primary"):
                    spec = SeriesSpec(
                        date_column=dates,
                        value_column=values,
                        frequency=frequency,
                        horizon=horizon,
                        minimum_delta=minimum_delta,
                    )
                    result = service.run(input_id, spec)
                    run_id = result["source"]["run_id"]
                    labels[run_id] = f"时间序列 · {run_id}"
                    st.session_state["series_history"] = run_id
        else:
            st.info("来源需要至少一个日期字段和一个观测值字段。")

        saved = [key for key in labels if key.startswith("series_")]
        if saved:
            if st.session_state.get("series_history") not in saved:
                st.session_state["series_history"] = saved[0]
            selected = st.selectbox(
                "已保存的分析", saved, format_func=labels.get, key="series_history"
            )
            display_series(settings, service.get(selected))
    except (DataAgentError, ValidationError) as exc:
        st.warning(str(exc) if isinstance(exc, DataAgentError) else "请检查分析参数。")


def display_series(settings, result):
    analysis = result["time_series"]
    key = result["source"]["run_id"]
    st.subheader(SERIES_MODELS[analysis["selected_model"]])
    first, second, third = st.columns(3)
    first.metric("留出期 MAE", f"{analysis['holdout_error']['mae']:,.3f}")
    second.metric("留出期 RMSE", f"{analysis['holdout_error']['rmse']:,.3f}")
    third.metric("同期末值基线 MAE", f"{analysis['holdout_baseline']['mae']:,.3f}")
    fig = go.Figure()
    last = analysis["observed"][-1]
    future = [{"date": last["date"], "prediction": last["actual"]}, *result["rows"]]
    for label, rows, field, dash in [
        ("观测", analysis["observed"], "actual", "solid"),
        ("留出期预测", analysis["holdout"], "prediction", "dot"),
        ("未来预测", future, "prediction", "dash"),
    ]:
        fig.add_scatter(
            x=[row["date"] for row in rows],
            y=[row[field] for row in rows],
            name=label,
            mode="lines",
            line={"dash": dash},
        )
    if events := analysis["anomalies"]:
        fig.add_scatter(
            x=[row["date"] for row in events],
            y=[row["value"] for row in events],
            name="异常起点",
            mode="markers",
            marker={"color": "#ad3048", "size": 9},
        )
    fig.update_layout(
        height=360,
        margin={"l": 10, "r": 10, "t": 18, "b": 12},
        legend={"orientation": "h"},
        hovermode="x unified",
    )
    st.plotly_chart(fig, width="stretch", key=key + "_plot")
    with st.expander("回测细节"):
        st.caption(f"前段滚动回测 {analysis['validation_origins']} 个起点，末段单独留出。")
        candidates = [
            {"模型": SERIES_MODELS[row["model"]], "验证 MAE": row["validation_mae"]}
            for row in analysis["candidates"]
        ]
        st.dataframe(candidates, hide_index=True)
        st.dataframe(pd.DataFrame(analysis["holdout"]), hide_index=True)
    if trend := analysis.get("trend"):
        with st.expander("趋势方向与候选拐点"):
            labels = {"up": "上升", "down": "下降", "stable": "平稳"}
            st.caption(
                f"{labels[trend['direction']]} · 每期拟合斜率 {trend['slope_per_period']:.4g}"
            )
            if trend["seasonal_model_selected"]:
                st.caption("回测选择了季节模型。")
            st.dataframe(trend["slope_change_points"], hide_index=True)
    with st.expander(
        f"异常证据（{len(analysis['anomalies'])} 条）", expanded=bool(analysis["anomalies"])
    ):
        if analysis["anomalies"]:
            st.caption("point 表示单点偏离，level_shift 表示至少三期连续同方向偏离。")
            st.dataframe(pd.DataFrame(analysis["anomalies"]), hide_index=True)
            source = result["source"]
            if source["spec"]["frequency"] == "daily" and source["input_id"].startswith("query_"):
                original = QueryService(settings).get(source["input_id"])
                context = original["context"]
                if (
                    context.get("metric")
                    and context.get("group_by") == ["order_date"]
                    and not (context.get("state") or context.get("category"))
                ):
                    event = st.selectbox(
                        "异常日期",
                        [item["date"] for item in analysis["anomalies"]],
                        key=key + "_event",
                    )
                    earlier = [
                        item["date"] for item in analysis["observed"] if item["date"] < event
                    ][-28:]
                    if earlier:
                        ref_day = st.selectbox(
                            "对照日期",
                            list(reversed(earlier)),
                            index=min(6, len(earlier) - 1),
                            key=key + "_compare_day",
                        )
                        if st.button("分解异常日的地区与品类贡献", key=key + "_explain"):
                            try:
                                spec = ContributionSpec(
                                    metric=context["metric"],
                                    baseline_start=ref_day,
                                    baseline_end=ref_day,
                                    current_start=event,
                                    current_end=event,
                                )
                                derived = ContributionService(settings).run(
                                    original["dataset_id"],
                                    original["snapshot_id"],
                                    spec,
                                    semantic_revision=context.get("_semantic", {}).get(
                                        "revision", "builtin"
                                    ),
                                )
                                st.session_state[key + "_drivers"] = derived["source"]["run_id"]
                            except (DataAgentError, ValidationError) as exc:
                                st.error(str(exc))
                        if saved := st.session_state.get(key + "_drivers"):
                            drivers = ContributionService(settings).get(saved)
                            spec = drivers["source"]["spec"]
                            if spec["baseline_start"] == ref_day and spec["current_start"] == event:
                                st.caption(
                                    "以下对比两天的指标变化贡献。异常检测仍以原滚动基线为准。"
                                )
                                st.dataframe(drivers["rows"][:10], hide_index=True)
        else:
            st.info("当前阈值下未发现异常。")
    result_panel(settings, result, key)


def association_spec(columns, kind):
    left, right = st.columns(2)
    if kind == "correlation":
        x = left.selectbox("X 数值字段", columns, key="assoc_x")
        y = right.selectbox("Y 数值字段", columns, index=1, key="assoc_y")
        method = st.radio(
            "相关系数",
            ["pearson", "spearman"],
            horizontal=True,
            format_func={"pearson": "Pearson（线性）", "spearman": "Spearman（单调）"}.get,
        )
        return {"x_column": x, "y_column": y, "method": method}

    order = left.selectbox("订单标识字段", columns, key="assoc_order")
    item = right.selectbox("商品字段", columns, index=1, key="assoc_item")
    layout = st.radio(
        "购物篮结构",
        ["lines", "baskets"],
        horizontal=True,
        key="assoc_layout",
        format_func={"lines": "每行一个商品", "baskets": "每行一个订单及其商品列表"}.get,
    )
    first, second, third = st.columns(3)
    support = first.number_input("最低支持度", 0.0001, 1.0, 0.005, step=0.005, format="%.4f")
    confidence = second.number_input("最低置信度", 0.0, 1.0, 0.2, step=0.05)
    lift = third.number_input("最低提升度", 0.0, 5000.0, 1.0, step=0.1)
    count = first.number_input("最少共同订单数", 2, 5000, 2)
    max_items = second.selectbox("规则最多商品数", [3, 2])
    limit = third.number_input("最多展示规则数", 1, 500, 100)
    return {
        "order_column": order,
        "item_column": item,
        "layout": layout,
        "min_count": count,
        "min_support": support,
        "min_confidence": confidence,
        "min_lift": lift,
        "max_items": max_items,
        "limit": limit,
    }


def association_tab(settings, labels):
    service = AssociationService(settings)
    sources = [key for key in labels if not key.startswith(("assoc_", "series_"))]
    if sources:
        kind = st.radio(
            "分析类型",
            list(RESULT_LABELS),
            format_func=RESULT_LABELS.get,
            horizontal=True,
            key="assoc_kind",
        )
        input_id = st.selectbox("关联分析来源", sources, format_func=labels.get, key="assoc_input")
        try:
            columns = resolve_result(settings, input_id)["columns"]
            if len(columns) < 2:
                st.info("来源需要至少两个字段。")
            else:
                with st.form("association_form"):
                    params = association_spec(columns, kind)
                    submitted = st.form_submit_button("运行关联分析", type="primary")
                if submitted:
                    spec = CorrelationSpec if kind == "correlation" else BasketSpec
                    result = service.run(input_id, spec.model_validate(params))
                    run_id = result["source"]["run_id"]
                    labels[run_id] = f"{RESULT_LABELS[kind]} · {run_id}"
                    st.session_state["assoc_history"] = run_id
        except (DataAgentError, ValidationError) as exc:
            st.warning(str(exc) if isinstance(exc, DataAgentError) else "请核对分析参数。")
    else:
        st.info("请先运行并保存一个包含分析字段的查询。")

    saved = [key for key in labels if key.startswith("assoc_")]
    if not saved:
        return
    if st.session_state.get("assoc_history") not in saved:
        st.session_state["assoc_history"] = saved[0]
    selected = st.selectbox("已保存的关联结果", saved, format_func=labels.get, key="assoc_history")
    try:
        display_association(settings, service.get(selected))
    except DataAgentError as exc:
        st.warning(str(exc))


def display_association(settings, result):
    source = result["source"]
    key, summary = source["run_id"], source["summary"]
    st.subheader(RESULT_LABELS[source["kind"]])
    if source["kind"] == "correlation":
        first, second, third = st.columns(3)
        first.metric("相关系数", f"{summary['coefficient']:.4f}")
        second.metric("双侧 p 值", f"{summary['p_value']:.4g}")
        third.metric("有效配对", summary["paired_count"])
        st.caption(f"含 NULL 的配对共 {summary['null_pairs']} 对。置换检验要求观测行可交换。")
        x, y = zip(*result["association"]["points"], strict=True)
        fig = go.Figure(go.Scatter(x=x, y=y, mode="markers", marker={"opacity": 0.65}))
        fig.update_layout(
            xaxis_title=source["spec"]["x_column"],
            yaxis_title=source["spec"]["y_column"],
            height=330,
            margin={"l": 10, "r": 10, "t": 18, "b": 12},
        )
        st.plotly_chart(fig, width="stretch", key=key + "_scatter")
    else:
        st.caption(
            f"共 {summary['basket_count']:,} 个订单，去重后 "
            f"{summary['distinct_order_items']:,} 个订单商品组合。"
            "提升度大于 1 表示前件出现时，后件出现得比整体更频繁。"
        )
        if not result["rows"]:
            st.info("当前阈值下没有匹配的规则。")
        elif result["truncated"]:
            st.caption(f"以下是按提升度和共同订单数排序的前 {len(result['rows'])} 条规则。")
    result_panel(settings, result, key)


def hybrid_tab(settings, labels):
    if not labels:
        return
    with st.form("hybrid_results"):
        references = st.multiselect(
            "按顺序选择结果，对应 input_1 至 input_4",
            list(labels),
            max_selections=4,
            format_func=labels.get,
        )
        sql = st.text_area("混合查询 SQL", "SELECT * FROM input_1")
        if st.form_submit_button("执行混合查询"):
            try:
                st.session_state["_hybrid_result"] = hybrid_query(
                    settings, [resolve_result(settings, key) for key in references], sql
                )
            except DataAgentError as exc:
                st.session_state.pop("_hybrid_result", None)
                st.error(str(exc))
    result = st.session_state.get("_hybrid_result")
    if result:
        try:
            PolicyStore(Catalog(settings)).check_source(result["source"])
            result_panel(settings, result, "hybrid_result", auto_chart=True)
        except DataAgentError as exc:
            st.session_state.pop("_hybrid_result", None)
            st.warning(str(exc))


def reports_tab(settings, labels, *, open_lineage=None):
    service = ReportService(settings)
    with st.popover("创建自定义模板"):
        with st.form("create_report_template"):
            name = st.text_input("模板名称", "部门分析模板", max_chars=120)
            content = st.text_area(
                "模板正文", "{{title}}\n{{findings}}\n{{#if has_anomaly}}异常待核查。{{/if}}"
            )
            st.caption(
                "变量 title、summary、findings、timeline、recommendation。条件 has_anomaly、has_forecast。"
            )
            if st.form_submit_button("保存自定义模板"):
                try:
                    service.save_template(name, content)
                    st.success("模板已保存。")
                except DataAgentError as exc:
                    st.error(str(exc))
    templates = TEMPLATES | {item["template_id"]: item["title"] for item in service.templates()}
    with st.form("make_report"):
        title = st.text_input("报告标题", "经营分析报告", max_chars=120)
        references = st.multiselect(
            "加入报告的结果", list(labels), max_selections=8, format_func=labels.get
        )
        template = st.selectbox("模板", list(templates), format_func=templates.get)
        language = st.selectbox(
            "报告语言", ["zh", "en"], format_func={"zh": "中文", "en": "English"}.get
        )
        tone = st.selectbox(
            "报告语气", ["formal", "plain"], format_func={"formal": "正式", "plain": "简明"}.get
        )
        if st.form_submit_button("保存报告"):
            try:
                st.session_state["_select_report"] = service.save(
                    title, references, template, locale=language, tone=tone
                )
                st.rerun()
            except DataAgentError as exc:
                st.error(str(exc))
    reports = {item["report_id"]: item for item in service.list()}
    if not reports:
        st.info("保存查询结果，或从上方创建第一份报告。")
        return
    target = st.session_state.pop("_select_report", None)
    if target in reports:
        st.session_state["selected_report"] = target
    elif "selected_report" not in st.session_state:
        last_report = st.session_state.get("_active_report")
        if last_report in reports:
            st.session_state["selected_report"] = last_report
    selected = st.selectbox(
        "已保存的报告", list(reports), format_func=lambda key: reports[key]["title"],
        key="selected_report",
    )
    st.session_state["_active_report"] = selected
    try:
        report = service.get(selected)
    except DataAgentError as exc:
        st.warning(str(exc))
        return
    from .object_access import sharing_ui
    sharing_ui(settings, selected)
    st.download_button(
        "下载 HTML 报告",
        lambda: service.export(selected, render_report),
        f"{selected}.html",
        mime="text/html",
    )
    with st.popover("导出报告"):
        extension = st.selectbox("文件格式", list(FORMATS), format_func=lambda key: FORMATS[key][0])
        st.download_button(
            "下载报告",
            lambda: service.export(selected, lambda report: render_document(report, extension)),
            f"{selected}.{extension}",
            mime=FORMATS[extension][1],
            key=f"{selected}_document",
        )
    for heading, text in story(report):
        st.subheader(heading)
        st.text(text)
    for index, result in enumerate(report["results"], 1):
        st.subheader(f"结果 {index}")
        if open_lineage and (query_id := result.get("source", {}).get("query_id")):
            if st.button("查证来源", key=f"{selected}_{index}_source"):
                open_lineage(query_id)
        result_panel(settings, result, selected + "_" + str(index), auto_chart=True)


def schedules_tab(settings, dataset):
    service = ReportService(settings)
    if settings.role == "admin":
        try:
            delivery = ["in_app", *channels(settings)]
        except DataAgentError as exc:
            st.warning(str(exc))
            delivery = ["in_app"]
        rules = {
            row["rule_id"]: row["title"]
            for row in Catalog(settings).select(
                "SELECT rule_id,title FROM alert_rules WHERE actor=? ORDER BY next_run",
                [settings.actor],
            )
        }
        with st.form("report_schedule"):
            title = st.text_input("定时报告标题", "日常数据报告")
            sql = st.text_area("定时执行的只读 SQL", "SELECT COUNT(*) AS orders FROM orders")
            frequency = st.selectbox("调度周期", list(FREQUENCIES), format_func=FREQUENCIES.get)
            hours = st.number_input("自定义间隔（小时）", min_value=1, max_value=720, value=24)
            trigger = st.selectbox(
                "触发条件", [None, *rules], format_func=lambda key: rules.get(key, "按周期")
            )
            channel = st.selectbox(
                "分发渠道", delivery, format_func=lambda key: "站内消息" if key == "in_app" else key
            )
            st.caption(f"使用数据集 {dataset} 的最新快照。选择告警时，报告在该规则触发后生成。")
            if st.form_submit_button("创建定时报告"):
                try:
                    service.schedule(
                        title,
                        dataset,
                        sql,
                        int(hours),
                        utc_now(),
                        frequency=frequency,
                        alert_rule=trigger,
                        channel=channel,
                    )
                    st.success("已加入调度。")
                except DataAgentError as exc:
                    st.error(str(exc))
        if st.button("执行到期报告"):
            from .background import BackgroundTasks
            jobs = BackgroundTasks(settings).plan(kinds={"report", "report_delivery"})
            st.success(f"已将 {len(jobs)} 个到期任务加入后台队列。")
    rows = Catalog(settings).select(
        """SELECT title,dataset_id,interval_hours,next_run,last_status,last_report_id
           FROM report_schedules ORDER BY next_run LIMIT 100"""
    )
    st.dataframe(rows, hide_index=True)
    st.caption("后台运行使用 task-worker 命令。在「运营 → 任务」查看执行、重试和恢复记录。")
    st.subheader("站内报告消息")
    st.dataframe(
        Catalog(settings).select(
            """SELECT title,report_id,channel,status,created_at FROM report_deliveries
           WHERE actor=? ORDER BY created_at DESC LIMIT 50""",
            [settings.actor],
        ),
        hide_index=True,
    )


CONTRIBUTION_DIMENSIONS = {"customer_state": "地区（州）", "product_category_name": "品类"}
CONTRIBUTION_COLUMNS = CONTRIBUTION_DIMENSIONS | {
    "baseline": "基期",
    "current": "对比期",
    "change": "变化贡献",
    "contribution_pct": "占整体净变化（%）",
    "within_state_pct": "占该州净变化（%）",
    "within_category_pct": "占该品类净变化（%）",
}


def default_comparison(manifest, earliest, latest):
    completed = set()
    for batch in manifest["inputs"]:
        first = date.fromisoformat(batch["period"] + "-01")
        last = first.replace(day=monthrange(first.year, first.month)[1])
        if (
            earliest <= first <= last <= latest
            and batch["start_date"] == first.isoformat()
            and batch["end_date"] == last.isoformat()
        ):
            completed.add((first, last))
    if len(completed) >= 2:
        return sorted(completed)[-2:]
    span = min(28, ((latest - earliest).days + 1) // 2)
    baseline_end = latest - timedelta(days=span)
    return (
        (baseline_end - timedelta(days=span - 1), baseline_end),
        (baseline_end + timedelta(days=1), latest),
    )


def contributions_tab(settings, dataset, labels):
    service = ContributionService(settings)
    snapshot = service.catalog.latest(dataset)
    semantic = load_catalog()
    if snapshot and snapshot["metric_version"] == semantic.metric_version:
        manifest = json.loads(snapshot["manifest_json"])
        earliest, latest = (date.fromisoformat(day) for day in manifest["coverage"])
        if earliest < latest:
            baseline, current = default_comparison(manifest, earliest, latest)
            metric_labels = {metric.id: metric.label for metric in semantic.metrics}
            with st.form("contribution_form"):
                metric = st.selectbox(
                    "对比指标",
                    list(metric_labels),
                    format_func=metric_labels.get,
                    key="contrib_metric",
                )
                left, right = st.columns(2)
                base = left.date_input(
                    "基期日期",
                    baseline,
                    min_value=earliest,
                    max_value=latest,
                    key="contrib_baseline_" + dataset,
                )
                compare = right.date_input(
                    "对比期日期",
                    current,
                    min_value=earliest,
                    max_value=latest,
                    key="contrib_current_" + dataset,
                )
                submitted = st.form_submit_button("计算变化贡献", type="primary")
            if submitted:
                try:
                    if not base or not compare or len(base) != 2 or len(compare) != 2:
                        raise DataAgentError("请为两期分别选完整的起止日期。")
                    spec = ContributionSpec(
                        metric=metric,
                        baseline_start=base[0],
                        baseline_end=base[1],
                        current_start=compare[0],
                        current_end=compare[1],
                    )
                    result = service.run(dataset, snapshot["snapshot_id"], spec)
                    run_id = result["source"]["run_id"]
                    labels[run_id] = f"变化贡献 · {metric_labels[metric]} · {run_id}"
                    st.session_state["contrib_history"] = run_id
                except ValidationError:
                    st.warning("请选择按时间顺序排列、互不重叠的基期和对比期。")
                except DataAgentError as exc:
                    st.warning(str(exc))
        else:
            st.info("快照至少需要覆盖两个日期才能对比。")
    else:
        st.info("请先选择已发布的 Olist 数据集。")

    saved = [key for key in labels if key.startswith("contrib_")]
    if saved:
        if st.session_state.get("contrib_history") not in saved:
            st.session_state["contrib_history"] = saved[0]
        selected = st.selectbox(
            "已保存的贡献分析", saved, format_func=labels.get, key="contrib_history"
        )
        try:
            display_contributions(settings, service.get(selected))
        except DataAgentError as exc:
            st.warning(str(exc))


def display_contributions(settings, result):
    source = result["source"]
    spec, summary, key = source["spec"], source["summary"], source["run_id"]
    base_days = (
        date.fromisoformat(spec["baseline_end"]) - date.fromisoformat(spec["baseline_start"])
    ).days + 1
    compare_days = (
        date.fromisoformat(spec["current_end"]) - date.fromisoformat(spec["current_start"])
    ).days + 1
    st.subheader(f"{source['metric_label']} · {source['unit']}")
    st.caption(
        f"{source['dataset_id']} · 基期 {spec['baseline_start']} 至 {spec['baseline_end']}（{base_days} 天）"
        f" · 对比期 {spec['current_start']} 至 {spec['current_end']}（{compare_days} 天）"
    )
    if base_days != compare_days:
        st.caption("两期天数不同，比较使用区间原始指标。")
    precision = {"order_count": 0, "merchandise_amount": 2, "average_order_value": 6}[
        spec["metric"]
    ]
    for block, title, field in zip(
        st.columns(3), ("基期", "对比期", "净变化"), ("baseline", "current", "change"), strict=True
    ):
        block.metric(title, f"{summary[field]:,.{precision}f}")
    st.caption(source["method"])
    if summary["change"] == 0:
        st.caption("整体净变化为零，整体贡献百分比留空，各组仍保留带符号的变化量。")
    dimension = st.radio(
        "查看维度",
        DIMENSIONS,
        format_func=CONTRIBUTION_DIMENSIONS.get,
        horizontal=True,
        key=key + "_dimension",
    )
    roots = result["groups"][dimension]
    chart_rows = roots[:12][::-1]
    changes = [row["change"] for row in chart_rows]
    chart = go.Figure(
        go.Bar(
            x=changes,
            y=[row[dimension] for row in chart_rows],
            orientation="h",
            marker_color=["#14836b" if value >= 0 else "#b3445d" for value in changes],
        )
    )
    chart.update_layout(
        height=345,
        xaxis_title=f"变化贡献（{source['unit']}）",
        margin={"l": 8, "r": 16, "t": 10, "b": 25},
    )
    st.caption("图中显示绝对变化贡献最大的 12 个分组，表格保留全部分组。")
    st.plotly_chart(chart, width="stretch", key=key + "_chart")

    other = DIMENSIONS[1 - DIMENSIONS.index(dimension)]
    selected = st.selectbox(
        f"选择{CONTRIBUTION_DIMENSIONS[dimension]}下钻到{CONTRIBUTION_DIMENSIONS[other]}",
        [None, *(row[dimension] for row in roots)],
        format_func=lambda name: name or "全部",
        key=key + "_drill_" + dimension,
    )
    if selected is None:
        rows, columns = roots, [dimension, *VALUE_COLUMNS]
    else:
        rows = [row for row in result["rows"] if row[dimension] == selected]
        contribution = (
            "within_state_pct" if dimension == "customer_state" else "within_category_pct"
        )
        columns = [other, *VALUE_COLUMNS, contribution]
        parent = next(row for row in roots if row[dimension] == selected)
        st.caption(
            f"{selected} 净变化 {parent['change']:+,.{precision}f} {source['unit']}"
            f" · {len(rows)} 个{CONTRIBUTION_DIMENSIONS[other]}分组"
        )
    result_panel(settings, result | {"rows": rows, "columns": columns}, key, CONTRIBUTION_COLUMNS)


def show_saved_views(settings, open_lineage=None):
    st.title("联动视图")
    service = BoardViews(settings)
    own = {item["view_id"]: item["title"] for item in service.list()}
    linked = st.query_params.get("board_view")
    if linked:
        selected = linked
        if st.button("回到我的视图"):
            del st.query_params["board_view"]
            st.session_state.pop("_opened_board_link", None)
            st.rerun()
    elif own:
        selected = st.selectbox("我的视图", list(own), format_func=own.get)
    else:
        st.info("在联动看板筛选分组后，点「保存联动视图」。")
        return
    try:
        view, result = service.get(selected)
    except DataAgentError as exc:
        st.warning(str(exc))
        return
    st.subheader(view["title"])
    from .object_access import sharing_ui
    sharing_ui(settings, selected)
    st.caption(f"来源 {view['query_id']} · 快照 {result['source']['snapshot_id']}")
    if open_lineage and st.button("查证来源", key=f"{selected}_source"):
        open_lineage(view["query_id"])
    if view["actor"] == settings.actor:
        label = "停止分享" if view["shared"] else "开启工作区链接分享"
        if st.button(label, key=selected + "_share"):
            service.share(selected, not view["shared"])
            st.rerun()
    if view["shared"] or view["actor"] == settings.actor:
        st.code(board_link(selected, st.context.url), language=None)
    result_panel(settings, result, selected, auto_chart=True, saved_view=view)


def period_tab(settings, labels):
    from .period_analysis import PeriodSpec, compare_periods

    if not labels:
        st.info("先保存按周期与分组聚合的查询。")
        return
    source = st.selectbox("周期比较来源", list(labels), format_func=labels.get)
    try:
        result = resolve_result(settings, source)
        columns = result["columns"]
        if len(columns) < 2:
            st.info("需要时间和数值列。")
            return
        with st.form("period_comparison"):
            a, b, c = st.columns(3)
            day = a.selectbox("周期列", columns)
            measure = b.selectbox("数值列", columns, index=1)
            grain = c.selectbox("周期", ["month", "day", "week", "quarter", "year"])
            group = st.multiselect("可比分组", columns, max_selections=3)
            submitted = st.form_submit_button("计算同比、环比和占比")
        if submitted:
            spec = PeriodSpec(date_column=day, measure=measure, grain=grain, group_by=group)
            rows = compare_periods(result, spec)
            st.caption("变化率 =（本期 − 基期）÷ |基期|。缺失或为零的基期留空；占比使用同周期合计。")
            st.dataframe(rows, hide_index=True)
            st.caption("来源：" + source)
    except DataAgentError as exc:
        st.warning(str(exc))


def show_analysis(settings, dataset, *, reference=None):
    st.title("分析方法")
    labels = result_index(settings)
    if reference:
        try:
            result = resolve_result(settings, reference)
            origin = result["source"]["query_id"]
            labels = {reference: f"当前结果 · {origin}", **{k: v for k, v in labels.items() if k != reference}}
            st.caption(f"当前结果 {origin} · {len(result['rows'])} 行 · 快照 {result['source']['snapshot_id']}")
        except DataAgentError as exc:
            st.warning(str(exc))
    methods = {
        "表格分析": analysis_tab,
        "周期比较": period_tab,
        "时间序列": series_tab,
        "关联分析": association_tab,
    }
    method = st.selectbox("选择分析方法", [*methods, "变化贡献"], key="analysis_method")
    if method == "变化贡献":
        contributions_tab(settings, dataset, labels)
    else:
        methods[method](settings, labels)


WORKFLOW_EXAMPLE = {
    "title": "日趋势与异常检查",
    "steps": [
        {
            "id": "trend",
            "kind": "metric",
            "arguments": {
                "metric": "merchandise_amount",
                "group_by": ["order_date"],
                "start_date": "2018-01-01",
                "end_date": "2018-01-31",
            },
        },
        {
            "id": "stats",
            "kind": "statistics",
            "inputs": ["trend"],
            "arguments": {
                "measure": "merchandise_amount",
                "dates": "order_date",
            },
        },
    ],
}


def show_workflows(settings, dataset):
    st.title("多步骤工作流")
    st.caption("流程支持指标、技能、已保存结果、混合查询与统计步骤。审批暂停后可以继续。")
    service = WorkflowService(settings)
    with st.form("create_workflow"):
        raw = st.text_area(
            "工作流定义 JSON",
            json.dumps(WORKFLOW_EXAMPLE, ensure_ascii=False, indent=2),
            height=340,
        )
        if st.form_submit_button("运行工作流", type="primary"):
            try:
                definition = Workflow.model_validate_json(raw)
                record = service.start(definition, dataset)
                st.session_state["_workflow_active"] = record["workflow_id"]
            except (DataAgentError, ValidationError) as exc:
                st.error(str(exc) if isinstance(exc, DataAgentError) else "工作流定义无效。")
    flows = {row["workflow_id"]: row for row in service.list()}
    if not flows:
        return
    selected = st.session_state.pop("_workflow_active", None)
    keys = list(flows)
    workflow_id = st.selectbox(
        "查看执行记录",
        keys,
        index=keys.index(selected) if selected in flows else 0,
        format_func=lambda key: f"{flows[key]['title']} · {flows[key]['status']} · {key[-6:]}",
    )
    try:
        record = service.get(workflow_id)
    except DataAgentError as exc:
        st.warning(str(exc))
        return
    if record["status"] not in ("succeeded", "failed") and settings.actor == record["actor"]:
        if st.button("继续工作流"):
            service.resume(workflow_id)
            st.rerun()
    for step in record["definition"].steps:
        state = record["state"]["steps"].get(step.id, {})
        with st.expander(f"{step.id} · {step.kind} · {state.get('status', '等待执行')}"):
            if state.get("error"):
                st.error(state["error"])
            if state.get("status") == "awaiting_approval":
                from .skill_ui import show_pending

                pending = service.skills._get(state["trace_id"])
                if pending["status"] == "awaiting_approval":
                    show_pending(service.skills, state["session_id"], pending)
                else:
                    st.info(f"审批请求状态 {pending['status']}。发起人可继续流程。")
            if state.get("output"):
                result_panel(settings, state["output"], f"{workflow_id}_{step.id}")
                if state["output"].get("statistics"):
                    st.json(state["output"]["statistics"], expanded=False)


def show_activity(settings):
    st.title("工作区审计")
    catalog = Catalog(settings)
    if settings.role in ("admin", "reviewer"):
        rows = catalog.select("SELECT * FROM activity_events ORDER BY created_at DESC LIMIT 200")
        feedback = catalog.select(
            "SELECT result_id,count(*) AS submissions,sum(CASE WHEN rating=1 THEN 1 ELSE 0 END) AS helpful FROM result_feedback GROUP BY result_id"
        )
        st.caption("反馈汇总")
        st.dataframe(feedback, hide_index=True)
    else:
        rows = catalog.select(
            "SELECT * FROM activity_events WHERE actor=? ORDER BY created_at DESC LIMIT 200",
            [settings.actor],
        )
    st.caption("查询、审批、资产发布、报告和工作流事件")
    st.dataframe(rows, hide_index=True)
