"""Investigation UI keeps detail out of the main chat navigation."""

import json
from datetime import date, timedelta

import pandas as pd
import streamlit as st

from .catalog import Catalog
from .common import DataAgentError
from .egress import EgressPolicy
from .investigation_rules import RuleStore
from .investigation_tasks import InvestigationTasks
from .investigations import LABELS, METRICS, STAGES, InvestigationService, InvestigationSpec
from .object_access import sharing_ui
from .reporting import ReportService
from .semantic import load_catalog

STATUSES = {
    "pending": "待执行",
    "running": "执行中 / 可恢复",
    "completed": "已完成",
    "failed": "执行失败",
    "awaiting_approval": "等待查询审批",
    "blocked_quality": "质量异常，已阻断",
    "queued": "已排队",
    "retry_wait": "等待重试",
    "cancelled": "已取消",
    "timed_out": "超时且尝试已耗尽",
    "dead": "尝试已耗尽",
    "blocked": "任务受阻",
    "succeeded": "已成功",
    "needs_review": "待核对",
}


def default_periods(coverage):
    last = date.fromisoformat(coverage[1])
    current_end = last.replace(day=1) - timedelta(days=1)
    current_start = current_end.replace(day=1)
    baseline_end = current_start - timedelta(days=1)
    return baseline_end.replace(day=1), baseline_end, current_start, current_end


def show_investigations(settings, dataset_id):
    st.title("指标变化调查")
    st.caption("固定快照和规则，依次检查质量、核对变化、按配置维度下钻、复核假设，再整理证据。")
    catalog = Catalog(settings)
    snapshot = catalog.latest(dataset_id)
    profiles = RuleStore(settings).available(dataset_id)
    if not snapshot or not profiles and snapshot["metric_version"] != load_catalog().metric_version:
        st.info("当前数据集没有已发布且可用的时间调查规则。管理员可通过调查规则发布命令登记配置。")
        return
    service = InvestigationService(settings)
    tasks = InvestigationTasks(settings)
    semantic = load_catalog()
    profile = None
    if profiles:
        choices = {p["profile_id"]: p for p in profiles}
        selected_profile = st.selectbox(
            "调查规则",
            list(choices),
            format_func=lambda p: choices[p]["label"],
            key="invest_profile_" + dataset_id,
        )
        profile = choices[selected_profile]
        st.caption("规则版本 " + profile["revision"] + "；已有调查继续使用创建时固定的规则。")
    coverage = (profile["coverage"] if profile else None) or json.loads(snapshot["manifest_json"])[
        "coverage"
    ]
    st.caption(
        f"新调查使用快照 {snapshot['snapshot_id']} · 覆盖 {coverage[0]} 至 {coverage[1]}。已存调查继续使用原快照。"
    )
    with st.expander("发起调查", expanded=not bool(st.session_state.get("_investigation_id"))):
        with st.form("investigation_start"):
            metric = st.selectbox(
                "调查指标",
                list(profile["metrics"]) if profile else METRICS,
                format_func=lambda m: (
                    profile["metrics"][m]["label"] if profile else semantic.metric(m).label
                ),
            )
            defaults = default_periods(coverage)
            before, after = st.columns(2)
            bstart = before.date_input("基期开始", defaults[0])
            bend = before.date_input("基期结束", defaults[1])
            cstart = after.date_input("对比期开始", defaults[2])
            cend = after.date_input("对比期结束", defaults[3])
            dimension_filters = {}
            state = category = ""
            if profile:
                columns = st.columns(min(4, len(profile["dimensions"])))
                for i, (key, dimension) in enumerate(profile["dimensions"].items()):
                    value = columns[i].text_input(
                        dimension["label"] + "（可选）", key="inv_filter_" + dataset_id + "_" + key
                    )
                    if value.strip():
                        dimension_filters[key] = value.strip()
                drivers = st.selectbox("每维度复核分组数", (1, 2, 3), index=2)
            else:
                filters = st.columns(3)
                state = filters[0].text_input("州代码（可选）", placeholder="例如 SP")
                category = filters[1].text_input(
                    "品类（可选）", placeholder="使用目录中的原始品类名"
                )
                drivers = filters[2].selectbox("每维度复核分组数", (1, 2, 3), index=2)
            limits = st.columns(2)
            timeout = limits[0].number_input(
                "每次尝试超时（秒）",
                min_value=1,
                max_value=7200,
                value=settings.task_timeout,
                step=30,
            )
            attempts = limits[1].number_input("最多尝试次数", min_value=1, max_value=10, value=3)
            st.caption("日期明确后才执行。不同观测时长、未知分组和指标分母按登记规则核对。")
            st.caption("提交后由后台 worker 执行，可离开页面；关闭浏览器不取消任务。")
            if st.form_submit_button("开始调查", type="primary"):
                try:
                    spec = InvestigationSpec(
                        metric=metric,
                        baseline_start=bstart,
                        baseline_end=bend,
                        current_start=cstart,
                        current_end=cend,
                        state=state.strip().upper() or None,
                        category=category.strip() or None,
                        max_drivers=drivers,
                        profile_id=profile["profile_id"] if profile else None,
                        filters=dimension_filters,
                    )
                    record = service.start(dataset_id, spec, snapshot_id=snapshot["snapshot_id"])
                    st.session_state["_investigation_id"] = record["run_id"]
                    tasks.submit(record["run_id"], timeout=timeout, max_attempts=attempts)
                    st.rerun()
                except (DataAgentError, ValueError) as exc:
                    st.error(str(exc))

    @st.fragment(run_every=3)
    def monitor():
        _show_history(settings, dataset_id)

    monitor()


def _show_history(settings, dataset_id):
    service = InvestigationService(settings)
    tasks = InvestigationTasks(settings)
    visible = {r["run_id"]: r for r in tasks.list(dataset_id)}
    if not visible:
        st.info(
            "还没有调查记录。也可在 AI 对话中提问，例如：为什么 2018 年 6 月的已送达商品金额比 5 月下降？"
        )
        return
    selected = st.session_state.get("_investigation_id")
    selected = selected if selected in visible else next(iter(visible))
    run_id = st.selectbox(
        "已保存的调查",
        list(visible),
        index=list(visible).index(selected),
        format_func=lambda k: (
            f"{visible[k]['metric_label']} · {STATUSES[visible[k]['effective_status']]} · {k[-8:]}"
        ),
    )
    st.session_state["_investigation_id"] = run_id
    try:
        record = tasks.status(run_id)
        editable = sharing_ui(settings, run_id)
        effective = record["effective_status"]
        st.caption(f"{run_id} · {STATUSES[effective]} · {len(record['query_ids'])} 条已存查询")
        job = record["task"]
        if job:
            st.caption(
                f"后台任务 {job['job_id']} · {job['attempts']}/{job['max_attempts']} 次 · 每次超时 {job['timeout_seconds']:g} 秒"
            )
            if job["error_code"]:
                st.warning("任务原因：" + job["error_code"])
            if job["cancel_requested"] and job["state"] == "running":
                st.info("已请求取消，worker 正在结束执行进程。")
            if effective == "queued":
                st.info("调查已排队。后台服务未运行时会保留任务，启动 worker 后自动执行。")
        st.dataframe(
            [
                {
                    "步骤": LABELS[name],
                    "状态": "已完成"
                    if name in record["steps"]
                    else "当前步骤"
                    if name == record["stage"]
                    else "待执行",
                }
                for name in STAGES
            ],
            hide_index=True,
            width="stretch",
        )
        if record.get("error"):
            st.warning(record["error"])
        active = bool(job and job["state"] in ("queued", "running", "retry_wait"))
        if active and editable:
            if st.button("取消调查任务", key=run_id + "_cancel"):
                tasks.cancel(run_id)
                st.rerun()
        if not active and record["status"] not in ("completed", "blocked_quality") and editable:
            retry_timeout = st.number_input(
                "继续执行的每次超时（秒）",
                min_value=1,
                max_value=7200,
                value=int(job["timeout_seconds"]) if job else settings.task_timeout,
                key=run_id + "_retry_timeout",
            )
            if st.button(
                "从检查点重新提交"
                if effective in ("cancelled", "timed_out", "dead", "failed", "blocked")
                else "继续调查",
                type="primary",
            ):
                tasks.submit(run_id, retry_failed=True, timeout=retry_timeout)
                st.rerun()
        if st.button("刷新调查状态", key=run_id + "_refresh"):
            st.rerun()
        quality = record["steps"].get("quality")
        if quality:
            for warning in quality["warnings"]:
                st.warning(warning)
        if record["status"] == "awaiting_approval":
            st.info("请在「运营 → 审批」处理待审 SQL，再回此页继续。调查不会自动批准查询。")
        if record["status"] == "completed":
            result = service.result(run_id)
            report = result["investigation"]
            overview, drivers_tab, evidence = st.tabs(
                [
                    "调查结论",
                    "维度下钻" if report.get("dimension_labels") else "地区与品类",
                    "查询证据",
                ]
            )
            with overview:
                st.markdown(report["markdown"])
            with drivers_tab:
                st.caption(
                    report["dimensions"].get("method", report["dimensions"].get("reason", ""))
                )
                st.caption("各维度是不同分解视角，不应相加。贡献可为负，也可超过净变化的 100%。")
                for dimension, rows in report["dimensions"]["groups"].items():
                    st.subheader(
                        report.get("dimension_labels", {}).get(
                            dimension, "地区" if dimension == "customer_state" else "品类"
                        )
                    )
                    frame = pd.DataFrame(rows)
                    if not frame.empty:
                        st.bar_chart(frame.head(12), x=dimension, y="change")
                        precision = result["source"].get("precision", 2)
                        st.dataframe(
                            frame,
                            hide_index=True,
                            width="stretch",
                            column_config={
                                key: st.column_config.NumberColumn(key, format=f"%.{precision}f")
                                for key in ("baseline", "current", "change")
                            },
                        )
                with st.expander("维度组合明细"):
                    st.dataframe(report["dimensions"]["rows"], hide_index=True, width="stretch")
            with evidence:
                for item in result["source"]["inputs"]:
                    with st.expander(item["query_id"]):
                        st.caption(
                            f"快照 {item['snapshot_id']} · 语义 {record['semantic_revision']}"
                        )
                        st.code(item["sql"], language="sql")
                st.json(
                    {
                        "quality": quality,
                        "hypotheses": report["hypotheses"],
                        "source": result["source"],
                    },
                    expanded=False,
                )
            if st.button("保存到报告"):
                report_id = ReportService(settings).save(
                    f"{record['metric_label']}变化调查", [run_id]
                )
                st.success(f"已保存私有报告 {report_id}，可在「成果 → 报告」查看。")
            try:
                EgressPolicy(settings).download(result["source"])
                st.download_button(
                    "下载调查 Markdown", report["markdown"], f"{run_id}.md", mime="text/markdown"
                )
            except DataAgentError as exc:
                st.info(str(exc))
    except DataAgentError as exc:
        st.error(str(exc))
