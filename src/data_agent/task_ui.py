from datetime import datetime, timezone

import streamlit as st

from .background import BackgroundTasks
from .common import DataAgentError

STATES = {
    "queued": "待执行",
    "running": "运行中",
    "retry_wait": "等待重试",
    "succeeded": "成功",
    "dead": "重试耗尽",
    "blocked": "执行受阻",
    "cancelled": "已取消",
    "needs_review": "投递待核对",
}
KINDS = {
    "report": "报告生成",
    "report_delivery": "报告投递",
    "alert": "告警检查",
    "pipeline": "数据发布",
    "metadata": "元数据同步",
    "feedback": "反馈汇总",
    "approval_expiry": "审批过期检查",
    "investigation": "业务调查",
}


def instant(value):
    return (
        datetime.fromtimestamp(value, timezone.utc).strftime("%m-%d %H:%M:%S UTC") if value else "—"
    )


def show_tasks(settings):
    st.title("后台任务")
    st.caption(
        "查看任务、自动重试与重启恢复记录。这里只展示任务标识和运行状态；业务数据仍通过原对象权限访问。"
    )
    tasks = BackgroundTasks(settings)
    if settings.storage_backend == "postgres":
        st.caption(f"共享队列 · 集群 {settings.cluster_id} · 当前节点 {settings.node_id}")
        if settings.role == "admin" and st.button("检查共享后端就绪状态"):
            from .ha_admin import status
            try:
                readiness = status(settings)
                st.success("共享主库与同步写入正常。")
                st.json(readiness, expanded=False)
            except DataAgentError as exc:
                st.error(str(exc))
    with st.popover("如何运行后台服务"):
        st.code(
            ".venv\\Scripts\\python.exe -m data_agent.cli task-worker"
            + (" --tenant " + settings.tenant if settings.team_mode else ""),
            language="powershell",
        )
        st.caption("也可使用 start-worker.bat。服务停止时任务保留；重启后等待旧租约到期即可恢复。")
        if settings.storage_backend == "postgres":
            st.caption("各节点使用相同集群与工作区，配置不同 NODE_ID 和本机缓存目录；服务进程由系统托管。")
    if settings.role == "admin" and st.button("登记当前到期任务"):
        try:
            jobs = tasks.plan(all_owners=settings.team_mode, maintenance=True)
            st.success(f"已登记 {len(jobs)} 个任务。")
        except DataAgentError as exc:
            st.error(str(exc))

    @st.fragment(run_every=5)
    def monitor():
        queue = tasks.queue
        jobs = queue.list()
        if not jobs:
            st.info("暂无后台任务。可以创建报告调度、告警规则或提交数据发布。")
            return
        counts = {state: sum(job["state"] == state for job in jobs) for state in STATES}
        columns = st.columns(4)
        for column, (name, value) in zip(
            columns,
            [
                ("运行中", counts["running"]),
                ("待执行 / 重试", counts["queued"] + counts["retry_wait"]),
                ("需处理", counts["blocked"] + counts["dead"] + counts["needs_review"]),
                ("成功", counts["succeeded"]),
            ],
            strict=True,
        ):
            column.metric(name, value)
        st.caption("以下为最近 100 个可见任务；统计来自当前列表。")
        st.dataframe(
            [
                {
                    "任务": job["job_id"],
                    "类型": KINDS[job["kind"]],
                    "状态": STATES[job["state"]],
                    "创建者": job["actor"],
                    "尝试": f"{job['attempts']} / {job['max_attempts']}",
                    "可执行时间": instant(job["available_at"]),
                    "原因": job["error_code"] or "",
                }
                for job in jobs
            ],
            hide_index=True,
            width="stretch",
        )
        options = {
            job["job_id"]: f"{KINDS[job['kind']]} · {STATES[job['state']]} · {job['job_id'][-6:]}"
            for job in jobs
        }
        if st.session_state.get("task_selected") not in options:
            st.session_state["task_selected"] = next(iter(options))
        selected = st.selectbox(
            "任务详情", list(options), format_func=options.get, key="task_selected"
        )
        job = queue.get(selected)
        st.write(f"{KINDS[job['kind']]} · {STATES[job['state']]} · {selected}")
        if job["error_code"]:
            st.warning(
                "原因代码："
                + job["error_code"]
                + "。修复授权或配置后再重试；未知投递需先核对接收端。"
            )
        if job["result"]:
            st.json(job["result"], expanded=False)
        if job["kind"] == "investigation":
            from .investigation_tasks import InvestigationTasks
            try:
                record = InvestigationTasks(settings).status(job["payload"]["run_id"])
                st.caption(f"调查 {record['run_id']} · 当前步骤 {record['stage']} · 已存查询 {len(record['query_ids'])}")
                if st.button("打开业务调查", key=selected+"_investigation"):
                    from .workspace_ui import request_page
                    st.session_state["_investigation_id"] = record["run_id"]
                    request_page("变化调查")
                    st.rerun()
            except DataAgentError:
                st.info("业务调查内容仍需要该对象及底层数据的读取权限。")
        left, right = st.columns(2)
        try:
            if job["state"] in ("dead", "blocked") and left.button(
                "重试任务", key=selected + "_retry"
            ):
                queue.retry(selected)
                st.rerun()
            if job["state"] in ("queued", "retry_wait", "running") and right.button(
                "取消任务", key=selected + "_cancel"
            ):
                queue.cancel(selected)
                st.rerun()
            if job["state"] == "needs_review" and settings.role == "admin":
                with st.form("review_" + selected):
                    resolution = st.selectbox(
                        "接收端核对结果", ["未核对", "已确认送达", "已确认未发送"]
                    )
                    st.caption("只有确认外部未接收后才能重发。此操作记录到审计。")
                    if st.form_submit_button("保存投递核对结果"):
                        if resolution == "未核对":
                            raise DataAgentError("请先选择接收端的明确核对结果。")
                        tasks.resolve_delivery(
                            selected, "delivered" if resolution == "已确认送达" else "not_sent"
                        )
                        st.rerun()
        except DataAgentError as exc:
            st.error(str(exc))
        with st.expander("逐次执行记录"):
            st.dataframe(queue.history(selected), hide_index=True, width="stretch")
            st.dataframe(queue.events(selected), hide_index=True, width="stretch")
        if settings.role == "admin":
            with st.expander("Worker 心跳"):
                st.dataframe(
                    [
                        {**row, "heartbeat_at": instant(row["heartbeat_at"])}
                        for row in queue.workers()
                    ],
                    hide_index=True,
                    width="stretch",
                )
                st.caption("旧 worker 的心跳记录会保留；以最新心跳和任务租约判断是否仍在线。")

    monitor()
