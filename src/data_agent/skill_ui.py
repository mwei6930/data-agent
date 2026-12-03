import json

import pandas as pd
import streamlit as st
from pydantic import ValidationError

from .chart_drill import render_chart_drill
from .chart_filters import render_chart_filters
from .charts import CHART_LABELS, render_chart
from .common import DataAgentError
from .skill_contracts import SkillSpec, import_openapi
from .skill_exports import export_csv, export_xlsx
from .skill_sources import DEFAULT_MASKS, allowed_origins, field_key, mask_data

STATUS_LABELS = {
    "succeeded": "查询成功",
    "clarification": "待补充参数",
    "awaiting_approval": "待审批",
    "expired": "审批超时",
    "failed": "执行失败",
    "unsupported": "未匹配技能",
    "rejected": "已拒绝",
    "chart_changed": "已调整图表",
    "interrupted": "已中断",
    "running": "执行中",
    "routing": "识别技能中",
}


def show_result(service, session, record, open_lineage):
    result = record["result"]
    trace_id = record["trace_id"]
    st.subheader("查询结果")
    source = result["source"]
    source["object_id"] = session["session_id"]
    if source["kind"] == "snapshot":
        st.caption(f"快照 {source['snapshot_id']} · 查询 {source['query_id']}")
        if st.button("查看本次数据溯源", key=f"skill_lineage_{trace_id}"):
            open_lineage(source["query_id"])
    else:
        st.caption(
            f"{source['method']} {source['origin']}{source['path']} · HTTP {source['http_status']}"
        )
    if result["truncated"]:
        st.warning(f"结果超过行数上限，当前仅显示并导出前 {len(result['rows'])} 行。")
    if result.get("ai_summary"):
        st.write(result["ai_summary"])
        st.caption("AI 生成摘要，请以查询表中的实际数据为准。")
    rows, columns = result["rows"], result["columns"]
    labels = result.get("labels", {})
    if not rows:
        return
    if len(rows) == 1 and len(columns) == 1:
        value = rows[0].get(columns[0])
        st.metric(labels.get(columns[0], columns[0]), str(value) if value is not None else "空值")
    if len(rows) > 1:
        choice = st.radio(
            "结果图表",
            list(CHART_LABELS),
            index=list(CHART_LABELS).index(session["chart"]),
            format_func=CHART_LABELS.get,
            horizontal=True,
            key=f"skill_chart_{session['session_id']}_{session['chart']}",
        )
        if choice != session["chart"] and service.access.info(session["session_id"])["owner"] == service.settings.actor:
            service.set_chart(session["session_id"], choice)
            st.rerun()
        chart_key = f"skill_plot_{trace_id}"
        filtered = render_chart_filters(result, chart_key, choice)
        if filtered is None:
            render_chart(result, chart_key, choice, settings=service.settings)
        else:
            rows = filtered
    frame = pd.DataFrame(rows, columns=columns)
    for column in columns:
        series = frame[column]
        if len({type(value) for value in series if value is not None}) > 1:
            frame[column] = series.map(lambda value: str(value) if value is not None else None)
    search = st.text_input(
        "筛选结果表", placeholder="输入关键词", key=f"skill_search_{trace_id}"
    ).strip()
    visible = frame
    if search:
        matches = frame.astype(str).apply(
            lambda column: column.str.contains(search, regex=False, case=False)
        )
        visible = frame[matches.any(axis=1)]
    st.dataframe(visible, hide_index=True, width="stretch")
    left, right = st.columns(2)
    def file_data(export):
        def generate():
            from .egress import EgressPolicy
            service.session(session["session_id"])
            EgressPolicy(service.settings).download(source | {"object_id": session["session_id"]})
            return export(columns, rows)
        return generate
    left.download_button(
        "下载 CSV",
        file_data(export_csv),
        f"{trace_id}.csv",
        mime="text/csv",
        key=f"skill_csv_{trace_id}",
    )
    right.download_button(
        "下载 Excel",
        file_data(export_xlsx),
        f"{trace_id}.xlsx",
        mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        key=f"skill_xlsx_{trace_id}",
    )
    render_chart_drill(service.settings, result, trace_id)


def show_pending(service, session_id, record):
    request = record["request"]
    definition = request["definition"]
    st.warning(f"等待审批 · {definition['title']}")
    st.caption(f"请求编号 {record['trace_id']}")
    if definition["origin"]:
        st.text(f"{definition['method']} {definition['origin']}{definition['path']}")
    fields = DEFAULT_MASKS | {field_key(key) for key in definition["mask_fields"]}
    st.json(mask_data(request["parameters"], fields), expanded=True)
    if service.settings.team_mode and (
        service.settings.role not in ("admin", "reviewer")
        or record["actor"] == service.settings.actor
    ):
        st.info("等待工作区内另一位审批人处理。")
        return
    approve, reject = st.columns(2)
    decision = None
    if approve.button("批准并执行", type="primary", key=f"approve_{record['trace_id']}"):
        decision = True
    if reject.button("拒绝请求", key=f"reject_{record['trace_id']}"):
        decision = False
    if decision is not None:
        try:
            with st.spinner("处理审批…"):
                service.decide(session_id, record["trace_id"], approve=decision)
            st.rerun()
        except DataAgentError as exc:
            st.error(str(exc))


def select_session(service, dataset_id):
    sessions = service.sessions(dataset_id)
    selected = st.session_state.pop("_next_skill_session", None)
    if not sessions:
        selected = service.create_session(dataset_id)
        sessions = service.sessions(dataset_id)
    labels = {
        row["session_id"]: (row["title"] or "新会话")[:45] + " · " + row["session_id"][-6:]
        for row in sessions
    }
    restored = st.query_params.get("skill_session")
    key = f"skill_session_{dataset_id}"
    if selected in labels:
        st.session_state[key] = selected
    elif key not in st.session_state and restored in labels:
        st.session_state[key] = restored
    left, right = st.columns([4, 1], vertical_alignment="bottom")
    session_id = left.selectbox("技能会话", list(labels), format_func=labels.get, key=key)
    if right.button("新建技能会话"):
        st.session_state["_next_skill_session"] = service.create_session(dataset_id)
        st.rerun()
    if restored != session_id:
        st.query_params["skill_session"] = session_id
    if "conversation" in st.query_params:
        del st.query_params["conversation"]
    return service.session(session_id)


def skill_chat(service, dataset_id, open_lineage):
    session = select_session(service, dataset_id)
    session_id = session["session_id"]
    st.caption(f"绑定快照 {session['snapshot_id'] or '暂无'}")
    from .object_access import sharing_ui
    editable = sharing_ui(service.settings, session_id)
    history = service.history(session_id)
    pending = next((row for row in reversed(history) if row["status"] == "awaiting_approval"), None)
    latest = next((row for row in reversed(history) if row["status"] == "succeeded"), None)
    skills = service.available(session)
    if not skills:
        st.info("请先发布数据快照或登记 API 技能，然后创建技能会话。")
    question, preferred, manual = None, None, None
    if skills:
        with st.expander("试试这样问 · 技能目录与参数表单", expanded=not history):
            skill_id = st.selectbox(
                "选择技能",
                list(skills),
                format_func=lambda key: f"{skills[key].title} · {skills[key].category}",
                key=f"skill_example_{session_id}",
            )
            skill = skills[skill_id]
            st.write(skill.description)
            if skill.requires_approval or skill.method == "POST":
                st.caption("本技能需要审批。")
            for index, example in enumerate(skill.examples[:2]):
                if st.button(
                    example, key=f"try_{session_id}_{skill_id}_{index}", disabled=bool(pending) or not editable
                ):
                    question, preferred = example, skill_id
            with st.form(f"manual_skill_{session_id}_{skill_id}"):
                st.caption("参数表单可直接执行已注册技能。")
                st.json(skill.routing_card()["parameters"], expanded=False)
                raw = st.text_area("参数 JSON", value="{}", max_chars=10000)
                if st.form_submit_button("运行参数表单", disabled=bool(pending) or not editable):
                    try:
                        manual = json.loads(raw)
                        if not isinstance(manual, dict):
                            raise ValueError
                    except (ValueError, RecursionError):
                        st.error("参数需要是 JSON 对象。")
                        manual = None
                    else:
                        preferred = skill_id
    for row in history[-12:]:
        with st.chat_message("user"):
            st.text(row["question"])
        with st.chat_message("assistant"):
            st.write(row["message"] or STATUS_LABELS.get(row["status"], row["status"]))
            st.caption(f"{STATUS_LABELS.get(row['status'], row['status'])} · {row['trace_id']}")
    if pending:
        show_pending(service, session_id, pending)
    if latest:
        show_result(service, session, latest, open_lineage)
    typed = st.chat_input(
        "询问已登记的数据技能，或说「换成柱状图」",
        disabled=bool(pending or not skills) or not editable,
        key=f"skill_question_{session_id}",
    )
    if question or typed or manual is not None:
        try:
            with st.spinner("识别技能并校验参数…"):
                if manual is not None:
                    service.submit(session_id, preferred, manual)
                else:
                    service.ask(session_id, question or typed, preferred=preferred)
            st.rerun()
        except DataAgentError as exc:
            st.error(str(exc))


def edit_metadata(service, skill, *, replace_existing):
    key = f"{'edit' if replace_existing else 'import'}_{skill.skill_id}"
    with st.form(key):
        st.caption(f"{skill.method} {skill.origin}{skill.path} · {skill.skill_id}")
        title = st.text_input("技能名称", skill.title, max_chars=100)
        description = st.text_area("业务说明", skill.description, max_chars=600)
        category = st.text_input("分类", skill.category, max_chars=40)
        intent = st.text_input("适用意图", skill.intent, max_chars=250)
        keywords = st.text_input("触发关键词（逗号分隔）", ",".join(skill.keywords), max_chars=650)
        examples = st.text_area(
            "例题（每行一条，最多五条）", "\n".join(skill.examples), max_chars=1000
        )
        rows_path = st.text_input("结果行路径（如 data.items）", skill.rows_path, max_chars=180)
        masks = st.text_input("附加脱敏列（逗号分隔）", ",".join(skill.mask_fields), max_chars=1000)
        approval = st.checkbox(
            "执行前人工审批",
            value=skill.requires_approval or skill.method == "POST",
            disabled=skill.method == "POST",
        )
        ttl = st.number_input(
            "GET 结果缓存 TTL（秒）",
            min_value=0,
            max_value=86400,
            value=skill.cache_ttl_seconds,
            disabled=skill.method != "GET",
        )
        schema = st.text_area(
            "结果 Schema JSON（可选）",
            json.dumps(skill.output_schema, ensure_ascii=False) if skill.output_schema else "",
        )
        aliases = st.text_area(
            "参数别名映射 JSON",
            json.dumps(
                {p.name: p.value_map for p in skill.parameters if p.value_map}, ensure_ascii=False
            ),
        )
        st.json(skill.routing_card()["parameters"], expanded=False)
        if st.form_submit_button("保存技能" if replace_existing else "注册技能", type="primary"):
            try:
                maps = json.loads(aliases)
                if not isinstance(maps, dict) or not set(maps) <= {
                    p.name for p in skill.parameters
                }:
                    raise DataAgentError("参数映射须引用已登记参数。")
                edited = SkillSpec.model_validate(
                    skill.model_dump()
                    | {
                        "title": title.strip(),
                        "description": description.strip(),
                        "category": category.strip(),
                        "intent": intent.strip(),
                        "keywords": list(dict.fromkeys(x.strip() for x in keywords.split(",") if x.strip())),
                        "examples": [q.strip() for q in examples.splitlines() if q.strip()],
                        "rows_path": rows_path.strip(),
                        "mask_fields": [x.strip() for x in masks.split(",") if x.strip()],
                        "requires_approval": approval,
                        "cache_ttl_seconds": 0 if approval else int(ttl),
                        "output_schema": json.loads(schema) if schema.strip() else None,
                        "parameters": [
                            p.model_dump() | {"value_map": maps.get(p.name, {})}
                            for p in skill.parameters
                        ],
                    }
                )
                service.register(edited, replace=replace_existing)
                st.success("技能已保存。")
                return True
            except (DataAgentError, ValidationError, ValueError) as exc:
                st.error(
                    str(exc) if isinstance(exc, DataAgentError) else "请检查技能设置与 JSON 格式。"
                )
    return False


def skill_admin(service):
    st.subheader("注册 API 技能")
    try:
        origins = sorted(allowed_origins(service.settings))
    except DataAgentError as exc:
        st.error(str(exc))
        origins = []
    if origins:
        origin = st.selectbox("已允许的 API 来源", origins)
        uploaded = st.file_uploader("Swagger / OpenAPI JSON", type=["json"], key="skill_openapi")
        if uploaded:
            try:
                skills, skipped = import_openapi(uploaded.getvalue(), origin)
                if skipped:
                    with st.expander("未导入的操作"):
                        for reason in skipped:
                            st.text(reason)
                existing_ids = {skill.skill_id for skill, _ in service.list_skills()}
                candidates = {
                    skill.skill_id: skill for skill in skills if skill.skill_id not in existing_ids
                }
                if candidates:
                    chosen = st.selectbox(
                        "选择接口", list(candidates), format_func=lambda key: candidates[key].title
                    )
                    if edit_metadata(service, candidates[chosen], replace_existing=False):
                        st.rerun()
                else:
                    st.info("此文件没有可新增的受支持接口。")
            except DataAgentError as exc:
                st.error(str(exc))
    else:
        st.info("在项目 .env 配置 DATA_AGENT_SKILL_ORIGINS 后重启，可上传接口规范。")
    st.subheader("已注册技能")
    external = {
        skill.skill_id: (skill, enabled) for skill, enabled in service.list_skills() if skill.origin
    }
    if not external:
        st.caption("尚未登记外部 API。技能对话内置十个 Olist 查询技能。")
        return
    selected = st.selectbox(
        "管理技能", list(external), format_func=lambda key: external[key][0].title
    )
    skill, enabled = external[selected]
    if st.button("停用技能" if enabled else "启用技能", key=f"toggle_{selected}"):
        service.set_enabled(selected, not enabled)
        st.rerun()
    edit_metadata(service, skill, replace_existing=True)


def skill_audit(service, dataset_id):
    records = service.audit(dataset_id)
    if not records:
        st.info("还没有技能调用记录。")
        return
    st.dataframe(
        [
            {
                "Trace ID": row["trace_id"],
                "时间": row["created_at"],
                "操作人": row["actor"],
                "技能": row["skill_id"],
                "状态": STATUS_LABELS.get(row["status"], row["status"]),
                "耗时 (ms)": row["duration_ms"],
                "审批": row["decision"],
            }
            for row in records
        ],
        hide_index=True,
        width="stretch",
    )
    selected = st.selectbox(
        "查看调用详情", list(range(len(records))), format_func=lambda i: records[i]["trace_id"]
    )
    record = records[selected]
    st.text(record["question"])
    st.write(record["message"])
    if record["request"]:
        definition = record["request"]["definition"]
        fields = DEFAULT_MASKS | {field_key(key) for key in definition["mask_fields"]}
        st.json(mask_data(record["request"]["parameters"], fields), expanded=False)
    if record["result"]:
        st.json(record["result"]["source"], expanded=False)


def show_skill_approvals(service, dataset_id):
    records = service.pending_reviews(dataset_id)
    with st.expander("技能审批", expanded=bool(records)):
        if not records:
            st.info("当前数据集没有可见的技能审批。")
        for record in records:
            show_pending(service, record["session_id"], record)
