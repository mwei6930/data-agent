import json

import streamlit as st
from pydantic import ValidationError

from .access import PolicyStore
from .alerts import AlertRule, AlertService
from .analysis import result_index
from .assets import AssetService, live_tables
from .catalog import Catalog
from .common import DataAgentError
from .federation import FederationPlan, FederationService
from .product_ui import result_panel


def permitted_live(settings, policies):
    visible = {}
    rules = policies.rules()
    for resource in live_tables(settings):
        try:
            visible[resource] = policies.authorize(resource, live=True, rules=rules).grant.columns
        except DataAgentError:
            continue
    return visible


def show_policies(settings):
    st.title("逐用户行列权限")
    catalog = Catalog(settings)
    policies = PolicyStore(catalog)
    assets = catalog.select(
        "SELECT DISTINCT dataset_id FROM snapshots WHERE metric_version='managed_v1' ORDER BY dataset_id"
    )
    try:
        resources = [item["dataset_id"] for item in assets] + sorted(live_tables(settings))
        if not resources:
            st.info("请先在数据资产页面发布资产，或在本机配置实时表。")
            return
        resource = st.selectbox("资源", resources)
        policy = policies.rules().get(resource)
        st.caption(f"可授权字段 · {'、'.join(sorted(policies._fields(resource)))}")
        if policy:
            st.caption(f"当前版本 · {policy['revision']}")
        elif resource.startswith("live:"):
            st.caption("等待首次授权")
        else:
            st.caption("当前按工作区共享。保存后仅向列出的账号授权。")
        text = json.dumps(
            json.loads(policy["grants_json"]) if policy else {}, ensure_ascii=False, indent=2
        )
        with st.form("policy_" + resource):
            grants = st.text_area(
                "账号授权 JSON",
                value=text,
                height=220,
                placeholder='{"alice": {"columns": ["region", "amount"], "where_equals": {"region": "SP"}}}',
            )
            st.caption(
                "columns 决定可见列，where_equals 中的条件同时生效。保存空对象会拒绝所有账号。"
            )
            if st.form_submit_button("保存授权", type="primary"):
                revision = policies.save(resource, json.loads(grants))
                st.success(f"已生效 · {revision}")
    except (DataAgentError, ValueError, ValidationError) as exc:
        st.error(
            str(exc) if isinstance(exc, DataAgentError) else "授权 JSON 无效，请核对字段和格式。"
        )


def choose_inputs(resources, saved, key):
    labels = {name: name for name in resources} | saved
    choices = st.multiselect(
        "按顺序选择输入",
        list(labels),
        max_selections=4,
        format_func=labels.get,
        key=key,
    )
    for index, item in enumerate(choices, 1):
        fields = " · " + "、".join(resources[item]) if item in resources else ""
        st.caption(f"input_{index} · {item}{fields}")
    return [
        {"kind": "live", "resource": item}
        if item in resources
        else {"kind": "saved", "result_id": item}
        for item in choices
    ]


def show_federation(settings):
    st.title("实时联邦查询")
    st.caption("每次运行按当前账号授权从源库读取，再在只读环境中关联。")
    service = FederationService(settings)
    try:
        resources = permitted_live(settings, service.policies)
        if not resources:
            st.info("暂无授权的实时表。请由管理员配置数据库和逐账号授权。")
            return
        inputs = choose_inputs(resources, result_index(settings), "federation_inputs")
        sql = st.text_area("联邦 SQL", "SELECT * FROM input_1", height=130)
        if st.button("执行实时查询", type="primary", disabled=not inputs):
            st.session_state.pop("_federation_run", None)
            with st.spinner("正在从源库读取数据…"):
                result = service.execute(
                    FederationPlan.model_validate({"inputs": inputs, "sql": sql})
                )
            st.session_state["_federation_run"] = result["source"]["trace_id"]
        run_id = st.session_state.get("_federation_run")
        if run_id:
            st.caption(run_id)
            result_panel(settings, service.get(run_id), run_id, auto_chart=True)
    except (DataAgentError, ValidationError) as exc:
        st.error(
            str(exc) if isinstance(exc, DataAgentError) else "请至少选择一个实时表并填写 SQL。"
        )


def show_alerts(settings, dataset):
    st.title("告警中心")
    st.caption("规则定期读取最新数据。触发与恢复事件送达创建者的本地收件箱。")
    service = AlertService(settings)
    try:
        resources = permitted_live(settings, service.policies)
    except DataAgentError as exc:
        st.warning(str(exc))
        resources = {}
    with st.expander("新增监测规则"):
        title = st.text_input("规则名称", "订单量监测", max_chars=100)
        target_mode = st.radio(
            "监测来源",
            ["snapshot", "live"],
            format_func={"snapshot": "最新快照", "live": "实时联邦"}.get,
            horizontal=True,
            disabled=not resources,
        )
        if target_mode == "live":
            inputs = choose_inputs(resources, result_index(settings), "alert_inputs")
            sql = st.text_area("监测 SQL（返回单行单列）", "SELECT COUNT(*) AS value FROM input_1")
            target = {"kind": "live", "plan": {"inputs": inputs, "sql": sql}}
        else:
            assets = list(
                dict.fromkeys(item["dataset_id"] for item in AssetService(settings).versions())
            )
            selected = st.selectbox("监测数据集", [dataset, *assets])
            table = "asset_data" if selected in assets else "orders"
            sql = st.text_area(
                "监测 SQL（返回单行单列）",
                f"SELECT COUNT(*) AS value FROM {table}",
                key="alert_sql_" + selected,
            )
            target = {"kind": "snapshot", "dataset_id": selected, "sql": sql}
        mode = st.selectbox(
            "触发方式",
            ["above", "below", "deviation"],
            format_func={"above": "高于阈值", "below": "低于阈值", "deviation": "偏离滚动基线"}.get,
        )
        threshold = st.number_input(
            "标准差倍数" if mode == "deviation" else "阈值",
            value=3.0 if mode == "deviation" else 100.0,
            key="alert_" + mode,
        )
        delta = (
            st.number_input("最小绝对变化", min_value=0.0, value=1.0) if mode == "deviation" else 0
        )
        interval = st.number_input("检查间隔（分钟）", min_value=1, max_value=1440, value=5)
        if st.button("创建告警", type="primary"):
            try:
                rule = AlertRule.model_validate(
                    {
                        "title": title,
                        "target": target,
                        "mode": mode,
                        "threshold": threshold,
                        "minimum_delta": delta,
                        "interval_minutes": interval,
                    }
                )
                service.create(rule)
                st.success("规则已创建，首次检查已就绪。")
            except (DataAgentError, ValidationError) as exc:
                st.error(str(exc) if isinstance(exc, DataAgentError) else "请检查规则参数和输入。")
    if st.button("检查我的到期规则"):
        from .background import BackgroundTasks
        jobs = BackgroundTasks(settings).plan(kinds={"alert"})
        st.success(f"已将 {len(jobs)} 个到期检查加入后台队列。")
    rules = service.rules()
    if rules:
        st.dataframe(rules, hide_index=True)
        by_id = {item["rule_id"]: item for item in rules}
        selected = st.selectbox(
            "管理规则", list(by_id), format_func=lambda key: by_id[key]["title"]
        )
        enabled = by_id[selected]["enabled"]
        if st.button("暂停选中规则" if enabled else "启用选中规则"):
            service.set_enabled(selected, not enabled)
            st.rerun()
    alert_inbox(service)


def alert_inbox(service):
    st.subheader("我的收件箱")
    events = service.inbox()
    if not events:
        st.info("暂无告警事件。")
        return
    st.dataframe(
        [
            {key: event[key] for key in ("created_at", "message", "acknowledged_at")}
            for event in events
        ],
        hide_index=True,
    )
    pending = {row["alert_id"]: row["message"] for row in events if not row["acknowledged_at"]}
    if pending:
        selected = st.selectbox("未确认告警", list(pending), format_func=pending.get)
        if st.button("确认告警"):
            try:
                service.acknowledge(selected)
                st.rerun()
            except DataAgentError as exc:
                st.warning(str(exc))
