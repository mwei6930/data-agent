import streamlit as st

SECTIONS = {
    "分析": {"AI 对话": "Agent 对话", "指标": "指标分析", "SQL": "SQL 工作台"},
    "成果": {"看板": "个人看板", "报告": "报告"},
    "数据": {"资产": "数据资产", "业务口径": "语义治理", "技能": "业务技能"},
    "运营": {"审批": "审批", "任务": "后台任务", "告警": "告警中心", "工作流": "工作流", "审计": "工作区审计"},
}

ROUTES = {
    route: (section, label)
    for section, items in SECTIONS.items()
    for label, route in items.items()
} | {
    "总览": ("数据", "资产"),
    "数据溯源": ("分析", "SQL"),
    "分析方法": ("分析", None),
    "变化调查": ("分析", None),
    "实时联邦": ("分析", "SQL"),
    "混合查询": ("分析", "SQL"),
    "技能工作台": ("分析", "AI 对话"),
    "联动视图": ("成果", "看板"),
    "报告调度": ("成果", "报告"),
    "元数据目录": ("数据", "资产"),
    "行列权限": ("数据", "资产"),
    "数据管理": ("数据", "资产"),
    "模型配置": (None, None),
}
ADMIN_PAGES = {"行列权限", "数据管理", "模型配置"}


def request_page(page):
    st.session_state["_goto"] = page


def _change_section():
    section = st.session_state["workspace_section"]
    if section in SECTIONS:
        request_page(next(iter(SECTIONS[section].values())))


def _change_page(section):
    label = st.session_state["workspace_page"]
    if label in SECTIONS[section]:
        request_page(SECTIONS[section][label])


def workspace_navigation(settings, *, managed):
    state = st.session_state
    page = state.pop("_goto", None) or state.get("_workspace_route", "Agent 对话")
    if (
        page not in ROUTES
        or (page in ADMIN_PAGES and settings.role != "admin")
        or (managed and page in ("总览", "数据管理"))
    ):
        page = "Agent 对话" if page not in ADMIN_PAGES else "数据资产"
    state["_workspace_route"] = page
    section, label = ROUTES[page]
    if page == "数据溯源":
        previous, *_ = state.get("_evidence_return", (None,))
        if previous in ROUTES and ROUTES[previous][0] == "分析":
            _, label = ROUTES[previous]
    with st.sidebar:
        st.markdown("## ◈ Data Agent")
        st.caption("数据工作区")
        if state.get("workspace_section") != section:
            state["workspace_section"] = section
        st.radio(
            "工作区",
            list(SECTIONS),
            index=None,
            key="workspace_section",
            on_change=_change_section,
            label_visibility="collapsed",
        )
        if settings.role == "admin":
            st.button(
                "工作区设置",
                key="workspace_settings",
                on_click=request_page,
                args=("模型配置",),
                type="primary" if page == "模型配置" else "tertiary",
            )
    return page, section, label


def page_navigation(section, label):
    if section is None:
        return
    state = st.session_state
    with st.container(key="workspace_page_bar"):
        if state.get("workspace_page") != label:
            state["workspace_page"] = label
        st.radio(
            f"{section}页面",
            list(SECTIONS[section]),
            index=None,
            key="workspace_page",
            horizontal=True,
            on_change=_change_page,
            args=(section,),
            label_visibility="collapsed",
        )
