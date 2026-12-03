import json

import streamlit as st

from .analysis import resolve_result, result_index
from .catalog import Catalog
from .common import DataAgentError, dumps, now, uid
from .object_access import ObjectAccess
from .query import MetricSpec, QueryService


class PersonalDashboards:
    def __init__(self, settings):
        self.settings = settings
        self.catalog = Catalog(settings)
        self.access = ObjectAccess(self.catalog)

    def list(self):
        visible = []
        for row in self.catalog.select(
            "SELECT * FROM personal_dashboards ORDER BY updated_at DESC LIMIT 100"
        ):
            if self.access.visible(row["dashboard_id"]):
                try:
                    self.get(row["dashboard_id"])
                    visible.append(row)
                except DataAgentError:
                    pass
        return visible

    def get(self, board_id):
        self.access.require(board_id)
        rows = self.catalog.select(
            "SELECT * FROM personal_dashboards WHERE dashboard_id=?",
            [board_id],
        )
        if not rows:
            raise DataAgentError("看板不存在或当前账号无权访问。")
        queries = json.loads(rows[0]["queries_json"])
        for query_id in queries:
            resolve_result(self.settings, query_id)
        return rows[0] | {"queries": queries}

    def save(self, title, queries, columns, board_id=None):
        title = title.strip()
        if not 1 <= len(title) <= 120 or not 1 <= len(queries) <= 8 or columns not in (1, 2, 3):
            raise DataAgentError("请填写看板名称并选择 1 至 8 个查询。")
        if len(set(queries)) != len(queries) or any(
            not key.startswith(("query_", "federated_")) for key in queries
        ):
            raise DataAgentError("请选择不同的已保存查询。")
        for query_id in queries:
            resolve_result(self.settings, query_id)
        creating = board_id is None
        if not creating:
            self.access.require(board_id, write=True)
        board_id = board_id or uid("dashboard")
        values = [title, dumps(queries), columns, now()]
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            if creating:
                connection.execute(
                    "INSERT INTO personal_dashboards VALUES (?,?,?,?,?,?)",
                    [board_id, self.settings.actor, *values],
                )
                self.access.register(connection, board_id, "dashboard")
            elif not connection.execute(
                """UPDATE personal_dashboards SET title=?,queries_json=?,columns=?,updated_at=?
                   WHERE dashboard_id=? AND actor=? RETURNING dashboard_id""",
                [*values, board_id, self.settings.actor],
            ).fetchone():
                raise DataAgentError("当前账号无权修改该看板。")
            self.catalog.event("save_personal_dashboard", board_id, connection=connection)
            connection.execute("COMMIT")
        return board_id

    def reorder(self, board, order):
        self.access.require(board["dashboard_id"], write=True)
        if (
            not isinstance(order, list)
            or any(not isinstance(item, str) for item in order)
            or sorted(order) != sorted(board["queries"])
        ):
            raise DataAgentError("布局顺序与看板查询不一致。")
        board_id = board["dashboard_id"]
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            changed = connection.execute(
                """UPDATE personal_dashboards SET queries_json=?,updated_at=?
                   WHERE dashboard_id=? AND actor=? AND updated_at=? RETURNING dashboard_id""",
                [dumps(order), now(), board_id, self.settings.actor, board["updated_at"]],
            ).fetchone()
            if not changed:
                raise DataAgentError("看板已被修改，请重新打开后再调整。")
            self.catalog.event("reorder_personal_dashboard", board_id, connection=connection)
            connection.execute("COMMIT")


def refresh_query(settings, query_id, cache):
    # A saved visual selection refers to row positions in an immutable result.
    if "~" in query_id:
        return query_id
    if query_id.startswith("federated_"):
        from .federation import FederationPlan, FederationService

        service = FederationService(settings)
        previous = service.get(query_id)
        plan = previous["source"].get("refresh_plan")
        if plan:
            current = service.execute(FederationPlan.model_validate(plan))["source"]["run_id"]
            cache[query_id] = (None, current)
            return current
        return query_id
    service = QueryService(settings)
    query = service.get(query_id)
    if trace := query["context"].get("_governed"):
        from .governed_semantics import GovernedSemantics

        plan = GovernedSemantics(settings).plan(query["dataset_id"], trace["request"])
        key = (plan.revision, tuple(sorted(plan.bound.pins.items())))
        if key == (trace["revision"], tuple(sorted(trace["sources"].items()))):
            return query_id
        if query_id not in cache or cache[query_id][0] != key:
            refreshed = service._execute(dataset_id=query["dataset_id"], governed=plan)
            if refreshed["status"] != "succeeded":
                raise DataAgentError(refreshed["error"] or "看板刷新失败。")
            cache[query_id] = (key, refreshed["query_id"])
        return cache[query_id][1]
    latest = service.catalog.latest(query["dataset_id"])
    if not latest or latest["snapshot_id"] == query["snapshot_id"]:
        return query_id
    snapshot_id = latest["snapshot_id"]
    if query_id not in cache or cache[query_id][0] != snapshot_id:
        context = query["context"]
        if context.get("metric"):
            spec = {name: context[name] for name in MetricSpec.model_fields if name in context}
            args = {"metric": spec}
        else:
            args = {"sql": query["sql"]}
        refreshed = service.execute(dataset_id=query["dataset_id"], snapshot_id=snapshot_id, **args)
        cache[query_id] = (snapshot_id, refreshed["query_id"])
        if refreshed["status"] != "succeeded":
            raise DataAgentError(refreshed["error"] or "看板刷新失败。")
    return cache[query_id][1]


@st.cache_resource
def layout_component():
    return st.components.v2.component(
        "data_agent_layout",
        html='<div role="list" aria-label="调整看板卡片顺序" class="tiles"></div>',
        css="""
.tiles{display:grid;gap:.5rem;grid-template-columns:repeat(var(--columns),minmax(0,1fr))}
.tile{display:flex;gap:.5rem;align-items:center;padding:.5rem;border:1px solid var(--st-border-color);
border-radius:.4rem;cursor:grab;color:var(--st-text-color);overflow-wrap:anywhere}
.tile span{flex:1;min-width:0}
.tile button{font-size:1rem;padding:.2rem;background:transparent;color:var(--st-text-color)}
""",
        js="""
export default function({parentElement,data,setStateValue}) {
  const container=parentElement.querySelector('.tiles');
  const entries=data.tiles;
  container.style.setProperty('--columns',String(data.columns));
  container.replaceChildren();
  function move(from,to) {
    if(from===to || from<0 || to<0 || to>=entries.length) return;
    const order=entries.map(tile=>tile.id);
    const [value]=order.splice(from,1);
    order.splice(to,0,value);
    setStateValue('order',order);
  }
  let source=-1;
  entries.forEach((entry,i)=>{
    const tile=document.createElement('div'); tile.className='tile'; tile.draggable=true;
    tile.setAttribute('role','listitem');
    const name=document.createElement('span'); name.textContent=entry.label; tile.append(name);
    tile.ondragstart=(event)=>{source=i;event.dataTransfer.setData('text/plain',String(i));};
    tile.ondragend=()=>{source=-1;};
    tile.ondragover=(event)=>event.preventDefault();
    tile.ondrop=(event)=>{event.preventDefault();move(source,i);};
    [[-1,'↑','向前移动'],[1,'↓','向后移动']].forEach(([delta,icon,label])=>{
      const button=document.createElement('button');button.type='button';
      button.textContent=icon;button.setAttribute('aria-label',label+' '+entry.label);
      button.disabled=i+delta<0||i+delta>=entries.length;
      button.onclick=()=>move(i,i+delta);tile.append(button);
    });
    container.append(tile);
  });
}
""",
    )


def show_personal_dashboards(settings, open_lineage=None):
    from .product_ui import result_panel

    st.title("看板")
    service = PersonalDashboards(settings)
    labels = {
        key: value
        for key, value in result_index(settings).items()
        if key.startswith(("query_", "federated_"))
    }
    saved = {row["dashboard_id"]: row["title"] for row in service.list()}
    pending = st.session_state.pop("_select_personal_dashboard", None)
    if pending in saved:
        st.session_state["personal_dashboard"] = pending
    elif "personal_dashboard" not in st.session_state:
        last_board = st.session_state.get("_active_dashboard")
        if last_board in saved:
            st.session_state["personal_dashboard"] = last_board
    board_id = st.selectbox(
        "选择看板",
        [None, *saved],
        format_func=lambda value: saved.get(value, "新建看板"),
        key="personal_dashboard",
    )
    st.session_state["_active_dashboard"] = board_id
    board = service.get(board_id) if board_id else None
    from .object_access import sharing_ui

    editable = sharing_ui(settings, board_id) if board else True
    references = board["queries"] if board else []
    choices = labels | {
        key: f"{key.split('~', 1)[0]} · 已保存筛选" if "~" in key else key
        for key in references
        if key not in labels
    }
    with st.expander("看板设置", expanded=not board):
        with st.form(f"configure_dashboard_{board_id}"):
            title = st.text_input("名称", board["title"] if board else "我的看板", max_chars=120)
            queries = st.multiselect(
                "查询卡片",
                list(choices),
                default=references,
                max_selections=8,
                format_func=choices.get,
            )
            columns = st.selectbox("列数", [1, 2, 3], index=board["columns"] - 1 if board else 1)
            if st.form_submit_button("保存个人看板", disabled=not editable):
                try:
                    saved_id = service.save(title, queries, columns, board_id)
                    st.session_state["_select_personal_dashboard"] = saved_id
                    st.rerun()
                except DataAgentError as exc:
                    st.error(str(exc))
    if not board:
        return
    if editable:
        with st.expander("拖拽调整卡片顺序"):
            tiles = [{"id": key, "label": choices[key]} for key in references]
            layout = layout_component()(
                data={"tiles": tiles, "columns": board["columns"]},
                default={"order": references},
                key=f"{board_id}_{board['updated_at']}",
                on_order_change=lambda: None,
            )
            if layout.order != references:
                try:
                    service.reorder(board, layout.order)
                    st.rerun()
                except DataAgentError as exc:
                    st.error(str(exc))
    can_refresh = editable and any("~" not in reference for reference in references)
    if any("~" in reference for reference in references):
        st.caption("带有已保存筛选的卡片绑定原查询快照。")
    refresh = st.toggle("每 30 秒刷新看板数据", key=board_id + "_auto", disabled=not can_refresh)
    manual = st.button("立即刷新看板", key=board_id + "_refresh", disabled=not can_refresh)
    cache = st.session_state.setdefault(board_id + "_refreshed", {})
    if manual:
        cache.clear()

    @st.fragment(run_every=30 if refresh else None)
    def cards():
        # Fragments re-run independently: revalidate before touching cached rows.
        try:
            service.get(board_id)
        except DataAgentError as exc:
            st.warning(str(exc))
            return
        panels = st.columns(board["columns"])
        for index, query_id in enumerate(references):
            with panels[index % len(panels)]:
                st.subheader(f"卡片 {index + 1}")
                try:
                    active_id = (
                        refresh_query(settings, query_id, cache)
                        if refresh or manual
                        else cache.get(query_id, (None, query_id))[1]
                    )
                    result = resolve_result(settings, active_id)
                    result["source"]["object_id"] = board_id
                    if snapshot := result["source"].get("snapshot_id"):
                        st.caption(f"快照 {snapshot}")
                    elif result["source"].get("kind") == "live_federation":
                        st.caption(f"实时联邦结果 {active_id}")
                    if open_lineage and result["source"].get("query_id"):
                        if st.button("查证来源", key=f"{board_id}_{index}_source"):
                            open_lineage(result["source"]["query_id"])
                    result_panel(settings, result, f"{board_id}_{index}", auto_chart=True)
                except DataAgentError as exc:
                    st.warning(str(exc))

    cards()
