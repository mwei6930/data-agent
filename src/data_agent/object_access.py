"""Workspace-local object ownership. Sharing never grants underlying data access."""

import json

from .common import DataAgentError, now

DDL = """
CREATE TABLE IF NOT EXISTS object_acl (
 object_id VARCHAR PRIMARY KEY, kind VARCHAR NOT NULL, owner VARCHAR,
 visibility VARCHAR NOT NULL, updated_at VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS object_readers (
 object_id VARCHAR NOT NULL, actor VARCHAR NOT NULL, PRIMARY KEY(object_id,actor));
"""


def migrate(connection, settings):
    connection.execute(DDL)
    connection.execute("BEGIN")
    for table, key, kind in (
        ("reports", "report_id", "report"),
        ("personal_dashboards", "dashboard_id", "dashboard"),
        ("board_views", "view_id", "board_view"),
    ):
        visibility = (
            "CASE WHEN shared THEN 'workspace' ELSE 'private' END"
            if table == "board_views"
            else "'private'"
        )
        connection.execute(
            f"INSERT INTO object_acl SELECT {key},?,actor,{visibility},? FROM {table} "
            f"WHERE {key} NOT IN (SELECT object_id FROM object_acl)",
            [kind, now()],
        )
    # Legacy conversations have no owner column. Never assign them to the first reader.
    for table, key, kind in (
        ("conversations", "conversation_id", "conversation"),
        ("skill_sessions", "session_id", "skill_session"),
    ):
        missing = connection.execute(
            f"SELECT {key} FROM {table} WHERE {key} NOT IN (SELECT object_id FROM object_acl)"
        ).fetchall()
        for (object_id,) in missing:
            if kind == "skill_session":
                actors = {
                    row[0]
                    for row in connection.execute(
                        "SELECT DISTINCT actor FROM skill_runs WHERE session_id=?", [object_id]
                    ).fetchall()
                }
            else:
                actors = set()
                turns = connection.execute(
                    "SELECT result_json FROM conversation_turns WHERE conversation_id=?",
                    [object_id],
                ).fetchall()
                for (raw,) in turns:
                    for query_id in (json.loads(raw or "{}") or {}).get("query_ids", []):
                        actors.update(
                            row[0]
                            for row in connection.execute(
                                "SELECT actor FROM query_execution WHERE query_id=?", [query_id]
                            ).fetchall()
                        )
            owner = next(iter(actors)) if len(actors) == 1 else None
            if not settings.team_mode and not actors:
                owner = "local-operator"
            connection.execute(
                "INSERT INTO object_acl VALUES (?,?,?,'private',?)", [object_id, kind, owner, now()]
            )
    connection.execute("COMMIT")


class ObjectAccess:
    def __init__(self, catalog):
        self.catalog, self.settings = catalog, catalog.settings

    def register(self, connection, object_id, kind, *, workspace=False):
        connection.execute(
            "INSERT INTO object_acl VALUES (?,?,?,?,?)",
            [object_id, kind, self.settings.actor, "workspace" if workspace else "private", now()],
        )

    def info(self, object_id):
        rows = self.catalog.select("SELECT * FROM object_acl WHERE object_id=?", [object_id])
        if not rows:
            raise DataAgentError("对象不存在或当前账号无权访问。")
        return rows[0]

    def require(self, object_id, *, write=False):
        item = self.info(object_id)
        permitted = item["owner"] == self.settings.actor
        if not write and item["owner"]:
            permitted = (
                permitted
                or item["visibility"] == "workspace"
                or bool(
                    self.catalog.select(
                        "SELECT 1 FROM object_readers WHERE object_id=? AND actor=?",
                        [object_id, self.settings.actor],
                    )
                )
            )
        if not permitted:
            self.catalog.event("object_access_denied", object_id, {"write": write})
            raise DataAgentError("对象不存在或当前账号无权访问；共享对象仅可读取。")
        return item

    def visible(self, object_id):
        try:
            item = self.info(object_id)
            return bool(item["owner"]) and (
                item["owner"] == self.settings.actor
                or item["visibility"] == "workspace"
                or bool(
                    self.catalog.select(
                        "SELECT 1 FROM object_readers WHERE object_id=? AND actor=?",
                        [object_id, self.settings.actor],
                    )
                )
            )
        except DataAgentError:
            return False

    def share(self, object_id, *, readers=(), workspace=False):
        if (
            not isinstance(readers, (list, tuple))
            or len(readers) > 100
            or any(
                not isinstance(actor, str) or not actor.strip() or len(actor) > 128
                for actor in readers
            )
        ):
            raise DataAgentError("请填写有效账号标识，最多 100 个。")
        self.require(object_id, write=True)
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            connection.execute(
                "UPDATE object_acl SET visibility=?,updated_at=? WHERE object_id=? AND owner=?",
                ["workspace" if workspace else "private", now(), object_id, self.settings.actor],
            )
            connection.execute("DELETE FROM object_readers WHERE object_id=?", [object_id])
            for actor in sorted(set(readers) - {self.settings.actor}):
                connection.execute("INSERT INTO object_readers VALUES (?,?)", [object_id, actor])
            # Keep the legacy share flag in sync, but never use it to authorize a read.
            connection.execute(
                "UPDATE board_views SET shared=? WHERE view_id=?", [workspace, object_id]
            )
            self.catalog.event(
                "object_sharing_changed",
                object_id,
                {"workspace": workspace, "readers": sorted(set(readers))},
                connection=connection,
            )
            connection.execute("COMMIT")

    def orphans(self):
        from .identity import require_role

        require_role(self.settings, "admin")
        return self.catalog.select("SELECT object_id,kind FROM object_acl WHERE owner IS NULL")

    def claim(self, object_id, owner):
        from .identity import require_role

        require_role(self.settings, "admin")
        if not isinstance(owner, str) or not owner.strip() or len(owner) > 128:
            raise DataAgentError("归属账号无效。")
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            changed = connection.execute(
                "UPDATE object_acl SET owner=?,updated_at=? WHERE object_id=? AND owner IS NULL RETURNING object_id",
                [owner, now(), object_id],
            ).fetchone()
            if not changed:
                raise DataAgentError("只能认领无法确认归属的旧对象。")
            self.catalog.event(
                "legacy_object_claimed", object_id, {"owner": owner}, connection=connection
            )
            connection.execute("COMMIT")


def check_dataset(catalog, dataset_id):
    from .access import PolicyStore

    PolicyStore(catalog).authorize(dataset_id)


def bind_source(source, object_id):
    """Retain upstream object scopes when a result is embedded in another object."""
    parents = set(source.get("object_ids", []))
    if source.get("object_id"):
        parents.add(source["object_id"])
    source["object_id"] = object_id
    source["object_ids"] = sorted(parents | {object_id})
    return source


def check_history(catalog, value):
    """Revalidate recorded provenance, including policy stamps in tool outputs."""
    scoped = getattr(catalog, 'check_history', None)
    if scoped is not None:
        return scoped(value)
    from .access import PolicyStore

    policies = PolicyStore(catalog)
    if isinstance(value, dict):
        if value.get("source") and isinstance(value["source"], dict):
            policies.check_source(value["source"])
        if value.get("_access"):
            policies.check(value["_access"])
        ids = value.get("query_ids", [])
        for key in ("query_id", "last_query_id"):
            if value.get(key):
                ids = [*ids, value[key]]
        for query_id in ids:
            rows = catalog.select(
                "SELECT dataset_id,context_json FROM queries WHERE query_id=?", [query_id]
            )
            if rows:
                policies.check_query(rows[0]["dataset_id"], json.loads(rows[0]["context_json"]))
        for child in value.values():
            if isinstance(child, (dict, list)):
                check_history(catalog, child)
    elif isinstance(value, list):
        for child in value:
            check_history(catalog, child)


def sharing_ui(settings, object_id):
    import streamlit as st

    from .catalog import Catalog

    access = ObjectAccess(Catalog(settings))
    item = access.require(object_id)
    editable = item["owner"] == settings.actor
    st.caption(
        "本人私有"
        if editable and item["visibility"] == "private"
        else "共享对象 · 只读"
        if not editable
        else "已分享 · 可随时撤回"
    )
    if editable:
        with st.popover("访问与分享", use_container_width=False):
            current = access.catalog.select(
                "SELECT actor FROM object_readers WHERE object_id=? ORDER BY actor", [object_id]
            )
            with st.form("share_" + object_id):
                workspace = st.checkbox("工作区内所有账号可读", item["visibility"] == "workspace")
                names = st.text_area(
                    "只读账号（每行一个，使用登录账号标识）",
                    "\n".join(row["actor"] for row in current),
                )
                st.caption("清空账号并取消工作区分享，即撤回所有分享。读取仍受底层数据权限约束。")
                if st.form_submit_button("保存访问权限"):
                    access.share(
                        object_id,
                        readers=[name.strip() for name in names.splitlines() if name.strip()],
                        workspace=workspace,
                    )
                    st.rerun()
    return editable
