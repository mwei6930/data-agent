from datetime import timedelta
from time import time

from .catalog import Catalog
from .common import DataAgentError, now
from .identity import require_role


class ReviewRequired(DataAgentError):
    pass


def enqueue_review(connection, settings, request_id, instant):
    expiry = (instant + timedelta(hours=settings.approval_timeout_hours)).isoformat()
    connection.execute(
        "INSERT INTO query_reviews VALUES (?,?,?,'pending',NULL,NULL)",
        [request_id, settings.actor, expiry],
    )


class QueryReviews:
    def __init__(self, settings):
        self.settings = settings
        self.catalog = Catalog(settings)

    def expire(self, *, before_commit=None):
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            rows = connection.execute(
                """UPDATE query_reviews SET status='expired'
                   WHERE status IN ('pending','approved') AND expires_at<=?
                   RETURNING request_id,actor""",
                [now()],
            ).fetchall()
            from .approval_inbox import notify_expired

            for request_id, actor in rows:
                notify_expired(connection, actor, "sql", request_id)
                self.catalog.event(
                    "query_review_expired", request_id, {"requester": actor}, connection=connection
                )
            if before_commit:
                before_commit()
            connection.execute("COMMIT")
        return len(rows)

    def visible(self):
        self.expire()
        reviewer = self.settings.team_mode and self.settings.role in {"admin", "reviewer"}
        return self.catalog.select(
            """SELECT r.*,q.dataset_id,q.snapshot_id,q.normalized_sql,q.created_at,e.estimated_rows
               FROM query_reviews r JOIN queries q ON r.request_id=q.query_id
               JOIN query_execution e ON e.query_id=q.query_id
               WHERE r.actor=? OR (? AND r.status='pending')
               ORDER BY q.created_at DESC LIMIT 50""",
            [self.settings.actor, reviewer],
        )

    def decide(self, request_id, *, approve):
        require_role(self.settings, "admin", "reviewer")
        if not self.settings.team_mode:
            raise DataAgentError("SQL 审批只适用于团队工作区。")
        if self.settings.team_login == "oidc" and self.settings.mfa_until <= time():
            raise DataAgentError("审批高风险 SQL 需要近期企业 MFA 验证。")
        status = "approved" if approve else "denied"
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            changed = connection.execute(
                """UPDATE query_reviews SET status=?,reviewer=?
                   WHERE request_id=? AND status='pending' AND actor<>? AND expires_at>?
                   RETURNING request_id""",
                [status, self.settings.actor, request_id, self.settings.actor, now()],
            ).fetchone()
            if not changed:
                raise DataAgentError("申请已处理、已过期，或需要由另一位审核人处理。")
            self.catalog.event(
                "query_review_decision", request_id, {"status": status}, connection=connection
            )
            connection.execute("COMMIT")

    def resume(self, request_id):
        from .query import QueryService

        queries = QueryService(self.settings)
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            row = connection.execute(
                """SELECT r.result_id,q.dataset_id,q.snapshot_id,q.normalized_sql,q.context_json
                   FROM query_reviews r JOIN queries q ON q.query_id=r.request_id
                   WHERE r.request_id=? AND r.actor=?""",
                [request_id, self.settings.actor],
            ).fetchone()
            if not row:
                raise DataAgentError("当前账号无法继续此申请。")
            result_id, dataset, snapshot, sql, context = row
            if result_id is None:
                claimed = connection.execute(
                    """UPDATE query_reviews SET status='running'
                       WHERE request_id=? AND status='approved' AND expires_at>?
                       RETURNING request_id""",
                    [request_id, now()],
                ).fetchone()
                if not claimed:
                    raise DataAgentError("申请尚未获批、已过期或已开始执行。")
            connection.execute("COMMIT")
        if result_id is not None:
            return queries.get(result_id)
        try:
            import json

            trace = json.loads(context).get("_governed")
            queries.get(request_id)  # Recheck permissions for all query types before resuming.
            if trace:
                from .governed_semantics import GovernedSemantics

                plan = GovernedSemantics(self.settings).plan(
                    dataset, trace["request"], snapshot_id=snapshot, resume=trace
                )
                result = queries._execute(dataset_id=dataset, governed=plan, reviewed=True)
            else:
                result = queries._execute(
                    dataset_id=dataset, snapshot_id=snapshot, sql=sql, reviewed=True
                )
        except Exception:
            self._finish(request_id, "failed", None)
            raise
        self._finish(request_id, result["status"], result["query_id"])
        return result

    def _finish(self, request_id, status, result_id):
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            connection.execute(
                "UPDATE query_reviews SET status=?,result_id=? WHERE request_id=? AND status='running'",
                [status, result_id, request_id],
            )
            self.catalog.event(
                "query_review_resumed",
                request_id,
                {"status": status, "result": result_id},
                connection=connection,
            )
            connection.execute("COMMIT")


def show_query_reviews(settings, display, *, selected=None):
    if not settings.team_mode:
        return
    import streamlit as st

    from .query import QueryService

    reviews = QueryReviews(settings)
    items = reviews.visible()
    if selected:
        items.sort(key=lambda row: row["request_id"] != selected)
    with st.expander("SQL 审批", expanded=bool(items)):
        if not items:
            st.info("当前没有可见的审批申请。")
        for row in items:
            key = row["request_id"]
            own = row["actor"] == settings.actor
            st.caption(
                f"{key} · {row['actor']} · {row['status']} · 预计 {row['estimated_rows']:,} 行"
            )
            st.code(row["normalized_sql"], language="sql")
            try:
                if not own and row["status"] == "pending":
                    yes, no = st.columns(2)
                    approve = yes.button("批准", key=key + "_approve")
                    deny = no.button("拒绝", key=key + "_deny")
                    if approve or deny:
                        reviews.decide(key, approve=approve)
                        st.rerun()
                elif own and row["status"] == "approved":
                    if st.button("继续查询", key=key + "_resume"):
                        reviews.resume(key)
                        st.rerun()
                elif own and row["result_id"]:
                    display(QueryService(settings).get(row["result_id"]), key)
            except DataAgentError as exc:
                st.warning(str(exc))
