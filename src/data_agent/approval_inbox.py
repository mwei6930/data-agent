"""Durable inbox for the requester of an expired approval."""
from .catalog import Catalog
from .common import now


def notify_expired(connection, actor, kind, subject):
    label = "SQL 查询" if kind == "sql" else "数据技能"
    connection.execute(
        """INSERT INTO approval_notifications VALUES (?,?,?,?,?,?,NULL)
           ON CONFLICT(notification_id) DO NOTHING""",
        [f"{kind}:{subject}", actor, kind, subject, now(), f"{label}审批已超时，未执行该请求。"],
    )


class ApprovalInbox:
    def __init__(self, settings):
        self.catalog = Catalog(settings)
        self.actor = settings.actor

    def list(self):
        return self.catalog.select(
            """SELECT * FROM approval_notifications WHERE actor=?
               ORDER BY read_at IS NOT NULL,created_at DESC LIMIT 100""", [self.actor],
        )

    def mark_read(self, ids):
        with self.catalog.connect() as connection:
            connection.execute(
                """UPDATE approval_notifications SET read_at=? WHERE actor=? AND read_at IS NULL
                   AND notification_id IN (SELECT unnest(?::VARCHAR[]))""", [now(), self.actor, list(ids)],
            )


def show_approval_inbox(settings):
    import streamlit as st

    from .query_reviews import QueryReviews
    from .skill_runtime import SkillService

    @st.fragment(run_every="30s")
    def refresh():
        QueryReviews(settings).expire()
        SkillService(settings).expire_approvals()
        inbox = ApprovalInbox(settings)
        rows = inbox.list()
        unread = [row["notification_id"] for row in rows if not row["read_at"]]
        with st.expander(f"审批通知 · {len(unread)} 条未读", expanded=bool(unread)):
            for row in rows:
                st.text(f"{row['created_at'][:19]} UTC · {row['message']} · {row['subject']}")
            if not rows:
                st.caption("暂无审批通知")
            if unread and st.button("标记为已读", key="approval_inbox_read"):
                inbox.mark_read(unread)
                st.rerun(scope="app")

    refresh()
