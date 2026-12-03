from datetime import datetime, timedelta, timezone
from time import time

from .catalog import Catalog
from .common import DataAgentError, now
from .config import Settings
from .identity import Accounts, identifier, require_role

PIPELINE = "pipeline"
THRESHOLD = 65


class Trust:
    def __init__(self, settings):
        self.settings = settings
        self.catalog = Catalog(settings)

    def score(self, actor):
        query = self.catalog.select(
            """SELECT count(DISTINCT normalized_sql) FILTER (WHERE q.status='succeeded') AS successes,
                      count(*) FILTER (WHERE q.status='failed') AS failures,
                      count(DISTINCT normalized_sql) FILTER (WHERE f.rating=1) AS accurate,
                      count(DISTINCT normalized_sql) FILTER (WHERE f.rating<1) AS inaccurate
               FROM queries q JOIN query_execution e USING(query_id)
               LEFT JOIN result_feedback f ON f.result_id=q.query_id AND f.actor=e.actor
               WHERE e.actor=?""",
            [actor],
        )[0]
        rejected = self.catalog.select(
            "SELECT count(*) AS rejections FROM skill_runs WHERE actor=? AND status='rejected'",
            [actor],
        )[0]["rejections"]
        score = max(
            0,
            min(
                100,
                45
                + min(45, query["successes"] * 2)
                - min(40, query["failures"] * 3 + rejected * 5)
                + min(5, query["accurate"]) - min(10, query["inaccurate"] * 2),
            ),
        )
        return {"score": score, **query, "rejections": rejected}

    def needs_additional_review(self):
        return (
            self.settings.team_mode and self.settings.trust_approval
            and self.score(self.settings.actor)["score"] < THRESHOLD
        )

    def grant_pipeline(self, actor, hours):
        require_role(self.settings, "admin")
        actor = identifier(actor)
        if not self.settings.team_mode or self.settings.team_login != "oidc":
            raise DataAgentError("临时高风险权限要求工作区启用企业 MFA。")
        if self.settings.mfa_until <= time():
            raise DataAgentError("签发临时权限前需要近期企业 MFA 验证。")
        if (
            actor == self.settings.actor
            or not 1 <= hours <= 4
            or self.score(actor)["score"] < THRESHOLD
        ):
            raise DataAgentError("只能为达到信任阈值的其他成员签发 1 至 4 小时授权。")
        expires = (datetime.now(timezone.utc) + timedelta(hours=hours)).isoformat()
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            connection.execute(
                """INSERT INTO temporary_grants VALUES (?,?,?,?)
                   ON CONFLICT(actor,capability) DO UPDATE SET granted_by=excluded.granted_by,
                   expires_at=excluded.expires_at""",
                [actor, PIPELINE, self.settings.actor, expires],
            )
            self.catalog.event(
                "temporary_grant",
                actor,
                {"capability": PIPELINE, "expires_at": expires},
                connection=connection,
            )
            connection.execute("COMMIT")
        return expires

    def revoke_pipeline(self, actor):
        require_role(self.settings, "admin")
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            connection.execute(
                "DELETE FROM temporary_grants WHERE actor=? AND capability=?", [actor, PIPELINE]
            )
            self.catalog.event(
                "temporary_grant_revoked", actor, {"capability": PIPELINE}, connection=connection
            )
            connection.execute("COMMIT")

    def allows_pipeline(self):
        return (
            bool(
                self.catalog.select(
                    "SELECT 1 FROM temporary_grants WHERE actor=? AND capability=? AND expires_at>?",
                    [self.settings.actor, PIPELINE, now()],
                )
            )
            and self.score(self.settings.actor)["score"] >= THRESHOLD
        )


def require_pipeline(settings):
    if not settings.team_mode:
        return
    if settings.team_login == "oidc" and settings.mfa_until <= time():
        raise DataAgentError("数据更新需要近期企业 MFA 验证。")
    if settings.role == "admin":
        return
    if settings.team_login == "oidc" and Trust(settings).allows_pipeline():
        return
    raise DataAgentError("当前账号没有有效的数据更新权限。")


def show_trust(settings):
    import streamlit as st

    if not settings.team_mode:
        return
    service = Trust(settings)
    with st.expander("信任评分与临时授权"):
        st.json(service.score(settings.actor), expanded=False)
        st.caption("评分根据受控查询成功、失败和被拒审批计分。达到阈值后由管理员审核临时授权。")
        if settings.role == "admin" and settings.team_login == "oidc":
            with st.form("pipeline_grant"):
                member = st.text_input("成员账号")
                hours = st.number_input("有效小时", 1, 4, 1)
                grant = st.form_submit_button("签发临时数据更新权限")
                revoke = st.form_submit_button("撤销权限")
                try:
                    if grant:
                        if not Accounts(Settings.from_env()).member_scope(settings.tenant, member):
                            raise DataAgentError("请选择当前工作区成员。")
                        expires = service.grant_pipeline(member, int(hours))
                        st.success(f"权限有效至 {expires}")
                    if revoke:
                        service.revoke_pipeline(member)
                        st.success("临时授权已撤销。")
                except DataAgentError as exc:
                    st.error(str(exc))
