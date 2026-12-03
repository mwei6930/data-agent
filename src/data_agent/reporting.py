import html
import json
from calendar import monthrange
from datetime import datetime, timedelta, timezone

from filelock import Timeout

from .access import PolicyStore, source_stamps
from .analysis import resolve_result
from .catalog import Catalog
from .common import DataAgentError, digest, dumps, now, uid
from .feedback import FeedbackStore
from .identity import require_role
from .object_access import ObjectAccess, bind_source
from .postgres_store import workspace_lock
from .query import QueryService, validate_sql
from .report_content import TEMPLATES, story, template_text
from .report_delivery import channels, send_report


def utc_now():
    return datetime.now(timezone.utc)


FREQUENCIES = {
    "hours": "按小时",
    "daily": "每天",
    "weekly": "每周",
    "monthly": "每月",
    "quarterly": "每季度",
}


def next_slot(planned, instant, frequency, hours, anchor_day):
    if frequency in ("monthly", "quarterly"):
        step = 1 if frequency == "monthly" else 3
        start = planned.year * 12 + planned.month - 1
        elapsed = instant.year * 12 + instant.month - 1 - start
        position = start + max(0, elapsed // step) * step
        for shift in (0, step):
            year, month = divmod(position + shift, 12)
            month += 1
            candidate = planned.replace(
                year=year, month=month, day=min(anchor_day, monthrange(year, month)[1])
            )
            if candidate > instant:
                return candidate
    interval = timedelta(hours={"daily": 24, "weekly": 168}.get(frequency, hours))
    return planned + interval * ((instant - planned) // interval + 1)


class ReportService:
    def __init__(self, settings):
        self.settings = settings
        self.catalog = Catalog(settings)
        self.access = ObjectAccess(self.catalog)

    def save(
        self, title, references, template="detail", *, report_id=None, locale="zh", tone="formal", before_commit=None
    ):
        title = title.strip()
        if (
            not 1 <= len(title) <= 120
            or locale not in ("zh", "en")
            or tone not in ("formal", "plain")
        ):
            raise DataAgentError("请填写有效标题并选择报告语言与语气。")
        if template not in TEMPLATES and template not in {
            row["template_id"] for row in self.templates()
        }:
            raise DataAgentError("请选择可用报告模板。")
        if not 1 <= len(references) <= 8 or len(set(references)) != len(references):
            raise DataAgentError("请选择 1 至 8 个不同的结果。")
        for reference in references:
            resolve_result(self.settings, reference)
        report_id = report_id or uid("report")
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            connection.execute(
                "INSERT INTO reports VALUES (?,?,?,?,?,?)",
                [report_id, self.settings.actor, now(), title, template, dumps(references)],
            )
            self.access.register(connection, report_id, "report")
            connection.execute(
                "INSERT INTO report_options VALUES (?,?,?)", [report_id, locale, tone]
            )
            self.catalog.event(
                "save_report", report_id, {"results": references}, connection=connection
            )
            if before_commit:
                before_commit()
            connection.execute("COMMIT")
        return report_id

    def templates(self):
        return self.catalog.select(
            "SELECT template_id,title,content FROM report_templates WHERE actor=? ORDER BY created_at DESC",
            [self.settings.actor],
        )

    def save_template(self, title, content):
        title = title.strip()
        if not 1 <= len(title) <= 120:
            raise DataAgentError("请填写有效模板名称。")
        template_text(content, {})
        template_id = uid("template")
        self.catalog.execute(
            "INSERT INTO report_templates VALUES (?,?,?,?,?)",
            [template_id, self.settings.actor, title, content, now()],
        )
        return template_id

    def list(self):
        visible = []
        for row in self.catalog.select("SELECT * FROM reports ORDER BY created_at DESC LIMIT 100"):
            if self.access.visible(row["report_id"]):
                try:
                    self.get(row["report_id"])
                    visible.append(row)
                except DataAgentError:
                    pass
        return visible

    def get(self, report_id):
        self.access.require(report_id)
        rows = self.catalog.select("SELECT * FROM reports WHERE report_id=?", [report_id])
        if not rows:
            raise DataAgentError("报告不存在。")
        row = rows[0]
        row["results"] = [
            resolve_result(self.settings, item) for item in json.loads(row["references_json"])
        ]
        for result in row["results"]:
            bind_source(result["source"], report_id)
        options = self.catalog.select(
            "SELECT locale,tone FROM report_options WHERE report_id=?", [report_id]
        )
        row.update(options[0] if options else {"locale": "zh", "tone": "formal"})
        if row["template"].startswith("template_"):
            custom = self.catalog.select(
                "SELECT content FROM report_templates WHERE template_id=?", [row["template"]]
            )
            if custom:
                row["custom_template"] = custom[0]["content"]
        return row

    def export(self, report_id, renderer):
        from .egress import EgressPolicy

        report = self.get(report_id)
        for result in report["results"]:
            EgressPolicy(self.settings).download(result["source"])
        return renderer(report)

    def feedback(self, result_id, *, rating, favorite, note):
        FeedbackStore(self.settings).save(result_id, rating=rating, favorite=favorite, note=note)

    def schedule(
        self,
        title,
        dataset_id,
        sql,
        interval_hours,
        first_run,
        *,
        frequency="hours",
        alert_rule=None,
        channel="in_app",
    ):
        require_role(self.settings, "admin")
        snapshot = self.catalog.latest(dataset_id)
        if not snapshot:
            raise DataAgentError("调度的数据集尚无快照。")
        allowed = ("asset_data",) if snapshot["metric_version"] == "managed_v1" else None
        validate_sql(sql, allowed) if allowed else validate_sql(sql)
        if allowed:
            PolicyStore(self.catalog).authorize(dataset_id)
            if channel != "in_app":
                raise DataAgentError("受治理数据资产仅支持站内分发。")
        if not 1 <= interval_hours <= 24 * 30 or not 1 <= len(title.strip()) <= 120:
            raise DataAgentError("调度标题或运行间隔无效。")
        if first_run.tzinfo is None or frequency not in FREQUENCIES:
            raise DataAgentError("运行时间需要时区并使用有效频率。")
        if channel != "in_app" and channel not in channels(self.settings):
            raise DataAgentError("请选择当前工作区已配置的分发渠道。")
        if alert_rule and not self.catalog.select(
            "SELECT rule_id FROM alert_rules WHERE rule_id=? AND actor=?",
            [alert_rule, self.settings.actor],
        ):
            raise DataAgentError("请选择本人创建的告警规则。")
        first = first_run.astimezone(timezone.utc)
        schedule_id = uid("schedule")
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            connection.execute(
                "INSERT INTO report_schedules VALUES (?,?,?,?,?,?,?,TRUE,NULL,NULL)",
                [
                    schedule_id,
                    self.settings.actor,
                    title.strip(),
                    dataset_id,
                    sql,
                    interval_hours,
                    first.isoformat(),
                ],
            )
            connection.execute(
                "INSERT INTO report_schedule_options VALUES (?,?,?,?,?)",
                [schedule_id, frequency, first.day, alert_rule, channel],
            )
            self.catalog.event(
                "schedule_report", schedule_id, {"dataset_id": dataset_id}, connection=connection
            )
            connection.execute("COMMIT")
        return schedule_id

    def run_due(self, instant=None, *, owner_resolver=None):
        require_role(self.settings, "admin")
        instant = instant or utc_now()
        results = []
        try:
            with workspace_lock(self.settings,".report-scheduler.lock",timeout=0):
                due = self.catalog.select(
                    """SELECT s.*,o.frequency,o.anchor_day,o.channel,e.alert_id,e.access_json
                       FROM report_schedules s LEFT JOIN report_schedule_options o USING(schedule_id)
                       LEFT JOIN LATERAL (
                         SELECT alert_id,access_json FROM alert_events e
                         WHERE e.rule_id=o.alert_rule AND e.actor=s.actor AND e.kind='triggered'
                           AND e.created_at BETWEEN s.next_run AND ?
                           AND NOT EXISTS (
                             SELECT 1 FROM report_schedule_alerts a
                             WHERE a.schedule_id=s.schedule_id AND a.alert_id=e.alert_id)
                         ORDER BY e.created_at,alert_id LIMIT 1
                       ) e ON TRUE
                       WHERE s.enabled AND s.next_run<=? AND (o.alert_rule IS NULL OR e.alert_id IS NOT NULL)
                         AND (? OR s.actor=?)
                       ORDER BY s.next_run LIMIT 10""",
                    [
                        instant.isoformat(),
                        instant.isoformat(),
                        owner_resolver is not None,
                        self.settings.actor,
                    ],
                )
                for job in due:
                    owner = (
                        self.settings
                        if job["actor"] == self.settings.actor
                        else owner_resolver(job["actor"])
                    )
                    results.append(self._run_job(job, instant, owner))
        except Timeout:
            return []
        return results

    def _deliver(self, owner, report, channel):
        report_id = report["report_id"]
        with self.catalog.connect() as connection:
            reserved = connection.execute(
                """INSERT INTO report_deliveries VALUES (?,?,?,?,?,?)
                   ON CONFLICT DO NOTHING RETURNING report_id""",
                [report_id, owner.actor, report["title"], channel, "sending", now()],
            ).fetchone()
        if not reserved:
            return
        status = "delivered"
        try:
            if channel != "in_app" and any(source_stamps(r["source"]) for r in report["results"]):
                raise DataAgentError("受治理数据资产仅支持站内分发。")
            send_report(owner, channel, report)
        except DataAgentError:
            status = "failed"
        self.catalog.execute(
            "UPDATE report_deliveries SET status=? WHERE report_id=?", [status, report_id]
        )

    def _run_job(self, job, instant, owner):
        slot = job["alert_id"] or job["next_run"]
        report_id = "report_" + digest(f"{job['schedule_id']}:{slot}".encode())[:20]
        status = "succeeded"
        frequency = job["frequency"] or "hours"
        try:
            if not owner or owner.role != "admin":
                raise DataAgentError("调度创建者已无权限。")
            if job["alert_id"]:
                PolicyStore(Catalog(owner)).check(json.loads(job["access_json"]))
            service = self if owner == self.settings else ReportService(owner)
            if not self.catalog.select(
                "SELECT report_id FROM reports WHERE report_id=?", [report_id]
            ):
                query = QueryService(owner).execute(dataset_id=job["dataset_id"], sql=job["sql"])
                if query["status"] != "succeeded":
                    raise DataAgentError("定时查询失败。")
                template = frequency if frequency in ("daily", "weekly", "monthly") else "detail"
                service.save(job["title"], [query["query_id"]], template, report_id=report_id)
            report = service.get(report_id)
            if not any(source_stamps(item["source"]) for item in report["results"]):
                path = self.settings.home / "reports" / f"{report_id}.html"
                temporary = path.with_suffix(".tmp")
                temporary.write_text(render_report(report), encoding="utf-8")
                temporary.replace(path)
            self._deliver(owner, report, job["channel"] or "in_app")
        except (DataAgentError, OSError, ValueError):
            status = "failed"
            report_id = None
        planned = datetime.fromisoformat(job["next_run"])
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            if job["alert_id"]:
                connection.execute(
                    "INSERT INTO report_schedule_alerts VALUES (?,?) ON CONFLICT DO NOTHING",
                    [job["schedule_id"], job["alert_id"]],
                )
                upcoming = planned
            else:
                upcoming = next_slot(
                    planned,
                    instant,
                    frequency,
                    job["interval_hours"],
                    job["anchor_day"] or planned.day,
                )
            connection.execute(
                """UPDATE report_schedules SET next_run=?,last_status=?,last_report_id=?
                   WHERE schedule_id=?""",
                [upcoming.isoformat(), status, report_id, job["schedule_id"]],
            )
            connection.execute("COMMIT")
        return {"schedule_id": job["schedule_id"], "status": status, "report_id": report_id}


def render_report(report):
    def escape(value):
        return html.escape(str(value), quote=True)

    body = [
        f"<h2>{escape(heading)}</h2><p style='white-space:pre-wrap'>{escape(text)}</p>"
        for heading, text in story(report)
    ]
    for index, result in enumerate(report["results"], 1):
        if result.get("investigation") and report["template"] != "detail":
            body.append("<h2>调查证据正文（中文）</h2><pre>" + escape(result["investigation"]["markdown"]) + "</pre>")
        body.append(
            f"<h2>结果 {index}</h2><p>{len(result['rows'])} 行"
            + ("，结果已截断" if result["truncated"] else "")
            + "</p>"
        )
        body.append(
            f"<details><summary>来源</summary><pre>{escape(dumps(result['source']))}</pre></details>"
        )
        if report["template"] == "detail":
            columns = result["columns"]
            header = "".join(f"<th>{escape(name)}</th>" for name in columns)
            rows = "".join(
                "<tr>"
                + "".join(f"<td>{escape(row.get(col, ''))}</td>" for col in columns)
                + "</tr>"
                for row in result["rows"]
            )
            body.append(f"<table><thead><tr>{header}</tr></thead><tbody>{rows}</tbody></table>")
    title = escape(report["title"])
    content = "".join(body)
    locale = "en" if report.get("locale") == "en" else "zh-CN"
    return (
        f"<!doctype html><html lang='{locale}'><meta charset='utf-8'><title>{title}</title>"
        "<style>body{font:16px system-ui;max-width:1100px;margin:40px auto;padding:16px}"
        "table{border-collapse:collapse}th,td{border:1px solid #aaa;padding:6px}"
        "pre{white-space:pre-wrap}</style>"
        f"<h1>{title}</h1><p>{escape(report['created_at'])}</p>{content}</html>"
    )
