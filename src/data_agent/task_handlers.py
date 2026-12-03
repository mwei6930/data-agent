"""Task handlers with current identities, fenced commits and idempotent domain effects."""

import json
from contextlib import contextmanager
from datetime import datetime, timezone

from .access import PolicyStore, source_stamps
from .background import MAINTENANCE, alert_signature, channel_config, fingerprint, report_signature
from .catalog import Catalog
from .common import DataAgentError, digest, now
from .identity import Accounts
from .operational_logging import observed
from .postgres_store import BackendUnavailable, enabled, workspace_lock
from .task_effects import completed, receipt
from .task_queue import TaskFailure


class TaskContext:
    def __init__(self, root_settings, queue, job):
        self.root, self.queue, self.job = root_settings, queue, job
        self.settings = self._identity()
        self.catalog = Catalog(self.settings)
        self.deadline = None
        if job["kind"] == "investigation":
            attempts = queue.history(job["job_id"])
            self.deadline = attempts[-1]["started_at"] + job["timeout_seconds"]

    def _identity(self):
        job = self.job
        if job["system_task"] and job["kind"] not in MAINTENANCE:
            raise TaskFailure("invalid_system_task", state="blocked")
        if self.root.team_mode:
            accounts = Accounts(self.root)
            owner = (
                accounts.scope(job["tenant"], "queue-worker", "admin")
                if job["system_task"]
                else accounts.member_scope(job["tenant"], job["actor"])
            )
        else:
            owner = self.root if job["system_task"] or job["actor"] == self.root.actor else None
        if owner is None or owner.home.resolve() != self.queue.settings.home.resolve():
            raise TaskFailure("owner_revoked", state="blocked")
        if (
            job["kind"] in {"pipeline", "report", "report_delivery", *MAINTENANCE}
            and owner.role != "admin"
        ):
            raise TaskFailure("role_revoked", state="blocked")
        if job["kind"] == "investigation" and owner.role not in ("admin", "analyst"):
            raise TaskFailure("role_revoked", state="blocked")
        return owner

    def guard(self):
        self.queue.guard(self.job["job_id"], self.job["lease_token"])
        self.settings = self._identity()
        if self.deadline is not None and self.queue.clock() >= self.deadline:
            raise TaskFailure("task_timeout")

    @contextmanager
    def commit_fence(self):
        """Keep local cancellation/takeover ordered with the business commit.

        PostgreSQL uses its existing lease-row lock in the business transaction.
        Local SQLite holds its write transaction only across the catalog COMMIT.
        """
        if enabled(self.settings):
            self.guard()
            yield
        else:
            with self.queue.connect(write=True) as connection:
                self.queue._leased(connection, self.job["job_id"], self.job["lease_token"])
                self.guard()
                yield

    def authorize(self, resource, *, live=False):
        self.guard()
        try:
            PolicyStore(Catalog(self.settings)).authorize(resource, live=live)
        except BackendUnavailable:
            raise
        except DataAgentError:
            raise TaskFailure("resource_access_denied", state="blocked") from None

    @observed("task_handler")
    def execute(self):
        self.guard()
        if previous := receipt(self.catalog, self.job["job_id"]):
            if self.job["kind"] == "investigation":
                investigation_access(self)
            return previous
        handlers = {
            "report": generate_report,
            "report_delivery": deliver_report,
            "alert": check_alert,
            "pipeline": publish_pipeline,
            "metadata": sync_metadata,
            "feedback": feedback,
            "approval_expiry": expire_approvals,
            "investigation": investigate,
        }
        result = handlers[self.job["kind"]](self)
        self.guard()
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            self.guard()
            completed(connection, self.job["job_id"], self.job["kind"], result)
            with self.commit_fence():
                self.guard()
                connection.execute("COMMIT")
        return result


def investigation_access(ctx):
    from .investigations import InvestigationService

    service = InvestigationService(ctx.settings)
    run_id = ctx.job["payload"]["run_id"]
    service.access.require(run_id, write=True)
    record = service.get(run_id)
    ctx.authorize(record["dataset_id"])
    return service, record


def investigate(ctx):
    service, record = investigation_access(ctx)
    state = service.run(
        record["run_id"],
        retry_failed=ctx.job["attempts"] > 1 or ctx.job["payload"].get("retry_failed", False),
        task_id=ctx.job["job_id"], before_commit=ctx.guard, commit_fence=ctx.commit_fence,
    )
    result = {"run_id": state["run_id"], "snapshot_id": state["snapshot_id"],
              "status": state["status"], "evidence_queries": len(state["query_ids"])}
    if state["status"] == "awaiting_approval":
        raise TaskFailure("investigation_requires_approval", state="blocked", result=result)
    if state["status"] == "blocked_quality":
        raise TaskFailure("investigation_quality_failed", state="blocked", result=result)
    if state["status"] != "completed":
        raise TaskFailure("investigation_step_failed", result=result)
    return result


def generate_report(ctx):
    from .query import QueryService
    from .reporting import ReportService, next_slot

    payload = ctx.job["payload"]
    schedule_id, slot = payload["schedule_id"], payload["slot"]
    with workspace_lock(ctx.settings,".task-"+digest(schedule_id.encode())[:20]+".lock",timeout=2):
        if previous := receipt(ctx.catalog, ctx.job["job_id"]):
            return previous
        rows = ctx.catalog.select(
            """SELECT s.*,o.frequency,o.anchor_day,o.channel,o.alert_rule FROM report_schedules s
            LEFT JOIN report_schedule_options o USING(schedule_id) WHERE s.schedule_id=?""",
            [schedule_id],
        )
        if not rows or not rows[0]["enabled"] or rows[0]["actor"] != ctx.settings.actor:
            raise TaskFailure("schedule_disabled_or_owner_changed", state="cancelled")
        row = rows[0]
        if row["next_run"] != slot:
            raise TaskFailure("schedule_slot_changed", state="cancelled")
        if report_signature(ctx.settings, row) != payload["signature"]:
            raise TaskFailure("schedule_config_changed", state="blocked")
        ctx.authorize(row["dataset_id"])
        alert_id = payload.get("alert_id")
        if alert_id:
            events = ctx.catalog.select(
                "SELECT access_json FROM alert_events WHERE alert_id=? AND rule_id=? AND actor=? AND kind='triggered'",
                [alert_id, row["alert_rule"], row["actor"]],
            )
            if not events:
                raise TaskFailure("trigger_unavailable", state="blocked")
            try:
                PolicyStore(ctx.catalog).check(json.loads(events[0]["access_json"]))
            except BackendUnavailable:
                raise
            except DataAgentError:
                raise TaskFailure("trigger_access_denied", state="blocked") from None
        report_id = "report_" + digest(f"{schedule_id}:{alert_id or slot}".encode())[:20]
        service = ReportService(ctx.settings)
        if not ctx.catalog.select("SELECT 1 FROM reports WHERE report_id=?", [report_id]):
            queries = QueryService(ctx.settings)
            previous_id = (ctx.job.get("result") or {}).get("query_id")
            query = None
            if previous_id:
                previous = queries.get(previous_id)
                if previous["dataset_id"] == row["dataset_id"] and previous["sql"] == row["sql"]:
                    reviews = ctx.catalog.select(
                        "SELECT status FROM query_reviews WHERE request_id=? AND actor=?",
                        [previous_id, ctx.settings.actor],
                    )
                    if reviews and reviews[0]["status"] == "approved":
                        from .query_reviews import QueryReviews

                        query = QueryReviews(ctx.settings).resume(previous_id)
                    elif reviews and reviews[0]["status"] == "pending":
                        query = previous
                    elif previous["status"] == "succeeded":
                        query = previous
            if query is None:
                query = queries.execute(dataset_id=row["dataset_id"], sql=row["sql"])
            if query["status"] == "awaiting_approval":
                raise TaskFailure(
                    "query_requires_approval",
                    state="blocked",
                    result={"query_id": query["query_id"]},
                )
            if query["status"] != "succeeded":
                ctx.authorize(row["dataset_id"])
                raise TaskFailure("report_query_failed")
            frequency = row["frequency"] or "hours"
            service.save(
                row["title"],
                [query["query_id"]],
                frequency if frequency in ("daily", "weekly", "monthly") else "detail",
                report_id=report_id,
                before_commit=ctx.guard,
            )
        # Revalidate before releasing this result to the outbox, including data-policy revocations.
        report = service.get(report_id)
        if not any(source_stamps(item["source"]) for item in report["results"]):
            from .reporting import render_report

            ctx.guard()
            target = ctx.settings.home / "reports" / (report_id + ".html")
            temporary = target.with_suffix("." + ctx.job["job_id"] + ".tmp")
            temporary.write_text(render_report(report), encoding="utf-8")
            ctx.guard()
            temporary.replace(target)
            from .shared_artifacts import publish_file
            publish_file(ctx.settings,target)
        channel = row["channel"] or "in_app"
        if channel != "in_app" and any(
            source_stamps(result["source"]) for result in report["results"]
        ):
            raise TaskFailure("governed_report_internal_only", state="blocked")
        config_hash = fingerprint(channel_config(ctx.settings, channel))
        planned = datetime.fromisoformat(slot)
        asof = max(datetime.now(timezone.utc), datetime.fromisoformat(payload["asof"]))
        upcoming = (
            planned
            if alert_id
            else next_slot(
                planned,
                asof,
                row["frequency"] or "hours",
                row["interval_hours"],
                row["anchor_day"] or planned.day,
            )
        )
        result = {"schedule_id": schedule_id, "report_id": report_id, "delivery": "queued"}
        with ctx.catalog.connect() as connection:
            connection.execute("BEGIN")
            ctx.guard()
            current = connection.execute(
                "SELECT 1 FROM report_schedules WHERE schedule_id=? AND next_run=? AND enabled",
                [schedule_id, slot],
            ).fetchone()
            if not current:
                raise TaskFailure("schedule_slot_changed", state="cancelled")
            connection.execute(
                "INSERT INTO report_outbox VALUES (?,?,?,?,?,'pending',NULL,NULL,?) ON CONFLICT DO NOTHING",
                [
                    report_id,
                    ctx.settings.actor,
                    channel,
                    config_hash,
                    "delivery:" + report_id,
                    now(),
                ],
            )
            connection.execute(
                "INSERT INTO report_deliveries VALUES (?,?,?,?,'queued',?) ON CONFLICT DO NOTHING",
                [report_id, ctx.settings.actor, row["title"], channel, now()],
            )
            if alert_id:
                connection.execute(
                    "INSERT INTO report_schedule_alerts VALUES (?,?) ON CONFLICT DO NOTHING",
                    [schedule_id, alert_id],
                )
            connection.execute(
                "UPDATE report_schedules SET next_run=?,last_status='succeeded',last_report_id=? WHERE schedule_id=?",
                [upcoming.isoformat(), report_id, schedule_id],
            )
            completed(connection, ctx.job["job_id"], "report", result)
            ctx.catalog.event(
                "background_report_ready",
                report_id,
                {"job_id": ctx.job["job_id"]},
                connection=connection,
            )
            connection.execute("COMMIT")
        return result


def deliver_report(ctx, *, transport=None, smtp_factory=None):
    from .report_delivery import send_report
    from .reporting import ReportService

    report_id = ctx.job["payload"]["report_id"]
    with workspace_lock(ctx.settings,".delivery-"+digest(report_id.encode())[:20]+".lock",timeout=2):
        rows = ctx.catalog.select("SELECT * FROM report_outbox WHERE report_id=?", [report_id])
        if not rows or rows[0]["actor"] != ctx.settings.actor:
            raise TaskFailure("delivery_unavailable", state="blocked")
        row = rows[0]
        if row["status"] == "delivered":
            return {"report_id": report_id, "delivery": "delivered"}
        channel = row["channel"]
        config = channel_config(ctx.settings, channel)
        if fingerprint(config) != row["config_hash"]:
            raise TaskFailure("delivery_config_changed", state="blocked")
        idempotent = config.get("supports_idempotency") is True and config["kind"] == "webhook"
        if row["status"] in ("sending", "unknown") and not idempotent:
            ctx.catalog.execute(
                "UPDATE report_outbox SET status='unknown',updated_at=? WHERE report_id=?",
                [now(), report_id],
            )
            ctx.catalog.execute(
                "UPDATE report_deliveries SET status='unknown' WHERE report_id=?", [report_id]
            )
            raise TaskFailure(
                "delivery_outcome_unknown", state="needs_review", result={"report_id": report_id}
            )
        report = ReportService(ctx.settings).get(report_id)
        if channel != "in_app" and any(source_stamps(r["source"]) for r in report["results"]):
            raise TaskFailure("governed_report_internal_only", state="blocked")
        started = False

        def before_send():
            nonlocal started
            ctx.guard()
            with ctx.catalog.connect() as connection:
                connection.execute("BEGIN")
                ctx.guard()
                connection.execute(
                    "UPDATE report_outbox SET status='sending',attempt_token=?,started_at=?,updated_at=? WHERE report_id=?",
                    [ctx.job["lease_token"], now(), now(), report_id],
                )
                connection.execute(
                    "UPDATE report_deliveries SET status='sending' WHERE report_id=?", [report_id]
                )
                connection.execute("COMMIT")
            started = True

        try:
            if channel != "in_app":
                send_report(
                    ctx.settings,
                    channel,
                    report,
                    transport=transport,
                    smtp_factory=smtp_factory,
                    idempotency_key=row["delivery_key"],
                    before_send=before_send,
                )
        except BackendUnavailable:
            raise
        except DataAgentError as exc:
            if started:
                import httpx

                if isinstance(exc.__cause__, (httpx.ConnectError, httpx.ConnectTimeout)):
                    ctx.catalog.execute(
                        "UPDATE report_outbox SET status='pending',updated_at=? WHERE report_id=?",
                        [now(), report_id],
                    )
                    ctx.catalog.execute(
                        "UPDATE report_deliveries SET status='pending' WHERE report_id=?",
                        [report_id],
                    )
                    raise TaskFailure("delivery_connection_failed") from None
                state = "pending" if idempotent else "unknown"
                ctx.catalog.execute(
                    "UPDATE report_outbox SET status=?,updated_at=? WHERE report_id=?",
                    [state, now(), report_id],
                )
                ctx.catalog.execute(
                    "UPDATE report_deliveries SET status=? WHERE report_id=?", [state, report_id]
                )
                raise TaskFailure(
                    "delivery_retryable" if idempotent else "delivery_outcome_unknown",
                    state="retry_wait" if idempotent else "needs_review",
                    result={"report_id": report_id},
                ) from None
            # Policy errors have no network side effect and should not be blindly retried.
            import smtplib

            if isinstance(
                exc.__cause__, (OSError, smtplib.SMTPConnectError, smtplib.SMTPServerDisconnected)
            ):
                raise TaskFailure("delivery_connection_failed") from None
            raise TaskFailure("delivery_preflight_denied", state="blocked") from None
        result = {"report_id": report_id, "delivery": "delivered"}
        with ctx.catalog.connect() as connection:
            connection.execute("BEGIN")
            ctx.guard()
            connection.execute(
                "UPDATE report_outbox SET status='delivered',updated_at=? WHERE report_id=?",
                [now(), report_id],
            )
            connection.execute(
                "UPDATE report_deliveries SET status='delivered' WHERE report_id=?", [report_id]
            )
            completed(connection, ctx.job["job_id"], "report_delivery", result)
            connection.execute("COMMIT")
        return result


def check_alert(ctx):
    from .alerts import AlertRule, AlertService, LiveTarget
    from .federation import LiveTable

    payload = ctx.job["payload"]
    rows = ctx.catalog.select("SELECT * FROM alert_rules WHERE rule_id=?", [payload["rule_id"]])
    if not rows or not rows[0]["enabled"] or rows[0]["actor"] != ctx.settings.actor:
        raise TaskFailure("alert_disabled_or_owner_changed", state="cancelled")
    row = rows[0]
    if row["next_run"] != payload["slot"]:
        raise TaskFailure("alert_slot_changed", state="cancelled")
    if alert_signature(row) != payload["signature"]:
        raise TaskFailure("alert_config_changed", state="blocked")
    rule = AlertRule.model_validate_json(row["definition_json"])
    if isinstance(rule.target, LiveTarget):
        for item in rule.target.plan.inputs:
            if isinstance(item, LiveTable):
                ctx.authorize(item.resource, live=True)
    else:
        ctx.authorize(rule.target.dataset_id)
    try:
        return AlertService(ctx.settings)._run(
            row,
            max(datetime.now(timezone.utc), datetime.fromisoformat(payload["asof"])),
            None,
            durable=True,
            before_commit=ctx.guard,
            task_key=ctx.job["job_id"],
        )
    except BackendUnavailable:
        raise
    except DataAgentError:
        ctx.guard()
        if isinstance(rule.target, LiveTarget):
            for item in rule.target.plan.inputs:
                if isinstance(item, LiveTable):
                    ctx.authorize(item.resource, live=True)
        else:
            ctx.authorize(rule.target.dataset_id)
        raise TaskFailure("alert_observation_failed") from None


def publish_pipeline(ctx):
    from .pipeline import run_pipeline

    payload = ctx.job["payload"]
    try:
        result = run_pipeline(
            ctx.settings,
            payload["dataset"],
            payload.get("start"),
            payload.get("end"),
            bool(payload.get("force")),
            before_commit=ctx.guard,
            task_key=ctx.job["job_id"],
        )
    except BackendUnavailable:
        raise
    except DataAgentError:
        ctx.guard()
        raise TaskFailure("pipeline_failed") from None
    return {
        key: result[key]
        for key in ("status", "snapshot_id", "run_id", "new_batches")
        if key in result
    }


def sync_metadata(ctx):
    from .metadata_sync import MetadataStore, configured

    payload = ctx.job["payload"]
    current = configured(ctx.settings).get(payload["source"])
    if current is None or fingerprint(current) != payload["signature"]:
        raise TaskFailure("metadata_config_changed", state="blocked")
    results = MetadataStore(ctx.settings).sync(
        force=True,
        source_name=payload["source"],
        discover=bool(payload.get("discover")),
        before_commit=ctx.guard,
    )
    if not results or any(row["status"] != "succeeded" for row in results):
        raise TaskFailure("metadata_sync_failed")
    return {"source": payload["source"], "assets": results[0]["assets"]}


def feedback(ctx):
    from .feedback import FeedbackStore

    return {"generated": FeedbackStore(ctx.settings).run_due(before_commit=ctx.guard)}


def expire_approvals(ctx):
    from .query_reviews import QueryReviews
    from .skill_runtime import SkillService

    return {
        "expired_skills": SkillService(ctx.settings).expire_approvals(before_commit=ctx.guard),
        "expired_queries": QueryReviews(ctx.settings).expire(before_commit=ctx.guard),
    }
