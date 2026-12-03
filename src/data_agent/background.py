"""Validate submissions and turn due schedules/outbox intents into durable tasks."""

from datetime import datetime, timezone

from .catalog import Catalog
from .common import DataAgentError, digest, dumps, now, uid
from .identity import require_role
from .metadata_sync import configured
from .report_delivery import channels
from .task_queue import TaskQueue

MAINTENANCE = {"metadata", "feedback", "approval_expiry"}


def fingerprint(value):
    return digest(dumps(value).encode())


def channel_config(settings, channel):
    if channel == "in_app":
        return {"kind": "in_app"}
    item = channels(settings).get(channel)
    if item is None:
        raise DataAgentError("当前报告渠道已停用。")
    return item


def report_signature(settings, row):
    return fingerprint(
        {
            key: row.get(key)
            for key in (
                "actor",
                "title",
                "dataset_id",
                "sql",
                "interval_hours",
                "frequency",
                "anchor_day",
                "alert_rule",
                "channel",
            )
        }
        | {"destination": fingerprint(channel_config(settings, row.get("channel") or "in_app"))}
    )


def alert_signature(row):
    return fingerprint({key: row[key] for key in ("actor", "definition_json", "interval_minutes")})


def due_reports(catalog, instant, *, all_owners=False):
    return catalog.select(
        """SELECT s.*,o.frequency,o.anchor_day,o.channel,o.alert_rule,e.alert_id,e.access_json
        FROM report_schedules s LEFT JOIN report_schedule_options o USING(schedule_id)
        LEFT JOIN LATERAL (
          SELECT alert_id,access_json FROM alert_events e WHERE e.rule_id=o.alert_rule AND e.actor=s.actor
          AND e.kind='triggered' AND e.created_at BETWEEN s.next_run AND ?
          AND NOT EXISTS (SELECT 1 FROM report_schedule_alerts a WHERE a.schedule_id=s.schedule_id AND a.alert_id=e.alert_id)
          ORDER BY e.created_at,alert_id LIMIT 1
        ) e ON TRUE WHERE s.enabled AND s.next_run<=? AND (o.alert_rule IS NULL OR e.alert_id IS NOT NULL)
        AND (? OR s.actor=?) ORDER BY s.next_run LIMIT 100""",
        [instant.isoformat(), instant.isoformat(), all_owners, catalog.settings.actor],
    )


class BackgroundTasks:
    def __init__(self, settings):
        self.settings = settings
        self.catalog, self.queue = Catalog(settings), TaskQueue(settings)

    def submit_investigation(self, run_id, *, retry_failed=False, timeout=None, max_attempts=3):
        from .investigation_tasks import InvestigationTasks

        return InvestigationTasks(self.settings).submit(
            run_id, retry_failed=retry_failed, timeout=timeout, max_attempts=max_attempts
        )

    def submit_pipeline(self, dataset, start=None, end=None, *, force=False):
        from datetime import date

        from .ingestion import dataset_name

        require_role(self.settings, "admin")
        dataset = dataset_name(dataset)
        try:
            if (date.fromisoformat(start) if start else date.min) > (
                date.fromisoformat(end) if end else date.max
            ):
                raise ValueError
        except (ValueError, TypeError):
            raise DataAgentError("流水线日期范围无效。") from None
        if not self.catalog.batches(dataset):
            raise DataAgentError("数据集尚未登记批次。")
        payload = {"dataset": dataset, "start": start, "end": end, "force": bool(force)}
        return self.queue.enqueue(
            "pipeline",
            payload,
            uid("pipeline_request"),
            "pipeline:" + dataset,
            timeout=self.settings.task_timeout,
        )

    def submit_metadata(self, source, *, discover=False):
        require_role(self.settings, "admin")
        config = configured(self.settings).get(source)
        if config is None:
            raise DataAgentError("元数据来源不存在。")
        payload = {"source": source, "signature": fingerprint(config), "discover": bool(discover)}
        return self.queue.enqueue(
            "metadata",
            payload,
            uid("metadata_request"),
            "metadata:" + source,
            timeout=self.settings.task_timeout,
        )

    def plan(self, instant=None, *, kinds=None, all_owners=False, maintenance=False):
        instant = instant or datetime.now(timezone.utc)
        if instant.tzinfo is None:
            raise DataAgentError("任务调度时间需要时区。")
        instant = instant.astimezone(timezone.utc)
        kinds = set(kinds or ("report", "report_delivery", "alert", *MAINTENANCE))
        if all_owners or maintenance or kinds & {"report", "report_delivery"}:
            require_role(self.settings, "admin")
        results = []
        if "report" in kinds:
            for row in due_reports(self.catalog, instant, all_owners=all_owners):
                try:
                    signature = report_signature(self.settings, row)
                except DataAgentError:
                    # Still create an inspectable blocked task for a removed channel.
                    signature = "unavailable"
                payload = {
                    "schedule_id": row["schedule_id"],
                    "slot": row["next_run"],
                    "alert_id": row["alert_id"],
                    "asof": instant.isoformat(),
                    "signature": signature,
                }
                key = (
                    f"report:{row['schedule_id']}:{row['alert_id'] or row['next_run']}:{signature}"
                )
                results.append(
                    self.queue.enqueue(
                        "report",
                        payload,
                        key,
                        "report:" + row["schedule_id"],
                        actor=row["actor"],
                        timeout=self.settings.task_timeout,
                    )
                )
        if "alert" in kinds:
            rows = self.catalog.select(
                "SELECT * FROM alert_rules WHERE enabled AND next_run<=? AND (? OR actor=?) ORDER BY next_run LIMIT 100",
                [instant.isoformat(), all_owners, self.settings.actor],
            )
            for row in rows:
                signature = alert_signature(row)
                payload = {
                    "rule_id": row["rule_id"],
                    "slot": row["next_run"],
                    "asof": instant.isoformat(),
                    "signature": signature,
                }
                results.append(
                    self.queue.enqueue(
                        "alert",
                        payload,
                        f"alert:{row['rule_id']}:{row['next_run']}:{signature}",
                        "alert:" + row["rule_id"],
                        actor=row["actor"],
                        timeout=self.settings.task_timeout,
                    )
                )
        if "report_delivery" in kinds:
            self._legacy_deliveries()
            for row in self.catalog.select(
                "SELECT * FROM report_outbox WHERE status NOT IN ('delivered','cancelled') AND (? OR actor=?) ORDER BY updated_at LIMIT 100",
                [all_owners, self.settings.actor],
            ):
                results.append(
                    self.queue.enqueue(
                        "report_delivery",
                        {"report_id": row["report_id"]},
                        row["delivery_key"],
                        "delivery:" + row["report_id"],
                        actor=row["actor"],
                        timeout=min(120, self.settings.task_timeout),
                    )
                )
        if maintenance:
            epoch = int(instant.timestamp())
            if "metadata" in kinds:
                for name, config in configured(self.settings).items():
                    interval = max(60, min(86400, int(config.get("interval_minutes", 60)) * 60))
                    signature = fingerprint(config)
                    payload = {"source": name, "signature": signature, "discover": False}
                    results.append(
                        self.queue.enqueue(
                            "metadata",
                            payload,
                            f"metadata:{name}:{epoch // interval}:{signature}",
                            "metadata:" + name,
                            actor="@system",
                            system=True,
                            timeout=self.settings.task_timeout,
                        )
                    )
            for kind, interval in (("feedback", 900), ("approval_expiry", 30)):
                if kind in kinds:
                    results.append(
                        self.queue.enqueue(
                            kind,
                            {"asof": instant.isoformat()},
                            f"{kind}:{epoch // interval}",
                            kind,
                            actor="@system",
                            system=True,
                            timeout=self.settings.task_timeout,
                        )
                    )
        return list(dict.fromkeys(results))

    def _legacy_deliveries(self):
        # A previous sender may have died after a remote side effect. Do not guess delivery.
        rows = self.catalog.select(
            "SELECT * FROM report_deliveries WHERE status IN ('sending','failed') AND report_id NOT IN (SELECT report_id FROM report_outbox)"
        )
        for row in rows:
            channel = row["channel"]
            try:
                signature = fingerprint(channel_config(self.settings, channel))
            except DataAgentError:
                signature = "unavailable"
            state = "pending" if channel == "in_app" else "unknown"
            with self.catalog.connect() as connection:
                connection.execute(
                    "INSERT INTO report_outbox VALUES (?,?,?,?,?,?,NULL,NULL,?) ON CONFLICT DO NOTHING",
                    [
                        row["report_id"],
                        row["actor"],
                        channel,
                        signature,
                        "delivery:" + row["report_id"],
                        state,
                        now(),
                    ],
                )

    def resolve_delivery(self, job_id, resolution):
        job = self.queue.get(job_id)
        if (
            job["kind"] != "report_delivery"
            or job["state"] != "needs_review"
            or resolution not in ("delivered", "not_sent")
        ):
            raise DataAgentError("请选择待核对的报告投递及明确的接收端核对结果。")
        require_role(self.settings, "admin")
        report_id = job["payload"]["report_id"]
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            state = "delivered" if resolution == "delivered" else "pending"
            connection.execute(
                "UPDATE report_outbox SET status=?,attempt_token=NULL,updated_at=? WHERE report_id=? AND status IN ('unknown','sending')",
                [state, now(), report_id],
            )
            connection.execute(
                "UPDATE report_deliveries SET status=? WHERE report_id=?", [state, report_id]
            )
            self.catalog.event(
                "delivery_reconciled", report_id, {"resolution": resolution}, connection=connection
            )
            connection.execute("COMMIT")
        if resolution == "delivered":
            self.queue.reviewed_success(
                job_id, {"report_id": report_id, "delivery": "operator_confirmed"}
            )
        else:
            self.queue.retry(job_id, reviewed=True)
