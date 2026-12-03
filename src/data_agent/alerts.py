import json
from datetime import datetime, timedelta, timezone
from math import isfinite
from statistics import mean, stdev
from typing import Annotated, Literal

from filelock import Timeout
from pydantic import BaseModel, ConfigDict, Field, model_validator

from .access import PolicyStore, source_stamps
from .analysis import resolve_result
from .catalog import Catalog
from .common import DataAgentError, digest, dumps, now, uid
from .federation import FederationPlan, FederationService, LiveTable
from .postgres_store import workspace_lock
from .query import QueryService, validate_sql
from .reporting import utc_now


class SnapshotTarget(BaseModel):
    model_config = ConfigDict(extra="forbid")
    kind: Literal["snapshot"]
    dataset_id: str = Field(min_length=1, max_length=64)
    sql: str = Field(min_length=1, max_length=12000)


class LiveTarget(BaseModel):
    model_config = ConfigDict(extra="forbid")
    kind: Literal["live"]
    plan: FederationPlan


class AlertRule(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    title: str = Field(min_length=1, max_length=100)
    target: Annotated[SnapshotTarget | LiveTarget, Field(discriminator="kind")]
    mode: Literal["above", "below", "deviation"]
    threshold: float
    minimum_delta: float = Field(default=0, ge=0)
    interval_minutes: int = Field(default=5, ge=1, le=1440)

    @model_validator(mode="after")
    def validate_threshold(self):
        if self.mode == "deviation" and self.threshold <= 0:
            raise ValueError("偏离倍数必须大于零。")
        return self


def scalar_value(result):
    if result["truncated"] or len(result["rows"]) != 1 or len(result["columns"]) != 1:
        raise DataAgentError("告警查询须返回单行单列数值。")
    value = result["rows"][0][result["columns"][0]]
    try:
        if isinstance(value, bool):
            raise ValueError
        number = float(value)
        if not isfinite(number) or abs(number) > 1e150:
            raise ValueError
    except (ValueError, TypeError, OverflowError):
        raise DataAgentError("告警查询未返回有效数值。") from None
    return number


def breach(rule, value, baseline):
    if rule.mode == "above":
        return value > rule.threshold
    if rule.mode == "below":
        return value < rule.threshold
    if len(baseline) < 6:
        return None
    difference = abs(value - mean(baseline))
    return difference > rule.minimum_delta and difference > rule.threshold * stdev(baseline)


class AlertService:
    def __init__(self, settings):
        self.settings = settings
        self.catalog = Catalog(settings)
        self.policies = PolicyStore(self.catalog)

    def create(self, rule, first_run=None):
        target = rule.target
        if isinstance(target, SnapshotTarget):
            snapshot = self.catalog.latest(target.dataset_id)
            if not snapshot:
                raise DataAgentError("告警数据集还没有发布快照。")
            if snapshot["metric_version"] == "managed_v1":
                self.policies.authorize(target.dataset_id)
                validate_sql(target.sql, ("asset_data",))
            else:
                validate_sql(target.sql)
        else:
            for item in target.plan.inputs:
                if isinstance(item, LiveTable):
                    self.policies.authorize(item.resource, live=True)
                else:
                    resolve_result(self.settings, item.result_id)
            validate_sql(
                target.plan.sql, [f"input_{i}" for i in range(1, len(target.plan.inputs) + 1)]
            )
        first_run = first_run or utc_now()
        if first_run.tzinfo is None:
            raise DataAgentError("告警计划时间需要时区。")
        rule_id = uid("alert_rule")
        self.catalog.execute(
            "INSERT INTO alert_rules VALUES (?,?,?,?,?,?,TRUE,'normal',NULL,NULL,NULL)",
            [
                rule_id,
                self.settings.actor,
                rule.title,
                rule.model_dump_json(),
                rule.interval_minutes,
                first_run.astimezone(timezone.utc).isoformat(),
            ],
        )
        self.catalog.event("create_alert_rule", rule_id)
        return rule_id

    def rules(self):
        rows = self.catalog.select(
            """SELECT rule_id,title,enabled,state,next_run,last_status,last_value,access_json
               FROM alert_rules WHERE actor=? ORDER BY next_run LIMIT 100""",
            [self.settings.actor],
        )
        for row in rows:
            try:
                self.policies.check(json.loads(row.pop("access_json") or "[]"))
            except DataAgentError:
                row.update(state="unavailable", last_value=None)
        return rows

    def set_enabled(self, rule_id, enabled):
        self.catalog.execute(
            "UPDATE alert_rules SET enabled=? WHERE rule_id=? AND actor=?",
            [enabled, rule_id, self.settings.actor],
        )

    def inbox(self):
        rows = self.catalog.select(
            """SELECT * FROM alert_events WHERE actor=? ORDER BY created_at DESC LIMIT 100""",
            [self.settings.actor],
        )
        visible = []
        for row in rows:
            try:
                self.policies.check(json.loads(row.pop("access_json")))
            except DataAgentError:
                continue
            visible.append(row)
        return visible

    def acknowledge(self, alert_id):
        if not any(row["alert_id"] == alert_id for row in self.inbox()):
            raise DataAgentError("当前账号无法查看此告警。")
        self.catalog.execute(
            """UPDATE alert_events SET acknowledged_at=?
               WHERE alert_id=? AND actor=? AND acknowledged_at IS NULL""",
            [now(), alert_id, self.settings.actor],
        )

    def run_due(self, instant=None, *, owner_resolver=None):
        instant = instant or utc_now()
        if instant.tzinfo is None:
            raise DataAgentError("调度时间需要时区。")
        instant = instant.astimezone(timezone.utc)
        try:
            with workspace_lock(self.settings,".alert-worker.lock",timeout=0):
                sql = "SELECT * FROM alert_rules WHERE enabled AND next_run<=?"
                args = [instant.isoformat()]
                if owner_resolver is None:
                    sql += " AND actor=?"
                    args.append(self.settings.actor)
                due = self.catalog.select(sql + " ORDER BY next_run LIMIT 10", args)
                return [self._run(row, instant, owner_resolver) for row in due]
        except Timeout:
            return []

    def _observe(self, settings, rule):
        target = rule.target
        if isinstance(target, SnapshotTarget):
            query = QueryService(settings).execute(dataset_id=target.dataset_id, sql=target.sql)
            if query["status"] != "succeeded":
                raise DataAgentError("监测查询失败。")
            result = resolve_result(settings, query["query_id"])
        else:
            result = FederationService(settings).execute(target.plan)
        stamps = source_stamps(result["source"])
        PolicyStore(Catalog(settings)).check(stamps)
        return scalar_value(result), dumps(stamps)

    def _run(self, job, instant, owner_resolver, *, durable=False, before_commit=None, task_key=None):
        rule_id, slot = job["rule_id"], job["next_run"]
        interval = timedelta(minutes=job["interval_minutes"])
        planned = datetime.fromisoformat(slot)
        next_run = (planned + interval * ((instant - planned) // interval + 1)).isoformat()
        try:
            owner = owner_resolver(job["actor"]) if owner_resolver else self.settings
            if not owner or owner.home != self.settings.home or owner.actor != job["actor"]:
                raise DataAgentError("规则创建者已无法访问工作区。")
            rule = AlertRule.model_validate_json(job["definition_json"])
            value, access_json = self._observe(owner, rule)
        except (DataAgentError, OSError, TypeError, ValueError) as exc:
            if durable:
                raise
            self.catalog.execute(
                "UPDATE alert_rules SET next_run=?,last_status='failed',last_value=NULL WHERE rule_id=?",
                [next_run, rule_id],
            )
            self.catalog.event("alert_check_failed", rule_id, {"error_type": type(exc).__name__})
            return {"rule_id": rule_id, "status": "failed"}
        baseline = (
            self.catalog.select(
                """SELECT value FROM alert_samples WHERE rule_id=? AND access_json=? AND baseline
               ORDER BY slot DESC LIMIT 20""",
                [rule_id, access_json],
            )
            if rule.mode == "deviation"
            else []
        )
        alerting = breach(rule, value, [sample["value"] for sample in baseline])
        previous = job["state"] if job["access_json"] == access_json else "normal"
        state = "firing" if alerting else "normal"
        status = "warming_up" if alerting is None else state
        event = None
        with self.catalog.connect() as ledger:
            ledger.execute("BEGIN")
            if not ledger.execute(
                "SELECT 1 FROM alert_rules WHERE rule_id=? AND next_run=? AND enabled",
                [rule_id, slot],
            ).fetchone():
                ledger.execute("ROLLBACK")
                return {"rule_id": rule_id, "status": "paused"}
            ledger.execute(
                "INSERT INTO alert_samples VALUES (?,?,?,?,?) ON CONFLICT DO NOTHING",
                [rule_id, slot, value, access_json, not alerting],
            )
            if state != previous:
                event = "triggered" if alerting else "recovered"
                alert_id = "alert_" + digest(f"{rule_id}/{slot}/{event}".encode())[:20]
                message = f"{rule.title} · {'触发' if alerting else '恢复'} · 观测值 {value:.8g}"
                ledger.execute(
                    "INSERT INTO alert_events VALUES (?,?,?,?,?,?,?,?,NULL) ON CONFLICT DO NOTHING",
                    [
                        alert_id,
                        rule_id,
                        job["actor"],
                        instant.isoformat(),
                        event,
                        value,
                        message,
                        access_json,
                    ],
                )
                self.catalog.event("alert_" + event, rule_id, connection=ledger)
            ledger.execute(
                """UPDATE alert_rules SET next_run=?,state=?,last_status=?,last_value=?,access_json=?
                   WHERE rule_id=?""",
                [next_run, state, status, value, access_json, rule_id],
            )
            if before_commit:
                before_commit()
            if task_key:
                from .task_effects import completed
                completed(ledger, task_key, "alert", {"rule_id": rule_id, "status": status, "event": event})
            ledger.execute("COMMIT")
        return {"rule_id": rule_id, "status": status, "event": event}
