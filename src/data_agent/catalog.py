import json
from contextlib import contextmanager

import duckdb
from filelock import FileLock

from .common import DataAgentError, dumps, now
from .config import Settings
from .latency import measure, timed

DDL = """
CREATE TABLE IF NOT EXISTS batches (
 batch_id VARCHAR PRIMARY KEY, dataset_id VARCHAR NOT NULL, source_kind VARCHAR NOT NULL,
 start_date VARCHAR NOT NULL, end_date VARCHAR NOT NULL, prepared_at VARCHAR NOT NULL,
 manifest_json VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS runs (
 run_id VARCHAR PRIMARY KEY, dataset_id VARCHAR NOT NULL, status VARCHAR NOT NULL,
 started_at VARCHAR NOT NULL, ended_at VARCHAR, snapshot_id VARCHAR,
 input_batches_json VARCHAR NOT NULL, new_batches_json VARCHAR NOT NULL,
 quality_json VARCHAR NOT NULL, error VARCHAR);
CREATE TABLE IF NOT EXISTS snapshots (
 snapshot_id VARCHAR PRIMARY KEY, dataset_id VARCHAR NOT NULL, run_id VARCHAR NOT NULL,
 relative_path VARCHAR NOT NULL, created_at VARCHAR NOT NULL, manifest_json VARCHAR NOT NULL,
 metric_version VARCHAR NOT NULL, row_counts_json VARCHAR NOT NULL,
 quality_json VARCHAR NOT NULL, code_version VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS queries (
 query_id VARCHAR PRIMARY KEY, dataset_id VARCHAR NOT NULL, snapshot_id VARCHAR NOT NULL,
 created_at VARCHAR NOT NULL, sql VARCHAR NOT NULL, normalized_sql VARCHAR,
 status VARCHAR NOT NULL, duration_ms DOUBLE NOT NULL, columns_json VARCHAR NOT NULL,
 rows_json VARCHAR NOT NULL, lineage_json VARCHAR NOT NULL, context_json VARCHAR NOT NULL,
 truncated BOOLEAN NOT NULL, error VARCHAR);
CREATE TABLE IF NOT EXISTS agent_runs (
 agent_run_id VARCHAR PRIMARY KEY, created_at VARCHAR NOT NULL, dataset_id VARCHAR NOT NULL,
 model VARCHAR NOT NULL, mode VARCHAR NOT NULL, question VARCHAR NOT NULL, status VARCHAR NOT NULL,
 result_json VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS conversations (
 conversation_id VARCHAR PRIMARY KEY, dataset_id VARCHAR NOT NULL, title VARCHAR NOT NULL,
 created_at VARCHAR NOT NULL, updated_at VARCHAR NOT NULL, revision INTEGER NOT NULL,
 status VARCHAR NOT NULL, state_json VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS conversation_turns (
 turn_id VARCHAR PRIMARY KEY, conversation_id VARCHAR NOT NULL, created_at VARCHAR NOT NULL,
 finished_at VARCHAR, question VARCHAR NOT NULL, status VARCHAR NOT NULL,
 state_before_json VARCHAR NOT NULL, state_after_json VARCHAR,
 result_json VARCHAR);
CREATE TABLE IF NOT EXISTS api_skills (
 skill_id VARCHAR PRIMARY KEY, definition_json VARCHAR NOT NULL,
 enabled BOOLEAN NOT NULL, updated_at VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS skill_sessions (
 session_id VARCHAR PRIMARY KEY, dataset_id VARCHAR NOT NULL, snapshot_id VARCHAR,
 created_at VARCHAR NOT NULL, chart VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS skill_runs (
 trace_id VARCHAR PRIMARY KEY, session_id VARCHAR NOT NULL, created_at VARCHAR NOT NULL,
 actor VARCHAR NOT NULL, question VARCHAR NOT NULL, skill_id VARCHAR, status VARCHAR NOT NULL,
 request_json VARCHAR, result_json VARCHAR, message VARCHAR NOT NULL, duration_ms DOUBLE,
 decision VARCHAR, decided_at VARCHAR, finished_at VARCHAR);
CREATE TABLE IF NOT EXISTS model_token_ledger (
 request_id VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, day VARCHAR NOT NULL,
 reserved INTEGER NOT NULL, observed INTEGER);
CREATE TABLE IF NOT EXISTS query_execution (
 query_id VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, day VARCHAR NOT NULL,
 cache_key VARCHAR, reused_query_id VARCHAR, estimated_rows BIGINT, plan_json VARCHAR);
CREATE TABLE IF NOT EXISTS query_reviews (
 request_id VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, expires_at VARCHAR NOT NULL,
 status VARCHAR NOT NULL, reviewer VARCHAR, result_id VARCHAR);
CREATE TABLE IF NOT EXISTS feedback_reports (
 actor VARCHAR NOT NULL, week_start VARCHAR NOT NULL, created_at VARCHAR NOT NULL,
 summary_json VARCHAR NOT NULL, PRIMARY KEY(actor,week_start));
CREATE TABLE IF NOT EXISTS query_plan_charges (
 query_id VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, day VARCHAR NOT NULL,
 scan_rows BIGINT NOT NULL, estimated_micros HUGEINT NOT NULL);
CREATE TABLE IF NOT EXISTS query_cpu_usage (
 query_id VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, day VARCHAR NOT NULL,
 reserved_ms BIGINT NOT NULL, actual_ms BIGINT, status VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS activity_events (
 event_id VARCHAR PRIMARY KEY, created_at VARCHAR NOT NULL, actor VARCHAR NOT NULL,
 action VARCHAR NOT NULL, subject VARCHAR NOT NULL, details_json VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS reports (
 report_id VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, created_at VARCHAR NOT NULL,
 title VARCHAR NOT NULL, template VARCHAR NOT NULL, references_json VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS personal_dashboards (
 dashboard_id VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, title VARCHAR NOT NULL,
 queries_json VARCHAR NOT NULL, columns INTEGER NOT NULL, updated_at VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS board_views (
 view_id VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, title VARCHAR NOT NULL,
 query_id VARCHAR NOT NULL, dimension VARCHAR NOT NULL, group_value VARCHAR,
 created_at VARCHAR NOT NULL, shared BOOLEAN NOT NULL);
CREATE TABLE IF NOT EXISTS metadata_entries (
 source VARCHAR NOT NULL, asset_id VARCHAR NOT NULL, dataset_id VARCHAR NOT NULL,
 content_json VARCHAR NOT NULL, synced_at VARCHAR NOT NULL, PRIMARY KEY(source,asset_id));
CREATE TABLE IF NOT EXISTS metadata_sync (
 source VARCHAR PRIMARY KEY, attempted_at VARCHAR NOT NULL, status VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS report_options (
 report_id VARCHAR PRIMARY KEY, locale VARCHAR NOT NULL, tone VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS report_templates (
 template_id VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, title VARCHAR NOT NULL,
 content VARCHAR NOT NULL, created_at VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS report_schedules (
 schedule_id VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, title VARCHAR NOT NULL,
 dataset_id VARCHAR NOT NULL, sql VARCHAR NOT NULL, interval_hours INTEGER NOT NULL,
 next_run VARCHAR NOT NULL, enabled BOOLEAN NOT NULL, last_status VARCHAR, last_report_id VARCHAR);
CREATE TABLE IF NOT EXISTS report_schedule_options (
 schedule_id VARCHAR PRIMARY KEY, frequency VARCHAR NOT NULL, anchor_day INTEGER NOT NULL,
 alert_rule VARCHAR, channel VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS report_schedule_alerts (
 schedule_id VARCHAR NOT NULL, alert_id VARCHAR NOT NULL, PRIMARY KEY(schedule_id,alert_id));
CREATE TABLE IF NOT EXISTS report_deliveries (
 report_id VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, title VARCHAR NOT NULL, channel VARCHAR NOT NULL,
 status VARCHAR NOT NULL, created_at VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS result_feedback (
 actor VARCHAR NOT NULL, result_id VARCHAR NOT NULL, rating INTEGER, favorite BOOLEAN NOT NULL,
 note VARCHAR NOT NULL, updated_at VARCHAR NOT NULL, PRIMARY KEY (actor,result_id));
CREATE TABLE IF NOT EXISTS feedback_details (
 actor VARCHAR NOT NULL, result_id VARCHAR NOT NULL, error_type VARCHAR,
 correction VARCHAR NOT NULL, tags_json VARCHAR NOT NULL, use_example BOOLEAN NOT NULL,
 PRIMARY KEY(actor,result_id));
CREATE TABLE IF NOT EXISTS semantic_versions (
 revision VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, model_json VARCHAR NOT NULL,
 concepts_json VARCHAR NOT NULL, relations_json VARCHAR NOT NULL, created_at VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS semantic_release (
 singleton BOOLEAN PRIMARY KEY, stable VARCHAR NOT NULL, canary VARCHAR NOT NULL,
 percent INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS governed_semantic_versions (
 revision VARCHAR PRIMARY KEY, dataset_id VARCHAR NOT NULL, parent VARCHAR, actor VARCHAR NOT NULL,
 document_json VARCHAR NOT NULL, created_at VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS governed_semantic_release (
 dataset_id VARCHAR PRIMARY KEY, stable VARCHAR, canary VARCHAR, percent INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS approval_notifications (
 notification_id VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, kind VARCHAR NOT NULL,
 subject VARCHAR NOT NULL, created_at VARCHAR NOT NULL, message VARCHAR NOT NULL, read_at VARCHAR);
CREATE TABLE IF NOT EXISTS temporary_grants (
 actor VARCHAR NOT NULL, capability VARCHAR NOT NULL, granted_by VARCHAR NOT NULL,
 expires_at VARCHAR NOT NULL, PRIMARY KEY(actor,capability));
CREATE TABLE IF NOT EXISTS skill_cache (
 cache_key VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, trace_id VARCHAR NOT NULL,
 expires_at VARCHAR NOT NULL, result_json VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS workflows (
 workflow_id VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, title VARCHAR NOT NULL,
 created_at VARCHAR NOT NULL, status VARCHAR NOT NULL, definition_json VARCHAR NOT NULL,
 state_json VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS resource_policies (
 resource VARCHAR PRIMARY KEY, revision VARCHAR NOT NULL, grants_json VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS federated_runs (
 run_id VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, created_at VARCHAR NOT NULL,
 access_json VARCHAR NOT NULL, result_json VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS series_runs (
 run_id VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, created_at VARCHAR NOT NULL,
 source_json VARCHAR NOT NULL, result_json VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS association_runs (
 run_id VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, created_at VARCHAR NOT NULL,
 source_json VARCHAR NOT NULL, result_json VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS contribution_runs (
 run_id VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, created_at VARCHAR NOT NULL,
 source_json VARCHAR NOT NULL, result_json VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS investigation_runs (
 run_id VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, created_at VARCHAR NOT NULL,
 updated_at VARCHAR NOT NULL, status VARCHAR NOT NULL, state_json VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS investigation_rule_versions (
 dataset_id VARCHAR NOT NULL, profile_id VARCHAR NOT NULL, revision VARCHAR NOT NULL,
 actor VARCHAR NOT NULL, created_at VARCHAR NOT NULL, document_json VARCHAR NOT NULL,
 PRIMARY KEY(dataset_id,profile_id,revision));
CREATE TABLE IF NOT EXISTS investigation_rule_releases (
 dataset_id VARCHAR NOT NULL, profile_id VARCHAR NOT NULL, revision VARCHAR NOT NULL,
 PRIMARY KEY(dataset_id,profile_id));
CREATE TABLE IF NOT EXISTS alert_rules (
 rule_id VARCHAR PRIMARY KEY, actor VARCHAR NOT NULL, title VARCHAR NOT NULL,
 definition_json VARCHAR NOT NULL, interval_minutes INTEGER NOT NULL,
 next_run VARCHAR NOT NULL, enabled BOOLEAN NOT NULL, state VARCHAR NOT NULL,
 last_status VARCHAR, last_value DOUBLE, access_json VARCHAR);
CREATE TABLE IF NOT EXISTS alert_samples (
 rule_id VARCHAR NOT NULL, slot VARCHAR NOT NULL, value DOUBLE NOT NULL,
 access_json VARCHAR NOT NULL, baseline BOOLEAN NOT NULL, PRIMARY KEY(rule_id,slot));
CREATE TABLE IF NOT EXISTS alert_events (
 alert_id VARCHAR PRIMARY KEY, rule_id VARCHAR NOT NULL, actor VARCHAR NOT NULL,
 created_at VARCHAR NOT NULL, kind VARCHAR NOT NULL, value DOUBLE NOT NULL,
 message VARCHAR NOT NULL, access_json VARCHAR NOT NULL, acknowledged_at VARCHAR);
"""


def records(cursor):
    columns = [c[0] for c in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


class Catalog:
    """Short, serialized catalog transactions; analytical queries use separate immutable files."""

    @timed("catalog.initialize")
    def __init__(self, settings: Settings):
        self.settings = settings
        settings.initialize()
        from .catalog_sessions import active_for
        self.lock = FileLock(str(settings.home / ".catalog.lock"), timeout=30)
        if active_for(settings) is not None:
            return
        from .postgres_store import control_enabled
        if control_enabled(settings):
            marker = settings.home / ".catalog-postgres.json"
            if marker.exists():
                import hashlib

                from .postgres_store import schema_name
                target = json.loads(marker.read_text(encoding="utf-8"))
                if target.get("dsn_sha256") != hashlib.sha256(settings.postgres_dsn.encode()).hexdigest() or target.get("schema") != schema_name(settings):
                    raise DataAgentError("控制库连接与迁移标记不匹配；拒绝连接错误目标。")
            from .object_access import migrate
            from .postgres_store import initialize_catalog
            from .task_effects import DDL as TASK_DDL
            initialize_catalog(settings, DDL + TASK_DDL, migrate)
            self.lock = None
            return
        if (settings.home/".catalog-postgres.json").exists():
            raise DataAgentError("控制库已迁移到 PostgreSQL，禁止回退到旧 DuckDB 写入；请使用迁移后的配置。")
        if (settings.home/".ha-migrated.json").exists():
            raise DataAgentError("此工作区已迁移到共享后端，请使用共享配置连接；本机目录已冻结。")
        with self.connect() as con:
            con.execute(DDL)
            from .task_effects import DDL as TASK_DDL
            con.execute(TASK_DDL)
            from .object_access import migrate
            migrate(con, settings)

    @contextmanager
    def connect(self):
        from .catalog_sessions import active_for
        from .postgres_store import check_locks, connect, control_enabled

        shared = control_enabled(self.settings)
        if shared:
            check_locks()
        active = active_for(self.settings)
        if active is not None:
            yield active.connection
            return
        if shared:
            with connect(self.settings) as connection:
                yield connection
            return
        if (self.settings.home/".ha-migrated.json").exists() or (self.settings.home/".catalog-postgres.json").exists():
            raise DataAgentError("工作区控制库已迁移，本机目录禁止继续写入。")
        with measure("catalog.lock_wait"):
            self.lock.acquire(poll_interval=0.005)
        try:
            with measure("catalog.open"):
                con = duckdb.connect(str(self.settings.catalog_path))
            try:
                with measure("catalog.hold"):
                    yield con
            finally:
                with measure("catalog.close"):
                    con.close()
        finally:
            self.lock.release()

    def session(self):
        from .catalog_sessions import catalog_render

        return catalog_render(self)

    def select(self, sql, parameters=None):
        with self.connect() as con:
            return records(con.execute(sql, parameters or []))

    def execute(self, sql, parameters=None):
        with self.connect() as con:
            con.execute(sql, parameters or [])

    def event(self, action, subject, details=None, *, connection=None):
        from .common import uid

        sql = "INSERT INTO activity_events VALUES (?,?,?,?,?,?)"
        args = [uid("event"), now(), self.settings.actor, action, subject, dumps(details or {})]
        if connection is not None:
            connection.execute(sql, args)
        else:
            self.execute(sql, args)

    def latest(self, dataset_id="olist"):
        rows = self.select(
            "SELECT * FROM snapshots WHERE dataset_id=? ORDER BY created_at DESC LIMIT 1",
            [dataset_id],
        )
        return rows[0] if rows else None

    def snapshot(self, snapshot_id):
        rows = self.select("SELECT * FROM snapshots WHERE snapshot_id=?", [snapshot_id])
        if not rows:
            raise ValueError("快照不存在。")
        return rows[0]

    def snapshots(self, dataset_id="olist"):
        return self.select(
            "SELECT * FROM snapshots WHERE dataset_id=? ORDER BY created_at DESC", [dataset_id]
        )

    def batches(self, dataset_id="olist"):
        return self.select(
            "SELECT * FROM batches WHERE dataset_id=? ORDER BY prepared_at,batch_id", [dataset_id]
        )

    def status(self, dataset_id="olist"):
        latest = self.latest(dataset_id)
        batches = self.batches(dataset_id)
        published = set(json.loads(latest["manifest_json"])["batch_ids"]) if latest else set()
        periods = {}
        for b in batches:
            key = b["start_date"][:7]
            periods.setdefault(key, {"registered": 0, "published": 0})
            periods[key]["registered"] += 1
            periods[key]["published"] += b["batch_id"] in published
        return {
            "dataset_id": dataset_id,
            "source_kind": batches[0]["source_kind"] if batches else None,
            "registered_batches": len(batches),
            "published_batches": len(published),
            "pending_batches": [b["batch_id"] for b in batches if b["batch_id"] not in published],
            "coverage_start": min(
                (b["start_date"] for b in batches if b["batch_id"] in published), default=None
            ),
            "coverage_end": max(
                (b["end_date"] for b in batches if b["batch_id"] in published), default=None
            ),
            "periods": periods,
            "latest_snapshot": latest,
            "coverage_note": "覆盖指已登记批次；无法证明未提供的数据不存在。历史最终快照回放，不是实时 CDC。",
        }

    def log_agent(self, result):
        self.execute(
            "INSERT INTO agent_runs VALUES (?,?,?,?,?,?,?,?)",
            [
                result["agent_run_id"],
                now(),
                result["dataset_id"],
                result["model"],
                result["mode"],
                result["question"],
                result["status"],
                dumps(result),
            ],
        )
