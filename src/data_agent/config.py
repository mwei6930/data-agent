import os
from dataclasses import dataclass, field
from pathlib import Path

from dotenv import dotenv_values

PROJECT_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class Settings:
    home: Path
    provider: str = "deepseek"
    model: str = "deepseek-flash"
    model_url: str = "https://api.deepseek.com"
    api_key: str = field(default="", repr=False)
    model_thinking: str = "disabled"
    model_timeout: float = 180
    model_context: int = 8192
    model_max_tokens: int = 2048
    max_calls: int = 8
    max_retries: int = 2
    query_timeout: float = 30
    query_cpu_ms: int = 8000
    query_review_full_scan_rows: int = 100000
    trust_approval: bool = False
    max_rows: int = 500
    query_memory: str = "512MB"
    skill_origins: tuple[str, ...] = ()
    skill_bearers: str = field(default="", repr=False)
    query_daily_limit: int = 1000
    query_max_estimated_rows: int = 2_000_000
    query_review_estimated_rows: int = 0
    query_cache_ttl: int = 300
    query_plan_budgets: str = field(default="", repr=False)
    team_mode: bool = False
    tenant: str = ""
    actor: str = "local-operator"
    role: str = "admin"
    database_configs: str = field(default="", repr=False)
    team_api_configs: str = field(default="", repr=False)
    team_login: str = "password"
    oidc_members: str = field(default="", repr=False)
    report_channels: str = field(default="", repr=False)
    metadata_sources: str = field(default="", repr=False)
    asset_api_sources: str = field(default="", repr=False)
    approval_timeout_hours: int = 24
    mfa_until: float = 0
    model_daily_tokens: int = 0
    model_workspace_daily_tokens: int = 0
    egress_policy: str = field(default="", repr=False)
    control_backend: str = "local"
    storage_backend: str = "local"
    postgres_dsn: str = field(default="", repr=False)
    cluster_id: str = "data-agent"
    node_id: str = "local-node"
    ha_allow_local_plaintext: bool = False
    ha_require_sync_replication: bool = True
    ha_max_artifact_bytes: int = 512 * 1024 * 1024
    backup_dsn: str = field(default="", repr=False)
    backup_key_file: str = field(default="", repr=False)
    log_dir: str = ""
    log_enabled: bool = True
    monitor_token: str = field(default="", repr=False)
    task_timeout: int = 600
    task_lease_seconds: int = 30
    task_poll_seconds: float = 2
    task_shutdown_grace: int = 10

    @classmethod
    def from_env(cls, env_file: Path | None = None):
        env = {**dotenv_values(env_file or PROJECT_ROOT / ".env"), **os.environ}
        postgres_dsn = env.get("DATA_AGENT_POSTGRES_DSN") or ""
        if not postgres_dsn and env.get("DATA_AGENT_POSTGRES_DSN_FILE"):
            postgres_dsn = Path(env["DATA_AGENT_POSTGRES_DSN_FILE"]).read_text(encoding="utf-8").strip()
        return cls(
            log_dir=env.get("DATA_AGENT_LOG_DIR") or "",
            log_enabled=(env.get("DATA_AGENT_LOG_ENABLED") or "true").lower() == "true",
            monitor_token=env.get("DATA_AGENT_MONITOR_TOKEN") or "",
            backup_dsn=env.get("DATA_AGENT_BACKUP_DSN") or "",
            backup_key_file=env.get("DATA_AGENT_BACKUP_KEY_FILE") or "",
            control_backend=env.get("DATA_AGENT_CONTROL_BACKEND") or "local",
            storage_backend=env.get("DATA_AGENT_STORAGE_BACKEND") or "local",
            postgres_dsn=postgres_dsn,
            cluster_id=env.get("DATA_AGENT_CLUSTER_ID") or "data-agent",
            node_id=env.get("DATA_AGENT_NODE_ID") or __import__("socket").gethostname(),
            ha_allow_local_plaintext=(env.get("DATA_AGENT_HA_ALLOW_LOCAL_PLAINTEXT") or "").lower()
            == "true",
            ha_require_sync_replication=(
                env.get("DATA_AGENT_HA_REQUIRE_SYNC_REPLICATION") or "true"
            ).lower()
            == "true",
            ha_max_artifact_bytes=max(
                1024,
                min(
                    2_000_000_000,
                    int(env.get("DATA_AGENT_HA_MAX_ARTIFACT_BYTES", 512 * 1024 * 1024)),
                ),
            ),
            egress_policy=env.get("DATA_AGENT_EGRESS_POLICY") or "",
            task_timeout=max(1, min(7200, int(env.get("DATA_AGENT_TASK_TIMEOUT", 600)))),
            task_lease_seconds=max(3, min(300, int(env.get("DATA_AGENT_TASK_LEASE_SECONDS", 30)))),
            task_poll_seconds=max(0.2, min(60, float(env.get("DATA_AGENT_TASK_POLL_SECONDS", 2)))),
            task_shutdown_grace=max(
                0, min(120, int(env.get("DATA_AGENT_TASK_SHUTDOWN_GRACE", 10)))
            ),
            home=Path(env.get("DATA_AGENT_HOME") or PROJECT_ROOT / "data").resolve(),
            provider=env.get("DATA_AGENT_MODEL_PROVIDER") or "deepseek",
            model=env.get("DATA_AGENT_MODEL") or "deepseek-flash",
            model_url=(env.get("DATA_AGENT_MODEL_URL") or "https://api.deepseek.com").rstrip("/"),
            api_key=env.get("DATA_AGENT_API_KEY") or env.get("DEEPSEEK_API_KEY") or "",
            model_thinking=env.get("DATA_AGENT_MODEL_THINKING") or "disabled",
            model_timeout=float(env.get("DATA_AGENT_MODEL_TIMEOUT", 180)),
            model_context=int(env.get("DATA_AGENT_MODEL_CONTEXT", 8192)),
            model_max_tokens=int(env.get("DATA_AGENT_MODEL_MAX_TOKENS", 2048)),
            model_daily_tokens=max(0, int(env.get("DATA_AGENT_MODEL_DAILY_TOKENS", 0))),
            model_workspace_daily_tokens=max(
                0, int(env.get("DATA_AGENT_MODEL_WORKSPACE_DAILY_TOKENS", 0))
            ),
            max_calls=int(env.get("DATA_AGENT_MAX_CALLS", 8)),
            max_retries=int(env.get("DATA_AGENT_MAX_RETRIES", 2)),
            trust_approval=env.get("DATA_AGENT_TRUST_APPROVAL", "").strip().lower()
            in ("1", "true", "yes"),
            query_timeout=float(env.get("DATA_AGENT_QUERY_TIMEOUT", 30)),
            query_cpu_ms=max(50, min(60000, int(env.get("DATA_AGENT_QUERY_CPU_MS", 8000)))),
            query_review_full_scan_rows=max(
                0, int(env.get("DATA_AGENT_REVIEW_FULL_SCAN_ROWS", 100000))
            ),
            max_rows=int(env.get("DATA_AGENT_QUERY_MAX_ROWS", 500)),
            query_memory=env.get("DATA_AGENT_QUERY_MEMORY", "512MB"),
            skill_origins=tuple(
                origin.strip()
                for origin in (env.get("DATA_AGENT_SKILL_ORIGINS") or "").split(",")
                if origin.strip()
            ),
            skill_bearers=env.get("DATA_AGENT_SKILL_BEARERS") or "",
            query_daily_limit=int(env.get("DATA_AGENT_QUERY_DAILY_LIMIT", 1000)),
            query_max_estimated_rows=int(env.get("DATA_AGENT_QUERY_MAX_ESTIMATED_ROWS", 2_000_000)),
            query_review_estimated_rows=max(0, int(env.get("DATA_AGENT_QUERY_REVIEW_ROWS", 0))),
            query_cache_ttl=int(env.get("DATA_AGENT_QUERY_CACHE_TTL", 300)),
            query_plan_budgets=env.get("DATA_AGENT_QUERY_PLAN_BUDGETS") or "",
            team_mode=(env.get("DATA_AGENT_TEAM_MODE") or "").lower() == "true",
            database_configs=env.get("DATA_AGENT_DATABASES") or "",
            team_api_configs=env.get("DATA_AGENT_TEAM_APIS") or "",
            team_login=(env.get("DATA_AGENT_TEAM_LOGIN") or "password").lower(),
            oidc_members=env.get("DATA_AGENT_OIDC_MEMBERS") or "",
            report_channels=env.get("DATA_AGENT_REPORT_CHANNELS") or "",
            metadata_sources=env.get("DATA_AGENT_METADATA_SOURCES") or "",
            asset_api_sources=env.get("DATA_AGENT_ASSET_APIS") or "",
            approval_timeout_hours=max(
                1, min(168, int(env.get("DATA_AGENT_APPROVAL_TIMEOUT_HOURS", 24)))
            ),
        )

    def initialize(self):
        for name in ("raw", "batches", "snapshots", "downloads", "reports"):
            (self.home / name).mkdir(parents=True, exist_ok=True)

    @property
    def catalog_path(self):
        return self.home / "catalog.duckdb"
