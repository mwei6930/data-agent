import sys
from pathlib import Path

import typer

from .agent import AgentRunner
from .assets import AssetPolicy, AssetService
from .catalog import Catalog
from .common import DataAgentError, dumps
from .config import Settings
from .conversation import ConversationService
from .evaluation import evaluate
from .identity import ROLES, Accounts
from .ingestion import create_demo_source, fetch_olist
from .ingestion import prepare as prepare_batches
from .lineage import get_lineage
from .model import ModelClient
from .pipeline import run_pipeline, verify_snapshot
from .query import QueryService
from .semantic import load_catalog

app = typer.Typer(
    no_args_is_help=True, help="Data Agent — governed domains, immutable snapshots and auditable analysis"
)


def emit(value):
    typer.echo(dumps(value))


@app.command("investigation-rules-publish")
def investigation_rules_publish(profile: Path):
    """Validate and publish an immutable declarative investigation profile."""
    from .investigation_rules import RuleStore, load_profile

    definition = load_profile(profile)
    revision = RuleStore(Settings.from_env()).publish(definition)
    emit({"dataset_id":definition.dataset_id,"profile_id":definition.profile_id,"revision":revision})


@app.command("investigation-rules-list")
def investigation_rules_list(dataset: str = "olist"):
    from .investigation_rules import RuleStore

    emit(RuleStore(Settings.from_env()).available(dataset))


@app.command("investigate")
def investigate(spec_file: Path, dataset: str = "olist", snapshot: str | None = None,
                timeout: int | None = None, max_attempts: int = 3):
    """Submit a durable metric-change investigation without waiting for queries."""
    from .investigation_tasks import InvestigationTasks
    from .investigations import InvestigationService, InvestigationSpec

    if spec_file.stat().st_size > 16_000:
        raise typer.BadParameter("调查配置超过 16 KB。")
    spec = InvestigationSpec.model_validate_json(spec_file.read_text(encoding="utf-8-sig"))
    settings = Settings.from_env()
    service = InvestigationService(settings)
    record = service.start(dataset, spec, snapshot_id=snapshot)
    tasks = InvestigationTasks(settings)
    tasks.submit(record["run_id"], timeout=timeout, max_attempts=max_attempts)
    emit(tasks.status(record["run_id"]))


@app.command("investigation-resume")
def investigation_resume(run_id: str, retry_failed: bool = False, timeout: int | None = None,
                         max_attempts: int = 3):
    from .investigation_tasks import InvestigationTasks

    tasks = InvestigationTasks(Settings.from_env())
    tasks.submit(run_id, retry_failed=retry_failed, timeout=timeout, max_attempts=max_attempts)
    emit(tasks.status(run_id))


@app.command("investigation-get")
def investigation_get(run_id: str):
    from .investigation_tasks import InvestigationTasks

    emit(InvestigationTasks(Settings.from_env()).status(run_id))


@app.command("investigation-cancel")
def investigation_cancel(run_id: str):
    from .investigation_tasks import InvestigationTasks

    tasks = InvestigationTasks(Settings.from_env())
    tasks.cancel(run_id)
    emit(tasks.status(run_id))


@app.command("domain-install")
def domain_install(profile: Path, source_root: Path):
    """Install a local, hash-verified business domain without changing the Olist dataset."""
    from .domain_packages import install_package, load_package

    emit(install_package(Settings.from_env(), load_package(profile), source_root))


@app.command("catalog-search")
def catalog_search(query: str = "", dataset: str | None = None):
    """Discover authorized local assets and configured external catalog entries."""
    from .metadata_sync import MetadataStore

    emit(MetadataStore(Settings.from_env()).search(query, dataset_id=dataset))


@app.command("egress-register")
def egress_register(profile: Path):
    """Explicitly register classifications for new published data resources."""
    import json

    from .egress import EgressPolicy

    if profile.stat().st_size > 256_000:
        raise typer.BadParameter("资源分级文件超过 256 KB。")
    resources = json.loads(profile.read_text(encoding="utf-8-sig"))
    revision = EgressPolicy(Settings.from_env()).register_resources(resources)
    emit({"revision": revision, "resources": sorted(resources)})


@app.command("user-add")
def user_add(name: str, tenant: str, role: str = "analyst"):
    if role not in ROLES:
        raise typer.BadParameter("角色须为 admin、reviewer 或 analyst。")
    password = typer.prompt("密码", hide_input=True, confirmation_prompt=True)
    Accounts(Settings.from_env()).set_account(name, tenant, role, password)
    emit({"username": name, "tenant": tenant, "role": role})


def queued_worker(tenant, once, *, kinds=None, schedule=True, lease_seconds=None, claim_kinds=None):
    import signal
    from threading import Event

    from .task_worker import TaskWorker
    stop = Event()
    def shutdown(*_):
        stop.set()
    signal.signal(signal.SIGINT, shutdown)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, shutdown)
    try:
        return TaskWorker(Settings.from_env(),tenant,lease_seconds=lease_seconds,stop=stop,claim_kinds=claim_kinds).run(
            once=once,schedule=schedule,kinds=kinds,emit=emit)
    except DataAgentError as exc:
        typer.echo(str(exc),err=True)
        raise typer.Exit(1) from None


@app.command("task-worker")
def task_worker(tenant: str | None = None, once: bool = False, schedule: bool = True,
                lease_seconds: int | None = None, only_kind: list[str] = typer.Option([], "--only-kind")):
    """Run the durable queue supervisor; --once executes at most one ready task."""
    queued_worker(tenant,once,schedule=schedule,lease_seconds=lease_seconds,claim_kinds=only_kind or None)


@app.command("task-list")
def task_list(tenant: str | None = None):
    from .task_queue import TaskQueue
    settings=Settings.from_env()
    if settings.team_mode:
        if not tenant:
            raise typer.BadParameter("团队模式需要 --tenant。")
        settings=Accounts(settings).scope(tenant,"queue-worker","admin")
    elif tenant:
        raise typer.BadParameter("本机模式不接受租户参数。")
    emit(TaskQueue(settings).list())


def ha_scope(tenant):
    settings = Settings.from_env()
    if settings.team_mode:
        if not tenant:
            raise typer.BadParameter("团队模式需要 --tenant。")
        return Accounts(settings).scope(tenant, "ha-operator", "admin")
    if tenant:
        raise typer.BadParameter("本机模式不接受租户参数。")
    return settings


@app.command("ha-status")
def ha_status(tenant: str | None = None):
    """Check the shared primary, protocol and acknowledged synchronous write."""
    from .ha_admin import status
    try:
        emit(status(ha_scope(tenant)))
    except DataAgentError as exc:
        emit({"ready": False, "error": str(exc)})
        raise typer.Exit(1) from None


@app.command("ha-init")
def ha_init(tenant: str | None = None):
    """Initialize a new shared workspace; never implicitly migrates local data."""
    from .ha_admin import status
    from .postgres_store import enabled
    from .shared_artifacts import SharedArtifacts
    from .task_queue import TaskQueue
    settings = ha_scope(tenant)
    if not enabled(settings):
        raise typer.BadParameter("请先显式配置 postgres 共享后端。")
    Catalog(settings)
    TaskQueue(settings)
    SharedArtifacts(settings)
    emit(status(settings))


@app.command("ha-health")
def ha_health(tenant: str | None = None, bind: str = "127.0.0.1", port: int = 8502,
              web_port: int | None = None):
    """Serve internal /live and /ready; optionally also probe the local Streamlit port."""
    from .ha_health import make_server
    server = make_server(ha_scope(tenant), bind=bind, port=port, web_port=web_port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


@app.command("ops-server")
def ops_server(tenant: str | None = None, bind: str = "127.0.0.1", port: int = 8503,
               interval: float = 5, backup_repository: Path | None = None,
               readiness_port: int | None = None):
    """Read-only internal Prometheus endpoint; no business payloads."""
    from .operations import make_server
    try:
        server = make_server(ha_scope(tenant),bind=bind,port=port,interval=interval,
                             backup_repository=backup_repository,readiness_port=readiness_port)
    except DataAgentError as exc:
        typer.echo(str(exc),err=True)
        raise typer.Exit(1) from None
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.monitor_stop.set()
        server.server_close()


@app.command("ha-import")
def ha_import(source: Path, workers_stopped: bool = False, tenant: str | None = None):
    """Import a stopped local workspace into an empty shared workspace and freeze its source."""
    from .ha_admin import import_local
    try:
        emit(import_local(ha_scope(tenant), source, workers_stopped=workers_stopped))
    except (DataAgentError, OSError) as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from None


@app.command("ha-backup")
def ha_backup(repository: Path, pg_bin: Path):
    """Operator only: create an encrypted, native-verified physical cluster backup."""
    from .disaster_recovery import DisasterRecovery
    try:
        emit(DisasterRecovery(Settings.from_env(), pg_bin).create(repository))
    except DataAgentError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from None
    except Exception:
        typer.echo("备份未成功发布，请检查独立备份账号、密钥与本机操作日志。", err=True)
        raise typer.Exit(1) from None


@app.command("ha-backup-verify")
def ha_backup_verify(backup: Path, pg_bin: Path):
    """Authenticate/decrypt in private scratch space and run pg_verifybackup."""
    from .disaster_recovery import DisasterRecovery
    try:
        emit(DisasterRecovery(Settings.from_env(), pg_bin).verify(backup))
    except DataAgentError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from None
    except Exception:
        typer.echo("备份验证失败，禁止恢复或切流。", err=True)
        raise typer.Exit(1) from None


@app.command("ha-restore")
def ha_restore(backup: Path, destination: Path, pg_bin: Path, port: int, ca: Path, cert: Path,
               server_key: Path, target_name: str | None = None, wal_repository: Path | None = None,
               archive_python: Path | None = None):
    """Restore into a NEW read-only loopback directory; never starts or joins production."""
    from .disaster_recovery import DisasterRecovery
    try:
        emit(DisasterRecovery(Settings.from_env(), pg_bin).restore(backup, destination, port=port,
            ca=ca, cert=cert, server_key=server_key, target_name=target_name,
            wal_repository=wal_repository, archive_python=archive_python))
    except DataAgentError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from None
    except Exception:
        typer.echo("恢复失败或目录不符合隔离要求；没有启动或覆盖已有数据库。", err=True)
        raise typer.Exit(1) from None


@app.command("report-worker")
def report_worker(tenant: str | None = None, once: bool = False):
    """Compatibility alias: schedules reports/delivery and consumes the shared queue."""
    queued_worker(tenant,once,kinds={"report","report_delivery"})


@app.command("alert-worker")
def alert_worker(tenant: str | None = None, once: bool = False):
    queued_worker(tenant,once,kinds={"alert"})


@app.command("feedback-worker")
def feedback_worker(tenant: str | None = None, once: bool = False):
    queued_worker(tenant,once,kinds={"feedback"})


@app.command("approval-worker")
def approval_worker(tenant: str | None = None, once: bool = False):
    queued_worker(tenant,once,kinds={"approval_expiry"})


@app.command("metadata-worker")
def metadata_worker(tenant: str | None = None, once: bool = False):
    queued_worker(tenant,once,kinds={"metadata"})


@app.command("fetch-data")
def fetch_data():
    emit(fetch_olist(Settings.from_env()))


@app.command()
def prepare(
    source: Path = typer.Option(..., exists=True, file_okay=False),
    dataset: str = "olist",
    frequency: str = "month",
):
    emit(prepare_batches(Settings.from_env(), source, dataset, frequency))


@app.command()
def pipeline(
    dataset: str = "olist", start: str | None = None, end: str | None = None, force: bool = False
):
    emit(run_pipeline(Settings.from_env(), dataset, start, end, force))


@app.command()
def status(dataset: str = "olist"):
    state = Catalog(Settings.from_env()).status(dataset)
    if state["latest_snapshot"]:
        state["latest_snapshot"] = {
            k: v
            for k, v in state["latest_snapshot"].items()
            if k not in ("manifest_json", "quality_json")
        }
    emit(state)


@app.command("asset-import")
def asset_import(name: str, path: Path, policy: Path | None = None):
    """Publish CSV, Parquet, JSON, JSONL or Excel as a managed dataset."""
    try:
        rules = AssetPolicy.model_validate_json(policy.read_text(encoding="utf-8")) if policy else AssetPolicy()
        with path.open("rb") as stream:
            result = AssetService(Settings.from_env()).import_stream(name, path.name, stream, rules)
    except (OSError, ValueError, DataAgentError) as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from None
    emit(result)


@app.command()
def query(sql: str, dataset: str = "olist", snapshot: str | None = None):
    result = QueryService(Settings.from_env()).execute(
        dataset_id=dataset, snapshot_id=snapshot, sql=sql
    )
    emit(result)
    if result["status"] != "succeeded":
        raise typer.Exit(1)


@app.command()
def metric(
    name: str = "merchandise_amount",
    dataset: str = "olist",
    state: str | None = None,
    start: str | None = None,
    end: str | None = None,
):
    emit(
        QueryService(Settings.from_env()).execute(
            dataset_id=dataset,
            metric={"metric": name, "state": state, "start_date": start, "end_date": end},
        )
    )


@app.command()
def ask(
    question: str,
    dataset: str = "olist",
    allow_updates: bool = False,
    conversation: str | None = None,
):
    settings = Settings.from_env()
    if conversation:
        service = ConversationService(settings)
        if service.get(conversation)["dataset_id"] != dataset:
            raise typer.BadParameter("会话与数据集不匹配。")
        result = service.run(conversation, question, allow_pipeline=allow_updates)
    else:
        result = AgentRunner(settings, dataset, allow_pipeline=allow_updates).run(question)
    emit(result)
    if result["status"] in (
        "model_error",
        "tool_error",
        "query_failed",
        "budget_exhausted",
        "internal_error",
    ):
        raise typer.Exit(1)


@app.command("skills")
def skills():
    emit(load_catalog().summary())


@app.command("chat-new")
def chat_new(dataset: str = "olist"):
    emit({"conversation_id": ConversationService(Settings.from_env()).create(dataset)})


@app.command("chat-list")
def chat_list(dataset: str = "olist"):
    emit(ConversationService(Settings.from_env()).list(dataset))


@app.command("chat-show")
def chat_show(conversation: str):
    service = ConversationService(Settings.from_env())
    record = service.get(conversation)
    record["state"] = record["state"].model_dump()
    emit({"conversation": record, "turns": service.turns(conversation)})


@app.command("chat-reset")
def chat_reset(conversation: str, latest: bool = False):
    service = ConversationService(Settings.from_env())
    service.reset(conversation, latest=latest)
    emit({"status": "reset", "conversation_id": conversation, "use_latest_snapshot": latest})


@app.command()
def lineage(query_id: str | None = None, snapshot: str | None = None):
    emit(get_lineage(Catalog(Settings.from_env()), query_id=query_id, snapshot_id=snapshot))


@app.command("verify-snapshot")
def verify(snapshot: str):
    result = verify_snapshot(Settings.from_env(), snapshot)
    emit(result)
    if result["status"] != "passed":
        raise typer.Exit(1)


@app.command()
def demo():
    settings = Settings.from_env()
    source = create_demo_source(settings.home / "demo_source")
    prepare_batches(settings, source, "demo_olist", source_kind="synthetic_demo")
    emit(run_pipeline(settings, "demo_olist"))


@app.command()
def doctor():
    settings = Settings.from_env()
    import duckdb

    emit(
        {
            "python": sys.version.split()[0],
            "duckdb": duckdb.__version__,
            "data_home": str(settings.home),
            "model": ModelClient(settings).health(),
            "datasets": Catalog(settings).select("SELECT DISTINCT dataset_id FROM batches"),
        }
    )


@app.command("evaluate")
def run_evaluation(
    mode: str = "contracts",
    split: str = "dev",
    dataset: str = "olist",
    source: Path | None = None,
    limit: int | None = None,
    case_id: list[str] | None = typer.Option(
        None, help="指定任务ID，可多次传入；不改变开发／留出集划分。"
    ),
    progress: bool = False,
):
    settings = Settings.from_env()
    result = evaluate(
        settings,
        source or settings.home / "downloads" / "olist",
        dataset,
        mode,
        split,
        limit,
        case_ids=case_id,
        progress=emit if progress else None,
    )
    emit({k: v for k, v in result.items() if k != "results"})
    if result["passed"] != result["planned_total"]:
        raise typer.Exit(1)


if __name__ == "__main__":
    app()
