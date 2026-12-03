import json
from contextlib import closing
from dataclasses import dataclass
from threading import Timer

import duckdb
from pydantic import BaseModel, ConfigDict, Field

from .common import DataAgentError, dumps, uid
from .identity import identifier, require_role
from .latency import timed
from .pipeline import checked_path
from .query_policy import sandbox_config


class Grant(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    columns: list[str] = Field(min_length=1, max_length=80)
    where_equals: dict[str, str | int | float | bool] = Field(default_factory=dict, max_length=20)


@dataclass(frozen=True)
class Access:
    resource: str
    actor: str
    revision: str | None
    grant: Grant | None

    @property
    def stamp(self):
        return {"resource": self.resource, "actor": self.actor, "revision": self.revision}


class PolicyStore:
    def __init__(self, catalog):
        self.catalog = catalog
        self.settings = catalog.settings

    def rules(self):
        return {
            row["resource"]: row for row in self.catalog.select("SELECT * FROM resource_policies")
        }

    def save(self, resource, grants):
        """Activate a policy for all versions of an asset or one configured live table."""
        require_role(self.settings, "admin")
        fields = self._fields(resource)
        parsed = {}
        if not isinstance(grants, dict):
            raise DataAgentError("授权规则必须是以账号为键的 JSON 对象。")
        for name, value in grants.items():
            identifier(name)
            grant = Grant.model_validate(value)
            if (
                len(set(grant.columns)) != len(grant.columns)
                or not (set(grant.columns) | set(grant.where_equals)) <= fields
            ):
                raise DataAgentError("授权列或行条件引用了未知字段，或含重复列。")
            parsed[name] = grant.model_dump()
        revision = uid("policy")
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            connection.execute(
                """INSERT INTO resource_policies VALUES (?,?,?)
                   ON CONFLICT(resource) DO UPDATE SET revision=excluded.revision,
                   grants_json=excluded.grants_json""",
                [resource, revision, dumps(parsed)],
            )
            self.catalog.event(
                "update_access",
                resource,
                {"revision": revision, "accounts": sorted(parsed)},
                connection=connection,
            )
            connection.execute("COMMIT")
        return revision

    def _fields(self, resource):
        if resource.startswith("asset_"):
            snapshot = self.catalog.latest(resource)
            if snapshot and snapshot["metric_version"] == "managed_v1":
                return set(json.loads(snapshot["manifest_json"])["columns"])
        if resource.startswith("live:"):
            from .assets import live_tables

            item = live_tables(self.settings).get(resource)
            if item:
                return set(item["columns"])
        raise DataAgentError("请选择已发布的数据资产或已声明的实时表。")

    def authorize(self, resource, *, live=False, rules=None):
        rules = self.rules() if rules is None else rules
        policy = rules.get(resource)
        live_fields = self._fields(resource) if live else None
        if policy is None:
            if live:
                raise DataAgentError("实时表需要逐账号授权。")
            return Access(resource, self.settings.actor, None, None)
        item = json.loads(policy["grants_json"]).get(self.settings.actor)
        if item is None:
            raise DataAgentError("当前账号没有此数据资源的行列权限。")
        grant = Grant.model_validate(item)
        if (
            live_fields is not None
            and not (set(grant.columns) | set(grant.where_equals)) <= live_fields
        ):
            raise DataAgentError("实时表声明已变化，请管理员重新配置行列权限。")
        return Access(resource, self.settings.actor, policy["revision"], grant)

    def check(self, stamps, *, rules=None, require_live=True):
        if not stamps:
            return
        rules = self.rules() if rules is None else rules
        for stamp in stamps:
            current = self.authorize(
                stamp["resource"],
                live=require_live and stamp["resource"].startswith("live:"),
                rules=rules,
            )
            # Shared results remain shareable while the resource has no per-user policy.
            if current.revision != stamp["revision"] or (
                current.revision and current.actor != stamp["actor"]
            ):
                raise DataAgentError("该结果的账号或策略版本已变化，请重新查询。")

    def check_query(self, dataset_id, context, *, rules=None):
        access = context.get("_access")
        rules = self.rules() if rules is None else rules
        if access:
            self.check(access, rules=rules)
        elif dataset_id in rules:
            raise DataAgentError("该查询早于当前授权规则，请重新查询。")

    def check_source(self, source, *, rules=None):
        object_ids = set(source.get("object_ids", []))
        if source.get("object_id"):
            object_ids.add(source["object_id"])
        if object_ids:
            from .object_access import ObjectAccess
            for object_id in object_ids:
                ObjectAccess(self.catalog).require(object_id)
        if (
            source.get("kind") in ("time_series", "correlation", "basket_rules", "change_drivers")
            and source.get("owner") != self.settings.actor
        ):
            raise DataAgentError("当前账号无法查看此派生分析结果。")
        stamps = source.get("access")
        if stamps:
            self.check(stamps, rules=rules)
        # Legacy reports and workflows reference a recorded query without a policy stamp.
        elif source.get("query_id"):
            rows = self.catalog.select(
                "SELECT dataset_id,context_json FROM queries WHERE query_id=?", [source["query_id"]]
            )
            if rows:
                self.check_query(rows[0]["dataset_id"], json.loads(rows[0]["context_json"]), rules=rules)
        for item in source.get("inputs", []):
            self.check_source(item, rules=rules)
        if source.get("input"):
            self.check_source(source["input"], rules=rules)


def sql_identifier(name):
    return '"' + name.replace('"', '""') + '"'


def source_stamps(source):
    stamps = list(source.get("access", []))
    for item in source.get("inputs", []):
        stamps.extend(source_stamps(item))
    if source.get("input"):
        stamps.extend(source_stamps(source["input"]))
    return [json.loads(value) for value in sorted({dumps(stamp) for stamp in stamps})]


@timed("query.project")
def projected_asset(settings, snapshot, grant):
    """Materialize only authorized rows and columns into a separate, bounded relation."""
    available = set(json.loads(snapshot["manifest_json"])["columns"])
    if not (set(grant.columns) | set(grant.where_equals)) <= available:
        raise DataAgentError("这个历史版本与当前行列规则不兼容。")
    columns = ", ".join(sql_identifier(name) for name in grant.columns)
    where = " AND ".join(f"{sql_identifier(name)} = ?" for name in grant.where_equals)
    sql = (
        f"SELECT {columns} FROM asset_data" + (f" WHERE {where}" if where else "") + " LIMIT 50001"
    )
    with closing(
        duckdb.connect(
            str(checked_path(settings, snapshot["relative_path"])),
            read_only=True,
            config=sandbox_config(settings),
        )
    ) as raw:
        timer = Timer(settings.query_timeout, raw.interrupt)
        timer.daemon = True
        timer.start()
        try:
            table = raw.sql(sql, params=list(grant.where_equals.values())).to_arrow_table()
        except duckdb.Error:
            raise DataAgentError("无法读取当前授权范围，请核对快照字段类型与行规则。") from None
        finally:
            timer.cancel()
            timer.join()
    if table.num_rows > 50_000 or table.nbytes > 64_000_000:
        raise DataAgentError("授权数据超过本机读取限制，请缩小行权限范围。")
    return table
