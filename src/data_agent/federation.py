import json
from typing import Annotated, Literal

import pandas as pd
from pydantic import BaseModel, ConfigDict, Field, model_validator

from .access import PolicyStore, source_stamps
from .analysis import execute_relations, resolve_result
from .assets import configured_databases, live_tables, read_database
from .catalog import Catalog
from .common import DataAgentError, dumps, now, uid
from .query import validate_sql
from .query_policy import reserve_query
from .skill_sources import DEFAULT_MASKS, field_key

LIVE_ROW_LIMIT = 5000


class LiveTable(BaseModel):
    model_config = ConfigDict(extra="forbid")
    kind: Literal["live"]
    resource: str = Field(min_length=8, max_length=250)


class SavedResult(BaseModel):
    model_config = ConfigDict(extra="forbid")
    kind: Literal["saved"]
    result_id: str = Field(pattern=r"^(query|trace|federated|series|assoc|contrib)_[a-f0-9]{20}$")


class FederationPlan(BaseModel):
    model_config = ConfigDict(extra="forbid")
    inputs: list[Annotated[LiveTable | SavedResult, Field(discriminator="kind")]] = Field(
        min_length=1, max_length=4
    )
    sql: str = Field(min_length=1, max_length=12000)

    @model_validator(mode="after")
    def validate_live_input(self):
        if not any(isinstance(item, LiveTable) for item in self.inputs):
            raise ValueError("实时联邦至少需要一个实时表。")
        return self


class FederationService:
    def __init__(self, settings):
        self.settings = settings
        self.catalog = Catalog(settings)
        self.policies = PolicyStore(self.catalog)

    def execute(self, plan):
        names = [f"input_{i}" for i in range(1, len(plan.inputs) + 1)]
        validate_sql(plan.sql, names)
        definitions = live_tables(self.settings)
        databases = configured_databases(self.settings)
        rules = self.policies.rules()
        accesses, saved = {}, {}
        # Resolve every permission and saved result before opening any database connection.
        for alias, item in zip(names, plan.inputs, strict=True):
            if isinstance(item, LiveTable):
                if item.resource not in definitions:
                    raise DataAgentError("实时表不在当前工作区的配置范围内。")
                accesses[alias] = self.policies.authorize(item.resource, live=True, rules=rules)
            else:
                result = resolve_result(self.settings, item.result_id)
                if result.get("truncated"):
                    raise DataAgentError("保存的输入已截断，请先缩小查询范围。")
                saved[alias] = result
        frames, provenance = {}, []
        stamps = [item.stamp for item in accesses.values()]
        trace = uid("federated")
        day = now()[:10]
        reserve_query(self.catalog, trace, day, self.settings.query_daily_limit)
        for alias, item in zip(names, plan.inputs, strict=True):
            if isinstance(item, LiveTable):
                definition = definitions[item.resource]
                source, table = definition["source"], definition["table"]
                grant = accesses[alias].grant
                frame = read_database(
                    databases[source],
                    table,
                    columns=grant.columns,
                    where_equals=grant.where_equals,
                    max_rows=LIVE_ROW_LIMIT,
                )
                if len(frame) > LIVE_ROW_LIMIT:
                    raise DataAgentError("实时表超过 5,000 行，已停止关联以避免用不完整数据计算。")
                for column in frame.columns:
                    if field_key(column) in DEFAULT_MASKS:
                        frame[column] = frame[column].map(
                            lambda value: (
                                None
                                if pd.api.types.is_scalar(value) and pd.isna(value)
                                else "[已脱敏]"
                            )
                        )
                frames[alias] = frame
                provenance.append(
                    {
                        "alias": alias,
                        "resource": item.resource,
                        "engine": databases[source]["engine"],
                        "rows_read": len(frame),
                        "read_at": now(),
                    }
                )
            else:
                result = saved[alias]
                frames[alias] = pd.DataFrame(result["rows"], columns=result["columns"])
                provenance.append({"alias": alias, **result["source"]})
        result = execute_relations(self.catalog, frames, plan.sql, trace, day)
        result["source"].update(
            access=stamps,
            inputs=provenance,
            kind="live_federation",
            refresh_plan=plan.model_dump(mode="json"),
        )
        self.policies.check_source(result["source"])
        try:
            stored = dumps(result)
        except (TypeError, ValueError):
            raise DataAgentError("结果包含不支持的字段类型，请在查询中转换为文本。") from None
        if len(stored.encode("utf-8")) > 8_000_000:
            raise DataAgentError("联邦结果超过保存上限，请缩小输出或减少嵌套输入。")
        with self.catalog.connect() as ledger:
            ledger.execute("BEGIN")
            ledger.execute(
                "INSERT INTO federated_runs VALUES (?,?,?,?,?)",
                [
                    trace,
                    self.settings.actor,
                    now(),
                    dumps(source_stamps(result["source"])),
                    stored,
                ],
            )
            self.catalog.event(
                "federated_query",
                trace,
                {"inputs": len(plan.inputs), "live_tables": len(accesses)},
                connection=ledger,
            )
            ledger.execute("COMMIT")
        return self.get(trace)

    def get(self, run_id):
        rows = self.catalog.select(
            "SELECT actor,result_json FROM federated_runs WHERE run_id=?", [run_id]
        )
        if not rows or rows[0]["actor"] != self.settings.actor:
            raise DataAgentError("当前账号无法查看此联邦查询结果。")
        result = json.loads(rows[0]["result_json"])
        self.policies.check_source(result["source"])
        return result
