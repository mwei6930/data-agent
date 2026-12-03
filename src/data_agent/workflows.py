import json
from typing import Any, Literal

from filelock import Timeout
from pydantic import BaseModel, ConfigDict, Field, model_validator

from .access import PolicyStore
from .analysis import analyze_series, hybrid_query, resolve_result
from .catalog import Catalog
from .common import DataAgentError, dumps, now, uid
from .postgres_store import workspace_lock
from .query import QueryService
from .skill_runtime import SkillService


class Reference(BaseModel):
    model_config = ConfigDict(extra="forbid")
    step: str
    column: str


class Condition(Reference):
    op: Literal["eq", "ne", "gt", "ge", "lt", "le"]
    value: str | int | float | bool


class Step(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(pattern=r"^[a-z][a-z0-9_]{0,31}$")
    kind: Literal["metric", "skill", "saved", "hybrid", "statistics"]
    arguments: dict[str, Any] = Field(default_factory=dict)
    inputs: list[str] = Field(default_factory=list, max_length=4)
    bind: dict[str, Reference] = Field(default_factory=dict, max_length=12)
    when: Condition | None = None


class Workflow(BaseModel):
    model_config = ConfigDict(extra="forbid")
    title: str = Field(min_length=1, max_length=100)
    steps: list[Step] = Field(min_length=1, max_length=10)

    @model_validator(mode="after")
    def validate_order(self):
        seen = set()
        for step in self.steps:
            refs = set(step.inputs) | {ref.step for ref in step.bind.values()}
            if step.when:
                refs.add(step.when.step)
            if step.id in seen or not refs <= seen:
                raise ValueError("步骤编号应唯一，引用只能指向前面的步骤。")
            if step.kind == "statistics" and len(step.inputs) != 1:
                raise ValueError("统计步骤需要一个输入结果。")
            if step.kind == "hybrid" and not step.inputs:
                raise ValueError("混合查询需要指定输入步骤。")
            seen.add(step.id)
        return self


def single_value(state, reference):
    output = state["steps"].get(reference.step, {}).get("output")
    if not output or len(output["rows"]) != 1 or reference.column not in output["columns"]:
        raise DataAgentError("变量与条件引用必须指向单行结果中的明确字段。")
    return output["rows"][0][reference.column]


def matches(state, condition):
    from operator import eq, ge, gt, le, lt, ne

    value = single_value(state, condition)
    other = condition.value
    try:
        if isinstance(other, (int, float)) and not isinstance(other, bool):
            value = float(value)
        compare = {"eq": eq, "ne": ne, "gt": gt, "ge": ge, "lt": lt, "le": le}
        return compare[condition.op](value, other)
    except (TypeError, ValueError, OverflowError):
        raise DataAgentError("条件两侧无法比较，请核对字段类型。") from None


class WorkflowService:
    def __init__(self, settings):
        self.settings = settings
        self.catalog = Catalog(settings)
        self.skills = SkillService(settings)

    def _load(self, workflow_id):
        rows = self.catalog.select("SELECT * FROM workflows WHERE workflow_id=?", [workflow_id])
        if not rows:
            raise DataAgentError("工作流不存在。")
        record = rows[0]
        record["definition"] = Workflow.model_validate_json(record.pop("definition_json"))
        record["state"] = json.loads(record.pop("state_json"))
        return record

    def get(self, workflow_id):
        record = self._load(workflow_id)
        self._check_outputs(record)
        return record

    def _check_outputs(self, record):
        policies = PolicyStore(self.catalog)
        for entry in record["state"]["steps"].values():
            if output := entry.get("output"):
                policies.check_source(output["source"])

    def list(self):
        return self.catalog.select(
            "SELECT workflow_id,title,actor,status FROM workflows ORDER BY created_at DESC LIMIT 50"
        )

    def start(self, definition, dataset_id):
        snapshot = self.catalog.latest(dataset_id)
        workflow_id = uid("flow")
        state = {
            "dataset_id": dataset_id,
            "snapshot_id": snapshot["snapshot_id"] if snapshot else None,
            "steps": {},
        }
        self.catalog.execute(
            "INSERT INTO workflows VALUES (?,?,?,?,?,?,?)",
            [
                workflow_id,
                self.settings.actor,
                definition.title,
                now(),
                "ready",
                definition.model_dump_json(),
                dumps(state),
            ],
        )
        return self.resume(workflow_id)

    def _save(self, record, status):
        record["status"] = status
        self.catalog.execute(
            "UPDATE workflows SET status=?,state_json=? WHERE workflow_id=?",
            [status, dumps(record["state"]), record["workflow_id"]],
        )

    def resume(self, workflow_id):
        record = self.get(workflow_id)
        if record["actor"] != self.settings.actor:
            raise DataAgentError("请由发起人继续工作流。")
        try:
            with workspace_lock(self.settings,f".{record['workflow_id']}.lock",timeout=0):
                record = self.get(workflow_id)
                if record["status"] in ("failed", "succeeded"):
                    return record
                return self._advance(record)
        except Timeout:
            raise DataAgentError("该工作流正在执行。") from None

    def _advance(self, record):
        state = record["state"]
        for step in record["definition"].steps:
            entry = state["steps"].setdefault(step.id, {})
            if entry.get("status") in ("succeeded", "skipped"):
                continue
            try:
                if step.when and not matches(state, step.when):
                    entry["status"] = "skipped"
                    self._save(record, "running")
                    continue
                bound = {key: single_value(state, ref) for key, ref in step.bind.items()}
                arguments = step.arguments | bound
                if step.kind == "skill":
                    arguments = step.arguments | {
                        "parameters": step.arguments.get("parameters", {}) | bound
                    }
                    output = self._skill(record, entry, arguments)
                    if output is None:
                        self._save(record, "awaiting_approval")
                        return self.get(record["workflow_id"])
                else:
                    output = self._execute(step, state, arguments)
                entry.update(status="succeeded", output=output)
                self._save(record, "running")
            except (DataAgentError, ValueError, TypeError, KeyError) as exc:
                entry.update(
                    status="failed",
                    error=str(exc) if isinstance(exc, DataAgentError) else "步骤参数无效。",
                )
                self._save(record, "failed")
                return self.get(record["workflow_id"])
        self._save(record, "succeeded")
        self.catalog.event(
            "workflow_complete", record["workflow_id"], {"steps": len(state["steps"])}
        )
        return self.get(record["workflow_id"])

    def _skill(self, record, entry, arguments):
        if set(arguments) - {"skill_id", "parameters"}:
            raise DataAgentError("技能步骤仅接受 skill_id 和 parameters。")
        if "session_id" not in entry:
            state = record["state"]
            session_id = self.skills.create_session(state["dataset_id"])
            self.catalog.execute(
                "UPDATE skill_sessions SET snapshot_id=? WHERE session_id=?",
                [state["snapshot_id"], session_id],
            )
            entry["session_id"] = session_id
            self._save(record, "running")
        session_id = entry["session_id"]
        history = self.skills.history(session_id)
        call = (
            history[-1]
            if history
            else self.skills.submit(
                session_id, arguments["skill_id"], arguments.get("parameters", {})
            )
        )
        entry["trace_id"] = call["trace_id"]
        if call["status"] == "awaiting_approval":
            entry["status"] = "awaiting_approval"
            return None
        if call["status"] != "succeeded":
            raise DataAgentError(call["message"] or "技能步骤未完成，请检查调用记录。")
        return call["result"]

    def _execute(self, step, state, arguments):
        if step.kind == "saved":
            return resolve_result(self.settings, arguments["result_id"])
        if step.kind == "metric":
            if not state["snapshot_id"]:
                raise DataAgentError("工作流缺少可用的指标快照。")
            result = QueryService(self.settings).execute(
                dataset_id=state["dataset_id"], snapshot_id=state["snapshot_id"], metric=arguments
            )
            if result["status"] != "succeeded":
                raise DataAgentError(result["error"])
            return resolve_result(self.settings, result["query_id"])
        inputs = [state["steps"][key]["output"] for key in step.inputs]
        if step.kind == "hybrid":
            return hybrid_query(self.settings, inputs, arguments["sql"])
        summary = analyze_series(inputs[0], **arguments)
        columns = ["count", "sum", "mean", "min", "max"]
        return {
            "columns": columns,
            "rows": [{key: summary[key] for key in columns}],
            "truncated": False,
            "source": {"kind": "statistics", "input": inputs[0]["source"]},
            "statistics": summary,
        }
