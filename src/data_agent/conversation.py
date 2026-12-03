import calendar
import json
import re
from datetime import date, datetime
from typing import Literal
from zoneinfo import ZoneInfo

from filelock import Timeout
from pydantic import BaseModel, ConfigDict, Field

from .catalog import Catalog
from .catalog_sessions import independent_operation
from .common import DataAgentError, dumps, now, uid
from .latency import measure, timed
from .object_access import ObjectAccess, check_dataset, check_history
from .postgres_store import workspace_lock
from .query import MetricSpec
from .semantic import load_catalog
from .semantic_model import KPIRequest
from .semantic_workspace import WorkspaceSemantics

SLOTS = ("metric", "start_date", "end_date", "state", "category", "group_by")
STATES = "AC AL AP AM BA CE DF ES GO MA MT MS MG PA PB PR PE PI RJ RN RS RO RR SC SP SE TO".split()
REMOVE_GROUPING = (
    r"不(?:用|要|必|需要)?分组|无需分组|别分组|取消分组|"
    r"(?:把|将)?(?:日|月|年份|州|地区|品类)(?:维度|分组)(?:删掉|去掉|撤掉|收起来)|"
    r"(?:每天|每日|每月|逐日|逐月)(?:都)?(?:不用|不必|无需|不要)"
    r"(?:再)?(?:分开|单列|拆开|分别列)(?:了|报告|展示|统计|查|[，。；,;]|$)|"
    r"(?:汇总|合并|并|收|合)(?:成|为)一(?:笔|个)(?:区间)?(?:合计|总数|订单数|已送达订单数)?"
)


def positive_instruction(pattern, question):
    for match in re.finditer(pattern, question):
        prefix = re.split(r"[，。；;]|而是|但是|不过|但|只", question[:match.start()])[-1]
        if not re.search(r"不要|别|不能|无需|不需要|禁止|不(?:再)?$", prefix):
            return True
    return False


class AnalysisContext(BaseModel):
    model_config = ConfigDict(extra="forbid")
    metric: str | None = None
    start_date: str | None = None
    end_date: str | None = None
    state: str | None = None
    category: str | None = None
    group_by: list[str] = Field(default_factory=list)
    snapshot_id: str | None = None
    metric_version: str | None = None
    last_query_id: str | None = None
    last_sql: str | None = None
    query_kind: Literal["metric", "sql", "kpi"] | None = None
    kpi_request: KPIRequest | None = None
    catalog_version: str | None = None

    def parameters(self):
        return {key: getattr(self, key) for key in SLOTS}


class ConversationState(BaseModel):
    model_config = ConfigDict(extra="forbid")
    schema_version: Literal[1] = 1
    active: AnalysisContext = Field(default_factory=AnalysisContext)
    pending: AnalysisContext | None = None
    clarification_fields: list[str] = Field(default_factory=list)
    clarification_question: str | None = None
    history_after: str | None = None
    last_investigation_id: str | None = Field(default=None, pattern=r"^invest_[a-f0-9]{20}$")


class ClarificationRequired(DataAgentError):
    def __init__(self, message, fields):
        super().__init__(message)
        self.fields = fields


class TurnBinding:
    """Merge explicitly mentioned slots; query results alone confirm active state."""

    explanation: str | None = None
    refresh_confirmed_metric = False

    @classmethod
    def native_turn(cls, question, state, semantic, revision):
        text = question.strip().rstrip("。？?！! ")
        definition = re.fullmatch(
            r"(?:请)?(?:解释|说明)(?:一下)?(.+?)(?:的)?(?:计算)?(?:口径|定义)"
            r"|(.+?)(?:的)?(?:计算)?(?:口径|定义)是什么",
            text,
        )
        profit_comparison = re.fullmatch(
            r"(?:(?:前面|刚才|上一轮)[^，,。；;]*(?:不用|无需|不必|不要)重新(?:查询|查)[，,。；;]\s*)?"
            r"(?:(?:请)?(?:解释|说明)(?:一下)?)?(.+?)(?:为什么|为何)(?:不能|不可以)"
            r"(?:直接)?(?:叫|称为|当作|等同于)(?:净)?利润",
            text,
        )
        if definition or profit_comparison:
            name = next(name.strip() for name in (definition or profit_comparison).groups() if name)
            if name in {"金额", "这次金额", "这个金额", "刚才的金额", "前面的金额", "这个指标", "该指标"}:
                name = state.active.metric if state.active.query_kind == "metric" else None
            metric = cls._catalog_metric(semantic, name)
            if metric and (not profit_comparison or (metric.operation, metric.column) == ("sum", "price")):
                binding = cls("", state.active, semantic, revision)
                binding.question = question
                binding.explanation = f"{metric.label}的口径是{metric.description.rstrip('。')}。"
                if profit_comparison:
                    binding.explanation += "这个金额没有扣除成本、费用和税费。要计算净利润，还需要这些项目及对应的收入数据。"
                return binding

        restore = re.fullmatch(
            r"(?:不(?:再)?(?:算|查|看)[^，,。；;]{1,40}[，,；;]\s*)?"
            r"(?:回到|恢复|重新查询|重查)(?:刚才的|之前的|上次确认的|已确认的)?([^，,。；;]+?)"
            r"(?:[，,；;]\s*(?:其他条件|其余条件|原条件|(?:州|地区|品类|类别|季度|月份|日期|时间范围|分组|[、和及])+)(?:都|均)?(?:保留|保持不变|不变|照旧))?",
            text,
        )
        if restore and state.active.query_kind == "metric" and state.active.last_query_id:
            target = restore[1].strip()
            metric = cls._catalog_metric(semantic, state.active.metric if target in {"指标", "口径"} else target)
            if metric and metric.id == state.active.metric:
                # Rebuild from the confirmed query, without parsing the discarded proposal.
                binding = cls("", state.active, semantic, revision)
                binding.question = question
                binding.refresh_confirmed_metric = True
                return binding

        return cls(question, state.pending or state.active, semantic, revision)

    @staticmethod
    def _catalog_metric(semantic, name):
        if name:
            try:
                return semantic.metric(name)
            except DataAgentError:
                pass
        return None

    def __init__(self, question, context, semantic=None, semantic_revision=None):
        self.question = question
        self.catalog = semantic or load_catalog()
        self.semantic_revision = semantic_revision
        self.context = context.model_copy(deep=True)
        self.reset = bool(
            re.search(r"重新开始|新话题|新问题|清空(?:所有)?(?:分析)?条件|重置条件", question)
        )
        if self.reset:
            self.context = AnalysisContext(
                snapshot_id=context.snapshot_id, metric_version=context.metric_version
            )
        self.forced, self.clear, self.allowed, self.missing = {}, set(), set(), []
        self.successful_queries = []
        self.free_sql = bool(
            re.search(r"SQL|所有订单状态|按订单状态|包含未送达|包括未送达", question, re.I)
        )
        self._extract()
        for key, value in self.forced.items():
            setattr(self.context, key, value)
        for key in self.clear:
            setattr(self.context, key, [] if key == "group_by" else None)
        if (
            not self.context.metric
            and self.forced
            and not self.free_sql
            and "metric" not in self.missing
        ):
            self.missing.append("metric")
        for field in self.missing:
            if field != "group_by":
                setattr(self.context, field, None)
        try:
            self.validate_dates()
        except ClarificationRequired as exc:
            self.missing = list(dict.fromkeys([*self.missing, *exc.fields]))

    def _extract(self):
        q = self.question
        found = [
            m.id
            for m in self.catalog.metrics
            if any(alias.casefold() in q.casefold() for alias in [m.id, *m.aliases])
        ]
        if "order_count" not in found and re.search(
            r"去重订单(?:数|量)|订单(?:号|编号)?去重数|订单[^。；]{0,24}去重结果|"
            r"按订单号数(?:[，。？！,?!]|$)", q
        ):
            found.append("order_count")
        if len(found) == 1:
            self.forced["metric"] = found[0]
        elif len(found) > 1:
            self.missing.append("metric")
        elif any(term.casefold() in q.casefold() for term in self.catalog.clarify_terms):
            self.missing.append("metric")
        self.allowed.add("metric")
        for pattern, fields in [
            (
                r"全部历史|所有历史|全历史|不限日期|不限制日期|清空日期|取消日期",
                ("start_date", "end_date"),
            ),
            (r"所有州|全部州|所有地区|全部地区|不限地区|(?:州|地区)(?:筛选|条件|限制)?(?:改成|改为|设为|恢复为)?(?:不限|不限制)|(?:取消|去掉|移除|清除|撤销|解除)(?:州|地区)(?:的)?(?:筛选|条件|限制)?", ("state",)),
            (r"所有品类|全部品类|不限品类|(?:取消|去掉|移除|清除|撤销|解除)(?:品类|类别)(?:的)?(?:筛选|条件|限制)?", ("category",)),
            (REMOVE_GROUPING, ("group_by",)),
        ]:
            if positive_instruction(pattern, q):
                self.clear.update(fields)
        codes = [code for code in STATES if re.search(rf"(?<![A-Za-z]){code}(?![A-Za-z])", q, re.I)]
        codes.extend(code for alias, code in self.catalog.state_aliases.items() if alias in q)
        if len(set(codes)) == 1:
            self.forced["state"] = codes[0]
        elif len(set(codes)) > 1:
            self.missing.append("state")
        elif re.search(r"[A-Za-z]{3,}州", q):
            self.missing.append("state")
        if "品类" in q or "类别" in q or re.search(r"[a-z]+_[a-z_]+", q):
            self.allowed.add("category")
        groups = [d.id for d in self.catalog.dimensions if any(a in q for a in d.aliases)
                  or re.search(r"(?:按|以|根据)(?:原始)?" + re.escape(d.label) + r".*(?:分组|统计|汇总)", q)
                  or d.id == "order_date" and re.search(r"按(?:订单)?购买日|逐天", q)]
        if groups:
            if "group_by" in self.clear and re.search(
                r"[，,；;。]\s*(?:但|并且|请|仍然|仍要|继续|同时|保留)[^，,；;。]*"
                r"(?:按(?:日|天|日期|月|州|地区|品类)|逐[日月])", q
            ):
                self.missing.append("group_by")
            self.forced["group_by"] = (
                list(dict.fromkeys(self.context.group_by + groups))
                if re.search(r"再加|同时|一起", q) and not re.search(r"改为|改成", q)
                else groups
            )
        date_signal = re.search(
            r"\d{4}[年-]|\d{1,2}月|今天|本月|上个月|去年|前一个月|上一个月|季度", q
        )
        if date_signal:
            self.allowed.update(("start_date", "end_date"))
        iso = re.findall(r"\d{4}-\d{2}-\d{2}", q)
        short_end = re.search(r"(\d{4})-\d{2}-\d{2}\s*(?:到|至|~|～)\s*(\d{2}-\d{2})(?![-\d])", q)
        explicit_days = re.findall(r"(20\d{2})年\s*(\d{1,2})月\s*(\d{1,2})[日号]", q)
        month = re.search(r"(20\d{2})年\s*(\d{1,2})月", q)
        year = re.search(r"(20\d{2})年", q)
        if len(iso) == 2:
            self.forced.update(start_date=iso[0], end_date=iso[1])
        elif len(iso) == 1:
            end = f"{short_end[1]}-{short_end[2]}" if short_end else iso[0]
            self.forced.update(start_date=iso[0], end_date=end)
        elif len(explicit_days) == 1 and not iso:
            # Preserve explicit day granularity before the broader month matcher.
            # validate_dates rejects impossible dates; never widen them to a valid month.
            y, m, d = map(int, explicit_days[0])
            day = f"{y:04}-{m:02}-{d:02}"
            self.forced.update(start_date=day, end_date=day)
        elif (
            month
            and len(re.findall(r"20\d{2}年\s*\d{1,2}月", q)) == 1
            and not re.search(r"(?:至|到|~).*月", q[month.end() :])
        ):
            y, m = map(int, month.groups())
            if 1 <= m <= 12:
                self.forced.update(
                    start_date=f"{y:04}-{m:02}-01",
                    end_date=f"{y:04}-{m:02}-{calendar.monthrange(y, m)[1]}",
                )
            else:
                self.missing.extend(["start_date", "end_date"])
        elif year and "月" not in q and not iso:
            self.forced.update(start_date=year[1] + "-01-01", end_date=year[1] + "-12-31")
        if re.search(r"今天|本月|上个月|去年", q):
            self.relative_to_today = True
        else:
            self.relative_to_today = False
        if re.search(r"前一个月|上一个月", q) and self.context.start_date:
            start = date.fromisoformat(self.context.start_date)
            end = date.fromisoformat(self.context.end_date or self.context.start_date)
            if (
                start.day == 1
                and end.day == calendar.monthrange(end.year, end.month)[1]
                and start.month == end.month
                and start.year == end.year
            ):
                y, m = (start.year - 1, 12) if start.month == 1 else (start.year, start.month - 1)
                self.forced.update(
                    start_date=f"{y:04}-{m:02}-01",
                    end_date=f"{y:04}-{m:02}-{calendar.monthrange(y, m)[1]}",
                )

    def describe(self):
        return {
            "conditions": self.context.model_dump(),
            "explicit_changes": self.forced,
            "explicit_clears": sorted(self.clear),
            "missing_fields": self.missing,
            "today": datetime.now(ZoneInfo("Australia/Sydney")).date().isoformat(),
            "last_investigation_id": getattr(self, "investigation_id", None),
            "rules": "未明确修改的条件由程序继承。null不会自动清空条件；需要明确说全部历史、所有州、所有品类或不分组。快照由会话绑定。",
        }

    def resolve_metric(self, patch, skill_id=None):
        self.validate_dates()
        if self.missing:
            raise ClarificationRequired(
                "请明确本轮要修改的条件；有多个候选时请一次选择一个。", self.missing
            )
        values = self.context.parameters()
        if not values["metric"] and not self.forced.get("metric"):
            raise ClarificationRequired(
                "请选择要查询的指标：商品金额、订单数或客单价。", ["metric"]
            )
        proposed = dict(patch or {})
        if skill_id:
            id = self.catalog.skill(skill_id).metric
            if self.forced.get("metric") and id != self.forced["metric"]:
                raise DataAgentError("该技能与用户明确指定的指标不一致。")
            if not self.forced.get("metric") and values["metric"] and id != values["metric"]:
                raise DataAgentError("未明确修改指标时，请继承当前业务技能。")
            if proposed.get("metric") and self.catalog.metric(proposed["metric"]).id != id:
                raise DataAgentError("技能与指标不一致，请选择同一个业务定义。")
            proposed["metric"] = id
        for key, value in proposed.items():
            if key not in SLOTS or key in self.forced or key in self.clear or value is None:
                continue
            if key == "metric":
                # A follow-up without a new metric cannot silently change the prior metric.
                if not values["metric"]:
                    values[key] = self.catalog.metric(value).id
            elif key in self.allowed:
                values[key] = value
        values.update(self.forced)
        for key in self.clear:
            values[key] = [] if key == "group_by" else None
        if not values["metric"]:
            for key, value in values.items():
                setattr(self.context, key, value)
            raise ClarificationRequired(
                "请选择要查询的指标：商品金额、订单数或客单价。", ["metric"]
            )
        spec = MetricSpec.model_validate(values)
        for key, value in spec.model_dump().items():
            setattr(self.context, key, value)
        return spec

    def validate_dates(self):
        try:
            start = date.fromisoformat(self.context.start_date) if self.context.start_date else None
            end = date.fromisoformat(self.context.end_date) if self.context.end_date else None
        except ValueError:
            raise ClarificationRequired("日期不存在，请更正开始和结束日期。", ["start_date", "end_date"]) from None
        if start and end and start > end:
            raise ClarificationRequired("开始日期晚于结束日期，请明确正确区间；不会自动交换日期。", ["start_date", "end_date"])

    def confirm(self, result, spec=None):
        if result["status"] != "succeeded":
            return
        if spec is None:
            self.context = AnalysisContext(last_sql=result["sql"], query_kind="sql")
        else:
            for key, value in spec.model_dump().items():
                setattr(self.context, key, value)
            self.context.query_kind = "metric"
            self.context.last_sql = None
        self.context.snapshot_id = result["snapshot_id"]
        self.context.metric_version = result["metric_version"]
        self.context.catalog_version = self.catalog.catalog_version
        self.context.last_query_id = result["query_id"]
        self.successful_queries.append(result["query_id"])


class ConversationService:
    def __init__(self, settings):
        self.settings = settings
        self.catalog = Catalog(settings)
        self.access = ObjectAccess(self.catalog)

    def _lock(self, id):
        if not re.fullmatch(r"chat_[a-f0-9]{20}", id):
            raise DataAgentError("会话标识无效。")
        return workspace_lock(self.settings,f".{id}.lock",timeout=0)

    def create(self, dataset_id="olist"):
        latest = self.catalog.latest(dataset_id)
        state = ConversationState(
            active=AnalysisContext(
                snapshot_id=latest["snapshot_id"] if latest else None,
                metric_version=latest["metric_version"] if latest else None,
                catalog_version=load_catalog().catalog_version,
            )
        )
        id, timestamp = uid("chat"), now()
        check_dataset(self.catalog, dataset_id)
        with self.catalog.connect() as connection:
            connection.execute("BEGIN")
            connection.execute(
                "INSERT INTO conversations VALUES (?,?,?,?,?,?,?,?)",
                [
                    id,
                    dataset_id,
                    "新会话",
                    timestamp,
                    timestamp,
                    0,
                    "ready",
                    state.model_dump_json(),
                ],
            )
            self.access.register(connection, id, "conversation")
            connection.execute("COMMIT")
        return id

    def list(self, dataset_id="olist"):
        from .conversation_reads import conversation_read

        # Keep the legacy complete listing for non-UI callers. The UI uses
        # bounded pages; all returned titles still pass full provenance checks.
        with conversation_read(self.catalog) as reader:
            rows = self._candidates(reader, dataset_id)
            return self._visible(reader, rows)

    def _candidates(self, reader, dataset_id, limit=None, offset=0):
        sql = """SELECT c.conversation_id,c.title,c.updated_at,c.status,c.revision
                 FROM conversations c JOIN object_acl a ON a.object_id=c.conversation_id
                 WHERE c.dataset_id=? AND a.owner IS NOT NULL AND a.owner<>''
                 AND (a.owner=? OR a.visibility='workspace' OR EXISTS
                    (SELECT 1 FROM object_readers r WHERE r.object_id=a.object_id AND r.actor=?))
                 ORDER BY c.updated_at DESC,c.conversation_id DESC"""
        parameters = [dataset_id, self.settings.actor, self.settings.actor]
        if limit is not None:
            sql += " LIMIT ? OFFSET ?"
            parameters.extend([limit, offset])
        return reader.select(sql, parameters)

    def _visible(self, reader, rows):
        visible = []
        for row in rows:
            try:
                self._authorize_title(reader, row['conversation_id'])
                visible.append(row)
            except DataAgentError:
                pass
        return visible

    def _authorize_title(self, reader, id):
        from .postgres_store import control_enabled
        self._lock(id)
        ObjectAccess(reader).require(id)
        records = reader.select('SELECT dataset_id,state_json FROM conversations WHERE conversation_id=?', [id])
        if not records:
            raise DataAgentError('会话不存在。')
        check_dataset(reader, records[0]['dataset_id'])
        values = [json.loads(records[0]['state_json'])]
        # Exact predicates used by check_history, at every JSON depth. Keep full
        # source objects so derived ownership, inputs and access stamps survive.
        if control_enabled(self.settings):
            # Strict recursive descent covers every object at every JSON depth.
            # Preserve full source/access values, projecting only irrelevant text away.
            sql = """SELECT (SELECT jsonb_object_agg(e.key,e.value)
                       FROM jsonb_each(q.item) e
                       WHERE e.key IN ('source','_access','query_id','query_ids','last_query_id'))
                FROM conversation_turns t
                CROSS JOIN LATERAL (VALUES(t.result_json),(t.state_before_json),(t.state_after_json)) v(raw)
                CROSS JOIN LATERAL jsonb_path_query(v.raw::jsonb,
                    'strict $.** ? (@.type() == "object")') q(item)
                WHERE t.conversation_id=%s AND v.raw IS NOT NULL"""
            values.extend(row[0] for row in reader.connection.raw.execute(sql, [id]).fetchall() if row[0])
        else:
            sql = ' UNION ALL '.join(
                f"SELECT j.key,j.value FROM conversation_turns t,json_tree(t.{column}) j "
                "WHERE t.conversation_id=? AND j.key IN ('source','_access','query_id','query_ids','last_query_id')"
                for column in ('result_json', 'state_before_json', 'state_after_json'))
            for item in reader.select(sql, [id, id, id]):
                values.append({item['key']: json.loads(item['value']) if item['value'] is not None else None})
        reader.prime_history(values)
        for value in values:
            check_history(reader, value)

    def list_page(self, dataset_id="olist", *, limit=12, offset=0):
        from .conversation_reads import conversation_read

        if type(limit) is not int or not 1 <= limit <= 50 or type(offset) is not int or not 0 <= offset <= 1_000_000:
            raise DataAgentError("会话分页参数无效。")
        with conversation_read(self.catalog) as reader:
            rows = self._candidates(reader, dataset_id, limit + 1, offset)
            return {"items": self._visible(reader, rows[:limit]), "offset": offset,
                    "next_offset": offset + limit if len(rows) > limit else None}

    def _restore(self, reader, id):
        self._lock(id)
        ObjectAccess(reader).require(id)
        rows = reader.select("SELECT * FROM conversations WHERE conversation_id=?", [id])
        if not rows:
            raise DataAgentError("会话不存在。")
        result = rows[0]
        check_dataset(reader, result["dataset_id"])
        history_values = [json.loads(result['state_json'])]
        turns = reader.select(
            "SELECT * FROM conversation_turns WHERE conversation_id=? ORDER BY created_at,turn_id", [id]
        )
        for turn in turns:
            turn["result"] = json.loads(turn.pop("result_json")) if turn["result_json"] else None
            history_values.append(turn['result'] or {})
            for field in ("state_before_json", "state_after_json"):
                if turn[field]:
                    history_values.append(json.loads(turn[field]))
        reader.prime_history(history_values)
        for value in history_values:
            check_history(reader, value)
        result["state"] = ConversationState.model_validate_json(result.pop("state_json"))
        return {"conversation": result, "turns": turns}

    @timed("conversation.restore")
    def restore(self, id):
        from .conversation_reads import conversation_read

        with conversation_read(self.catalog) as reader:
            return self._restore(reader, id)

    def get(self, id):
        return self.restore(id)["conversation"]

    def turns(self, id):
        return self.restore(id)["turns"]

    def reset(self, id, latest=False):
        self.access.require(id, write=True)
        try:
            with self._lock(id):
                record = self.get(id)
                old = record["state"].active
                snapshot = self.catalog.latest(record["dataset_id"]) if latest else None
                context = (
                    old.model_copy(deep=True)
                    if latest
                    else AnalysisContext(
                        snapshot_id=old.snapshot_id, metric_version=old.metric_version
                    )
                )
                if latest:
                    if not snapshot:
                        raise DataAgentError("数据集尚无发布快照。")
                    if snapshot["snapshot_id"] == old.snapshot_id:
                        return
                    context.snapshot_id, context.metric_version = (
                        snapshot["snapshot_id"],
                        snapshot["metric_version"],
                    )
                context.last_query_id, context.last_sql = None, None
                state = ConversationState(active=context, history_after=now())
                self.catalog.execute(
                    "UPDATE conversations SET state_json=?,revision=revision+1,status='ready',updated_at=? WHERE conversation_id=?",
                    [state.model_dump_json(), now(), id],
                )
        except Timeout:
            raise DataAgentError("该会话正在运行，请等待当前请求完成。") from None

    @timed("conversation.run")
    @independent_operation
    def run(self, id, question, *, client=None, allow_pipeline=False, expected_revision=None):
        from .agent import AgentRunner

        self.access.require(id, write=True)
        if not question.strip() or len(question) > 6000:
            raise DataAgentError("问题为空或过长。")
        try:
            with self._lock(id):
                with measure("conversation.prepare"), self.catalog.session():
                    restored = self.restore(id)
                    record = restored["conversation"]
                    if expected_revision is not None and record["revision"] != expected_revision:
                        raise DataAgentError("会话已更新，请刷新后重试。")
                    state = record["state"]
                    semantic, revision, _, _ = WorkspaceSemantics(self.settings).get()
                    if record["dataset_id"].startswith("asset_"):
                        from .governed_semantics import GovernedSemantics
                        from .managed_conversation import ManagedTurnBinding

                        model = GovernedSemantics(self.settings).summary(
                            record["dataset_id"], state.active.snapshot_id
                        )
                        context = (state.pending or state.active).model_copy(deep=True)
                        # Pending dates/metric may come from explicit user clarification, but
                        # filters and grain must come from the last successful KPI, including
                        # conversations saved before tentative proposals were isolated.
                        context.kpi_request = state.active.kpi_request
                        binding = ManagedTurnBinding(
                            question, context, semantic, revision, model
                        )
                    else:
                        binding = TurnBinding.native_turn(question, state, semantic, revision)
                    if not binding.context.snapshot_id:
                        snapshot = self.catalog.latest(record["dataset_id"])
                        if snapshot:
                            binding.context.snapshot_id = snapshot["snapshot_id"]
                            binding.context.metric_version = snapshot["metric_version"]
                    history = []
                    for turn in restored["turns"]:
                        if turn["result"] and (
                            not state.history_after or turn["created_at"] > state.history_after
                        ):
                            history += [
                                {"role": "user", "content": turn["question"]},
                                {"role": "assistant", "content": turn["result"]["answer"], "_application_result": turn["result"]},
                            ]
                    if binding.reset:
                        history = []
                        state = ConversationState(
                            active=binding.context.model_copy(deep=True), history_after=now()
                        )
                    from .historical_evidence import explain_from_history, explanation_requested

                    binding.explain_only = explanation_requested(question)
                    if binding.explain_only and not binding.explanation:
                        explanation = explain_from_history(
                            self.settings, record["dataset_id"], binding, state.active, history
                        )
                        if explanation:
                            binding.explanation, binding.historical_evidence = explanation
                    binding.investigation_id = state.last_investigation_id
                    turn_id, timestamp = uid("turn"), now()
                    self.catalog.execute(
                        "UPDATE conversation_turns SET status='interrupted',finished_at=? WHERE conversation_id=? AND status='running'",
                        [timestamp, id],
                    )
                    self.catalog.execute(
                        "INSERT INTO conversation_turns VALUES (?,?,?,NULL,?,'running',?,NULL,NULL)",
                        [turn_id, id, timestamp, question, state.model_dump_json()],
                    )
                    self.catalog.execute(
                        "UPDATE conversations SET status='running' WHERE conversation_id=?", [id]
                    )
                    from .egress import model_scope, resources_from
                    resources = {record["dataset_id"]} | resources_from(self.catalog, restored["turns"])
                    resources |= resources_from(self.catalog, state.model_dump())
                try:
                    with model_scope(resources):
                        result = AgentRunner(
                            self.settings,
                            record["dataset_id"],
                            client=client,
                            allow_pipeline=allow_pipeline,
                            last_query_id=state.active.last_query_id,
                            binding=binding,
                        ).run(question, history)
                except Exception as exc:
                    result = {
                        "status": "internal_error",
                        "answer": "本轮处理未完成，已保留上次成功条件，请重试。",
                        "error_type": type(exc).__name__,
                        "query_ids": [],
                        "trace": [],
                        "usage": {},
                    }
                if binding.successful_queries:
                    state.active = binding.context.model_copy(deep=True)
                    state.pending = None
                if binding.explanation and result["status"] == "answered_without_query":
                    # A definition request is separate from any outstanding clarification.
                    pass
                elif result["status"] == "clarification":
                    state.pending = binding.context.model_copy(deep=True)
                    state.clarification_question = result["answer"]
                    state.clarification_fields = result.get("clarification_fields", [])
                elif result["status"] in (
                    "model_error",
                    "tool_error",
                    "query_failed",
                    "budget_exhausted",
                    "internal_error",
                ):
                    state.pending = binding.context.model_copy(deep=True)
                    state.clarification_question = None
                    state.clarification_fields = []
                else:
                    state.pending = (
                        binding.context.model_copy(deep=True)
                        if not binding.successful_queries
                        and (binding.clear or re.search(r"改成|改为|换成|设置|切换|先选", question))
                        and binding.context.parameters() != state.active.parameters()
                        else None
                    )
                    state.clarification_question = None
                    state.clarification_fields = []
                result.update(
                    conversation_id=id,
                    turn_id=turn_id,
                    analysis_context=state.active.model_dump(),
                    pending_context=state.pending.model_dump() if state.pending else None,
                )
                if result.get("investigation_ids"):
                    state.last_investigation_id = result["investigation_ids"][-1]
                with self.catalog.connect() as con:
                    con.execute("BEGIN TRANSACTION")
                    con.execute(
                        "UPDATE conversation_turns SET finished_at=?,status=?,state_after_json=?,result_json=? WHERE turn_id=?",
                        [now(), result["status"], state.model_dump_json(), dumps(result), turn_id],
                    )
                    con.execute(
                        "UPDATE conversations SET state_json=?,revision=revision+1,status=?,title=?,updated_at=? WHERE conversation_id=?",
                        [
                            state.model_dump_json(),
                            result["status"],
                            question[:40] if record["title"] == "新会话" else record["title"],
                            now(),
                            id,
                        ],
                    )
                    con.execute("COMMIT")
                return result
        except Timeout:
            raise DataAgentError("该会话正在运行，请等待当前请求完成。") from None
