"""Typed, persistent conditions for governed KPI conversations, independent of Olist."""

import calendar
import re
from datetime import date

from .common import DataAgentError
from .conversation import AnalysisContext, ClarificationRequired, TurnBinding, positive_instruction
from .conversation_filters import FilterConflict, merge_filters
from .semantic_model import Filter, KPIRequest, normalized

# These phrases refer to measures in the existing bike-hours semantic model.
BIKE_KPI_PHRASES = {
    "rentals": r"总租借(?:次数|量)|(?:全部|全体)(?:用户)?的?(?:总)?租借(?:次数|量)",
    "rentals_per_hour": r"每(?:个)?(?:实际)?观测小时(?:的)?平均租借(?:量|次数)",
    "observed_hours": (
        r"(?:多少|几个)(?:个)?(?:实际)?观测小时|观测小时(?:数|数量)|有(?:数据|记录)的小时数|"
        r"(?:真正|实际|确实)有(?:数据|记录)的(?:时段|小时)[^，。？?；;]{0,18}"
        r"(?:[，,]\s*)?(?:(?:一共|合计)(?:是|有)?)?(?:多少|几个?)\s*(?:个)?小时|"
        r"多少(?:个)?小时(?:实际|确实)?(?:留有|有)(?:记录|数据)"
    ),
    "registered_rentals": (
        r"注册用户(?:的)?(?:租借总量|总租借量|租借总次数)|"
        r"注册了(?:账[户号]|帐号)的(?:那群人|用户|人)|"
        r"有注册(?:账[户号]|帐号)的(?:用户|人)"
    ),
}
BOUND_OPERATORS = {
    "不超过": "lte", "不高于": "lte", "不低于": "gte", "至少": "gte",
    "高于": "gt", "大于": "gt", "低于": "lt", "小于": "lt",
}
BIKE_BOUNDS = re.compile(
    r"(" + "|".join(BOUND_OPERATORS) + r")\s*(-?\d+(?:\.\d+)?)(?![\d.%％])"
)


class ManagedTurnBinding(TurnBinding):
    def __init__(self, question, context, semantic, revision, model):
        self.model = model or {"kpis": {}, "concepts": {}, "revision": None}
        super().__init__(question, context, semantic, revision)

    def _extract(self):
        # Reuse date parsing and reset syntax, discard native business dimensions/metrics.
        super()._extract()
        for key in ("metric", "state", "category", "group_by"):
            self.forced.pop(key, None)
        self.missing = [key for key in self.missing if key in ("start_date", "end_date")]
        self.allowed -= {"state", "category", "group_by"}
        q = normalized(self.question)
        matches = {}
        for key, item in self.model["kpis"].items():
            strength = max((len(normalized(v)) for v in [key, item["label"], *item.get("aliases", [])]
                            if normalized(v) in q), default=0)
            if strength:
                matches[key] = strength
        is_bike = self.model.get("tables", {}).get("hours") == "asset_bike_hours"
        if is_bike:
            for key, pattern in BIKE_KPI_PHRASES.items():
                strength = max((len(match[0]) for match in re.finditer(pattern, q)), default=0)
                if strength:
                    matches[key] = max(strength, matches.get(key, 0))
        if matches:
            best = max(matches.values())
            candidates = [key for key, strength in matches.items() if strength == best]
            if len(matches) > 1 and re.search(r"或者|还是(?:查|算)|二选一", q):
                self.missing.append("metric")
            elif len(candidates) == 1 and candidates[0] in self.model["kpis"]:
                self.forced["metric"] = candidates[0]
            else:
                self.missing.append("metric")
        elif re.search(r"[\u4e00-\u9fff]{2,}率|营收|收入|利润", self.question):
            self.missing.append("metric")
        if not self.context.metric and "metric" not in self.forced and (
            self.forced or re.search(r"\d{1,2}月|\d{4}-\d{2}-\d{2}", self.question)
        ):
            self.missing.append("metric")
        # A short month inherits the confirmed year, never today's year.
        month = re.search(r"(?<!\d)(\d{1,2})月", self.question)
        if month and not re.search(r"\d{4}年|\d{4}-", self.question) and self.context.start_date:
            year, number = date.fromisoformat(self.context.start_date).year, int(month[1])
            if 1 <= number <= 12:
                self.forced.update(start_date=f"{year:04}-{number:02}-01",
                                   end_date=f"{year:04}-{number:02}-{calendar.monthrange(year, number)[1]}")
            else:
                self.missing.extend(["start_date", "end_date"])
        self.clear_intent = positive_instruction(r"取消|去掉|移除|清除|撤销|解除|不限", self.question)
        self.clear_filters = positive_instruction(r"(?:取消|去掉|移除|清除|撤销|解除)(?:全部|所有)?筛选|不设筛选", self.question)
        self.clear_filter_fields = set()
        for item in self.model.get("concepts", {}).values():
            if any(positive_instruction(r"(?:所有|全部|不限|取消|去掉|移除|清除|撤销|解除)" + re.escape(name), self.question)
                   for name in (item["label"], *item.get("aliases", []))):
                self.clear_filter_fields.add(item["field"])
        if self.clear_intent and self.context.kpi_request:
            for item in self.context.kpi_request.filters:
                if positive_instruction(r"(?:取消|去掉|移除|清除|撤销|解除)[^，。；;]*?" + re.escape(item.field.split(".")[-1]), self.question):
                    self.clear_filter_fields.add(item.field)
        self.clear_groups = "group_by" in self.clear
        self.group_change = bool(re.search(r"按.+(?:分组|统计)|逐[日月年]|按[日月年]|每天|每月", self.question))
        self.bike_bounds = []
        if is_bike:
            # Bind only explicit numeric comparisons near the named field. Values and catalog
            # permissions are still validated through the normal KPI tool path.
            for label, field in (("湿度", "humidity"), ("温度", "temperature")):
                for clause in re.finditer(label + r"([^，。；！？,;]*)", self.question):
                    self.bike_bounds.extend(
                        Filter(field=f"hours.{field}", op=BOUND_OPERATORS[operator], value=float(value))
                        for operator, value in BIKE_BOUNDS.findall(clause[1])
                    )

    def describe(self):
        return {
            "conditions": self.context.model_dump(mode="json"),
            "explicit_changes": self.forced, "explicit_clears": sorted(self.clear),
            "missing_fields": sorted(set(self.missing)),
            "last_investigation_id": getattr(self, "investigation_id", None),
            "available_metrics": {k: v["label"] for k, v in self.model["kpis"].items()},
            "available_dimensions": self.model.get("concepts", {}),
            "capabilities": {"conjunctive_filters": True, "same_field_interval": True,
                             "clear_filter_fields": True, "max_filters": 12},
            "rules": (
                "条件由程序继承并以成功执行的通用 KPI 请求确认。不得把未登记的比率、收入或利用率替换为相近指标；"
                "缺口径先澄清。未明确修改时继承月份、指标、筛选及粒度；一次查询的日期范围不表示按月分组。"
                "追问数值必须重新读取工具，不能仅复述历史数字或编造查询标识。"
                "分组使用 available_dimensions；KPI 筛选也可使用 get_context.filter_fields 中的授权字段，"
                "数值范围字段无需登记成分组维度。必须使用返回的完整字段引用，不能猜测表别名。"
                "当前接口支持同字段上下界同时生效及单字段撤销，能力以本上下文为准；不要复述历史失败时关于不支持范围查询的判断。"
            ),
        }

    def resolve_kpi(self, proposed, *, clear_filter_fields=()):
        if self.relative_to_today:
            raise ClarificationRequired("当前是历史样例，请明确历史日期，不能用最后一个月替代当前月份。",
                                        ["start_date", "end_date"])
        if self.missing:
            raise ClarificationRequired("请先明确当前目录中的指标或有效日期；未登记口径不能由相近指标替代。",
                                        sorted(set(self.missing)))
        names = {normalized(name): key for key, item in self.model["kpis"].items()
                 for name in [key, item["label"], *item.get("aliases", [])]}
        requested = names.get(normalized(proposed.kpi))
        if not requested:
            raise DataAgentError("请选择当前已发布目录中的 KPI。")
        key = self.forced.get("metric") or self.context.metric
        if not key:
            raise ClarificationRequired("请明确要查询的业务指标：" + "、".join(
                v["label"] for v in self.model["kpis"].values()), ["metric"])
        previous = self.context.kpi_request
        fields = previous.model_dump(mode="json") if previous else {"kpi": key}
        fields["kpi"] = key
        for name in ("start_date", "end_date"):
            if name in self.clear:
                fields[name] = None
            elif name in self.forced:
                fields[name] = self.forced[name]
            elif getattr(self.context, name):
                fields[name] = getattr(self.context, name)
            elif name in self.allowed and getattr(proposed, name):
                fields[name] = getattr(proposed, name).isoformat()
        if clear_filter_fields and not self.clear_intent:
            raise ClarificationRequired("只有明确要求撤销条件时才能清除筛选，请确认要修改的字段。", ["filters"])
        clear_fields = set(clear_filter_fields) | self.clear_filter_fields
        old = previous.filters if previous else []
        if self.clear_filters:
            old = []
            clear_fields.update(f.field for f in proposed.filters)
        touched, named, retained = set(), set(), set()
        explicit_fields = {f.field for f in self.bike_bounds}
        proposed_filters = [f for f in proposed.filters if f.field not in explicit_fields]
        is_bike = self.model.get("tables", {}).get("hours") == "asset_bike_hours"
        for item in proposed_filters:
            names = [item.field.split(".")[-1]]
            for concept in self.model.get("concepts", {}).values():
                if concept["field"] == item.field:
                    names.extend([concept["label"], *concept.get("aliases", [])])
                    names.append(re.sub(r"类型$|分组$", "", concept["label"]))
            values = item.value if isinstance(item.value, list) else [item.value]
            terms = [*names, *(v for v in values if isinstance(v, str))]
            if is_bike:
                terms.extend({"hours.day_type": ["工作日", "上班日"], "hours.weather": ["天气", "晴天", "薄雾"]}.get(item.field, []))
            if any(term.casefold() in self.question.casefold() for term in terms):
                named.add(item.field)
            for clause in re.split(r"[，,。；;]", self.question):
                if re.search(r"保留|保持|沿用|不变|照旧|不动", clause) and not re.search(
                    r"改(?:为|成)|换成|只看|仅看", clause
                ) and any(term.casefold() in clause.casefold() for term in terms):
                    retained.add(item.field)
        intent = bool(re.search(r"只看|仅看|限制|要求|再加|加上|增加|过滤|筛选(?:为|条件改)", self.question))
        existing = {f.field for f in old}
        for item in proposed_filters:
            if (item.field not in retained or item.field not in existing) and (
                item.field in named or (intent and not explicit_fields and (item.field not in existing or not named))
            ):
                touched.add(item.field)
        touched.update(explicit_fields)
        additive = bool(re.search(r"再加|再要求|加上|增加|新增", self.question)) and not re.search(r"更正|改为|改成|替换", self.question)
        try:
            merged = merge_filters(old, [*proposed_filters, *self.bike_bounds], touched=touched, clear_fields=clear_fields, additive=additive)
        except FilterConflict as exc:
            raise ClarificationRequired(str(exc), ["filters"]) from None
        fields["filters"] = [item.model_dump(mode="json") for item in merged]
        if self.clear_groups:
            fields.update(group_by=[], date_grain=None)
        elif self.group_change:
            fields.update(group_by=proposed.group_by, date_grain=proposed.date_grain)
        elif not previous:
            fields.update(group_by=[], date_grain=None)
        request = KPIRequest.model_validate(fields)
        # Proposals are tentative. A failed plan must not poison the next retry's filters.
        # Only confirm_kpi, after successful execution, may replace confirmed conditions.
        return request

    def confirm_kpi(self, result, request):
        if result["status"] != "succeeded":
            return
        self.context = AnalysisContext(
            metric=request.kpi, kpi_request=request, query_kind="kpi",
            start_date=request.start_date.isoformat() if request.start_date else None,
            end_date=request.end_date.isoformat() if request.end_date else None,
            snapshot_id=result["snapshot_id"], metric_version=result["metric_version"],
            catalog_version=self.model["revision"], last_query_id=result["query_id"],
        )
        self.successful_queries.append(result["query_id"])
