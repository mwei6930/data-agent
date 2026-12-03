"""Explain supported aggregates from authorized, confirmed query results."""

import re

from .common import DataAgentError
from .query import QueryService

EXPLAIN_ONLY = re.compile(
    r"只解释|仅解释|只(?:说明|引用)(?:口径|刚才|上[一轮次条]|为什么|这个|已查)|"
    r"(?:别|不用|无需|不必|不要|不再|不执行新|不得)(?:另|重新|再)?"
    r"(?:跑)?(?:查数|查询|查(?:数据|[。！？，,.!?]|$))"
)
DAILY_ADDITIVITY = re.compile(r"逐[日天]|每天|每日|购买日|日行|日结果|按[日天]|分组.*去重")
DAILY_VALUE = re.compile(r"给[^，。]{0,12}(?:合计|总数)|合共多少|合计是多少|一共多少")
HISTORY = re.compile(r"刚才|上一(?:轮|条|次)|前(?:一)?轮|这个数|那几行|已查")
NUMBER_WITH_UNIT = re.compile(r"[\d,.]+\s*(?:单|次|小时|元|BRL|%|％)")


def explanation_requested(question):
    if EXPLAIN_ONLY.search(question):
        return True
    return bool(HISTORY.search(question) and re.search(r"(?:为什么|为何|怎么(?:算|来)|解释)", question)
                and not re.search(r"重新查|另查|再查|重查|改(?:成|为)|换成|调查", question))


def explain_from_history(settings, dataset, binding, active, history):
    """Returns a local explanation and only the sources that support the rendered number."""
    question = binding.question
    if not explanation_requested(question):
        return None
    daily = not dataset.startswith("asset_") and DAILY_ADDITIVITY.search(question)
    if not dataset.startswith("asset_") and re.search(r"按(?:商品)?品类分组|各品类.*相加", question):
        return (
            "一个订单可能包含多个品类。按品类分别对订单号去重后，直接相加会重复计算跨品类订单。"
            "要得到相同范围的唯一订单数，需要对整个范围单独去重。",
            [],
        )
    if daily:
        answer = ("每笔订单只对应一个购买日期。筛选范围相同、按购买日逐日去重且结果完整时，"
                  "各日的订单数可相加得到区间内的去重订单数。")
        if not DAILY_VALUE.search(question):
            return answer, []
        operation, metric, grain = "sum_daily", "order_count", ["order_date"]
    elif dataset == "asset_bike_hours" and active.metric == "observed_hours" and HISTORY.search(question) and re.search(
        r"日历小时|(?:乘以|乘)\s*24|观测(?:小时|分母)|有记录", question
    ):
        answer = ("观测小时按当前日期与筛选条件下实际存在的小时记录计数。"
                  "日历小时涵盖整个日期区间，其中有些时段可能不满足筛选或缺少观测。"
                  "缺观测时不能将其记成零次租借。")
        operation, metric, grain = "scalar", "observed_hours", []
    else:
        return None

    query = confirmed_source(settings, dataset, binding, active, history)
    if not query or active.metric != metric:
        return answer + " 当前范围缺少可核对的历史结果，无法给出具体数值。", []
    context = query["context"]
    rows = query["rows"]
    governed = context.get("_governed", {})
    request = governed.get("request") if governed else context
    if request.get("group_by", []) != grain or request.get("date_grain"):
        return answer + " 当前结果的分组无法支持这个数值。", []
    if operation == "sum_daily":
        definition = context.get("_semantic", {}).get("definition", {})
        dates = {row.get("order_date") for row in rows}
        valid = (query["metric_version"] == "olist_delivered_v1"
                 and (definition.get("operation"), definition.get("column")) == ("count_distinct", "order_id")
                 and None not in dates and len(dates) == len(rows))
        unit = "单"
    else:
        definition = governed.get("definition", {})
        valid = len(rows) == 1 and definition.get("operation") == "count_rows"
        unit = "小时"
    if not valid or any(type(row.get(metric)) is not int or row[metric] < 0 for row in rows):
        return answer + " 当前历史结果无法支持这个数值。", []
    value = sum(row[metric] for row in rows)
    source = {key: query[key] for key in ("query_id", "dataset_id", "snapshot_id", "metric_version")}
    source.update(metric=metric, operation=operation, value=value, scope=request,
                  rows=[{key: row[key] for key in [*grain, metric]} for row in rows])
    return answer + f" 按上轮结果计算为 **{value:,} {unit}**。", [source]


def confirmed_source(settings, dataset, binding, active, history):
    query_id = active.last_query_id
    if not query_id or not any(
        query_id in message.get("_application_result", {}).get("query_ids", []) for message in history
    ):
        return None
    if binding.reset or any(
        name in binding.clear or (name in binding.forced and binding.forced[name] != getattr(active, name))
        for name in ("start_date", "end_date", "state", "category")
    ) or re.search(r"改(?:成|为)|换成|另一个|只看|去掉|取消|撤销|移除", binding.question):
        return None
    try:
        query = QueryService(settings).get(query_id)
    except DataAgentError:
        return None
    if (query["dataset_id"], query["snapshot_id"], query["metric_version"]) != (
        dataset, active.snapshot_id, active.metric_version
    ) or query["status"] != "succeeded" or query["truncated"]:
        return None
    context = query["context"]
    if active.query_kind == "metric" and all(context.get(k) == v for k, v in active.parameters().items()):
        return query if context.get("_semantic", {}).get("catalog_version") == active.catalog_version else None
    if active.query_kind == "kpi" and active.kpi_request:
        governed = context.get("_governed", {})
        if (governed.get("revision") == active.catalog_version
                and governed.get("request") == active.kpi_request.model_dump(mode="json")):
            return query
    return None
