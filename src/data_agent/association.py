import json
from collections import defaultdict
from heapq import nsmallest
from itertools import combinations, permutations
from math import fsum, isfinite, sqrt
from random import Random
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from .access import PolicyStore
from .catalog import Catalog
from .common import DataAgentError, dumps, now, uid

SHUFFLES = 1999
EXACT_MAX = 7
RULE_COLUMNS = [
    "antecedent",
    "consequent",
    "joint_count",
    "antecedent_count",
    "consequent_count",
    "basket_count",
    "support",
    "confidence",
    "lift",
]
RESULT_LABELS = {"correlation": "相关性", "basket_rules": "交易关联规则"}


class CorrelationSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")
    x_column: str
    y_column: str
    method: Literal["pearson", "spearman"] = "pearson"


class BasketSpec(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    order_column: str
    item_column: str
    layout: Literal["lines", "baskets"] = "lines"
    min_count: int = Field(default=2, ge=2, le=5000)
    min_support: float = Field(default=0.005, gt=0, le=1)
    min_confidence: float = Field(default=0.2, ge=0, le=1)
    min_lift: float = Field(default=1.0, ge=0, le=5000)
    max_items: Literal[2, 3] = 3
    limit: int = Field(default=100, ge=1, le=500)


def require_input(result, left, right, max_rows):
    if result["truncated"]:
        raise DataAgentError("来源结果已截断，请缩小查询范围后再分析。")
    if left == right or not {left, right} <= set(result["columns"]):
        raise DataAgentError("请选择来源中两个不同的字段。")
    rows = result["rows"]
    if not 1 <= len(rows) <= max_rows:
        raise DataAgentError(f"来源须包含 1 至 {max_rows:,} 行。")
    return rows


def unit_centered(values):
    if min(values) == max(values):
        raise DataAgentError("至少一个字段为常量，无法计算相关系数。")
    # Center before normalizing to keep the statistic scale invariant.
    scale = max(map(abs, values))
    scaled = [value / scale for value in values]
    center = fsum(scaled) / len(scaled)
    deviations = [value - center for value in scaled]
    norm = sqrt(fsum(value * value for value in deviations))
    return [value / norm for value in deviations]


def average_ranks(values):
    ranks = [0.0] * len(values)
    order = sorted(range(len(values)), key=values.__getitem__)
    start = 0
    while start < len(order):
        end = start + 1
        while end < len(order) and values[order[end]] == values[order[start]]:
            end += 1
        for pos in order[start:end]:
            ranks[pos] = (start + 1 + end) / 2
        start = end
    return ranks


def dot(left, right):
    return fsum(x * y for x, y in zip(left, right, strict=True))


def permutation_test(left, right, observed):
    threshold = abs(observed) - 1e-12
    if len(left) <= EXACT_MAX:
        extreme, total = 0, 0
        for sample in permutations(right):
            extreme += abs(dot(left, sample)) >= threshold
            total += 1
        return extreme / total, total, "exact"
    rng = Random(0)
    sample = right.copy()
    extreme = 0
    for _ in range(SHUFFLES):
        rng.shuffle(sample)
        extreme += abs(dot(left, sample)) >= threshold
    return (extreme + 1) / (SHUFFLES + 1), SHUFFLES, "monte_carlo"


def correlation(result, spec):
    rows = require_input(result, spec.x_column, spec.y_column, 2000)
    points = []
    try:
        for row in rows:
            x, y = row[spec.x_column], row[spec.y_column]
            if x is None or y is None:
                continue
            if isinstance(x, bool) or isinstance(y, bool):
                raise ValueError
            pair = float(x), float(y)
            if not all(isfinite(value) and abs(value) <= 1e100 for value in pair):
                raise ValueError
            points.append(pair)
    except (ValueError, TypeError, KeyError, OverflowError):
        raise DataAgentError("观测字段须为有限数值，缺失值请使用 NULL。") from None
    if len(points) < 4:
        raise DataAgentError("相关性至少需要 4 对完整观测。")
    points.sort()
    left, right = zip(*points, strict=True)
    if spec.method == "spearman":
        left, right = average_ranks(left), average_ranks(right)
    left, right = unit_centered(left), unit_centered(right)
    coefficient = max(-1.0, min(1.0, dot(left, right)))
    p_value, trials, test = permutation_test(left, right, coefficient)
    summary = {
        "method": spec.method,
        "paired_count": len(points),
        "null_pairs": len(rows) - len(points),
        "coefficient": coefficient,
        "p_value": p_value,
        "permutation_count": trials,
        "test": test,
    }
    return summary, points


def basket_label(value):
    if type(value) not in (str, int):
        raise DataAgentError("订单和商品标识须为非空文本或整数。")
    label = str(value).strip()
    if not 1 <= len(label) <= 120:
        raise DataAgentError("订单和商品标识须为 1 至 120 个字符。")
    return label


def basket_transactions(result, spec):
    rows = require_input(result, spec.order_column, spec.item_column, 10_000)
    orders = defaultdict(set)
    for row in rows:
        order = basket_label(row.get(spec.order_column))
        raw = row.get(spec.item_column)
        if spec.layout == "baskets":
            if order in orders:
                raise DataAgentError("商品列表模式要求每个订单一行。")
            if not isinstance(raw, list) or not 1 <= len(raw) <= 100:
                raise DataAgentError("商品列表字段须为非空 SQL 列表，每行最多 100 项。")
            items = {basket_label(value) for value in raw}
        else:
            items = {basket_label(raw)}
        orders[order].update(items)
        if len(orders[order]) > 30:
            raise DataAgentError("单个订单最多支持 30 个不同商品，请使用较粗的品类字段。")
    if not 2 <= len(orders) <= 5000:
        raise DataAgentError("需要 2 至 5,000 个订单，请调整来源查询。")
    if sum(map(len, orders.values())) > 30_000:
        raise DataAgentError("去重后的订单商品组合超过 30,000 行，请缩小范围。")
    return orders


def frequent_itemsets(orders, spec):
    item_orders = defaultdict(set)
    for number, items in enumerate(orders.values()):
        for item in items:
            item_orders[item].add(number)
    total = len(orders)

    def frequent(occurrences):
        count = len(occurrences)
        return count >= spec.min_count and count / total >= spec.min_support

    singles = {
        (item,): item_orders[item] for item in sorted(item_orders) if frequent(item_orders[item])
    }
    if len(singles) > 80:
        raise DataAgentError("满足支持度的商品超过 80 个，请提高最低支持度或改用商品品类。")
    counts = {items: len(occurrences) for items, occurrences in singles.items()}
    for (left,), (right,) in combinations(singles, 2):
        orders_in_common = singles[(left,)] & singles[(right,)]
        if frequent(orders_in_common):
            counts[(left, right)] = len(orders_in_common)
    if spec.max_items == 3:
        for (first,), (second,), (third,) in combinations(singles, 3):
            if any(pair not in counts for pair in combinations((first, second, third), 2)):
                continue
            orders_in_common = singles[(first,)] & singles[(second,)] & singles[(third,)]
            if frequent(orders_in_common):
                counts[(first, second, third)] = len(orders_in_common)
    return counts


def qualifying_rules(counts, total, spec):
    for items, joint in counts.items():
        for size in range(1, len(items)):
            for left in combinations(items, size):
                right = tuple(item for item in items if item not in left)
                confidence = joint / counts[left]
                lift = joint * total / (counts[left] * counts[right])
                if confidence >= spec.min_confidence and lift >= spec.min_lift:
                    yield {
                        "antecedent": dumps(left),
                        "consequent": dumps(right),
                        "joint_count": joint,
                        "antecedent_count": counts[left],
                        "consequent_count": counts[right],
                        "basket_count": total,
                        "support": joint / total,
                        "confidence": confidence,
                        "lift": lift,
                    }


def basket_rules(result, spec):
    orders = basket_transactions(result, spec)
    counts = frequent_itemsets(orders, spec)
    top = nsmallest(
        spec.limit + 1,
        qualifying_rules(counts, len(orders), spec),
        key=lambda row: (
            -row["lift"],
            -row["joint_count"],
            -row["confidence"],
            row["antecedent"],
            row["consequent"],
        ),
    )
    return (
        top[: spec.limit],
        {
            "basket_count": len(orders),
            "distinct_order_items": sum(map(len, orders.values())),
            "frequent_itemsets": sum(len(items) > 1 for items in counts),
        },
        len(top) > spec.limit,
    )


class AssociationService:
    def __init__(self, settings):
        self.settings = settings
        self.catalog = Catalog(settings)
        self.policies = PolicyStore(self.catalog)

    def run(self, input_id, spec):
        from .analysis import resolve_result

        origin = resolve_result(self.settings, input_id)
        self.policies.check_source(origin["source"])
        if isinstance(spec, CorrelationSpec):
            kind = "correlation"
            summary, points = correlation(origin, spec)
            columns, rows, truncated = list(summary), [summary], False
            evidence = {"points": points}
        else:
            kind = "basket_rules"
            rows, summary, truncated = basket_rules(origin, spec)
            columns, evidence = RULE_COLUMNS, {}
        run_id = uid("assoc")
        source = {
            "kind": kind,
            "run_id": run_id,
            "owner": self.settings.actor,
            "input_id": input_id,
            "input": origin["source"],
            "spec": spec.model_dump(),
            "method_version": "association_v1",
            "summary": summary,
        }
        self.policies.check_source(source)
        result = {
            "columns": columns,
            "rows": rows,
            "truncated": truncated,
            "source": source,
            "association": evidence,
        }
        with self.catalog.connect() as ledger:
            ledger.execute("BEGIN")
            ledger.execute(
                "INSERT INTO association_runs VALUES (?,?,?,?,?)",
                [run_id, self.settings.actor, now(), dumps(source), dumps(result)],
            )
            self.catalog.event(kind, run_id, {"input_id": input_id}, connection=ledger)
            ledger.execute("COMMIT")
        return self.get(run_id)

    def get(self, run_id):
        rows = self.catalog.select(
            "SELECT result_json FROM association_runs WHERE run_id=? AND actor=?",
            [run_id, self.settings.actor],
        )
        if not rows:
            raise DataAgentError("当前账号无法查看此关联分析结果。")
        result = json.loads(rows[0]["result_json"])
        self.policies.check_source(result["source"])
        return result
