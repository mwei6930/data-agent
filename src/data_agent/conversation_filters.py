"""Conjunction-preserving filter merges for persistent governed conversations."""

from collections import defaultdict

from .common import DataAgentError, dumps


class FilterConflict(DataAgentError):
    pass


def _accept(value, condition):
    op, target = condition.op, condition.value
    if op == "is_null":
        return value is None
    if op == "not_null":
        return value is not None
    if value is None:
        return False
    try:
        return {"eq": lambda: value == target, "ne": lambda: value != target,
                "gt": lambda: value > target, "gte": lambda: value >= target,
                "lt": lambda: value < target, "lte": lambda: value <= target,
                "in": lambda: value in target}[op]()
    except TypeError:
        return False


def normalize_filters(filters):
    """Keep AND semantics; reject impossible constraints instead of dropping a bound."""
    groups = defaultdict(list)
    for condition in filters:
        if not any(c.model_dump() == condition.model_dump() for c in groups[condition.field]):
            groups[condition.field].append(condition)
    result = []
    for field, conditions in groups.items():
        if any(c.op == "is_null" for c in conditions):
            if any(c.op != "is_null" for c in conditions):
                raise FilterConflict(f"{field} 的空值条件与其他条件冲突，请确认筛选。")
            result.append(conditions[0])
            continue
        equal = next((c for c in conditions if c.op == "eq"), None)
        members = next((c for c in conditions if c.op == "in"), None)
        if equal is not None:
            if not all(_accept(equal.value, c) for c in conditions):
                raise FilterConflict(f"{field} 的等值或范围条件相互矛盾，请确认筛选。")
            result.append(equal)
            continue
        if members is not None:
            choices = [v for v in members.value if all(_accept(v, c) for c in conditions)]
            if not choices:
                raise FilterConflict(f"{field} 的可选值集合为空，请确认筛选。")
            result.append(members.model_copy(update={"value": list(dict.fromkeys(choices))}))
            continue
        lower = [c for c in conditions if c.op in ("gte", "gt")]
        upper = [c for c in conditions if c.op in ("lte", "lt")]
        try:
            lo = max(lower, key=lambda c: (c.value, c.op == "gt")) if lower else None
            hi = min(upper, key=lambda c: (c.value, c.op != "lt")) if upper else None
            if lo and hi and (lo.value > hi.value or lo.value == hi.value and (lo.op == "gt" or hi.op == "lt")):
                raise FilterConflict(f"{field} 的下界高于上界或区间为空，请更正范围。")
        except TypeError:
            raise FilterConflict(f"{field} 的比较值类型不一致，请确认筛选。") from None
        result.extend(c for c in conditions if c.op not in ("gte", "gt", "lte", "lt"))
        result.extend(c for c in (lo, hi) if c is not None)
    return result


def merge_filters(previous, proposed, *, touched, clear_fields=(), additive=False):
    old, incoming = defaultdict(list), defaultdict(list)
    for condition in previous:
        if condition.field not in clear_fields:
            old[condition.field].append(condition)
    for condition in proposed:
        if condition.field in touched and condition.field not in clear_fields:
            incoming[condition.field].append(condition)
    for field, conditions in incoming.items():
        old[field] = old[field] + conditions if additive else conditions
    merged = normalize_filters([c for conditions in old.values() for c in conditions])
    if len(merged) > 12:
        raise FilterConflict("累计筛选条件超过 12 条，请先撤销部分条件。")
    # Stable order improves inspection and avoids order-only cache differences.
    return sorted(merged, key=lambda c: (c.field, c.op, dumps(c.value)))
