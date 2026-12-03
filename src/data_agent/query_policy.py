import json
from dataclasses import dataclass

from .catalog_transactions import reservation
from .common import DataAgentError
from .latency import timed


def sandbox_config(settings):
    return {
        "enable_external_access": False,
        "threads": 2,
        "memory_limit": settings.query_memory,
        "allow_unsigned_extensions": False,
        "autoinstall_known_extensions": False,
        "autoload_known_extensions": False,
    }


@dataclass(frozen=True)
class QueryPlan:
    peak_rows: int
    scan_rows: int
    operators: list[str]
    full_scan_rows: int = 0
    cartesian: bool = False


def at_most_one(node):
    op = node["name"].strip()
    children = node.get("children", [])
    info = node.get("extra_info", {})
    if op in ("DUMMY_SCAN", "EMPTY_RESULT", "UNGROUPED_AGGREGATE"):
        return True
    # The registered pandas scan reports its exact input length.
    if op == "PANDAS_SCAN" and str(info.get("Estimated Cardinality", "")) in ("0", "1"):
        return True
    if op in ("PROJECTION", "FILTER", "ORDER_BY", "STREAMING_LIMIT") and len(children) == 1:
        return at_most_one(children[0])
    return False


@timed("query.explain")
def explain_plan(connection, sql):
    raw = connection.execute("EXPLAIN (FORMAT JSON) " + sql).fetchone()[1]
    plan = json.loads(raw)
    pending = list(plan)
    operators = []
    peak, scans, full_scan = 0, 0, 0
    cartesian = False
    while pending:
        node = pending.pop()
        pending.extend(node.get("children", []))
        operator = node["name"].strip()
        operators.append(operator)
        if operator == "CROSS_PRODUCT" and not any(at_most_one(child) for child in node["children"]):
            cartesian = True
        value = str(node.get("extra_info", {}).get("Estimated Cardinality", ""))
        if value.isdecimal():
            cardinality = min(int(value), 2**63 - 1)
            peak = max(peak, cardinality)
            if "SCAN" in operator:
                scans += cardinality
                if operator in ("SEQ_SCAN", "TABLE_SCAN", "READ_PARQUET") and not node.get(
                    "extra_info", {}
                ).get("Filters"):
                    full_scan += cardinality
    return QueryPlan(
        peak, min(scans, 2**63 - 1), operators, full_scan, cartesian
    )


def enforce_plan(estimated_rows, limit):
    if estimated_rows > limit:
        raise DataAgentError(
            f"查询计划预计单算子处理 {estimated_rows:,} 行，超过 {limit:,} 行预算。请缩小筛选范围。"
        )


def charge_plan(catalog, query_id, plan, day, *, reused=False):
    settings = catalog.settings
    if not settings.query_plan_budgets:
        return
    budget_fields = {
        "query_scan_rows",
        "query_cost_micros",
        "daily_cost_micros",
        "query_cpu_ms",
        "daily_cpu_ms",
    }
    try:
        config = json.loads(settings.query_plan_budgets)
        workspace = config.get("workspaces", {}).get(settings.tenant, {})
        account = workspace.get("accounts", {}).get(settings.actor, {})
        rate = workspace.get("micros_per_million_scan_rows", 0)
        limits = [workspace.get("limits", {}), account]
        if type(rate) is not int or not 0 <= rate <= 2**63 - 1:
            raise ValueError
        for scope in limits:
            if set(scope) - budget_fields or any(
                type(value) is not int or not 0 <= value <= 2**63 - 1 for value in scope.values()
            ):
                raise ValueError
            if not rate and {"query_cost_micros", "daily_cost_micros"} & scope.keys():
                raise ValueError
    except (TypeError, ValueError, AttributeError) as exc:
        raise DataAgentError("查询预算配置无效。") from exc
    estimated_cost = (plan.scan_rows * rate + 999_999) // 1_000_000
    for scope in limits:
        if plan.scan_rows > scope.get(
            "query_scan_rows", plan.scan_rows
        ) or estimated_cost > scope.get("query_cost_micros", estimated_cost):
            raise DataAgentError("查询的预计扫描行数或费用超出单次预算。")
    cost = 0 if reused else estimated_cost
    with reservation(catalog, "plan-budget/" + day if any("daily_cost_micros" in scope for scope in limits) else None) as connection:
        for scope, actor in zip(limits, (None, settings.actor), strict=True):
            if "daily_cost_micros" not in scope:
                continue
            used = connection.execute(
                """SELECT coalesce(sum(estimated_micros),0) FROM query_plan_charges
                   WHERE day=? AND (? IS NULL OR actor=?)""",
                [day, actor, actor],
            ).fetchone()[0]
            if used + cost > scope["daily_cost_micros"]:
                raise DataAgentError("查询的预计费用超出账号或工作区的每日预算。")
        connection.execute(
            "INSERT INTO query_plan_charges VALUES (?,?,?,?,?)",
            [query_id, settings.actor, day, 0 if reused else plan.scan_rows, cost],
        )


def reserve_cpu(catalog, query_id, day):
    settings = catalog.settings
    try:
        config = json.loads(settings.query_plan_budgets or "{}")
        workspace = config.get("workspaces", {}).get(settings.tenant, {})
        limits = [
            workspace.get("limits", {}),
            workspace.get("accounts", {}).get(settings.actor, {}),
        ]
        available = settings.query_cpu_ms
        with reservation(catalog, "cpu-budget/" + day if any("daily_cpu_ms" in scope for scope in limits) else None) as con:
            for scope, actor in zip(limits, (None, settings.actor), strict=True):
                cap = scope.get("query_cpu_ms", available)
                daily = scope.get("daily_cpu_ms")
                if any(
                    type(x) is not int or x < 0 for x in [cap, *([] if daily is None else [daily])]
                ):
                    raise ValueError
                available = min(available, cap)
                if daily is not None:
                    used = con.execute(
                        """SELECT coalesce(sum(coalesce(actual_ms,reserved_ms)),0)
                           FROM query_cpu_usage WHERE day=? AND (? IS NULL OR actor=?)""",
                        [day, actor, actor],
                    ).fetchone()[0]
                    available = min(available, daily - used)
            if available < 50:
                raise DataAgentError("账号或工作区的实际 CPU 预算已用完。")
            con.execute(
                "INSERT INTO query_cpu_usage VALUES (?,?,?,?,NULL,'reserved')",
                [query_id, settings.actor, day, available],
            )
        return available
    except (TypeError, ValueError, AttributeError) as exc:
        raise DataAgentError("CPU 预算配置无效。") from exc


def settle_cpu(catalog, query_id, used, status):
    # The reservation remains charged if the worker was terminated without telemetry.
    catalog.execute(
        "UPDATE query_cpu_usage SET actual_ms=?,status=? WHERE query_id=?",
        [used, status, query_id],
    )


def plan_risks(plan, settings):
    risks = []
    if plan.cartesian:
        risks.append("计划包含笛卡尔积")
    if (
        settings.query_review_full_scan_rows
        and plan.full_scan_rows >= settings.query_review_full_scan_rows
    ):
        risks.append(f"无过滤扫描预计 {plan.full_scan_rows:,} 行")
    return risks


def reserve_query(catalog, query_id, day, limit):
    with reservation(catalog, "query-budget/" + catalog.settings.actor + "/" + day) as connection:
        used = connection.execute(
            "SELECT count(*) FROM query_execution WHERE actor=? AND day=?",
            [catalog.settings.actor, day],
        ).fetchone()[0]
        if used >= limit:
            raise DataAgentError("当前账户已达到每日查询预算。")
        connection.execute(
            "INSERT INTO query_execution(query_id,actor,day) VALUES (?,?,?)",
            [query_id, catalog.settings.actor, day],
        )
