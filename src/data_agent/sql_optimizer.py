"""Small, equivalence-only rewrite search. No model-generated SQL is trusted here."""

import math
from dataclasses import dataclass, field

import duckdb
import sqlglot
from sqlglot import exp

from .query_policy import explain_plan


def _replacement(node):
    if (
        isinstance(node, exp.In)
        and node.expressions
        and all(isinstance(arg, (exp.Literal, exp.Null, exp.Boolean)) for arg in node.expressions)
    ):
        values = {arg.sql(): arg for arg in node.expressions}
        if len(values) < len(node.expressions):
            clone = node.copy()
            clone.set("expressions", [v.copy() for v in values.values()])
            return clone, "deduplicate_in_literals"
    if isinstance(node, (exp.And, exp.Or)):
        left, right = node.this, node.expression
        for a, b in ((left, right), (right, left)):
            if isinstance(a, exp.Boolean):
                if a.this is isinstance(node, exp.And):
                    return b.copy(), "remove_identity_boolean"
        if (
            left == right
            and isinstance(left, (exp.EQ, exp.NEQ, exp.GT, exp.LT, exp.GTE, exp.LTE))
            and isinstance(left.this, exp.Column)
            and isinstance(left.expression, exp.Literal)
        ):
            return left.copy(), "deduplicate_simple_predicate"
    return None


def alternatives(sql):
    tree = sqlglot.parse_one(sql, read="duckdb")
    out = []
    for i, node in enumerate(tree.walk()):
        replacement = _replacement(node)
        if replacement:
            expression, rule = replacement
            candidate = tree.copy()
            branch = next(n for index, n in enumerate(candidate.walk()) if index == i)
            branch.replace(expression)
            out.append((candidate.sql(dialect="duckdb"), rule))
        if len(out) >= 16:
            break
    return out


@dataclass
class Node:
    sql: str
    rules: tuple
    visits: int = 0
    reward: float = 0
    children: list = field(default_factory=list)
    pending: list | None = None


def search(connection, sql, initial, *, limit=8):
    candidates = alternatives(sql)
    if not candidates:
        return sql, initial, None
    root = Node(sql, (), pending=candidates)
    visited = {sql}
    selected, selected_plan, selected_rules = sql, initial, ()
    evaluated = 0

    def cost(plan, statement):
        return (plan.peak_rows + plan.scan_rows, len(statement), statement)

    for _ in range(limit):
        path = [root]
        while path[-1].pending == [] and path[-1].children:
            parent = path[-1]
            path.append(
                max(
                    parent.children,
                    key=lambda n: (
                        n.reward / n.visits
                        + math.sqrt(2 * math.log(max(parent.visits, 1)) / n.visits)
                    ),
                )
            )
        node = path[-1]
        if node.pending is None:
            node.pending = alternatives(node.sql)
        while node.pending and node.pending[0][0] in visited:
            node.pending.pop(0)
        if not node.pending:
            for n in path:
                n.visits += 1
            if not root.children:
                break
            continue
        statement, rule = node.pending.pop(0)
        visited.add(statement)
        try:
            plan = explain_plan(connection, statement)
        except duckdb.Error:
            continue
        evaluated += 1
        child = Node(statement, (*node.rules, rule))
        node.children.append(child)
        path.append(child)
        reward = (initial.peak_rows + initial.scan_rows + 1) / (plan.peak_rows + plan.scan_rows + 1)
        for n in path:
            n.visits += 1
            n.reward += reward
        if cost(plan, statement) < cost(selected_plan, selected):
            selected, selected_plan, selected_rules = statement, plan, child.rules
    return (
        selected,
        selected_plan,
        {
            "strategy": "bounded_uct",
            "evaluated": evaluated,
            "rules": list(selected_rules),
            "original_cost": initial.peak_rows + initial.scan_rows,
            "selected_cost": selected_plan.peak_rows + selected_plan.scan_rows,
        },
    )
