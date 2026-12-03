"""One bounded interpreter for native/asset profiles and shared investigation stages."""

from collections import defaultdict
from datetime import date
from fractions import Fraction

from .access import PolicyStore
from .access import sql_identifier as ident
from .common import DataAgentError, digest, dumps
from .investigation_rules import InvestigationProfile
from .query import QueryService, quote


def literal(value):
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    return quote(value) if isinstance(value, str) else str(value)


def number(value):
    return Fraction(str(value)) if value is not None else None


def present(value, precision):
    return "无定义" if value is None else f"{float(value):,.{precision}f}"


def change(before, after):
    delta = None if before is None or after is None else after - before
    return {
        "baseline": None if before is None else float(before),
        "current": None if after is None else float(after),
        "change": None if delta is None else float(delta),
        "change_pct": float(100 * delta / before) if before and delta is not None else None,
    }


class ConfiguredInvestigation:
    def __init__(self, service, state):
        self.service, self.state = service, state
        self.profile = InvestigationProfile.model_validate(state["rule_profile"])
        revision = "rules_" + digest(dumps(state["rule_profile"]).encode())[:20]
        if revision != state["rule_revision"]:
            raise DataAgentError("已保存的调查规则校验值不一致。")
        self.spec = state["spec"]
        self.dimension_ids = list(self.profile.dimensions)
        self.bases = [key for key, m in self.profile.metrics.items() if m.operation != "ratio"]
        self.time = f"TRY_CAST({ident(self.profile.time_field)} AS TIMESTAMP)"
        terms = [self.eq(k, v) for k, v in self.profile.base_filters.items()]
        terms += [
            self.eq(self.profile.dimensions[k].field, v)
            for k, v in self.spec.get("filters", {}).items()
        ]
        self.scope = " AND ".join(terms) or "TRUE"
        self.windows = [
            f"{self.time} >= CAST({quote(self.spec[p + '_start'])} AS DATE) AND {self.time} < CAST({quote(self.spec[p + '_end'])} AS DATE)+INTERVAL 1 DAY"
            for p in ("baseline", "current")
        ]
        self.phase = f"CASE WHEN {self.windows[0]} THEN 'baseline' ELSE 'current' END"
        self.where = f"({self.scope}) AND (({self.windows[0]}) OR ({self.windows[1]}))"
        self.table = ident(self.profile.source_table)

    @staticmethod
    def eq(field, value):
        return ident(field) + (" IS NULL" if value is None else "=" + literal(value))

    def query(self, key, sql):
        return self.service._query(self.state, "rules_" + key, sql)

    def aggregate(self, key):
        metric = self.profile.metrics[key]
        if metric.operation == "sum":
            return f"coalesce(SUM(CAST({ident(metric.field)} AS DECIMAL(38,6))),0)"
        if metric.operation == "count_rows":
            return "COUNT(*)"
        if metric.operation == "count_distinct":
            return f"COUNT(DISTINCT {ident(metric.field)})"
        raise DataAgentError("比值由已登记的基础指标计算，不能直接聚合。")

    def values(self, row):
        result = {key: number(row["m" + str(i)]) for i, key in enumerate(self.bases)}
        for key, metric in self.profile.metrics.items():
            if metric.operation == "ratio":
                denominator = result[metric.denominator]
                result[key] = result[metric.numerator] / denominator if denominator else None
        return result

    def quality(self):
        access = PolicyStore(self.service.catalog).authorize(self.state["dataset_id"])
        filtered = bool(self.spec.get("filters") or access.grant and access.grant.where_equals)
        overall = self.query(
            "time_coverage",
            f"SELECT MIN({self.time}) AS first_time, MAX({self.time}) AS last_time, "
            f"COUNT(*) FILTER (WHERE {self.time} IS NULL) AS invalid_time FROM {self.table} WHERE {self.scope}",
        )[0]
        checks = [
            {
                "check": "时间字段可解析",
                "rule_id": "time_parse",
                "status": "failed" if overall["invalid_time"] else "passed",
                "violations": overall["invalid_time"],
                "severity": "block",
            }
        ]
        warnings = []
        expressions = ["COUNT(*) AS records", f"COUNT(DISTINCT {self.time}) AS observed_times"]
        for index, rule in enumerate(self.profile.quality):
            columns = [ident(c) for c in rule.columns]
            if rule.kind == "unique":
                group = columns[0] if len(columns) == 1 else "(" + ",".join(columns) + ")"
                expr = f"COUNT(*)-COUNT(DISTINCT {group})"
            elif rule.kind == "functional_dependency":
                expr = f"COUNT(DISTINCT ({','.join(columns)}))-COUNT(DISTINCT {columns[0]})"
            else:
                if rule.kind == "not_null":
                    bad = " OR ".join(c + " IS NULL" for c in columns)
                elif rule.kind == "range":
                    value = f"TRY_CAST({columns[0]} AS DOUBLE)"
                    terms = [value + " IS NULL", f"NOT isfinite({value})"]
                    if rule.minimum is not None:
                        terms.append(value + "<" + str(rule.minimum))
                    if rule.maximum is not None:
                        terms.append(value + ">" + str(rule.maximum))
                    bad = " OR ".join(terms)
                elif rule.kind in ("values", "not_values"):
                    bad = (
                        columns[0]
                        + " IS NULL OR "
                        + columns[0]
                        + (" NOT IN (" if rule.kind == "values" else " IN (")
                        + ",".join(literal(v) for v in rule.values)
                        + ")"
                    )
                else:
                    bad = (
                        " OR ".join(c + " IS NULL" for c in columns)
                        + " OR abs("
                        + columns[0]
                        + "-("
                        + "+".join(columns[1:])
                        + "))>"
                        + str(rule.tolerance)
                    )
                expr = f"COUNT(*) FILTER (WHERE {bad})"
            expressions.append(expr + f" AS q{index}")
        rows = self.query(
            "quality",
            f"SELECT {self.phase} AS phase, {','.join(expressions)} FROM {self.table} WHERE {self.where} GROUP BY phase ORDER BY phase",
        )
        for phase in ("baseline", "current"):
            row = next((r for r in rows if r["phase"] == phase), {})
            checks.append(
                {
                    "check": "期间有观测记录",
                    "rule_id": "observed_rows",
                    "phase": phase,
                    "status": "passed" if row.get("records") else "failed",
                    "severity": "block",
                }
            )
            for index, rule in enumerate(self.profile.quality):
                violations = row.get(f"q{index}", 0)
                checks.append(
                    {
                        "check": rule.label,
                        "rule_id": rule.id,
                        "phase": phase,
                        "violations": violations,
                        "status": "failed" if violations else "passed",
                        "severity": rule.severity,
                    }
                )
                if violations and rule.severity == "warn":
                    warnings.append(f"{phase}：{rule.label}发现 {violations} 条异常。")
            if self.profile.frequency and not filtered:
                days = (
                    date.fromisoformat(self.spec[phase + "_end"])
                    - date.fromisoformat(self.spec[phase + "_start"])
                ).days + 1
                expected = days * (24 if self.profile.frequency == "hour" else 1)
                if row.get("observed_times", 0) != expected:
                    warnings.append(
                        f"{phase}：观测时点 {row.get('observed_times', 0)}，完整日历预期 {expected}。缺观测不补零，不能据此断定漏数或原因。"
                    )
        if filtered:
            warnings.append(
                "当前为权限或业务筛选后的子集，未评估全量日历覆盖，不将被筛掉的小时当作缺测。"
            )
        lengths = [
            (
                date.fromisoformat(self.spec[p + "_end"])
                - date.fromisoformat(self.spec[p + "_start"])
            ).days
            for p in ("baseline", "current")
        ]
        if lengths[0] != lengths[1]:
            warnings.append("两期日历天数不同，总量应结合时长和单位观测量解读。")
        if any(c["status"] == "failed" and c["severity"] == "block" for c in checks):
            self.state.update(
                status="blocked_quality", error="配置的阻断性质量检查失败，不能生成完整调查报告。"
            )
        return {
            "checks": checks,
            "warnings": warnings,
            "observed": rows,
            "coverage": overall,
            "scope": "仅检查当前快照中已授权且满足规则与调查筛选的记录，不证明上游没有漏数。",
        }

    def comparison(self):
        expressions = ",".join(
            self.aggregate(key) + f" AS m{i}" for i, key in enumerate(self.bases)
        )
        values = {}
        for index, phase in enumerate(("baseline", "current")):
            row = self.query(
                "comparison_" + phase,
                f"SELECT {expressions} FROM {self.table} WHERE ({self.scope}) AND ({self.windows[index]})",
            )[0]
            values[phase] = self.values(row)
        metrics = {
            key: {
                p: None if values[p][key] is None else str(values[p][key])
                for p in ("baseline", "current")
            }
            for key in self.profile.metrics
        }
        selected = self.spec["metric"]
        summary = change(values["baseline"][selected], values["current"][selected])
        days = {
            p: (
                date.fromisoformat(self.spec[p + "_end"])
                - date.fromisoformat(self.spec[p + "_start"])
            ).days
            + 1
            for p in ("baseline", "current")
        }
        return {"metrics": metrics, "summary": summary, "calendar": days}

    def leaf_sql(self):
        dims = [
            ident(d.field) + f" AS d{i}" for i, d in enumerate(self.profile.dimensions.values())
        ]
        groups = [f"d{i}" for i in range(len(dims))]
        if not self.profile.allocation:
            expr = [self.aggregate(key) + f" AS m{i}" for i, key in enumerate(self.bases)]
            return f"SELECT {self.phase} AS phase,{','.join(dims + expr)} FROM {self.table} WHERE {self.where} GROUP BY phase,{','.join(groups)}"
        allocation = self.profile.allocation
        expr = [
            self.aggregate(key) + f" AS m{i}"
            for i, key in enumerate(self.bases)
            if self.profile.metrics[key].operation != "count_distinct"
        ]
        first = f"SELECT {self.phase} AS phase,{ident(allocation.entity)} AS _entity,{','.join(dims + expr)}, "
        first += f"SUM(CAST({ident(allocation.weight)} AS DECIMAL(38,6))) AS _weight FROM {self.table} WHERE {self.where} GROUP BY phase,_entity,{','.join(groups)}"
        ranked = f"SELECT *,ROW_NUMBER() OVER (PARTITION BY phase,_entity ORDER BY _weight DESC,{','.join(groups)}) AS _rank FROM grouped"
        final = [
            f"COUNT(*) FILTER (WHERE _rank=1) AS m{i}"
            if self.profile.metrics[key].operation == "count_distinct"
            else f"SUM(m{i}) AS m{i}"
            for i, key in enumerate(self.bases)
        ]
        return f"WITH grouped AS ({first}), ranked AS ({ranked}) SELECT phase,{','.join(groups + final)} FROM ranked GROUP BY phase,{','.join(groups)}"

    def selected_leaf(self, row, phase):
        metric = self.profile.metrics[self.spec["metric"]]
        if metric.operation == "ratio":
            numerator = number(row["m" + str(self.bases.index(metric.numerator))])
            denominator = number(
                self.state["steps"]["comparison"]["metrics"][metric.denominator][phase]
            )
            return numerator / denominator if denominator else None
        return number(row["m" + str(self.bases.index(self.spec["metric"]))])

    def dimensions(self):
        if self.state["steps"]["comparison"]["summary"]["change"] is None:
            return {
                "status": "not_testable",
                "reason": "所选指标存在零分母，不能计算变化贡献。",
                "groups": {},
                "rows": [],
            }
        fields = [f"d{i}" for i in range(len(self.dimension_ids))] + [
            f"m{i}" for i in range(len(self.bases))
        ]
        order = ",".join(f"d{i}" for i in range(len(self.dimension_ids)))
        sql = (
            "WITH leaves AS ("
            + self.leaf_sql()
            + "), limited AS (SELECT *,ROW_NUMBER() OVER (PARTITION BY phase ORDER BY "
            + order
            + ") AS _index FROM leaves) "
        )
        sql += "SELECT phase," + ",".join(
            f"LIST({key} ORDER BY {order}) AS {key}" for key in fields
        )
        sql += f" FROM limited WHERE _index<={self.profile.max_groups + 1} GROUP BY phase ORDER BY phase"
        packed = self.query("dimensions", sql)
        values = {"baseline": {}, "current": {}}
        for row in packed:
            if len(row["d0"]) > self.profile.max_groups:
                raise DataAgentError("配置调查分组超过规则上限，不能用截断数据生成报告。")
            for index in range(len(row["d0"])):
                leaf = {key: row[key][index] for key in fields}
                dims = tuple(leaf[f"d{i}"] for i in range(len(self.dimension_ids)))
                values[row["phase"]][dims] = self.selected_leaf(leaf, row["phase"])
        total = self.state["steps"]["comparison"]["summary"]
        for phase in ("baseline", "current"):
            metric = self.spec["metric"]
            expected = number(self.state["steps"]["comparison"]["metrics"][metric][phase])
            if sum(values[phase].values(), Fraction(0)) != expected:
                raise DataAgentError("配置的维度贡献不能与独立指标汇总对账。")
        groups = {
            key: defaultdict(lambda: [Fraction(0), Fraction(0)]) for key in self.dimension_ids
        }
        detail = []
        for dims in values["baseline"].keys() | values["current"].keys():
            before, after = (values[p].get(dims, Fraction(0)) for p in ("baseline", "current"))
            detail.append(dict(zip(self.dimension_ids, dims, strict=True)) | change(before, after))
            for i, key in enumerate(self.dimension_ids):
                groups[key][dims[i]][0] += before
                groups[key][dims[i]][1] += after
        output = {}
        for key, parts in groups.items():
            output[key] = sorted(
                [
                    {
                        key: name,
                        **change(*pair),
                        "contribution_pct": float(
                            100 * (pair[1] - pair[0]) / number(total["change"])
                        )
                        if total["change"]
                        else None,
                    }
                    for name, pair in parts.items()
                ],
                key=lambda r: (-abs(r["change"]), str(r[key])),
            )
        return {
            "status": "completed",
            "groups": output,
            "rows": detail,
            "method": "各维度分别加回整体变化，不能把维度相加。比值贡献为组内分子/当期全局分母。"
            + (
                "去重实体归入当期权重最高的维度叶子，同权重按维度顺序排序。"
                if self.profile.allocation
                else ""
            ),
        }

    def hypotheses(self):
        items = []
        comparison = self.state["steps"]["comparison"]
        for rule in self.profile.hypotheses:
            if rule.kind == "dimension_driver":
                for dimension in rule.dimensions or self.dimension_ids:
                    rows = self.state["steps"]["dimensions"]["groups"].get(dimension, [])
                    gross = sum(abs(r["change"]) for r in rows)
                    candidates = [
                        r
                        for r in rows
                        if not gross
                        or 100 * abs(r["change"]) / gross >= rule.minimum_gross_share_pct
                    ]
                    for position, row in enumerate(candidates[: self.spec["max_drivers"]]):
                        observed, evidence = {}, []
                        dim_alias = "d" + str(self.dimension_ids.index(dimension))
                        for phase in ("baseline", "current"):
                            fields = ",".join(f"SUM(m{i}) AS m{i}" for i in range(len(self.bases)))
                            sql = f"WITH leaves AS ({self.leaf_sql()}) SELECT {fields} FROM leaves WHERE phase={quote(phase)} AND {dim_alias}"
                            sql += (
                                " IS NULL"
                                if row[dimension] is None
                                else "=" + literal(row[dimension])
                            )
                            key = f"hyp_{rule.id}_{dimension}_{position}_{phase}"
                            verified = self.query(key, sql)[0]
                            verified = {
                                k: (v if v is not None else "0") for k, v in verified.items()
                            }
                            observed[phase] = self.selected_leaf(verified, phase)
                            evidence.append(self.state["queries"]["rules_" + key])
                        result = change(observed["baseline"], observed["current"])
                        if any(
                            abs(result[k] - row[k]) > 1e-7
                            for k in ("baseline", "current", "change")
                        ):
                            raise DataAgentError("配置的分组假设重算与贡献不一致。")
                        same = result["change"] * comparison["summary"]["change"] > 0
                        success = (
                            same
                            if rule.expected_direction == "same"
                            else not same and bool(result["change"])
                        )
                        status = (
                            "inconclusive"
                            if not comparison["summary"]["change"]
                            else "supported"
                            if success
                            else "refuted"
                        )
                        label = self.profile.dimensions[dimension].label
                        items.append(
                            {
                                "rule_id": rule.id,
                                "hypothesis": f"{rule.label}：{label}={row[dimension]}",
                                "dimension": dimension,
                                "group": row[dimension],
                                "status": status,
                                "test_kind": "group_reconciliation",
                                "observed": result,
                                "interpretation": "同向拉动" if same else "反向抵消或无变化",
                                "share_of_net_change_pct": row["contribution_pct"],
                                "query_ids": evidence,
                                "criterion": f"独立重算一致，且分组方向为 {rule.expected_direction}；不构成因果证明。",
                            }
                        )
            elif rule.kind == "component_identity":
                keys = [rule.total, *rule.parts]
                evidence, phases = [], {}
                for index, phase in enumerate(("baseline", "current")):
                    expr = ",".join(self.aggregate(k) + f" AS m{i}" for i, k in enumerate(keys))
                    key = f"identity_{rule.id}_{phase}"
                    row = self.query(
                        key,
                        f"SELECT {expr} FROM {self.table} WHERE ({self.scope}) AND ({self.windows[index]})",
                    )[0]
                    phases[phase] = {k: number(row[f"m{i}"]) for i, k in enumerate(keys)}
                    evidence.append(self.state["queries"]["rules_" + key])
                valid = all(
                    phases[p][rule.total] == sum((phases[p][k] for k in rule.parts), Fraction(0))
                    for p in phases
                )
                parts = [
                    {
                        "metric": k,
                        "label": self.profile.metrics[k].label,
                        **change(phases["baseline"][k], phases["current"][k]),
                    }
                    for k in rule.parts
                ]
                items.append(
                    {
                        "rule_id": rule.id,
                        "hypothesis": rule.label,
                        "status": "supported" if valid else "refuted",
                        "test_kind": "component_identity",
                        "parts": parts,
                        "query_ids": evidence,
                        "criterion": "两期整体均等于组成项之和；仅为核算恒等式。",
                    }
                )
            elif rule.kind == "ratio_factors":
                ratio = self.profile.metrics[rule.ratio]
                nb, nc = (
                    number(comparison["metrics"][ratio.denominator][p])
                    for p in ("baseline", "current")
                )
                ab, ac = (
                    number(comparison["metrics"][rule.ratio][p]) for p in ("baseline", "current")
                )
                result = {
                    "rule_id": rule.id,
                    "hypothesis": rule.label,
                    "test_kind": "accounting_identity",
                    "query_ids": [
                        self.state["queries"]["rules_comparison_" + p]
                        for p in ("baseline", "current")
                    ],
                }
                if not nb or not nc:
                    result.update(status="not_testable", reason="两期分母都需非零。")
                else:
                    volume, rate = (nc - nb) * (ab + ac) / 2, (ac - ab) * (nb + nc) / 2
                    delta = number(comparison["metrics"][ratio.numerator]["current"]) - number(
                        comparison["metrics"][ratio.numerator]["baseline"]
                    )
                    result.update(
                        status="supported" if volume + rate == delta else "refuted",
                        volume_effect=float(volume),
                        value_effect=float(rate),
                        residual=float(delta - volume - rate),
                        method=f"{self.profile.metrics[ratio.denominator].label}因素=(Nc-Nb)×(Ab+Ac)/2；{ratio.label}因素=(Ac-Ab)×(Nb+Nc)/2。未舍入比值参与计算。",
                    )
                items.append(result)
            else:
                items.append(
                    {
                        "rule_id": rule.id,
                        "hypothesis": rule.label,
                        "status": "not_testable",
                        "test_kind": "missing_data",
                        "reason": rule.note,
                        "query_ids": [],
                    }
                )
        return {
            "items": items,
            "selection": "按配置规则选择维度、方向和最小绝对变化占比，再按绝对变化复核前 K 组。配置决定检验条件，不预设结论。",
        }

    def report(self):
        state = self.state
        inputs = []
        for query_id in state["query_ids"]:
            query = QueryService(self.service.settings).get(query_id)
            if query["status"] == "succeeded":
                inputs.append(
                    {
                        "query_id": query_id,
                        "snapshot_id": state["snapshot_id"],
                        "sql": query["normalized_sql"],
                        "access": query["context"].get("_access", []),
                    }
                )
        source = {
            "kind": "metric_investigation",
            "object_id": state["run_id"],
            "run_id": state["run_id"],
            "dataset_id": state["dataset_id"],
            "snapshot_id": state["snapshot_id"],
            "semantic_revision": state["semantic_revision"],
            "rule_revision": state["rule_revision"],
            "catalog_semantic_revision": state.get("catalog_semantic_revision"),
            "profile_id": self.profile.profile_id,
            "metric_version": state["metric_version"],
            "snapshot_metric_version": self.service.catalog.snapshot(state["snapshot_id"])[
                "metric_version"
            ],
            "spec": state["spec"],
            "metric_label": state["metric_label"],
            "precision": self.profile.metrics[self.spec["metric"]].precision,
            "unit": self.profile.metrics[self.spec["metric"]].unit,
            "summary": state["steps"]["comparison"]["summary"],
            "method_version": "configured_investigation_v1",
            "inputs": inputs,
        }
        self.service.policies.check_source(source)
        info = {
            key: state["steps"][key]
            for key in ("quality", "comparison", "dimensions", "hypotheses")
        }
        info["limitations"] = self.profile.limitations
        info["dimension_labels"] = {k: d.label for k, d in self.profile.dimensions.items()}
        lines = [
            f"# {self.profile.label} · {state['metric_label']}变化调查",
            "",
            f"调查 `{state['run_id']}`；快照 `{state['snapshot_id']}`；规则 `{state['rule_revision']}`。",
            f"基期 {self.spec['baseline_start']}—{self.spec['baseline_end']}；对比期 {self.spec['current_start']}—{self.spec['current_end']}。",
            f"筛选：{dumps(self.spec.get('filters', {}))}；{info['quality']['scope']}",
            "",
            "## 两期指标",
            "",
            f"{present(source['summary']['baseline'], source['precision'])} → {present(source['summary']['current'], source['precision'])}；净变化 {present(source['summary']['change'], source['precision'])} {source['unit']}。",
            "",
            "## 质量与可比性",
            "",
        ]
        lines += [
            f"- {c.get('phase', '')} {c['check']}：{c['status']}（{c['severity']}）。"
            for c in info["quality"]["checks"]
        ]
        lines += [f"- 注意：{w}" for w in info["quality"]["warnings"]]
        lines += ["", "## 假设与独立证据", "", info["hypotheses"]["selection"], ""]
        for item in info["hypotheses"]["items"]:
            lines.append(f"- {item['hypothesis']}：{item['status']}。")
            for key in ("observed", "parts", "method", "reason"):
                if key in item:
                    lines.append(
                        "  "
                        + (dumps(item[key]) if isinstance(item[key], (dict, list)) else item[key])
                    )
            if "volume_effect" in item:
                lines.append(
                    f"  分母量因素 {item['volume_effect']}；比率因素 {item['value_effect']}；残差 {item['residual']}。"
                )
            lines.append(
                "  证据："
                + ("、".join("`" + q + "`" for q in item["query_ids"]) or "缺少可验证数据")
            )
        lines += [
            "",
            "## 方法边界",
            "",
            info["dimensions"].get("method", info["dimensions"].get("reason", "")),
            "",
        ]
        lines += ["- " + note for note in self.profile.limitations]
        lines += ["", "## 证据目录", ""] + [
            f"- `{q['query_id']}` · `{q['snapshot_id']}`" for q in inputs
        ]
        info["markdown"] = "\n".join(lines)
        return {
            "columns": ["hypothesis", "status", "evidence"],
            "rows": [
                {
                    "hypothesis": h["hypothesis"],
                    "status": h["status"],
                    "evidence": ", ".join(h["query_ids"]),
                }
                for h in info["hypotheses"]["items"]
            ],
            "source": source,
            "truncated": False,
            "investigation": info,
        }
