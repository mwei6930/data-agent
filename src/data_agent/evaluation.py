import json
from collections import defaultdict
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from time import perf_counter

import pandas as pd

from .agent import AgentRunner
from .common import atomic_json, dumps, now
from .config import PROJECT_ROOT
from .ingestion import FILES
from .query import QueryService


def build_cases():
    cases = []
    metric_labels = {
        "merchandise_amount": "商品金额",
        "order_count": "去重订单数",
        "average_order_value": "客单价",
    }
    scenarios = [
        ({}, "全部历史数据"),
        ({"state": "SP"}, "SP州"),
        ({"state": "RJ"}, "RJ州"),
        ({"state": "MG"}, "MG州"),
        ({"start_date": "2018-01-01", "end_date": "2018-01-31"}, "2018年1月"),
        ({"start_date": "2017-11-01", "end_date": "2017-11-30"}, "2017年11月"),
        ({"category": "beleza_saude"}, "beleza_saude品类"),
        ({"category": "cama_mesa_banho"}, "cama_mesa_banho品类"),
        ({"state": "SP", "start_date": "2018-01-01", "end_date": "2018-01-31"}, "2018年1月SP州"),
        ({"state": "RJ", "category": "beleza_saude"}, "RJ州beleza_saude品类"),
    ]
    for filters, label in scenarios:
        for metric, label_metric in metric_labels.items():
            cases.append(
                {
                    "id": f"task_{len(cases) + 1:03}",
                    "split": "dev",
                    "question": f"计算{label}最终快照已送达订单的{label_metric}，金额不含运费。",
                    "metric": {"metric": metric, **filters},
                }
            )
    for group, label in [("customer_state", "州"), ("product_category_name", "原始品类")]:
        for filters, scope in [
            ({}, "全部历史数据"),
            ({"start_date": "2018-01-01", "end_date": "2018-01-31"}, "2018年1月"),
            ({"state": "SP"}, "SP州"),
        ]:
            for metric, label_metric in metric_labels.items():
                cases.append(
                    {
                        "id": f"task_{len(cases) + 1:03}",
                        "split": "dev",
                        "question": f"按{label}分组计算{scope}已送达订单的{label_metric}。使用数据中的原始维度值。",
                        "metric": {"metric": metric, "group_by": [group], **filters},
                    }
                )
    for metric, label_metric in list(metric_labels.items())[:2]:
        cases.append(
            {
                "id": f"task_{len(cases) + 1:03}",
                "split": "dev",
                "question": f"计算2016年1月已送达订单的{label_metric}，没有订单时返回零。",
                "metric": {"metric": metric, "start_date": "2016-01-01", "end_date": "2016-01-31"},
            }
        )
    for i in range(10):
        metric = list(metric_labels)[i % 3]
        filters = (
            {"start_date": "2018-02-01", "end_date": "2018-02-28"} if i < 5 else {"state": "BA"}
        )
        groups = ["order_date"] if i < 5 else ["product_category_name", "customer_state"]
        cases.append(
            {
                "id": f"holdout_{i + 1:03}",
                "split": "holdout",
                "question": f"在{dumps(filters)}范围内，按照{dumps(groups)}汇总已送达订单的{metric_labels[metric]}。",
                "metric": {"metric": metric, "group_by": groups, **filters},
            }
        )
    return cases


def ensure_cases():
    path = PROJECT_ROOT / "evals" / "tasks.jsonl"
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join(dumps(c) for c in build_cases()) + "\n", encoding="utf-8")
    return path


def reference_frame(source: Path):
    """Independent CSV joins, deliberately separate from the pipeline SQL."""
    frames = {
        t: pd.read_csv(source / name, dtype=str, keep_default_na=False) for t, name in FILES.items()
    }
    delivered = frames["orders"].loc[frames["orders"].order_status == "delivered"]
    records = frames["order_items"].merge(delivered, on="order_id", validate="many_to_one")
    records = records.merge(frames["customers"], on="customer_id", validate="many_to_one")
    records = records.merge(frames["products"], on="product_id", validate="many_to_one")
    records["order_date"] = records.order_purchase_timestamp.str[:10]
    records["product_category_name"] = records.product_category_name.replace("", "unknown")
    return records


def reference_rows(source: Path, spec, frame=None):
    """Independent CSV/Decimal implementation. No project SQL or snapshot tables are used."""
    records = reference_frame(source) if frame is None else frame
    for key, field in [
        ("start_date", "order_date"),
        ("end_date", "order_date"),
        ("state", "customer_state"),
        ("category", "product_category_name"),
    ]:
        if spec.get(key) is not None:
            if key == "start_date":
                records = records.loc[records[field] >= spec[key]]
            elif key == "end_date":
                records = records.loc[records[field] <= spec[key]]
            else:
                records = records.loc[records[field] == spec[key]]
    groups = spec.get("group_by", [])
    buckets = defaultdict(list)
    for row in records.to_dict("records"):
        buckets[tuple(row[g] for g in groups)].append(row)
    if not groups and not buckets:
        buckets[()] = []
    output = []
    metric = spec["metric"]
    for key, rows in sorted(buckets.items()):
        amount = sum((Decimal(row["price"]) for row in rows), Decimal("0"))
        count = len({row["order_id"] for row in rows})
        value = (
            amount.quantize(Decimal("0.01"))
            if metric == "merchandise_amount"
            else count
            if metric == "order_count"
            else (amount / Decimal(count)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            if count
            else None
        )
        output.append(
            dict(zip(groups, key, strict=True))
            | {
                metric: None
                if value is None
                else str(value)
                if isinstance(value, Decimal)
                else value
            }
        )
    return output


def rows_equal(actual, expected):
    """Exact numeric equivalence; retain column names, dimensions and duplicate rows."""
    numeric = {"merchandise_amount", "order_count", "average_order_value"}

    def canonical(rows):
        result = []
        for row in rows:
            item = dict(row)
            for key in numeric & item.keys():
                if item[key] is not None:
                    item[key] = str(Decimal(str(item[key])).normalize())
            result.append(dumps(item))
        return sorted(result)

    try:
        return canonical(actual) == canonical(expected)
    except (ValueError, ArithmeticError):
        return False


def evaluate(
    settings,
    source: Path,
    dataset_id="olist",
    mode="contracts",
    split="dev",
    limit=None,
    case_ids=None,
    progress=None,
):
    from math import ceil

    from .catalog import Catalog
    from .common import DataAgentError, uid
    from .model import ModelClient
    from .tools import Tools

    if mode not in ("contracts", "live", "baseline"):
        raise ValueError("mode 仅支持 contracts、live 或 baseline。")
    if split not in ("dev", "holdout"):
        raise ValueError("split 仅支持 dev 或 holdout。")
    cases = [json.loads(line) for line in ensure_cases().read_text(encoding="utf-8").splitlines()]
    cases = [c for c in cases if c["split"] == split]
    if case_ids:
        missing = set(case_ids) - {c["id"] for c in cases}
        if missing:
            raise ValueError("所选任务不存在于当前 split：" + ",".join(sorted(missing)))
        cases = [c for c in cases if c["id"] in case_ids]
    if limit is not None:
        if limit < 1:
            raise ValueError("limit 必须大于零。")
        cases = cases[:limit]
    if not cases:
        raise ValueError("没有可运行的任务。")
    queries = QueryService(settings)
    snapshot = Catalog(settings).latest(dataset_id)
    if not snapshot:
        raise DataAgentError("请先发布数据快照。")
    snapshot_id = snapshot["snapshot_id"]
    reference = reference_frame(source)
    context = Tools(settings, dataset_id).context() if mode == "baseline" else None
    client = ModelClient(settings) if mode == "baseline" else None
    report_id = uid("evaluation")
    folder = settings.home / "reports"
    archive = folder / "evaluations"
    archive.mkdir(exist_ok=True, parents=True)
    report = {
        "report_id": report_id,
        "mode": mode,
        "split": split,
        "created_at": now(),
        "dataset_id": dataset_id,
        "snapshot_id": snapshot_id,
        "model": settings.model if mode != "contracts" else None,
        "provider": settings.provider if mode != "contracts" else None,
        "thinking": settings.model_thinking if mode != "contracts" else None,
        "planned_total": len(cases),
        "total": 0,
        "passed": 0,
        "status": "running",
        "results": [],
        "note": "评估保存的查询结果与Agent完成状态，不等同于逐句验证自然语言回答。contracts不调用模型。数值精确等价比较，列名和维度必须一致。",
    }

    def save():
        values = [item["duration_ms"] for item in report["results"]]
        report["total"] = len(values)
        report["passed"] = sum(item["passed"] for item in report["results"])
        report["result_accuracy"] = report["passed"] / len(cases)
        report["usage"] = {
            key: sum(item.get("usage", {}).get(key, 0) for item in report["results"])
            for key in ("input_tokens", "output_tokens", "cache_hit_tokens", "cache_miss_tokens")
        }
        report["mean_duration_ms"] = round(sum(values) / len(values), 2) if values else 0
        report["p95_duration_ms"] = sorted(values)[ceil(len(values) * 0.95) - 1] if values else 0
        for path in [archive / f"{report_id}.json", folder / f"evaluation-{mode}-{split}.json"]:
            atomic_json(path, report)

    save()
    for task in cases:
        start = perf_counter()
        expected = reference_rows(source, task["metric"], reference)
        query = {"rows": [], "status": "failed"}
        details, complete = {}, True
        try:
            if mode == "contracts":
                query = queries.execute(
                    dataset_id=dataset_id, snapshot_id=snapshot_id, metric=task["metric"]
                )
                details = {"query_id": query["query_id"], "status": query["status"]}
            elif mode == "live":
                run = AgentRunner(settings, dataset_id).run(task["question"])
                if run["query_ids"]:
                    query = queries.get(run["query_ids"][-1])
                complete = run["status"] == "completed"
                details = {
                    "agent_run_id": run["agent_run_id"],
                    "status": run["status"],
                    "query_ids": run["query_ids"],
                    "usage": run["usage"],
                    "tool_calls": run["tool_calls"],
                    "response_model": run.get("response_model"),
                }
                if not complete:
                    details["error"] = run["answer"]
            else:
                instruction = (
                    '仅返回JSON：{"sql":"SELECT ..."}，为问题生成只读DuckDB SQL。不调用工具。'
                    "维度使用原始字段名；指标输出列名使用对应的固定英文指标名。金额和客单价保留2位小数。"
                    "订单数用相同筛选范围的COUNT DISTINCT order_id；没有订单的金额或订单数返回0。"
                    "表结构和指标定义：" + dumps(context) + "\n问题：" + task["question"]
                )
                from .egress import model_scope
                with model_scope([dataset_id]):
                    value, usage = client.generate_json(
                        [{"role": "user", "content": instruction}],
                        {
                            "type": "object",
                            "properties": {"sql": {"type": "string"}},
                            "required": ["sql"],
                        },
                    )
                if not isinstance(value.get("sql"), str):
                    raise DataAgentError("基线未返回 SQL 字符串。")
                query = queries.execute(
                    dataset_id=dataset_id, snapshot_id=snapshot_id, sql=value["sql"]
                )
                details = {
                    "query_id": query["query_id"],
                    "status": query["status"],
                    "usage": usage,
                    "response_model": client.response_model,
                }
            passed = (
                complete
                and query["status"] == "succeeded"
                and not query.get("truncated", False)
                and query.get("snapshot_id") == snapshot_id
                and rows_equal(query["rows"], expected)
            )
        except DataAgentError as exc:
            passed = False
            details = {
                "status": "model_error",
                "error": str(exc),
                "usage": client.last_usage if client else {},
            }
        outcome = {
            "id": task["id"],
            "passed": passed,
            "duration_ms": round((perf_counter() - start) * 1000, 2),
            **details,
            "expected_rows": len(expected),
            "actual_rows": len(query["rows"]),
        }
        if not passed:
            outcome["expected_preview"] = expected[:3]
            outcome["actual_preview"] = query["rows"][:3]
            outcome.setdefault(
                "error", query.get("error") or "查询结果或Agent完成状态不匹配参考结果。"
            )
        report["results"].append(outcome)
        save()
        if progress:
            progress(
                {
                    "case": task["id"],
                    "completed": report["total"],
                    "planned": len(cases),
                    "passed": passed,
                    "status": outcome["status"],
                }
            )
        if any(code in outcome.get("error", "") for code in ("HTTP 401", "HTTP 402", "HTTP 429")):
            report["status"] = "aborted"
            report["abort_reason"] = outcome["error"]
            break
    if report["status"] == "running":
        report["status"] = "completed"
    report["finished_at"] = now()
    save()
    return report
