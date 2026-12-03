import re

from .charts import classify_columns
from .common import DataAgentError

TEMPLATES = {
    "detail": "详细分析",
    "summary": "执行摘要",
    "daily": "日报",
    "weekly": "周报",
    "monthly": "月报",
}
VARS = {"title", "summary", "findings", "timeline", "recommendation"}
CONDITIONS = {"has_anomaly", "has_forecast"}
BLOCK = re.compile(r"{{#if ([a-z_]+)}}(.*?){{/if}}", re.S)
TOKEN = re.compile(r"{{([a-z_]+)}}")
EN_METRICS = {
    "merchandise_amount": "Merchandise value (BRL)",
    "order_count": "Orders",
    "average_order_value": "Average order value (BRL/order)",
}


def template_text(content, values):
    if not 1 <= len(content.strip()) <= 8000:
        raise DataAgentError("模板正文不能为空或超过 8000 字。")
    for match in BLOCK.finditer(content):
        if match[1] not in CONDITIONS or "{{#if" in match[2]:
            raise DataAgentError("模板条件无效，暂不支持嵌套。")
    for name in TOKEN.findall(content):
        if name not in VARS:
            raise DataAgentError(f"未知模板变量 {name}。")
    if "{{" in TOKEN.sub("", BLOCK.sub(lambda m: m[2], content)):
        raise DataAgentError("模板中含有未闭合的变量或条件。")
    content = BLOCK.sub(lambda m: m[2] if values.get(m[1]) else "", content)
    return TOKEN.sub(lambda m: values.get(m[1], ""), content)


def describe(result, en):
    rows = result["rows"]
    source = result["source"]
    count = f"{len(rows):,} returned rows" if en else f"返回 {len(rows):,} 行"
    if result.get("truncated"):
        count += " (truncated)" if en else "（已截断）"
    series = result.get("time_series", {})
    if series.get("observed"):
        first, last = series["observed"][0], series["observed"][-1]
        history = f"{first['date']} {first['actual']:,.2f} → {last['date']} {last['actual']:,.2f}."
        timeline = ("Observed " if en else "历史观测 ") + history
        if rows:
            future = rows[-1]
            timeline += (
                " Forecast " if en else " 预测 "
            ) + f"{future['date']} {future['prediction']:,.2f}."
        events = len(series.get("anomalies", []))
        detail = f". {events} anomaly events." if en else f"。检测到 {events} 个异常事件。"
        return count + detail, timeline, bool(events), bool(rows)

    summary = source.get("summary", {})
    if source.get("kind") == "metric_investigation":
        return (
            f"{source['metric_label']}: {summary['baseline']} → {summary['current']}; change {summary['change']}. Descriptive evidence; not causal."
            if en else f"{source['metric_label']}：{summary['baseline']} → {summary['current']}；净变化 {summary['change']}。已执行质量检查、维度下钻与分组复核；结果不构成因果证明。",
            "", False, False,
        )
    if source.get("kind") == "change_drivers" and "change" in summary:
        metric = source["spec"]["metric"]
        name = EN_METRICS.get(metric, metric) if en else source["metric_label"]
        change = float(summary["change"])
        return (
            (f"{name} changed by {change:+,.2f}." if en else f"{name}净变化为 {change:+,.2f}。"),
            "",
            False,
            False,
        )

    dates, _, numbers = classify_columns(rows, result["columns"])
    measure = result.get("metric")
    if measure not in numbers:
        measure = next(iter(numbers), None)
    if measure is None:
        return count + ("." if en else "。"), "", False, False
    name = (
        EN_METRICS.get(measure, measure) if en else result.get("labels", {}).get(measure, measure)
    )
    values = [value for value in numbers[measure] if value is not None]
    findings = (
        f"{count}. {name}: min {min(values):,.2f}, max {max(values):,.2f}."
        if en
        else f"{count}。{name}最小值 {min(values):,.2f}，最大值 {max(values):,.2f}。"
    )
    for times in dates.values():
        points = sorted(
            (day, value)
            for day, value in zip(times, numbers[measure], strict=True)
            if day is not None and value is not None
        )
        if len(points) >= 2 and len({day for day, _ in points}) == len(points):
            first, last = points[0], points[-1]
            delta = last[1] - first[1]
            trend = f"{first[0].date()} {first[1]:,.2f} → {last[0].date()} {last[1]:,.2f} ({delta:+,.2f})"
            return findings, f"{name} · {trend}", False, False
    return findings, "", False, False


def story(report):
    en = report.get("locale") == "en"
    formal = report.get("tone", "formal") == "formal"
    findings, timeline, anomalies, forecasts = [], [], False, False
    for index, result in enumerate(report["results"], 1):
        fact, period, anomaly, forecast = describe(result, en)
        findings.append(f"{index}. {fact}")
        if period:
            timeline.append(f"{index}. {period}")
        anomalies |= anomaly
        forecasts |= forecast
    intro = (
        (
            f"This report covers {len(findings)} recorded results."
            if formal
            else f"Here are the highlights from {len(findings)} results."
        )
        if en
        else (
            f"本报告基于 {len(findings)} 项已记录的查询或分析结果。"
            if formal
            else f"一起看这 {len(findings)} 项结果的要点。"
        )
    )
    recommendation = (
        "Review the source results before acting on anomalies or forecasts."
        if en
        else "结合源查询复核异常与预测，再决定后续行动。"
    )
    values = {
        "title": report["title"],
        "summary": intro,
        "findings": "\n".join(findings),
        "timeline": "\n".join(timeline),
        "recommendation": recommendation,
        "has_anomaly": anomalies,
        "has_forecast": forecasts,
    }
    if custom := report.get("custom_template"):
        return [("Report" if en else "报告正文", template_text(custom, values))]
    template = report.get("template", "detail")
    periodic = {"daily": "Daily", "weekly": "Weekly", "monthly": "Monthly"}
    name = (
        periodic.get(template, "Overview")
        if en
        else TEMPLATES[template]
        if template in periodic
        else "概览"
    )
    sections = [(name, intro), ("Findings" if en else "关键发现", values["findings"])]
    if timeline:
        sections.append(("Timeline" if en else "时间线", values["timeline"]))
    if template == "detail":
        sections.append(
            (
                "Method and limits" if en else "方法与边界",
                "Reported ranges use recorded rows. Forecasts are estimates."
                if en
                else "取值范围来自已保存结果。预测为模型估计。",
            )
        )
    sections.append(("Next steps" if en else "后续核查", recommendation))
    if template == "detail":
        for result in report["results"]:
            if result.get("investigation"):
                sections.append(("Investigation evidence (Chinese)" if en else "调查证据正文（中文）",
                                 result["investigation"]["markdown"]))
    return sections
