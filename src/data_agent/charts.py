import re
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, datetime, time, timezone
from decimal import Decimal
from html import escape
from itertools import combinations
from math import isclose, isfinite, isnan

import plotly.graph_objects as go
import streamlit as st

from .chart_exports import chart_export_options, result_source

CHART_LABELS = {
    "auto": "自动推荐",
    "table": "表格",
    "line": "折线图",
    "bar": "柱状图",
    "scatter": "散点图",
    "pie": "占比图",
}
MAX_BARS = 20
MAX_SERIES = 6
SERIES_COLORS = ("#365bb2", "#b25516", "#127a64", "#8051a0", "#af375d", "#456f84")
LINE_DASHES = ("solid", "dash", "dot", "dashdot", "longdash", "longdashdot")
IDENTIFIER = re.compile(r"(?:^|_)(?:id|ids|uuid|sku|zip_code(?:_prefix)?|postal_code|row_number)$")
DATE_TEXT = re.compile(r"\d{4}-\d{2}(?:-\d{2}(?:[ T].+)?)?")
NUMBER_TEXT = re.compile(r"[+-]?(?:0|[1-9]\d*)(?:\.\d*)?(?:[eE][+-]?\d+)?|[+-]?\.\d+")


@dataclass
class ChartPlan:
    kind: str
    x: str | None
    y: str
    points: list[tuple]
    group: str | None = None
    category_order: list | None = None
    category_count: int = 0
    row_indices: list[int] | None = None


def missing(value):
    return value is None or isinstance(value, float) and isnan(value)


def as_date(value):
    try:
        if isinstance(value, str) and DATE_TEXT.fullmatch(value):
            value = datetime.fromisoformat(value + "-01" if len(value) == 7 else value)
        if isinstance(value, datetime):
            return value.astimezone(timezone.utc).replace(tzinfo=None) if value.tzinfo else value
        if isinstance(value, date):
            return datetime.combine(value, time.min)
    except (ValueError, OverflowError):
        pass
    return None


def as_number(value):
    if isinstance(value, str):
        value = value.strip()
        if not NUMBER_TEXT.fullmatch(value):
            return None
    elif isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        return None
    try:
        number = float(value)
    except (OverflowError, ValueError):
        return None
    return number if isfinite(number) else None


def classify_columns(rows, columns):
    dates, categories, numbers = {}, {}, {}
    for name in columns:
        if IDENTIFIER.search(name.casefold()):
            continue
        values = [row.get(name) for row in rows]
        present = [i for i, value in enumerate(values) if not missing(value)]
        if not present:
            continue
        date_values = [as_date(value) for value in values]
        if all(date_values[i] is not None for i in present):
            dates[name] = date_values
            continue
        numeric_values = [as_number(value) for value in values]
        if all(numeric_values[i] is not None for i in present):
            numbers[name] = numeric_values
        elif all(isinstance(values[i], (str, bool)) for i in present):
            categories[name] = [None if missing(value) else str(value) for value in values]
    return dates, categories, numbers


def matching_group(indices, xs, ys, categories, x, kind):
    for name, labels in categories.items():
        if name == x:
            continue
        used = [labels[i] for i in indices]
        if None in used or not 2 <= len(set(used)) <= MAX_SERIES:
            continue
        if len({(xs[i], labels[i]) for i in indices}) != len(indices):
            continue
        if kind == "line":
            series_sizes = Counter(labels[i] for i in indices if ys[i] is not None)
            if max(series_sizes.values(), default=0) < 2:
                continue
        return name
    return None


def bar_categories(points, limit=MAX_BARS):
    magnitude = {}
    for label, value, _ in points:
        magnitude[label] = max(magnitude.get(label, 0), abs(value))
    order = list(magnitude)
    if limit is not None and len(order) > limit:
        order = sorted(order, key=lambda label: (-magnitude[label], label))[:limit]
    return order, len(magnitude)


def dimension_chart(
    kind, dimensions, categories, numbers, require_unique=True, *, bar_limit=MAX_BARS
):
    for x, xs in dimensions.items():
        for y, ys in numbers.items():
            indices = [
                i
                for i, value in enumerate(xs)
                if value is not None and (kind == "line" or ys[i] is not None)
            ]
            if len({xs[i] for i in indices if ys[i] is not None}) < 2:
                continue
            unique_x = len({xs[i] for i in indices}) == len(indices)
            group = (
                matching_group(indices, xs, ys, categories, x, kind)
                if kind == "line" or not unique_x
                else None
            )
            if require_unique and not (unique_x or group):
                continue
            if kind == "line":
                indices.sort(key=xs.__getitem__)
            points = [(xs[i], ys[i], categories[group][i] if group else None) for i in indices]
            if kind == "line":
                return ChartPlan(kind, x, y, points, group, row_indices=indices)
            order, count = bar_categories(points, bar_limit)
            if len(order) < count:
                keep = set(order)
                indices = [i for i in indices if xs[i] in keep]
                points = [point for point in points if point[0] in keep]
            return ChartPlan(kind, x, y, points, group, order, count, indices)
    return None


def scatter_chart(numbers):
    for (x, xs), (y, ys) in combinations(numbers.items(), 2):
        indices = [
            i
            for i, (a, b) in enumerate(zip(xs, ys, strict=True))
            if a is not None and b is not None
        ]
        pairs = [(xs[i], ys[i], None) for i in indices]
        if len({point[0] for point in pairs}) >= 2 and len({point[1] for point in pairs}) >= 2:
            return ChartPlan("scatter", x, y, pairs, row_indices=indices)
    return None


def pie_chart(categories, numbers, *, explicit=False):
    for x, labels in categories.items():
        for y, values in numbers.items():
            if not explicit and not re.search(r"(?:share|pct|percent|ratio|占比)", y, re.I):
                continue
            if None in labels or not 2 <= len(labels) <= 12 or len(set(labels)) != len(labels):
                continue
            if any(value is None or value < 0 for value in values):
                continue
            total = sum(values)
            if total <= 0 or (
                not explicit
                and not (isclose(total, 1, abs_tol=0.005) or isclose(total, 100, abs_tol=0.5))
            ):
                continue
            points = [(label, value, None) for label, value in zip(labels, values, strict=True)]
            return ChartPlan("pie", x, y, points, row_indices=list(range(len(points))))
    return None


def recommend_chart(result, choice="auto"):
    rows, columns = result["rows"], result["columns"]
    if choice == "table" or len(rows) < 2:
        return None
    dates, categories, numbers = classify_columns(rows, columns)
    if choice == "auto":
        return (
            pie_chart(categories, numbers)
            or dimension_chart("line", dates, categories, numbers)
            or dimension_chart("bar", categories, categories, numbers)
            or scatter_chart(numbers)
        )
    if choice == "scatter":
        return scatter_chart(numbers)
    if choice == "pie":
        return pie_chart(categories, numbers, explicit=True)
    # Explicit skill chart choices also support plotting by record position.
    chart = dimension_chart(choice, dates | categories, categories, numbers, require_unique=False)
    if chart:
        return chart
    for y, values in numbers.items():
        points = [(i, value, None) for i, value in enumerate(values, 1) if value is not None]
        if len(points) >= 2:
            return ChartPlan(choice, None, y, points)
    return None


def chart_text(value):
    return escape(value).replace("%{", "&#37;{")


def number_format(precision):
    return f",.{precision}f" if isinstance(precision, int) and 0 <= precision <= 6 else ""


def x_hover(plan, numeric_format):
    xs = [point[0] for point in plan.points]
    if isinstance(xs[0], datetime) and plan.category_order is None:
        pattern = "%Y-%m-%d"
        if any(value.time() != time.min for value in xs):
            pattern += " %H:%M:%S"
        return "%{x|" + pattern + "}"
    return "%{x:" + numeric_format + "}" if numeric_format else "%{x}"


def build_chart(plan, labels=None, *, precision=None, point_data=None):
    labels = labels or {}
    precision = precision or {}
    x_label = chart_text(labels.get(plan.x, plan.x)) if plan.x else "记录序号"
    y_label = chart_text(labels.get(plan.y, plan.y))
    if plan.kind == "pie":
        x, y, _ = zip(*plan.points, strict=True)
        figure = go.Figure(
            go.Pie(
                labels=list(x),
                values=list(y),
                sort=False,
                textinfo="label+percent",
                hovertemplate="%{label} · %{value} · %{percent}<extra></extra>",
            )
        )
        figure.update_layout(
            template="plotly_white", title=f"{y_label} · 按{x_label}占比", height=360
        )
        return figure
    group_label = chart_text(labels.get(plan.group, plan.group)) if plan.group else ""
    title = {
        "line": f"{y_label}随{x_label}变化",
        "bar": f"{y_label} · 按{x_label}对比",
        "scatter": f"{x_label}与{y_label}",
    }[plan.kind]
    x_format = number_format(precision.get(plan.x))
    y_format = number_format(precision.get(plan.y))
    y_token = "%{y:" + y_format + "}" if y_format else "%{y}"
    hover = f"<b>{x_label}</b>：{x_hover(plan, x_format)}<br><b>{y_label}</b>：{y_token}"

    figure = go.Figure()
    series = defaultdict(list)
    for index, (x, y, group) in enumerate(plan.points):
        series[group].append((x, y, point_data[index] if point_data is not None else None))
    show_values = (plan.kind == "bar" and len(plan.points) <= 12) or (
        plan.kind == "line" and not plan.group and len(plan.points) <= 8
    )
    for index, group in enumerate(sorted(series, key=lambda item: item or "")):
        xs, ys, payload = zip(*series[group], strict=True)
        color = SERIES_COLORS[index]
        common = {"x": list(xs), "y": list(ys), "showlegend": group is not None}
        if point_data is not None:
            common["customdata"] = list(payload)
        trace_hover = hover
        if group is not None:
            group_name = chart_text(group)
            common["name"] = group_name
            trace_hover += f"<br><b>{group_label}</b>：{group_name}"
        common["hovertemplate"] = trace_hover + "<extra></extra>"
        if show_values:
            common["text"] = [
                format(value, y_format or ",.8g") if value is not None else "" for value in ys
            ]
        if plan.kind == "bar":
            figure.add_bar(
                **common,
                marker_color=color,
                textposition="auto" if show_values else "none",
            )
        else:
            mode = "lines+markers" if plan.kind == "line" else "markers"
            if show_values:
                mode += "+text"
            figure.add_scatter(
                **common,
                mode=mode,
                connectgaps=False,
                textposition="top center",
                marker={"color": color, "opacity": 0.65 if plan.kind == "scatter" else 1},
                line={"color": color, "dash": LINE_DASHES[index]},
            )
    figure.update_layout(
        template="plotly_white",
        title={"text": title, "x": 0.02, "xanchor": "left", "font": {"size": 18}},
        height=360,
        margin={"l": 10, "r": 10, "t": 58, "b": 20},
        barmode="group",
        xaxis={"title": x_label, "tickformat": x_format or None, "automargin": True},
        yaxis={"title": y_label, "tickformat": y_format or None, "automargin": True},
        legend_title=group_label,
        hovermode="x" if plan.kind == "line" and plan.group else "closest",
    )
    if plan.category_order is not None:
        figure.update_xaxes(
            type="category", categoryorder="array", categoryarray=plan.category_order
        )
    if plan.kind == "bar":
        figure.update_yaxes(rangemode="tozero")
    return figure


def render_chart(result, key, choice="auto", *, settings=None):
    plan = recommend_chart(result, choice)
    if not plan:
        if choice not in ("auto", "table"):
            st.caption("当前查询结果缺少适合此图的字段或数据点。")
        return
    if choice == "auto":
        st.caption(f"自动推荐 · {CHART_LABELS[plan.kind]}")
    if plan.category_count > MAX_BARS:
        st.caption(
            f"图中从 {plan.category_count} 个有数值的类别里选取绝对值最大的 {MAX_BARS} 个。完整结果见表格。"
        )
    figure = build_chart(plan, result.get("labels"), precision=result.get("precision"))
    config = chart_export_options(figure, key, settings=settings, source=result_source(result))
    st.plotly_chart(figure, width="stretch", key=key, theme=None, config=config)
