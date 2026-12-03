from collections.abc import Mapping
from datetime import datetime
from math import ceil

import streamlit as st

from .charts import MAX_BARS, SERIES_COLORS, as_date, as_number, classify_columns, recommend_chart
from .common import digest, dumps

EPOCH = datetime(1970, 1, 1)


def timestamp(value):
    return (value - EPOCH).total_seconds() * 1000


def chart_records(plan, categories, group):
    date_axis = isinstance(plan.points[0][0], datetime)
    return [
        {
            "x": timestamp(x) if date_axis else x,
            "y": y,
            "series": categories[group][index] if group is not None else None,
            "index": index,
        }
        for index, (x, y, _) in zip(plan.row_indices, plan.points, strict=True)
        if y is not None
    ]


def filter_chart_rows(rows, points, selection, x_type, has_legend):
    legend = set()
    if has_legend:
        picked = selection.get("legend_pick", {})
        # Streamlit sends the rows of Vega-Lite's point selection, one per series.
        if isinstance(picked, list):
            legend = {
                row["series"]
                for row in picked
                if isinstance(row, Mapping) and isinstance(row.get("series"), str)
            }
        elif isinstance(picked, Mapping):
            legend = {value for value in picked.get("series", []) if isinstance(value, str)}
    brush = selection.get("range_pick")
    bounds = {}
    for axis in ("x", "y"):
        if axis == "x" and x_type == "nominal":
            continue
        extent = brush.get(axis) if isinstance(brush, Mapping) else None
        if not isinstance(extent, (list, tuple)) or len(extent) != 2:
            continue
        values = []
        for value in extent:
            numeric = as_number(value)
            if numeric is None and axis == "x" and x_type == "temporal":
                date = as_date(value)
                numeric = timestamp(date) if date is not None else None
            values.append(numeric)
        if None not in values:
            bounds[axis] = sorted(values)

    if not legend and not bounds:
        return rows
    indices = {
        point["index"]
        for point in points
        if (not legend or point["series"] in legend)
        and all(low <= point[axis] <= high for axis, (low, high) in bounds.items())
    }
    return [row for index, row in enumerate(rows) if index in indices]


def filter_spec(points, x_type, x_label, y_label, group_label, precision, category_order):
    x_tooltip = {"field": "x", "type": x_type, "title": x_label}
    y_tooltip = {"field": "y", "type": "quantitative", "title": y_label}
    x = x_tooltip.copy()
    y = y_tooltip | {"scale": {"zero": False}}
    if x_type == "temporal":
        pattern = "%Y-%m-%d %H:%M" if any(p["x"] % 86400000 for p in points) else "%Y-%m-%d"
        x["scale"] = {"type": "utc"}
        x["axis"] = {"format": pattern}
        if pattern == "%Y-%m-%d":
            days = (max(p["x"] for p in points) - min(p["x"] for p in points)) / 86400000
            x["axis"]["tickCount"] = {"interval": "day", "step": max(1, ceil(days / 7))}
        x_tooltip["format"] = pattern
    elif x_type == "nominal":
        x["sort"] = category_order
        x["axis"] = {"labelOverlap": "greedy"}
    if isinstance(precision, int):
        y_tooltip["format"] = f",.{precision}f"
        y["axis"] = {"format": y_tooltip["format"]}
    axes = ["y"] if x_type == "nominal" else ["x", "y"]
    on_legend = "event.item && indexof(event.item.mark.role, 'legend') >= 0"
    outside_legend = f"!({on_legend})"
    params = [
        {
            "name": "range_pick",
            "select": {
                "type": "interval",
                "encodings": axes,
                "on": f"[pointerdown[{outside_legend}], window:pointerup] > window:pointermove!",
                "clear": f"dblclick[{outside_legend}]",
                "zoom": False,
            },
        }
    ]
    conditions = [{"param": "range_pick"}]
    tooltips = [x_tooltip, y_tooltip]
    encoding = {"x": x, "y": y, "tooltip": tooltips}
    if group_label is not None:
        groups = sorted({point["series"] for point in points})
        color = (
            {"range": list(SERIES_COLORS[: len(groups)])}
            if len(groups) <= len(SERIES_COLORS)
            else {"scheme": "tableau20"}
        )
        series = {"field": "series", "type": "nominal", "title": group_label}
        encoding["color"] = series | {
            "scale": {"domain": groups, **color},
            "legend": {"orient": "top"},
        }
        tooltips.append(series)
        params.append(
            {
                "name": "legend_pick",
                "select": {"type": "point", "fields": ["series"], "clear": False},
                # A drag can end with a click on the background. Only legend clicks
                # should change the series selection, independently of the brush.
                "bind": {"legend": f"click[{on_legend}]"},
            }
        )
        conditions.append({"param": "legend_pick"})
    encoding["opacity"] = {"condition": {"test": {"and": conditions}, "value": 0.92}, "value": 0.12}
    return {
        "mark": {"type": "point", "filled": True, "size": 72, "clip": True},
        "height": 310,
        "data": {"values": points},
        "encoding": encoding,
        "params": params,
    }


def render_chart_filters(result, key, choice="auto"):
    """Return filtered result rows when the user opens the chart filter view."""
    plan = recommend_chart(result, choice)
    if plan is None or plan.row_indices is None:
        return None
    rows = result["rows"]
    source = result.get("source", {})
    result_id = (
        result.get("query_id")
        or source.get("query_id")
        or source.get("trace_id")
        or source.get("run_id")
    ) or digest(dumps([result["columns"], rows]).encode())[:16]
    scope = f"{key}_{result_id}_{choice}_chart_filters"
    if not st.toggle("图表筛选", key=scope):
        return None

    dates, categories, _ = classify_columns(rows, result["columns"])
    labels = result.get("labels", {})
    plotted = [
        index
        for index, (_, y, _) in zip(plan.row_indices, plan.points, strict=True)
        if y is not None
    ]
    groups = [
        name
        for name, values in categories.items()
        if 2 <= len({values[i] for i in plotted}) <= MAX_BARS
    ]
    preferred = plan.group or plan.x
    controls, clear = st.columns([3, 1], vertical_alignment="bottom")
    group = None
    if groups:
        group = controls.selectbox(
            "图例分组字段",
            [None, *groups],
            index=groups.index(preferred) + 1 if preferred in groups else 1,
            format_func=lambda name: labels.get(name, name) if name is not None else "不分组",
            key=scope + "_series",
        )
    points = chart_records(plan, categories, group)
    if group is not None and any(point["series"] is None for point in points):
        name = "（空值）"
        values = {point["series"] for point in points}
        while name in values:
            name += "·"
        for point in points:
            if point["series"] is None:
                point["series"] = name

    x_type = (
        "temporal" if plan.x in dates else "nominal" if plan.x in categories else "quantitative"
    )
    st.caption(
        ("点图例选中分组，按住 Shift 可多选。 " if group is not None else "")
        + ("上下拖选纵轴范围。" if x_type == "nominal" else "拖动选框选择横轴与纵轴范围。")
    )
    revision = scope + "_revision"

    def reset():
        st.session_state[revision] = st.session_state.get(revision, 0) + 1

    clear.button("清除图表筛选", key=scope + "_clear", on_click=reset)
    spec = filter_spec(
        points,
        x_type,
        labels.get(plan.x, plan.x or "记录序号"),
        labels.get(plan.y, plan.y),
        labels.get(group, group),
        result.get("precision", {}).get(plan.y),
        plan.category_order,
    )
    event = st.vega_lite_chart(
        spec=spec,
        width="stretch",
        key=f"{scope}_{group}_{st.session_state.get(revision, 0)}",
        theme=None,
        on_select="rerun",
    )
    visible = filter_chart_rows(rows, points, event.selection, x_type, group is not None)
    st.caption(f"图表筛选 · 显示 {len(visible)} / {len(rows)} 行")
    if len(points) < len(rows):
        st.caption("筛选匹配图中可绘制的点。未绘出的返回行可在清除筛选后查看。")
    return visible
