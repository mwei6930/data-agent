from collections import Counter
from dataclasses import replace
from math import ceil

import streamlit as st

from .board_views import BoardViews, board_link
from .chart_exports import chart_export_options, result_source
from .chart_filters import render_chart_filters
from .charts import (
    MAX_BARS,
    ChartPlan,
    bar_categories,
    build_chart,
    chart_text,
    classify_columns,
    dimension_chart,
    render_chart,
    scatter_chart,
)
from .common import DataAgentError


def dashboard_plans(dates, categories, numbers, dimension):
    plans = [
        dimension_chart("line", dates, categories, numbers),
        dimension_chart("bar", categories, categories, numbers, bar_limit=None),
        scatter_chart(numbers),
    ]
    if available := [plan for plan in plans if plan]:
        return available
    groups = categories[dimension]
    for measure, values in numbers.items():
        indices = [
            i for i, value in enumerate(values) if value is not None and groups[i] is not None
        ]
        if len(indices) >= 2:
            points = [(groups[i], values[i], None) for i in indices]
            return [ChartPlan("scatter", dimension, measure, points, row_indices=indices)]
    return []


def selection_index(event, group_count):
    points = event.get("selection", {}).get("points", [])
    for point in reversed(points):
        data = point.get("customdata")
        if isinstance(data, (list, tuple)) and data:
            index = data[0]
            if type(index) is int and 0 <= index < group_count:
                return index
    return None


def filter_view(plan, row_groups, selected):
    indices, points = [], []
    for i, point in zip(plan.row_indices, plan.points, strict=True):
        if selected is None or row_groups[i] == selected:
            indices.append(i)
            points.append(point)
    order, count = plan.category_order, plan.category_count
    if plan.kind == "bar":
        order, count = bar_categories(points)
        keep = set(order)
        visible = [(i, point) for i, point in zip(indices, points, strict=True) if point[0] in keep]
        indices = [i for i, _ in visible]
        points = [point for _, point in visible]
    return replace(
        plan, points=points, row_indices=indices, category_order=order, category_count=count
    )


def selectable_chart(figure, key, callback, *, settings=None, source=None):
    figure.update_layout(clickmode="event+select", hovermode="closest")
    config = chart_export_options(figure, key, settings=settings, source=source)
    st.plotly_chart(
        figure,
        key=key,
        width="stretch",
        theme=None,
        on_select=callback,
        selection_mode="points",
        config=config,
    )


def render_result_charts(result, key, *, settings=None, saved_view=None):
    """Render a single chart by default, or return the dashboard's visible result rows."""
    if not saved_view and (filtered := render_chart_filters(result, key)) is not None:
        return filtered
    rows = result["rows"]
    dates, categories, numbers = classify_columns(rows, result["columns"])
    dimensions = [name for name, values in categories.items() if len(set(values) - {None}) >= 2]
    if not dimensions or not numbers:
        render_chart(result, key, settings=settings)
        return rows

    source = result.get("source", {})
    result_id = (
        result.get("query_id")
        or source.get("query_id")
        or source.get("trace_id")
        or source.get("run_id")
        or ""
    )
    scope = f"{key}_{result_id}_board"
    if not saved_view and not st.toggle("联动看板", key=scope):
        render_chart(result, key, settings=settings)
        return rows

    labels = result.get("labels", {})
    controls, clear = st.columns([4, 1], vertical_alignment="bottom")
    with controls:
        dimension = st.selectbox(
            "联动分组字段",
            dimensions,
            index=dimensions.index(saved_view["dimension"]) if saved_view else 0,
            format_func=lambda name: labels.get(name, name),
            key=scope + "_dimension",
        )
    plans = dashboard_plans(dates, categories, numbers, dimension)
    if not plans:
        st.info("至少需要两条包含数值的记录才能生成联动图表。")
        return rows

    group_values = sorted(set(categories[dimension]) - {None})
    group_ids = {name: index for index, name in enumerate(group_values)}
    row_groups = [group_ids.get(name) for name in categories[dimension]]
    initial_group = (
        group_ids.get(saved_view["group_value"])
        if saved_view and dimension == saved_view["dimension"]
        else None
    )
    filter_key = f"{scope}_{dimension}_filter"
    revision_key = filter_key + "_revision"

    def advance():
        st.session_state[revision_key] = st.session_state.get(revision_key, 0) + 1

    def on_chart_select(chart_key):
        group = selection_index(st.session_state.get(chart_key, {}), len(group_values))
        if group is not None and group != st.session_state.get(filter_key):
            st.session_state[filter_key] = group
            advance()

    def clear_filter():
        st.session_state[filter_key] = None
        advance()

    with controls:
        selected = st.selectbox(
            "当前联动筛选",
            [None, *range(len(group_values))],
            index=0 if initial_group is None else initial_group + 1,
            format_func=lambda index: "全部分组" if index is None else group_values[index],
            on_change=advance,
            key=filter_key,
        )
    with clear:
        st.button(
            "清除联动筛选",
            on_click=clear_filter,
            key=filter_key + "_clear",
            disabled=selected is None,
        )
    revision = st.session_state.get(revision_key, 0)
    visible_rows = [
        row
        for row, group in zip(rows, row_groups, strict=True)
        if selected is None or group == selected
    ]
    current = "全部分组" if selected is None else group_values[selected]
    st.caption(
        f"当前分组 {current} · 显示 {len(visible_rows)} / {len(rows)} 行。点选图形可按组筛选。"
    )

    left, right = st.columns(2)
    with left:
        counts = Counter(group for group in row_groups if group is not None)
        shown = sorted(counts, key=lambda group: (-counts[group], group))[:MAX_BARS]
        nav = ChartPlan(
            "scatter",
            dimension,
            "_row_count",
            [(group_values[group], counts[group], None) for group in shown],
            category_order=[group_values[group] for group in shown],
        )
        figure = build_chart(
            nav,
            labels | {"_row_count": "返回行数"},
            precision={"_row_count": 0},
            point_data=[[group] for group in shown],
        )
        figure.update_layout(
            title_text=f"{chart_text(labels.get(dimension, dimension))}分组总览（返回行数）"
        )
        figure.update_traces(
            mode="markers+text",
            marker_size=16,
            marker_opacity=[
                1 if selected is None or selected == group else 0.35 for group in shown
            ],
            text=[str(counts[group]) for group in shown],
        )
        widget = f"{filter_key}_{revision}_overview"
        figure.update_yaxes(rangemode="tozero", dtick=max(1, ceil(max(counts.values()) / 5)))
        selectable_chart(figure, widget, lambda chart_key=widget: on_chart_select(chart_key), settings=settings, source=result_source(result))
        if len(shown) < len(counts):
            st.caption(f"总览展示返回行数最多的 {MAX_BARS} 组，其余可在筛选框中选择。")

    panels = [right]
    if len(plans) > 1:
        panels.extend(st.columns(2))
    for index, (panel, plan) in enumerate(zip(panels[: len(plans)], plans, strict=True)):
        with panel:
            view = filter_view(plan, row_groups, selected)
            if not view.points:
                st.info(f"{labels.get(plan.y, plan.y)}在当前分组没有可绘制的值。")
                continue
            point_data = [
                [row_groups[i], chart_text(categories[dimension][i] or "未分类")]
                for i in view.row_indices
            ]
            # Cartesian point clicks reach Streamlit reliably on scatter traces.
            display = replace(view, kind="scatter") if view.kind == "bar" else view
            figure = build_chart(
                display, labels, precision=result.get("precision"), point_data=point_data
            )
            if view.kind == "bar":
                figure.update_traces(marker_size=10)
            if dimension not in (plan.x, plan.group):
                group_name = chart_text(labels.get(dimension, dimension))
                for trace in figure.data:
                    trace.hovertemplate = trace.hovertemplate.replace(
                        "<extra>", f"<br><b>{group_name}</b>：%{{customdata[1]}}<extra>"
                    )
            widget = f"{filter_key}_{revision}_detail_{index}"
            selectable_chart(figure, widget, lambda chart_key=widget: on_chart_select(chart_key), settings=settings, source=result_source(result))
            if view.category_count > MAX_BARS:
                st.caption(f"图中显示绝对值最大的 {MAX_BARS} 个类别。")
    if settings and result_id.startswith("query_"):
        with st.popover("保存联动视图"):
            with st.form(scope + "_save_view"):
                title = st.text_input("视图名称", "联动分析", max_chars=120)
                shared = st.checkbox("允许工作区内通过链接查看")
                if st.form_submit_button("保存视图"):
                    try:
                        view_id = BoardViews(settings).save(
                            title,
                            result_id,
                            dimension,
                            group_values[selected] if selected is not None else None,
                            shared=shared,
                        )
                        st.success("视图已保存。")
                        st.code(board_link(view_id, st.context.url), language=None)
                    except DataAgentError as exc:
                        st.error(str(exc))
    return visible_rows
