from calendar import monthrange
from collections import defaultdict
from datetime import date
from math import fsum

import pandas as pd
import streamlit as st

from .chart_exports import chart_export_options, result_source
from .charts import ChartPlan, as_number, build_chart, classify_columns
from .common import DataAgentError, digest, dumps
from .dashboard import selectable_chart, selection_index
from .query import MetricSpec, QueryService, compile_metric
from .semantic import load_catalog, metric_chart_metadata
from .semantic_workspace import WorkspaceSemantics
from .skill_exports import export_csv

DATE_LEVELS = {"year": "年", "month": "月", "day": "日"}
METRIC_FIELDS = {"col:customer_state": "客户所在州", "col:product_category_name": "商品品类"}


def period_bounds(value, level):
    start = value if isinstance(value, date) else date.fromisoformat(value)
    if level == "year":
        return start.replace(month=1, day=1), start.replace(month=12, day=31)
    if level == "month":
        return start.replace(day=1), start.replace(day=monthrange(start.year, start.month)[1])
    return start, start


def bucket_label(level, value):
    return value[: {"year": 4, "month": 7}.get(level, len(value))]


def metric_level(queries, original, levels, parents, semantic):
    """Recompute a registered metric over one branch of its original snapshot."""
    context = original["context"]
    spec = {name: context[name] for name in MetricSpec.model_fields if name in context}
    for level, value in zip(levels[: len(parents)], parents, strict=True):
        if level in DATE_LEVELS:
            start, end = (day.isoformat() for day in period_bounds(value, level))
            spec["start_date"] = max(start, spec.get("start_date") or start)
            spec["end_date"] = min(end, spec.get("end_date") or end)
        else:
            field = "state" if level == "col:customer_state" else "category"
            spec[field] = value
    level = levels[len(parents)]
    grain = level if level in DATE_LEVELS else None
    column = "order_date" if grain else level.removeprefix("col:")
    spec["group_by"] = [column]
    sql = compile_metric(MetricSpec.model_validate(spec), semantic, date_grain=grain)
    result = queries.execute(
        dataset_id=original["dataset_id"], snapshot_id=original["snapshot_id"], sql=sql
    )
    return result, column


def result_buckets(dates, categories, numbers, time_column, levels, parents, measure, row_count):
    """Aggregate only rows already returned by the source query."""

    def keys(level):
        if level in DATE_LEVELS:
            return [
                period_bounds(value.date(), level)[0].isoformat() if value is not None else None
                for value in dates[time_column]
            ]
        return categories[level.removeprefix("col:")]

    prefix = levels[: len(parents)]
    target = keys(levels[len(parents)])
    parent_columns = [keys(level) for level in prefix]
    values = numbers[measure] if measure is not None else [1] * row_count
    groups = defaultdict(list)
    for i, value in enumerate(values):
        bucket = target[i]
        if (
            bucket is not None
            and value is not None
            and all(
                column[i] == parent for column, parent in zip(parent_columns, parents, strict=True)
            )
        ):
            groups[bucket].append(value)
    return {
        bucket: fsum(items) if measure is not None else len(items)
        for bucket, items in sorted(groups.items())
    }


def available_date_levels(rows, column, values):
    """Avoid offering finer calendar levels for results with only boundary dates."""
    if any(value and value.day != 1 for value in values):
        return DATE_LEVELS
    if any(value and value.month != 1 for value in values) or any(
        isinstance(row.get(column), str) and len(row[column]) == 7 for row in rows
    ):
        return {level: DATE_LEVELS[level] for level in ("year", "month")}
    return {"year": DATE_LEVELS["year"]}


def render_chart_drill(settings, result, key):
    rows = result["rows"]
    dates, categories, numbers = classify_columns(rows, result["columns"])
    source = result.get("source", {})
    qid = result.get("query_id") or source.get("query_id")
    is_metric = qid and (
        result.get("context", {}).get("metric")
        or result.get("metric")
        or source.get("kind") == "snapshot"
    )
    date_levels = {
        name: available_date_levels(rows, name, values) for name, values in dates.items()
    }
    if not is_metric and len(categories) + max(map(len, date_levels.values()), default=0) < 2:
        return

    result_id = qid or source.get("trace_id") or source.get("run_id")
    if not result_id:
        result_id = digest(dumps([result["columns"], rows]).encode())[:16]
    scope = f"{key}_{settings.tenant}_{settings.actor}_{result_id}_drill"
    if not st.toggle("图表钻取", key=scope):
        return

    with st.container(border=True):
        if is_metric:
            queries = QueryService(settings)
            try:
                original = queries.get(qid)
                semantic_record = original["context"].get("_semantic", {})
                semantic, _, _, _ = WorkspaceSemantics(settings).get(
                    semantic_record.get("revision", "builtin")
                )
            except DataAgentError as exc:
                st.error(str(exc))
                return
            metric = original["context"].get("metric")
            if original["status"] != "succeeded" or not metric:
                st.info("原查询缺少可重算的业务指标。")
                return
            fingerprint = original["context"].get("_semantic", {}).get("catalog_hash")
            if original["metric_version"] != load_catalog().metric_version or (
                fingerprint and fingerprint != semantic.fingerprint
            ):
                st.info("该历史查询的语义目录与当前版本不同，无法重算钻取指标。")
                return
            labels = DATE_LEVELS | METRIC_FIELDS
            defaults = list(DATE_LEVELS)
            metadata = metric_chart_metadata(original, semantic)
            if not metadata:
                st.info("原查询缺少可重算的业务指标。")
                return
            measure_label = metadata["labels"][metric]
            time_column = measure = None
            st.caption(f"按原指标口径重算 · 快照 {original['snapshot_id']}")
        else:
            original = None
            time_column = (
                st.selectbox("钻取日期字段", list(dates), key=scope + "_date") if dates else None
            )
            calendar = date_levels.get(time_column, {})
            labels = calendar | {
                f"col:{name}": f"字段 · {name}" if name in calendar.values() else name
                for name in categories
            }
            defaults = list(calendar) if len(calendar) > 1 else list(labels)[:2]
            measure = st.selectbox(
                "钻取数值",
                [None, *numbers],
                format_func=lambda name: "返回行数" if name is None else f"合计 · {name}",
                key=scope + "_measure",
            )
            measure_label = "返回行数" if measure is None else f"{measure}合计"
            st.caption("在已返回的行上分组。日期层级取决于返回的日期值。")
            if result.get("truncated"):
                st.warning("原查询结果已截断，当前图表只计算已返回的部分。")

        levels = tuple(
            st.multiselect(
                "钻取层级（按选择顺序）",
                list(labels),
                default=defaults,
                format_func=labels.get,
                key=scope + "_levels_" + (time_column or ""),
                help="移除或重新添加字段可调整顺序。日期层级按年、月、日排列。",
            )
        )
        if len(levels) < 2 or [level for level in levels if level in DATE_LEVELS] != [
            level for level in DATE_LEVELS if level in levels
        ]:
            st.info("请选择至少两级。日期层级请按年、月、日的顺序添加，可跳过其中一级。")
            return

        view = scope + "_" + digest(dumps([levels, time_column, measure]).encode())[:16]
        cursor = view + "_cursor"
        parents, revision = st.session_state.get(cursor, ((), 0))
        level = levels[len(parents)]
        can_descend = len(parents) < len(levels) - 1

        def navigate(path):
            st.session_state[cursor] = (path, revision + 1)

        back, reset, crumb = st.columns([1, 1, 4], vertical_alignment="center")
        back.button(
            "上卷一级",
            key=view + "_back",
            disabled=not parents,
            on_click=navigate,
            args=(parents[:-1],),
        )
        reset.button(
            "返回顶层", key=view + "_root", disabled=not parents, on_click=navigate, args=((),)
        )
        path = [
            f"{labels[item]} {bucket_label(item, value)}"
            for item, value in zip(levels[: len(parents)], parents, strict=True)
        ]
        crumb.text(" / ".join(["全部", *path, f"按{labels[level]}"]))

        precision = None
        if original:
            cache = st.session_state.setdefault(scope + "_queries", {})
            branch = (levels[: len(parents) + 1], parents)
            if branch not in cache:
                try:
                    entry = metric_level(queries, original, levels, parents, semantic)
                except DataAgentError as exc:
                    st.error(str(exc))
                    return
                if len(cache) >= 32:
                    cache.pop(next(iter(cache)))
                cache[branch] = entry
            child, column = cache[branch]
            if child["status"] != "succeeded":
                st.error(child["error"] or "钻取查询失败。")
                if st.button("重试当前层级", key=view + "_retry"):
                    cache.pop(branch)
                    st.rerun()
                return
            if child["truncated"]:
                st.warning("该层分组数超过查询行数上限，仅展示已返回的分组。")
            buckets = {
                str(row[column]): value
                for row in child["rows"]
                if row[column] is not None and (value := as_number(row[metric])) is not None
            }
            precision = metadata["precision"][metric]
        else:
            try:
                buckets = result_buckets(
                    dates, categories, numbers, time_column, levels, parents, measure, len(rows)
                )
            except OverflowError:
                st.info("该字段的合计超出图表数值范围，请更换钻取数值。")
                return
        if not buckets:
            st.info("当前层级没有可绘制的数据。")
            return

        groups = list(buckets)
        ticks = [bucket_label(level, group) for group in groups]
        plan = ChartPlan(
            "scatter",
            "group",
            "value",
            list(zip(ticks, buckets.values(), [None] * len(groups), strict=True)),
            category_order=ticks,
        )
        figure = build_chart(
            plan,
            {"group": labels[level], "value": measure_label},
            precision={"value": precision},
            point_data=[[i] for i in range(len(groups))],
        )
        figure.update_traces(marker_size=12, marker_opacity=1)
        figure.update_layout(height=310)
        widget = f"{view}_{revision}_plot"
        if can_descend:

            def on_chart_select():
                index = selection_index(st.session_state.get(widget, {}), len(groups))
                if index is not None:
                    navigate((*parents, groups[index]))

            st.caption(f"点选图中的分组，下钻到{labels[levels[len(parents) + 1]]}。")
            selectable_chart(figure, widget, on_chart_select, settings=settings, source=result_source(result))
            pick, action = st.columns([3, 1], vertical_alignment="bottom")
            selected = pick.selectbox(
                "选择下钻分组",
                groups,
                format_func=lambda value: bucket_label(level, value),
                key=f"{view}_{revision}_pick",
            )
            action.button(
                "下钻所选分组",
                key=f"{view}_{revision}_next",
                on_click=navigate,
                args=((*parents, selected),),
            )
        else:
            st.caption("已到路径末级，可上卷查看其他分组。")
            config = chart_export_options(figure, widget, settings=settings, source=result_source(result))
            st.plotly_chart(figure, width="stretch", theme=None, key=widget, config=config)

        group_label = labels[level]
        columns = [
            group_label if group_label != measure_label else f"分组 · {group_label}",
            measure_label,
        ]
        view_rows = [
            dict(zip(columns, (tick, buckets[group]), strict=True))
            for tick, group in zip(ticks, groups, strict=True)
        ]
        st.dataframe(pd.DataFrame(view_rows, columns=columns), width="stretch", hide_index=True)
        def download_drill():
            from .egress import EgressPolicy
            EgressPolicy(settings).download(result_source(result))
            return export_csv(columns, view_rows)
        st.download_button(
            "下载当前钻取 CSV",
            download_drill,
            "chart-drill.csv",
            mime="text/csv",
            key=view + "_download",
        )
        if original:
            with st.expander("钻取查询与快照"):
                st.caption(
                    f"原查询 {qid} · 钻取查询 {child['query_id']} · 快照 {child['snapshot_id']}"
                )
                st.code(child["normalized_sql"], language="sql")
