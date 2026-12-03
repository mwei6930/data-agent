"""Comparable period analysis without treating missing or zero baselines as growth."""

import json
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from .common import DataAgentError, dumps


class PeriodSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")
    date_column: str
    measure: str
    group_by: list[str] = Field(default_factory=list, max_length=3)
    grain: Literal["day", "week", "month", "quarter", "year"] = "month"


def aligned(day, grain):
    if grain == "week":
        return day - timedelta(days=day.weekday())
    if grain == "month":
        return day.replace(day=1)
    if grain == "quarter":
        return date(day.year, ((day.month - 1) // 3) * 3 + 1, 1)
    if grain == "year":
        return date(day.year, 1, 1)
    return day


def previous(day, grain):
    if grain == "week":
        return day - timedelta(days=7)
    if grain == "day":
        return day - timedelta(days=1)
    return aligned(day - timedelta(days=1), grain)


def year_earlier(day, grain):
    try:
        if grain == "week":
            iso = day.isocalendar()
            return date.fromisocalendar(iso.year - 1, iso.week, 1)
        return day.replace(year=day.year - 1)
    except ValueError:
        return None


def compare_periods(result, spec):
    columns = [spec.date_column, spec.measure, *spec.group_by]
    if result.get("truncated") or len(set(columns)) != len(columns) or set(columns) - set(result["columns"]):
        raise DataAgentError("同比环比需要完整结果及不同的有效时间、数值和分组字段。")
    index, totals = {}, {}
    for record in result["rows"]:
        try:
            day = date.fromisoformat(str(record[spec.date_column])[:10])
            if day.year < 2:
                raise ValueError
            period = aligned(day, spec.grain)
            raw = record[spec.measure]
            value = None if raw is None else Decimal(str(raw))
            if value is not None and not value.is_finite():
                raise ValueError
        except (KeyError, ValueError, InvalidOperation) as exc:
            raise DataAgentError("时间或数值列有无效值，请先用 SQL 校验后再比较。") from exc
        if period != day:
            raise DataAgentError("时间列必须是所选周期的起点；请先按同一粒度聚合。")
        group = dumps([record[c] for c in spec.group_by])
        if (period, group) in index:
            raise DataAgentError("同周期同分组有多行；请明确聚合口径后重新取数。")
        index[period, group] = value
        if value is not None:
            totals[period] = totals.get(period, Decimal(0)) + value

    def rate(value, base):
        if value is None or base is None:
            return None, "缺少可比较值"
        if base == 0:
            return None, "基期为零"
        return str(round((value - base) / abs(base), 6)), "可比较"

    rows = []
    for (period, group), value in sorted(index.items()):
        lag, yoy = index.get((previous(period, spec.grain), group)), index.get((year_earlier(period, spec.grain), group))
        sequential, lag_note = rate(value, lag)
        annual, yoy_note = rate(value, yoy)
        total = totals.get(period)
        rows.append(dict(zip(spec.group_by, json.loads(group), strict=True)) | {
            "period": period.isoformat(), "value": None if value is None else str(value),
            "previous": None if lag is None else str(lag), "previous_change": sequential,
            "previous_status": lag_note, "year_ago": None if yoy is None else str(yoy),
            "year_change": annual, "year_status": yoy_note,
            "share": str(round(value / total, 6)) if value is not None and total else None,
        })
    return rows
