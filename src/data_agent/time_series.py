import json
from datetime import date, timedelta
from itertools import accumulate
from math import isfinite, sqrt
from statistics import linear_regression, mean, median
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from .access import PolicyStore
from .catalog import Catalog
from .common import DataAgentError, dumps, now, uid

SEASONS = {"daily": 7, "weekly": 52, "monthly": 12}
MIN_TRAIN = 14


class SeriesSpec(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    date_column: str
    value_column: str
    frequency: Literal["daily", "weekly", "monthly"] = "daily"
    horizon: int = Field(default=7, ge=1, le=30)
    minimum_delta: float = Field(default=0, ge=0, le=1e100)


def advance(day, frequency, steps=1):
    if frequency == "monthly":
        index = day.year * 12 + day.month - 1 + steps
        year, month = divmod(index, 12)
        return date(year, month + 1, 1)
    return day + timedelta(days=steps * (7 if frequency == "weekly" else 1))


def series_points(result, spec):
    if result["truncated"]:
        raise DataAgentError("结果已截断，请缩小查询范围后再运行时间序列分析。")
    columns = {spec.date_column, spec.value_column}
    if len(columns) != 2 or not columns <= set(result["columns"]):
        raise DataAgentError("请选择两个不同的日期字段和数值字段。")
    rows = result["rows"]
    required = MIN_TRAIN + 2 * spec.horizon + 2
    if not required <= len(rows) <= 500:
        raise DataAgentError(f"当前预测期数需要 {required} 至 500 条连续观测。")
    points = []
    try:
        for row in rows:
            raw = row[spec.value_column]
            day = date.fromisoformat(str(row[spec.date_column]))
            value = float(raw)
            if isinstance(raw, bool) or not isfinite(value) or abs(value) > 1e100:
                raise ValueError
            points.append((day, value))
    except (TypeError, ValueError, OverflowError, KeyError):
        raise DataAgentError("请使用 DATE 日期与有限数值，先处理 NULL 或无效值。") from None
    points.sort()
    days, values = zip(*points, strict=True)
    if len(set(days)) != len(days):
        raise DataAgentError("同一期存在重复日期，请在来源查询中按期聚合。")
    try:
        if spec.frequency == "monthly" and any(day.day != 1 for day in days):
            raise DataAgentError("月序列请以每月第一天为日期。")
        for previous, current in zip(days, days[1:]):
            if advance(previous, spec.frequency) != current:
                raise DataAgentError(f"{previous} 至 {current} 不符合所选频率，请核对缺期。")
        future = [advance(days[-1], spec.frequency, index) for index in range(1, spec.horizon + 1)]
    except (ValueError, OverflowError):
        raise DataAgentError("预测日期超出支持范围。") from None
    return days, values, future


def predict(model, values, horizon, season):
    if model == "last_value":
        return [values[-1]] * horizon
    if model == "seasonal_naive":
        return [values[-season + index % season] for index in range(horizon)]
    if model == "damped_trend":
        return damped_trend(values, horizon)
    fit = linear_regression(range(len(values)), values)
    return [fit.intercept + fit.slope * (len(values) + index) for index in range(horizon)]


def damped_trend(values, horizon):
    alpha, beta, damping = 0.35, 0.10, 0.90
    level, slope = values[0], (values[4] - values[0]) / 4
    for value in values[1:]:
        previous = level
        level = alpha * value + (1 - alpha) * (level + damping * slope)
        slope = beta * (level - previous) + (1 - beta) * damping * slope
    multipliers = accumulate(damping**step for step in range(1, horizon + 1))
    return [level + multiplier * slope for multiplier in multipliers]


def errors(actual, prediction):
    differences = [left - right for left, right in zip(actual, prediction, strict=True)]
    return {
        "mae": mean(abs(value) for value in differences),
        "rmse": sqrt(mean(value**2 for value in differences)),
    }


def evaluate_forecast(days, values, future, season):
    horizon = len(future)
    holdout_start = len(values) - horizon
    last_origin = holdout_start - horizon
    origins = range(max(MIN_TRAIN, last_origin - 27), last_origin + 1)
    models = ["last_value", "linear_trend", "damped_trend"]
    if origins.start >= 2 * season:
        models.insert(1, "seasonal_naive")
    candidates = []
    for model in models:
        score = mean(
            errors(values[end : end + horizon], predict(model, values[:end], horizon, season))[
                "mae"
            ]
            for end in origins
        )
        candidates.append({"model": model, "validation_mae": score})
    selected = min(candidates, key=lambda item: item["validation_mae"])["model"]
    train, actual = values[:holdout_start], values[holdout_start:]
    estimate = predict(selected, train, horizon, season)
    baseline = predict("last_value", train, horizon, season)
    holdout = [
        {"date": day.isoformat(), "actual": value, "prediction": fitted, "baseline": naive}
        for day, value, fitted, naive in zip(
            days[holdout_start:], actual, estimate, baseline, strict=True
        )
    ]
    forecast = [
        {"date": day.isoformat(), "prediction": value}
        for day, value in zip(future, predict(selected, values, horizon, season), strict=True)
    ]
    return forecast, {
        "selected_model": selected,
        "validation_origins": len(origins),
        "candidates": candidates,
        "holdout": holdout,
        "holdout_error": errors(actual, estimate),
        "holdout_baseline": errors(actual, baseline),
    }


def detect_anomalies(days, values, season, minimum_delta):
    history = list(enumerate(values[:7]))
    pending, events = [], []
    for index, value in enumerate(values[7:], 7):
        # Compare only with earlier accepted observations. Prefer the same phase of the season.
        seasonal = [past for pos, past in history if (index - pos) % season == 0][-6:]
        reference = seasonal if len(seasonal) >= 3 else [past for _, past in history[-14:]]
        center = median(reference)
        spread = median(abs(past - center) for past in reference) / 0.6745
        threshold = max(3.5 * spread, 0.1 * abs(center), minimum_delta)
        delta = value - center
        if abs(delta) <= threshold:
            history.append((index, value))
            pending.clear()
            continue

        direction = "above" if delta > 0 else "below"
        event = {
            "date": days[index].isoformat(),
            "kind": "point",
            "value": value,
            "baseline": center,
            "delta": delta,
            "threshold": threshold,
            "reference": "seasonal" if len(seasonal) >= 3 else "recent",
            "direction": direction,
            "end_date": days[index].isoformat(),
        }
        if pending and pending[-1]["direction"] != direction:
            pending.clear()
        pending.append(event)
        events.append(event)
        if len(pending) == 3:
            first = index - 2
            # Replace the three provisional markers with one shift spanning those dates.
            events[-3:] = [pending[0] | {"kind": "level_shift", "end_date": event["date"]}]
            history = [(pos, values[pos]) for pos in range(first, index + 1)]
            pending.clear()
    return events


def trend_evidence(days, values, season, selected_model):
    window = max(3, min(7, season))
    overall = linear_regression(range(len(values)), values).slope
    scale = median(abs(value) for value in values)
    threshold = max(1e-9, 0.002 * scale)
    direction = "up" if overall > threshold else "down" if overall < -threshold else "stable"
    changes = []
    for index in range(window, len(values) - window):
        if changes and index - changes[-1]["index"] < window:
            continue
        left = linear_regression(range(window), values[index - window : index]).slope
        right = linear_regression(range(window), values[index : index + window]).slope
        if left * right < 0 and min(abs(left), abs(right)) >= threshold:
            changes.append(
                {
                    "index": index,
                    "date": days[index].isoformat(),
                    "slope_before": left,
                    "slope_after": right,
                }
            )
    return {
        "direction": direction,
        "slope_per_period": overall,
        "seasonal_model_selected": selected_model == "seasonal_naive",
        "slope_change_points": changes,
    }


def analyze_time_series(result, spec):
    days, values, future = series_points(result, spec)
    season = SEASONS[spec.frequency]
    forecast, evidence = evaluate_forecast(days, values, future, season)
    evidence["observed"] = [
        {"date": day.isoformat(), "actual": value} for day, value in zip(days, values, strict=True)
    ]
    evidence["anomalies"] = detect_anomalies(days, values, season, spec.minimum_delta)
    evidence["trend"] = trend_evidence(days, values, season, evidence["selected_model"])
    return forecast, evidence


class SeriesService:
    def __init__(self, settings):
        self.settings = settings
        self.catalog = Catalog(settings)
        self.policies = PolicyStore(self.catalog)

    def run(self, input_id, spec):
        from .analysis import resolve_result

        if input_id.startswith("series_"):
            raise DataAgentError("请用原始观测结果训练时间序列。")
        input_result = resolve_result(self.settings, input_id)
        self.policies.check_source(input_result["source"])
        rows, evidence = analyze_time_series(input_result, spec)
        run_id = uid("series")
        source = {
            "kind": "time_series",
            "run_id": run_id,
            "owner": self.settings.actor,
            "input_id": input_id,
            "input": input_result["source"],
            "spec": spec.model_dump(),
            "method_version": "series_v1",
            "model": evidence["selected_model"],
            "holdout_error": evidence["holdout_error"],
            "holdout_baseline": evidence["holdout_baseline"],
            "anomaly_events": len(evidence["anomalies"]),
        }
        self.policies.check_source(source)
        result = {
            "columns": ["date", "prediction"],
            "rows": rows,
            "truncated": False,
            "source": source,
            "time_series": evidence,
        }
        with self.catalog.connect() as ledger:
            ledger.execute("BEGIN")
            ledger.execute(
                "INSERT INTO series_runs VALUES (?,?,?,?,?)",
                [run_id, self.settings.actor, now(), dumps(source), dumps(result)],
            )
            self.catalog.event(
                "time_series",
                run_id,
                {"input_id": input_id, "horizon": spec.horizon},
                connection=ledger,
            )
            ledger.execute("COMMIT")
        return self.get(run_id)

    def get(self, run_id):
        rows = self.catalog.select(
            "SELECT result_json FROM series_runs WHERE run_id=? AND actor=?",
            [run_id, self.settings.actor],
        )
        if not rows:
            raise DataAgentError("当前账号无法查看此时间序列结果。")
        result = json.loads(rows[0]["result_json"])
        self.policies.check_source(result["source"])
        return result
