"""Compare three query flows against CSV-derived answers in a prepared workspace."""

import argparse
from collections import Counter, defaultdict
import csv
from decimal import Decimal
from pathlib import Path

from data_agent.common import atomic_json
from data_agent.config import Settings
from data_agent.query import QueryService


def rows(path):
    with path.open(encoding="utf-8-sig", newline="") as source:
        yield from csv.DictReader(source)


def bounds(start, end):
    return {"start_date": start, "end_date": end}


def case(question, request, expected):
    return {"question": question, "request": request, "expected": expected}


def grouped(counts, dimension, measure):
    return [{dimension: key, measure: value} for key, value in sorted(counts.items())]


def olist_plan(source):
    start, end = "2018-04-03", "2018-04-05"
    scope = bounds(start, end) | {"state": "BA"}
    clients = {
        row["customer_id"]
        for row in rows(source / "olist_customers_dataset.csv")
        if row["customer_state"] == "BA"
    }
    eligible = {
        row["order_id"]: row["order_purchase_timestamp"][:10]
        for row in rows(source / "olist_orders_dataset.csv")
        if row["customer_id"] in clients and row["order_status"] == "delivered"
        and start <= row["order_purchase_timestamp"][:10] <= end
    }
    items = [
        (row["order_id"], Decimal(row["price"]))
        for row in rows(source / "olist_order_items_dataset.csv")
        if row["order_id"] in eligible
    ]
    order_ids = {order for order, _ in items}
    day_counts = Counter(eligible[order] for order in order_ids)
    amount = str(sum(price for _, price in items).quantize(Decimal("0.01")))
    return {
        "label": "Olist 电商", "dataset": "olist", "kind": "metric",
        "turns": [
            case("BA 州 2018-04-03 到 04-05 的已送达订单，按购买日逐天看去重结果。",
                 scope | {"metric": "order_count", "group_by": ["order_date"]},
                 grouped(day_counts, "order_date", "order_count")),
            case("州和时间都留着，把日维度删掉，我只看这段时间的去重单量。",
                 scope | {"metric": "order_count", "group_by": []},
                 [{"order_count": len(order_ids)}]),
            case("日期和州照旧，改查已送达商品金额合计，不含运费。",
                 scope | {"metric": "merchandise_amount", "group_by": []},
                 [{"merchandise_amount": amount}]),
        ],
    }


def bike_plan(source):
    start, end = "2012-05-01", "2012-05-07"
    scope = bounds(start, end)
    by_day = defaultdict(int)
    registered = 0
    for row in rows(source):
        if start <= row["dteday"] <= end:
            by_day[row["dteday"]] += int(row["cnt"])
            registered += int(row["registered"])
    return {
        "label": "共享单车小时观测", "dataset": "asset_bike_hours", "kind": "kpi",
        "turns": [
            case("2012-05-01 到 2012-05-07，按观测日期逐日统计总租借量。",
                 scope | {"kpi": "rentals", "group_by": ["observation_date"]},
                 grouped(by_day, "observation_date", "rentals")),
            case("日期范围保留，取消按日分组，只给这段时间的总租借量。",
                 scope | {"kpi": "rentals", "group_by": []},
                 [{"rentals": sum(by_day.values())}]),
            case("日期和统计范围照旧，把指标切换成注册用户租借量，给一个合计。",
                 scope | {"kpi": "registered_rentals", "group_by": []},
                 [{"registered_rentals": registered}]),
        ],
    }


def aviation_plan(source):
    australian_regions = {
        row["code"]: row["name"] for row in rows(source / "regions.csv") if row["iso_country"] == "AU"
    }
    airports = {
        row["id"]: australian_regions[row["iso_region"]]
        for row in rows(source / "airports.csv") if row["iso_region"] in australian_regions
    }
    runways = sum(row["airport_ref"] in airports for row in rows(source / "runways.csv"))
    scope = {"filters": [{"field": "countries.name", "op": "eq", "value": "Australia"}]}
    return {
        "label": "航空设施目录", "dataset": "asset_aviation_airports", "kind": "kpi",
        "turns": [
            case("只看澳大利亚（Australia），按行政区统计航空设施记录数。",
                 scope | {"kpi": "airport_count", "group_by": ["region"]},
                 grouped(Counter(airports.values()), "region", "airport_count")),
            case("仍只看刚才那个国家，取消按行政区分组，给航空设施记录数合计。",
                 scope | {"kpi": "airport_count", "group_by": []},
                 [{"airport_count": len(airports)}]),
            case("国家照旧，把指标换成起降面记录数，只给总数。",
                 scope | {"kpi": "runway_count", "group_by": []},
                 [{"runway_count": runways}]),
        ],
    }


def canonical(records):
    def cell(value):
        if hasattr(value, "isoformat"):
            return value.isoformat()
        try:
            return Decimal(str(value))
        except (ValueError, ArithmeticError):
            return value
    return sorted([tuple((key, cell(value)) for key, value in sorted(row.items()))
                   for row in records], key=str)


def verify(plans):
    service = QueryService(Settings.from_env())
    for plan in plans:
        for item in plan["turns"]:
            result = service.execute(dataset_id=plan["dataset"], **{plan["kind"]: item["request"]})
            if result["status"] != "succeeded":
                raise ValueError(f'{plan["dataset"]}: {result.get("error")}')
            if canonical(result["rows"]) != canonical(item["expected"]):
                raise ValueError(f'{plan["dataset"]} differed from raw CSV for {item["question"]}')
        print(f'{plan["dataset"]}: all three structured queries matched the CSV oracle.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--olist", type=Path, required=True, help="Directory with original Olist CSVs")
    parser.add_argument("--bike", type=Path, required=True, help="Original UCI hour.csv")
    parser.add_argument("--aviation", type=Path, required=True, help="Prepared AU/NZ OurAirports CSVs")
    parser.add_argument("--plan-out", type=Path, required=True, help="Write the questions and independent reference answers")
    args = parser.parse_args()
    plans = [olist_plan(args.olist), bike_plan(args.bike), aviation_plan(args.aviation)]
    atomic_json(args.plan_out, plans)
    verify(plans)


if __name__ == "__main__":
    main()
