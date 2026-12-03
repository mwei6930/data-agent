"""Prepare a hash-pinned UCI hourly mobility domain; all investigation logic is JSON."""

import argparse
import csv
import hashlib
import io
import json
import zipfile
from pathlib import Path

import httpx

from data_agent.common import atomic_json
from data_agent.investigation_rules import load_profile

PROJECT = Path(__file__).resolve().parents[1]


def prepare(root, *, profile_path=PROJECT / "examples/investigation_rules/bike_mobility.json"):
    source = json.loads(
        (PROJECT / "examples/domains/bike_sharing/source.json").read_text(encoding="utf-8")
    )
    root.mkdir(parents=True, exist_ok=True)
    archive = root / "source.zip"
    if not archive.exists():
        data = bytearray()
        with httpx.stream("GET", source["url"], timeout=60, follow_redirects=True) as response:
            response.raise_for_status()
            for chunk in response.iter_bytes():
                data.extend(chunk)
                if len(data) > 2_000_000:
                    raise ValueError("Archive exceeds 2 MB bound")
        if hashlib.sha256(data).hexdigest() != source["sha256"]:
            raise ValueError(
                "Official archive checksum changed; review before updating the source lock"
            )
        archive.write_bytes(data)
    data = archive.read_bytes()
    assert hashlib.sha256(data).hexdigest() == source["sha256"]
    with zipfile.ZipFile(io.BytesIO(data)) as zipped:
        assert sum(i.file_size for i in zipped.infolist()) < 5_000_000
        rows = list(csv.DictReader(io.StringIO(zipped.read("hour.csv").decode("utf-8-sig"))))
        (root / "Readme.txt").write_bytes(zipped.read("Readme.txt"))
        (root / "hour.csv").write_bytes(zipped.read("hour.csv"))
    fields = [
        "record_id",
        "observed_at",
        "observation_date",
        "day_type",
        "weather",
        "season",
        "rentals",
        "casual_rentals",
        "registered_rentals",
        "humidity",
        "temperature",
    ]
    output = root / "prepared"
    output.mkdir(exist_ok=True)
    payload = io.StringIO(newline="")
    writer = csv.DictWriter(payload, fieldnames=fields, lineterminator="\n")
    writer.writeheader()
    weather = {"1": "clear", "2": "mist", "3": "light_precipitation", "4": "heavy_precipitation"}
    season = {"1": "winter", "2": "spring", "3": "summer", "4": "autumn"}
    for row in rows:
        writer.writerow(
            {
                "record_id": int(row["instant"]),
                "observed_at": f"{row['dteday']} {int(row['hr']):02d}:00:00",
                "observation_date": row["dteday"],
                "day_type": "working_day" if row["workingday"] == "1" else "non_working_day",
                "weather": weather[row["weathersit"]],
                "season": season[row["season"]],
                "rentals": int(row["cnt"]),
                "casual_rentals": int(row["casual"]),
                "registered_rentals": int(row["registered"]),
                "humidity": row["hum"],
                "temperature": row["temp"],
            }
        )
    normalized = payload.getvalue().encode("utf-8")
    (output / "bike_hours.csv").write_bytes(normalized)
    atomic_json(
        output / "manifest.json",
        {
            "source": source
            | {
                "transform_version": "bike_hours_v1",
                "rows": len(rows),
                "coverage": [rows[0]["dteday"], rows[-1]["dteday"]],
            },
            "files": {
                "bike_hours.csv": {
                    "sha256": hashlib.sha256(normalized).hexdigest(),
                    "rows": len(rows),
                }
            },
        },
    )
    profile = load_profile(profile_path)
    concepts = {
        key: {"field": "hours." + d.field, "label": d.label}
        for key, d in profile.dimensions.items()
    }
    concepts["observation_date"] = {"field": "hours.observation_date", "label": "观测日期"}
    kpis = {}
    for key, m in profile.metrics.items():
        definition = {
            "label": m.label,
            "unit": m.unit,
            "root": "hours",
            "operation": m.operation,
            "date_field": "hours.observation_date",
            "precision": m.precision,
        }
        if m.field:
            definition["field"] = "hours." + m.field
        if m.operation == "ratio":
            definition["operands"] = [m.numerator, m.denominator]
        kpis[key] = definition
    dtypes = {
        key: "Int64"
        if key in ("record_id", "rentals", "casual_rentals", "registered_rentals")
        else "Float64"
        if key in ("humidity", "temperature")
        else "string"
        for key in fields
    }
    package = {
        "package_id": "bike_sharing",
        "label": "共享单车小时需求",
        "description": "UCI Bike Sharing，2011–2012 年系统级小时租借汇总；不是订单或站点行程。",
        "anchor": "hours",
        "tables": {
            "hours": {
                "asset": "bike_hours",
                "file": "bike_hours.csv",
                "label": "共享单车小时观测",
                "description": "工作日、天气、用户类型计数与小时观测。",
                "terms": ["共享单车", "租借量", "自行车", "bike sharing"],
                "tags": ["城市出行", "UCI", "小时数据"],
                "dtypes": dtypes,
                "primary_key": ["record_id"],
                "grants": {
                    "$owner": {"columns": fields},
                },
            }
        },
        "semantic": {"tables": {"hours": "asset_bike_hours"}, "concepts": concepts, "kpis": kpis},
    }
    atomic_json(output / "package.json", package)
    return {"rows": len(rows), "prepared": str(output), "sha256": source["sha256"]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--download-dir", type=Path, default=PROJECT / "data/downloads/bike-sharing"
    )
    args = parser.parse_args()
    print(json.dumps(prepare(args.download_dir), ensure_ascii=False))
