"""Fetch one pinned public snapshot and prepare a reproducible Australia/NZ domain.

This script prepares public data only. The application installer is generic and
does not import this file or contain any aviation-specific query/policy branches.
"""

import argparse
import csv
import hashlib
import io
import json
from pathlib import Path
from urllib.request import Request, urlopen

PROJECT = Path(__file__).resolve().parents[1]
PROFILE = PROJECT / "examples/domains/aviation_anz"


def prepare(output, *, lock_path=PROFILE / "source.json"):
    lock = json.loads(Path(lock_path).read_text(encoding="utf-8"))
    commit = lock["commit"]
    if len(commit) != 40 or any(c not in "0123456789abcdef" for c in commit):
        raise ValueError("Invalid pinned source commit")
    output = Path(output).resolve()
    raw, prepared = output / "source", output / "prepared"
    raw.mkdir(parents=True, exist_ok=True)
    prepared.mkdir(exist_ok=True)
    tables = {}
    for filename, expected in lock["files"].items():
        if filename not in {"airports.csv", "runways.csv", "countries.csv", "regions.csv"}:
            raise ValueError("Unexpected source filename")
        path = raw / filename
        if path.exists():
            payload = path.read_bytes()
        else:
            url = f"https://raw.githubusercontent.com/davidmegginson/ourairports-data/{commit}/{filename}"
            with urlopen(
                Request(url, headers={"User-Agent": "DataAgent-cross-domain-validation"}),
                timeout=60,
            ) as response:
                payload = response.read(32_000_001)
            if len(payload) > 32_000_000 or hashlib.sha256(payload).hexdigest() != expected:
                raise ValueError(f"Size/hash mismatch: {filename}")
            partial = path.with_suffix(".partial")
            partial.write_bytes(payload)
            partial.replace(path)
        if hashlib.sha256(payload).hexdigest() != expected:
            raise ValueError(f"Hash mismatch: {filename}")
        reader = csv.DictReader(io.StringIO(payload.decode("utf-8-sig")))
        tables[filename] = (reader.fieldnames, list(reader))

    scope = set(lock["countries"])
    airports = [r for r in tables["airports.csv"][1] if r["iso_country"] in scope]
    airport_ids = {r["id"] for r in airports}
    selected = {
        "airports.csv": airports,
        "runways.csv": [r for r in tables["runways.csv"][1] if r["airport_ref"] in airport_ids],
        "countries.csv": [r for r in tables["countries.csv"][1] if r["code"] in scope],
        "regions.csv": [r for r in tables["regions.csv"][1] if r["iso_country"] in scope],
    }
    files = {}
    for filename, rows in selected.items():
        buffer = io.StringIO(newline="")
        writer = csv.DictWriter(buffer, fieldnames=tables[filename][0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
        payload = buffer.getvalue().encode("utf-8")
        (prepared / filename).write_bytes(payload)
        files[filename] = {
            "sha256": hashlib.sha256(payload).hexdigest(),
            "rows": len(rows),
            "columns": tables[filename][0],
        }
    manifest = {
        "source": {
            "provider": "OurAirports",
            "commit": commit,
            "license": "Public Domain",
            "scope": {"iso_country": sorted(scope)},
            "homepage": "https://ourairports.com/data/",
            "dictionary": "https://ourairports.com/help/data-dictionary.html",
            "upstream_files": lock["files"],
        },
        "files": files,
    }
    (prepared / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return {
        "prepared": str(prepared),
        "commit": commit,
        "rows": {name: item["rows"] for name, item in files.items()},
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=PROJECT / "data/downloads/ourairports-anz")
    args = parser.parse_args()
    print(json.dumps(prepare(args.output), ensure_ascii=False, indent=2))
