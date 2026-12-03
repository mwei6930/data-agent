"""Trusted subprocess protocol for executing a validated read-only statement."""

import json
import os
import signal
import sys
from contextlib import ExitStack
from datetime import date
from decimal import Decimal
from time import process_time_ns


def encode(value):
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    raise TypeError(f"不支持此结果类型：{type(value).__name__}")


def run(job):
    if os.name != "nt":
        import resource

        resource.setrlimit(resource.RLIMIT_AS, (job["memory_bytes"], job["memory_bytes"]))
        signal.setitimer(signal.ITIMER_PROF, job["cpu_ms"] / 1000)
    import duckdb

    with ExitStack() as stack:
        db = stack.enter_context(
            duckdb.connect(
                job["source"] or ":memory:", read_only=bool(job["source"]), config=job["config"]
            )
        )
        if job["relations"]:
            import pyarrow as pa

            for name, path in job["relations"].items():
                source = stack.enter_context(pa.memory_map(path, "r"))
                db.register(name, pa.ipc.open_file(source).read_all())
        cursor = db.execute(job["sql"])
        columns = [d[0] for d in cursor.description]
        if len(set(columns)) != len(columns):
            raise ValueError("结果列名重复，请为每列设置唯一别名。")
        values = cursor.fetchmany(job["max_rows"] + 1)
        payload = {
            "columns": columns,
            "rows": [dict(zip(columns, row, strict=True)) for row in values[: job["max_rows"]]],
            "truncated": len(values) > job["max_rows"],
        }
        serialized = json.dumps(payload, ensure_ascii=False, default=encode)
        if len(serialized.encode("utf-8")) > 8_000_000:
            raise ValueError("结果超过 8 MB，请缩小返回范围。")
        return payload


if __name__ == "__main__":
    try:
        output = run(json.load(sys.stdin.buffer))
    except Exception as exc:
        output = {"error": str(exc)[:1800]}
    output["cpu_ms"] = max(1, (process_time_ns() + 999_999) // 1_000_000)
    sys.stdout.buffer.write(json.dumps(output, default=encode, ensure_ascii=False).encode("utf-8"))
