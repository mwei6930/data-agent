"""Bounded closed-loop load measurement with correctness checks on every response."""

import math
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from threading import Event, Thread
from time import perf_counter

import psutil


def percentile(values, fraction):
    """Nearest-rank percentile, including failed request latencies."""
    if not values:
        return None
    return sorted(values)[max(0, math.ceil(len(values) * fraction) - 1)]


def equivalent(actual, expected):
    if len(actual) != len(expected):
        return False
    for row, reference in zip(actual, expected, strict=True):
        if set(row) != set(reference):
            return False
        for key, value in reference.items():
            received = row[key]
            if value is None:
                if received is not None:
                    return False
            elif isinstance(value, (Decimal, int, float)) and not isinstance(value, bool):
                try:
                    if abs(Decimal(str(received)) - Decimal(str(value))) > Decimal("0.000001"):
                        return False
                except Exception:
                    return False
            elif str(received) != str(value):
                return False
    return True


def stage(operation, *, concurrency, requests):
    if not 1 <= concurrency <= 16 or not concurrency <= requests <= 2000:
        raise ValueError("Use 1..16 clients and concurrency..2000 total requests")
    stop = Event()
    peak = [0]
    process = psutil.Process()

    def resources():
        while not stop.is_set():
            total = 0
            for child in [process, *process.children(recursive=True)]:
                try:
                    total += child.memory_info().rss
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    pass
            peak[0] = max(peak[0], total)
            stop.wait(0.1)

    def client(worker):
        records = []
        for index in range(worker, requests, concurrency):
            started = perf_counter()
            try:
                value = operation(index)
                status = value["outcome"]
                cached = bool(value.get("cached"))
            except Exception:
                status, cached = "exception", False
            records.append(
                {
                    "latency_ms": (perf_counter() - started) * 1000,
                    "outcome": status,
                    "cached": cached,
                }
            )
        return records

    sampler = Thread(target=resources, daemon=True)
    sampler.start()
    started = perf_counter()
    try:
        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            records = [item for group in pool.map(client, range(concurrency)) for item in group]
    finally:
        elapsed = perf_counter() - started
        stop.set()
        sampler.join(timeout=2)
    latencies = [r["latency_ms"] for r in records]
    outcomes = {
        name: sum(r["outcome"] == name for r in records)
        for name in sorted({r["outcome"] for r in records})
    }
    return {
        "concurrency": concurrency,
        "requests": len(records),
        "seconds": round(elapsed, 3),
        "requests_per_second": round(len(records) / elapsed, 3),
        "p50_ms": round(percentile(latencies, 0.5), 2),
        "p95_ms": round(percentile(latencies, 0.95), 2),
        "p99_ms": round(percentile(latencies, 0.99), 2),
        "peak_process_tree_rss_mib": round(peak[0] / 1024**2, 1),
        "cache_hits": sum(r["cached"] for r in records),
        "outcomes": outcomes,
    }
