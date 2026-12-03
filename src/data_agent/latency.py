"""Request-scoped timing counters: fixed stage names, no prompts, SQL or credentials."""

from contextlib import contextmanager
from contextvars import ContextVar
from functools import wraps
from threading import Lock
from time import perf_counter

_current = ContextVar("data_agent_latency", default=None)


class Timings:
    def __init__(self):
        self.rows, self.lock = {}, Lock()

    def add(self, name, elapsed):
        with self.lock:
            row = self.rows.setdefault(name, {"calls": 0, "total_ms": 0, "max_ms": 0})
            row["calls"] += 1
            row["total_ms"] += elapsed * 1000
            row["max_ms"] = max(row["max_ms"], elapsed * 1000)

    def snapshot(self):
        with self.lock:
            return {
                name: {k: round(v, 3) if k != "calls" else v for k, v in row.items()}
                for name, row in sorted(self.rows.items())
            }


@contextmanager
def capture():
    current = _current.get()
    if current is not None:
        yield current
        return
    current = Timings()
    token = _current.set(current)
    try:
        yield current
    finally:
        _current.reset(token)


@contextmanager
def measure(name):
    current = _current.get()
    started = perf_counter()
    try:
        yield
    finally:
        if current is not None:
            current.add(name, perf_counter() - started)


def timed(name):
    def decorate(method):
        @wraps(method)
        def execute(*args, **kwargs):
            with measure(name):
                return method(*args, **kwargs)

        return execute

    return decorate
