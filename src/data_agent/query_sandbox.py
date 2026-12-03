"""Isolate analytical execution with an OS CPU and memory budget."""

import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

from .access import sql_identifier
from .common import DataAgentError
from .latency import timed
from .query_policy import sandbox_config


class SandboxError(DataAgentError):
    def __init__(self, message, *, cpu_ms=None):
        super().__init__(message)
        self.cpu_ms = cpu_ms


def memory_bytes(value):
    match = re.fullmatch(r"(\d+)\s*([KMG]I?B|B)", value.upper().strip())
    if not match:
        raise SandboxError("查询内存限制须使用整数和 KB、MB、GB 等单位。")
    count, unit = match.groups()
    return (
        int(count)
        * {
            "B": 1,
            "KB": 1000,
            "MB": 1000**2,
            "GB": 1000**3,
            "KIB": 1024,
            "MIB": 1024**2,
            "GIB": 1024**3,
        }[unit]
    )


def windows_job(proc, cpu_ms, maximum_memory, *, kill_tree_only=False):
    import ctypes as c
    from ctypes import wintypes as w

    class Basic(c.Structure):
        _fields_ = [
            ("process_time", c.c_longlong),
            ("job_time", c.c_longlong),
            ("flags", w.DWORD),
            ("min_ws", c.c_size_t),
            ("max_ws", c.c_size_t),
            ("active", w.DWORD),
            ("affinity", c.c_size_t),
            ("priority", w.DWORD),
            ("scheduling", w.DWORD),
        ]

    class Extended(c.Structure):
        _fields_ = [
            ("basic", Basic),
            ("io", c.c_ulonglong * 6),
            ("process_memory", c.c_size_t),
            ("job_memory", c.c_size_t),
            ("peak_process", c.c_size_t),
            ("peak_job", c.c_size_t),
        ]

    dll = c.WinDLL("kernel32", use_last_error=True)
    dll.CreateJobObjectW.argtypes = [c.c_void_p, w.LPCWSTR]
    dll.CreateJobObjectW.restype = w.HANDLE
    dll.SetInformationJobObject.argtypes = [w.HANDLE, c.c_int, c.c_void_p, w.DWORD]
    dll.SetInformationJobObject.restype = w.BOOL
    dll.AssignProcessToJobObject.argtypes = [w.HANDLE, w.HANDLE]
    dll.AssignProcessToJobObject.restype = w.BOOL
    dll.CloseHandle.argtypes = [w.HANDLE]
    dll.CloseHandle.restype = w.BOOL
    handle = dll.CreateJobObjectW(None, None)
    if not handle:
        raise SandboxError("无法建立 Windows 查询隔离。", cpu_ms=0)
    limits = Extended()
    # The venv redirector can launch the real interpreter. Limit the whole job.
    limits.basic.flags = 0x2000 if kill_tree_only else 0x4 | 0x8 | 0x200 | 0x2000
    if not kill_tree_only:
        limits.basic.active = 2
        limits.basic.job_time = cpu_ms * 10_000
        limits.job_memory = maximum_memory
    if not dll.SetInformationJobObject(
        handle, 9, c.byref(limits), c.sizeof(limits)
    ) or not dll.AssignProcessToJobObject(handle, int(proc._handle)):
        dll.CloseHandle(handle)
        raise SandboxError("无法为 Windows 查询进程强制资源限制。", cpu_ms=0)
    return lambda: dll.CloseHandle(handle)


@timed("query.sandbox")
def execute_isolated(
    settings, sql, *, path=None, connection=None, tables=(), cpu_ms=None, timeout=None
):
    from time import monotonic

    started = monotonic()
    limit = settings.query_cpu_ms if cpu_ms is None else cpu_ms
    wall = settings.query_timeout if timeout is None else timeout
    if wall <= 0 or limit <= 0:
        raise SandboxError("查询已达到时间或 CPU 上限。", cpu_ms=0)
    # DuckDB's memory limit governs buffers; the OS ceiling also includes interpreter
    # and Arrow overhead. POSIX address-space limits include mapped libraries.
    memory = memory_bytes(settings.query_memory) + (384 if os.name == "nt" else 1024) * 1024**2
    scratch = settings.home / "work"
    scratch.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="query-", dir=scratch) as folder:
        relations = {}
        if connection is not None:
            import pyarrow as pa

            total = 0
            for i, name in enumerate(tables):
                table = connection.sql(f"SELECT * FROM {sql_identifier(name)}").to_arrow_table()
                total += table.nbytes
                if total > 64_000_000:
                    raise SandboxError("隔离查询的授权输入超过 64 MB。", cpu_ms=0)
                target = Path(folder, f"{i}.arrow")
                with (
                    pa.OSFile(str(target), "wb") as file,
                    pa.ipc.new_file(file, table.schema) as writer,
                ):
                    writer.write_table(table)
                relations[name] = str(target)
        job = {
            "source": str(path) if path else None,
            "relations": relations,
            "sql": sql,
            "config": sandbox_config(settings),
            "max_rows": settings.max_rows,
            "cpu_ms": limit,
            "memory_bytes": memory,
        }
        # No credentials, model configuration or arbitrary environment hooks go to the worker.
        allowed = {"SYSTEMROOT", "WINDIR", "PATH", "TMP", "TEMP", "TMPDIR", "SYSTEMDRIVE"}
        environment = {k: v for k, v in os.environ.items() if k.upper() in allowed}
        environment.update(OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1")
        with subprocess.Popen(
            [sys.executable, "-I", str(Path(__file__).with_name("_query_worker.py"))],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            cwd=folder,
            env=environment,
            creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
        ) as proc:
            release = None
            try:
                if os.name == "nt":
                    release = windows_job(proc, limit, memory)
                try:
                    remaining = wall - (monotonic() - started)
                    if remaining <= 0:
                        raise SandboxError("查询超过总耗时上限。")
                    output, _ = proc.communicate(json.dumps(job).encode("utf-8"), timeout=remaining)
                except subprocess.TimeoutExpired:
                    raise SandboxError("查询超过总耗时上限。") from None
                if proc.returncode or not output:
                    raise SandboxError("查询进程触及 CPU 或内存限制，已终止。")
                data = json.loads(output)
                if data.get("cpu_ms", limit + 1) > limit:
                    raise SandboxError("查询超过 CPU 使用上限。", cpu_ms=data.get("cpu_ms"))
                if "error" in data:
                    raise SandboxError(data["error"], cpu_ms=data["cpu_ms"])
                return data
            finally:
                if proc.poll() is None:
                    proc.kill()
                if release:
                    release()
                proc.wait()
