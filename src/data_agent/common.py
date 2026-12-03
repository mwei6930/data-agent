import hashlib
import json
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from time import sleep


def now():
    return datetime.now(timezone.utc).isoformat()


def uid(prefix):
    return f"{prefix}_{uuid.uuid4().hex[:20]}"


def json_default(value):
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    raise TypeError(f"Unsupported value: {type(value).__name__}")


def dumps(value):
    return json.dumps(value, ensure_ascii=False, default=json_default, sort_keys=True)


def digest(data: bytes):
    return hashlib.sha256(data).hexdigest()


def atomic_json(path: Path, value):
    """Keep the old report readable while retrying transient Windows sharing locks."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + "." + uid("write") + ".tmp")
    try:
        temporary.write_text(dumps(value), encoding="utf-8")
        for attempt in range(6):
            try:
                temporary.replace(path)
                return
            except PermissionError:
                if attempt == 5:
                    raise DataAgentError(
                        "报告文件暂不可写；原报告已保留，请关闭占用程序后重试。"
                    ) from None
                sleep(0.05 * (2**attempt))
    finally:
        temporary.unlink(missing_ok=True)


def code_version():
    source = sorted([*Path(__file__).parent.glob("*.py"), *Path(__file__).parent.glob("*.json")])
    return digest(b"".join(p.name.encode() + p.read_bytes() for p in source))


class DataAgentError(Exception):
    """An actionable error safe to show in the local UI."""
