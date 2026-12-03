"""Bounded streaming file publication. Original paths are never available to queries."""

import csv
import hashlib
import re
import shutil
import tempfile
from contextlib import closing
from pathlib import Path

import duckdb

from .access import sql_identifier as ident
from .common import DataAgentError, uid
from .identity import identifier, require_role
from .query_policy import sandbox_config
from .skill_sources import DEFAULT_MASKS, field_key

MAX_STREAM_BYTES = 256 * 1024 * 1024
MAX_STREAM_ROWS = 1_000_000


def spool(stream, destination):
    size = 0
    digest = hashlib.sha256()
    with destination.open("wb") as target:
        while chunk := stream.read(1024 * 1024):
            size += len(chunk)
            if size > MAX_STREAM_BYTES:
                raise DataAgentError("单个 CSV 或 Parquet 文件限 256 MiB。")
            target.write(chunk)
            digest.update(chunk)
    return digest.hexdigest()


def decode_csv(raw, utf8):
    with raw.open("rb") as f:
        prefix = f.read(4)
    encodings = ("utf-16",) if prefix.startswith((b"\xff\xfe", b"\xfe\xff")) else ("utf-8-sig", "gb18030")
    for encoding in encodings:
        try:
            with raw.open(encoding=encoding, newline="") as source, utf8.open("w", encoding="utf-8", newline="") as target:
                shutil.copyfileobj(source, target, length=65536)
            break
        except UnicodeDecodeError:
            continue
    else:
        raise DataAgentError("CSV 编码无法识别。")
    with utf8.open(encoding="utf-8", newline="") as f:
        sample = f.read(8192)
        f.seek(0)
        try:
            delimiter = csv.Sniffer().sniff(sample, delimiters=",\t;|").delimiter
        except csv.Error:
            delimiter = ","
        header = next(csv.reader(f, delimiter=delimiter), [])
    if not header or any(not v.strip() for v in header) or len(set(v.casefold() for v in header)) != len(header):
        raise DataAgentError("CSV 需要唯一且非空的列名。")
    return delimiter, encoding


def clean_name(value, index, previous):
    name = re.sub(r"[^a-z0-9_]+", "_", value.lower()).strip("_")[:45]
    if not name or not name[0].isalpha():
        name = f"col_{index}"
    while name in previous:
        name = f"col_{index}_{name}"
    return name


def publish_stream(service, name, filename, stream, policy):
    settings = service.settings
    require_role(settings, "admin")
    dataset = "asset_" + identifier(name)
    suffix = Path(filename).suffix.lower()
    if suffix not in (".csv", ".parquet"):
        raise DataAgentError("流式导入仅支持 CSV 和 Parquet。")
    snapshot = uid("snap")
    relative = f"snapshots/{snapshot}.duckdb"
    final = settings.home / relative
    scratch = settings.home / "work"
    scratch.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="asset-", dir=scratch) as folder:
        directory = Path(folder)
        raw = directory / ("input" + suffix)
        checksum = spool(stream, raw)
        staging = directory / "snapshot.duckdb"
        config = sandbox_config(settings) | {
            "enable_external_access": True,
            "temp_directory": str(directory / "spill"),
            "max_temp_directory_size": "1GB",
        }
        try:
            with closing(duckdb.connect(str(staging), config=config)) as db:
                if suffix == ".csv":
                    decoded = directory / "input-utf8.csv"
                    delimiter, encoding = decode_csv(raw, decoded)
                    reader = db.read_csv(str(decoded), header=True, sep=delimiter, sample_size=20000)
                else:
                    encoding, delimiter = None, None
                    reader = db.read_parquet(str(raw))
                original = list(reader.columns)
                selected = policy.columns if policy.columns is not None else original
                available = set(original)
                requested = set(selected) | set(policy.where_equals) | set(policy.mask) | set(policy.descriptions)
                if not 1 <= len(selected) <= 80 or len(set(selected)) != len(selected) or not requested <= available:
                    raise DataAgentError("发布规则引用未知字段或列数超限。")
                if len({v.casefold() for v in original}) != len(original):
                    raise DataAgentError("文件包含重复列名。")
                reader.create_view("asset_input")
                source_count = db.execute(
                    f"SELECT count(*) FROM (SELECT 1 FROM asset_input LIMIT {MAX_STREAM_ROWS + 1})"
                ).fetchone()[0]
                if source_count > MAX_STREAM_ROWS:
                    raise DataAgentError("流式资产最多 1,000,000 行。")
                where = " AND ".join(f"{ident(c)}=?" for c in policy.where_equals)
                values = list(policy.where_equals.values())
                suffix_sql = " WHERE " + where if where else ""
                sample = db.execute(
                    "SELECT " + ", ".join(map(ident, selected)) + " FROM asset_input"
                    + suffix_sql + " LIMIT 100", values,
                ).fetchall()
                projections, mapping, sensitive = [], {}, set()
                types = dict(zip(reader.columns, map(str, reader.types), strict=True))
                for i, original_name in enumerate(selected, 1):
                    alias = clean_name(original_name, i, mapping)
                    mapping[alias] = original_name
                    field = ident(original_name)
                    observed = [str(row[i-1]) for row in sample if row[i-1] is not None]
                    emails = sum(bool(re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+", val)) for val in observed)
                    kind = types[original_name]
                    nested = "STRUCT(" in kind or "MAP(" in kind or "UNION(" in kind
                    fields = re.findall(r'(?:^|[,(])\s*(?:"([^"]+)"|([A-Za-z_][A-Za-z0-9_]*))\s+', kind)
                    sensitive_nested = nested and ("MAP(" in kind or any(
                        field_key(quoted or plain) in DEFAULT_MASKS for quoted, plain in fields
                    ))
                    if (original_name in policy.mask
                            or field_key(original_name.rsplit(".", 1)[-1]) in DEFAULT_MASKS
                            or sensitive_nested or observed and emails * 2 >= len(observed)):
                        sensitive.add(alias)
                        field = f"CASE WHEN {field} IS NULL THEN NULL ELSE '[已脱敏]' END"
                    elif policy.trim_text and types[original_name] == "VARCHAR":
                        field = f"trim({field})"
                    projections.append(f"{field} AS {ident(alias)}")
                sql = "SELECT " + ", ".join(projections) + " FROM asset_input" + suffix_sql
                plan = db.execute("EXPLAIN " + sql, values).fetchone()[1] if suffix == ".parquet" else ""
                if policy.deduplicate:
                    sql = "SELECT DISTINCT * FROM (" + sql + ")"
                db.execute("CREATE TABLE asset_data AS " + sql, values)
                # Materialized data does not retain a view referencing the incoming file.
                db.execute("DROP VIEW asset_input")
                visible = db.execute("SELECT count(*) FROM asset_data").fetchone()[0]
                field_types = {r[0]: r[1] for r in db.execute("DESCRIBE asset_data").fetchall()}
                nulls = db.execute(
                    "SELECT " + ", ".join(f"count(*)-count({ident(k)})" for k in mapping) + " FROM asset_data"
                ).fetchone()
                quality = {
                    "profile": {k: {"type": field_types[k], "description": policy.descriptions.get(v,v)[:300],
                                    "sensitive": k in sensitive} for k,v in mapping.items()},
                    "source_rows": source_count, "visible_rows": visible,
                    "null_counts": dict(zip(mapping, nulls, strict=True)),
                }
                manifest = {
                    "source": {"type":"file", "name":Path(filename).name, "import_mode":"stream", "sha256": checksum,
                               "encoding":encoding, "delimiter":delimiter,
                               "parquet_projection": "Projections" in plan,
                               "parquet_filter_pushdown": "Filters" in plan},
                    "columns": mapping, "quality": quality, "batch_ids": [], "types": field_types,
                }
                db.execute("CHECKPOINT")
        except (duckdb.Error, OSError, ValueError) as exc:
            raise DataAgentError("流式文件发布失败，请检查数据类型、编码和发布规则。") from exc
        staging.replace(final)
    try:
        service._register(snapshot, dataset, relative, manifest, visible)
    except Exception:
        final.unlink(missing_ok=True)
        raise
    return {"snapshot_id": snapshot, "dataset_id": dataset, **manifest}
