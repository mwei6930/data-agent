import re
import urllib.request
import zipfile
from io import BytesIO
from pathlib import Path

import pandas as pd

from .catalog import Catalog
from .common import DataAgentError, digest, dumps, now
from .config import Settings
from .postgres_store import workspace_lock

FILES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "products": "olist_products_dataset.csv",
}
FIELDS = {
    "orders": ["order_id", "customer_id", "order_status", "order_purchase_timestamp"],
    "order_items": ["order_id", "order_item_id", "product_id", "price", "freight_value"],
    "customers": ["customer_id", "customer_unique_id", "customer_state"],
    "products": ["product_id", "product_category_name"],
}
KEYS = {
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "customers": ["customer_id"],
    "products": ["product_id"],
}
SOURCE_FIELDS = ["_source_file_sha256", "_source_row", "_source_record_id"]
DOWNLOAD_URL = "https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce"
SOURCE_URL = "https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce"


def dataset_name(value):
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,50}", value):
        raise DataAgentError("数据集名称仅允许 1—50 位字母、数字、下划线或连字符。")
    return value


def fetch_olist(settings: Settings):
    """Download the public source archive, extracting only known CSVs (no arbitrary paths)."""
    settings.initialize()
    destination = settings.home / "downloads" / "olist"
    destination.mkdir(parents=True, exist_ok=True)
    if all((destination / filename).exists() for filename in FILES.values()):
        return {"path": str(destination), "status": "already_downloaded"}
    request = urllib.request.Request(DOWNLOAD_URL, headers={"User-Agent": "OlistDataAgent/0.1"})
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            chunks = []
            total = 0
            while chunk := response.read(1024 * 1024):
                total += len(chunk)
                if total > 128 * 1024 * 1024:
                    raise DataAgentError("数据压缩包超过 128 MiB 上限。")
                chunks.append(chunk)
        payload = b"".join(chunks)
        with zipfile.ZipFile(BytesIO(payload)) as archive:
            names = set(archive.namelist())
            for filename in FILES.values():
                if filename not in names:
                    raise DataAgentError(f"官方压缩包缺少 {filename}")
                info = archive.getinfo(filename)
                if info.file_size > 128 * 1024 * 1024:
                    raise DataAgentError("CSV 文件过大。")
                (destination / filename).write_bytes(archive.read(filename))
        provenance = {
            "source": SOURCE_URL,
            "download_url": DOWNLOAD_URL,
            "downloaded_at": now(),
            "archive_sha256": digest(payload),
            "archive_bytes": len(payload),
            "files": {name: digest((destination / name).read_bytes()) for name in FILES.values()},
            "scope": "Four core CSVs extracted; source attribution retained. Review original dataset license before redistribution/commercial use.",
        }
        (destination / "download-manifest.json").write_text(dumps(provenance), encoding="utf-8")
        return {"path": str(destination), "status": "downloaded", **provenance}
    except (OSError, zipfile.BadZipFile) as exc:
        raise DataAgentError(
            f"Olist 下载失败：{exc}。可从 {SOURCE_URL} 下载后使用 prepare --source 导入。"
        ) from exc


def _read_source(settings, source, table):
    path = source / FILES[table]
    if not path.is_file():
        raise DataAgentError(f"缺少文件：{path.name}")
    raw = path.read_bytes()
    sha = digest(raw)
    archived = settings.home / "raw" / f"{sha}.csv"
    if not archived.exists():
        archived.write_bytes(raw)
    elif digest(archived.read_bytes()) != sha:
        raise DataAgentError("归档源文件校验失败，停止导入。")
    try:
        frame = pd.read_csv(BytesIO(raw), dtype=str, keep_default_na=False, encoding="utf-8-sig")
    except Exception as exc:
        raise DataAgentError(f"无法读取 {path.name}：{exc}") from exc
    missing = set(FIELDS[table]) - set(frame.columns)
    if missing:
        raise DataAgentError(f"{table} 缺少字段：{sorted(missing)}")
    frame = frame[FIELDS[table]].copy()
    for key in KEYS[table]:
        if frame[key].str.strip().eq("").any():
            raise DataAgentError(f"{table}.{key} 不能为空。")
    if frame.duplicated(KEYS[table]).any():
        raise DataAgentError(f"{table} 源文件存在重复主键。")
    frame["_source_file_sha256"] = sha
    frame["_source_row"] = range(1, len(frame) + 1)
    frame["_source_record_id"] = [digest(f"{sha}:{i}".encode()) for i in range(1, len(frame) + 1)]
    return frame, {"sha256": sha, "filename": path.name, "rows": len(frame)}


def prepare(
    settings: Settings, source: Path, dataset_id="olist", frequency="month", source_kind="olist_csv"
):
    dataset_id = dataset_name(dataset_id)
    if frequency not in ("month", "day"):
        raise DataAgentError("frequency 仅支持 month 或 day。")
    if source_kind not in ("olist_csv", "synthetic_demo"):
        raise DataAgentError("无效数据来源类型。")
    settings.initialize()
    with workspace_lock(settings,".pipeline.lock",timeout=30):
        catalog = Catalog(settings)
        existing = catalog.batches(dataset_id)
        if existing and existing[0]["source_kind"] != source_kind:
            raise DataAgentError("同一数据集不能混用真实数据和演示数据。")
        frames, originals = {}, {}
        for table in FILES:
            frames[table], originals[table] = _read_source(settings, Path(source), table)
        orders = frames["orders"]
        if orders.empty:
            raise DataAgentError("orders 不能为空。")
        checks = [
            (orders.customer_id, frames["customers"].customer_id, "orders.customer_id"),
            (frames["order_items"].order_id, orders.order_id, "order_items.order_id"),
            (
                frames["order_items"].product_id,
                frames["products"].product_id,
                "order_items.product_id",
            ),
        ]
        for child, parent, name in checks:
            if not child.isin(set(parent)).all():
                raise DataAgentError(f"源文件关联失败：{name} 存在缺失引用。")
        dates = pd.to_datetime(orders.order_purchase_timestamp, errors="coerce", format="mixed")
        if dates.isna().any():
            raise DataAgentError("存在无效的订单购买日期。")
        prefix = dates.dt.strftime("%Y-%m" if frequency == "month" else "%Y-%m-%d")
        source_fingerprint = digest(dumps(originals).encode())
        prepared, reused = [], []
        for period in sorted(prefix.unique()):
            selected = orders.loc[prefix == period]
            batch_id = f"{dataset_id}_{period}_{source_fingerprint[:16]}"
            if catalog.select("SELECT batch_id FROM batches WHERE batch_id=?", [batch_id]):
                reused.append(batch_id)
                continue
            folder = settings.home / "batches" / batch_id
            folder.mkdir(parents=True, exist_ok=True)
            order_ids = set(selected.order_id)
            customer_ids = set(selected.customer_id)
            parts = {
                "orders": selected,
                "order_items": frames["order_items"].loc[
                    frames["order_items"].order_id.isin(order_ids)
                ],
                "customers": frames["customers"].loc[
                    frames["customers"].customer_id.isin(customer_ids)
                ],
                "products": frames["products"],
            }
            manifest_files = {}
            for table, frame in parts.items():
                # Reuse immutable product dimensions across batches.
                path = (
                    settings.home / "raw" / f"{originals[table]['sha256']}.parquet"
                    if table == "products"
                    else folder / f"{table}.parquet"
                )
                if not path.exists():
                    frame.to_parquet(path, index=False)
                manifest_files[table] = {
                    "path": str(path.relative_to(settings.home)),
                    "sha256": digest(path.read_bytes()),
                    "rows": len(frame),
                    "original": originals[table],
                }
            chosen_dates = dates.loc[selected.index]
            manifest = {
                "batch_id": batch_id,
                "dataset_id": dataset_id,
                "source_kind": source_kind,
                "period": period,
                "start_date": chosen_dates.min().date().isoformat(),
                "end_date": chosen_dates.max().date().isoformat(),
                "files": manifest_files,
                "original_files": originals,
            }
            (folder / "manifest.json").write_text(dumps(manifest), encoding="utf-8")
            from .shared_artifacts import publish_batch
            publish_batch(settings, manifest)
            catalog.execute(
                "INSERT INTO batches VALUES (?,?,?,?,?,?,?)",
                [
                    batch_id,
                    dataset_id,
                    source_kind,
                    manifest["start_date"],
                    manifest["end_date"],
                    now(),
                    dumps(manifest),
                ],
            )
            prepared.append(batch_id)
        return {
            "dataset_id": dataset_id,
            "prepared": prepared,
            "reused": reused,
            "source_rows": {t: len(f) for t, f in frames.items()},
            "source_kind": source_kind,
        }


def create_demo_source(destination: Path):
    """Small synthetic data only for deterministic tests/offline walkthroughs."""
    destination.mkdir(parents=True, exist_ok=True)
    rows = {
        "customers": [
            ["c1", "u1", "SP"],
            ["c2", "u2", "RJ"],
            ["c3", "u1", "SP"],
            ["c4", "u4", "MG"],
        ],
        "products": [["p1", "books"], ["p2", "electronics"], ["p3", "books"]],
        "orders": [
            ["o1", "c1", "delivered", "2018-01-01 10:00:00"],
            ["o2", "c2", "delivered", "2018-01-02 12:00:00"],
            ["o3", "c3", "delivered", "2018-02-01 08:00:00"],
            ["o4", "c4", "canceled", "2018-02-03 09:00:00"],
        ],
        "order_items": [
            ["o1", "1", "p1", "100.00", "10.00"],
            ["o1", "2", "p2", "50.00", "5.00"],
            ["o2", "1", "p1", "200.00", "20.00"],
            ["o3", "1", "p3", "80.00", "8.00"],
            ["o4", "1", "p2", "999.00", "99.00"],
        ],
    }
    for table, values in rows.items():
        pd.DataFrame(values, columns=FIELDS[table]).to_csv(destination / FILES[table], index=False)
    return destination
