"""Install explicitly configured domains through the existing asset and semantic APIs.

No business-domain branches or network access live in this installer. Files are
bounded, hashed, typed and validated before publishing; active packages are not
silently upgraded. Updating a live domain requires an explicit migration.
"""

import hashlib
import io
import json
from pathlib import Path

import duckdb
import pandas as pd
from pydantic import Field, model_validator

from .access import Grant, PolicyStore, sql_identifier
from .assets import AssetPolicy, AssetService, prepare_frame
from .catalog import Catalog
from .common import DataAgentError, digest, dumps
from .governed_semantics import GovernedSemantics, check_relationships, schema_on
from .identity import identifier, require_role
from .semantic_model import Definition, Id, SemanticModel


class DomainTable(Definition):
    asset: str = Field(pattern=r"^[a-z][a-z0-9_]{0,39}$")
    file: str = Field(min_length=1, max_length=150)
    label: str = Field(min_length=1, max_length=120)
    description: str = Field(default="", max_length=500)
    terms: list[str] = Field(default_factory=list, max_length=30)
    tags: list[str] = Field(default_factory=list, max_length=30)
    dtypes: dict[str, str] = Field(default_factory=dict, max_length=80)
    descriptions: dict[str, str] = Field(default_factory=dict, max_length=80)
    primary_key: list[str] = Field(min_length=1, max_length=4)
    grants: dict[str, Grant] = Field(min_length=1, max_length=30)

    @model_validator(mode="after")
    def local_file(self):
        path = Path(self.file)
        if path.is_absolute() or ".." in path.parts or path.suffix.lower() != ".csv":
            raise ValueError("领域包只允许来源目录内的 CSV 相对路径。")
        if any(
            value not in ("string", "Int64", "Float64", "boolean") for value in self.dtypes.values()
        ):
            raise ValueError("CSV 类型只支持 string、Int64、Float64、boolean。")
        return self


class DomainPackage(Definition):
    package_id: Id
    label: str = Field(min_length=1, max_length=120)
    description: str = Field(max_length=1000)
    anchor: Id
    tables: dict[Id, DomainTable] = Field(min_length=1, max_length=12)
    semantic: SemanticModel

    @model_validator(mode="after")
    def bindings(self):
        if self.anchor not in self.tables or self.semantic.tables != {
            alias: "asset_" + table.asset for alias, table in self.tables.items()
        }:
            raise ValueError("领域包的锚点和语义表映射不一致。")
        if len({table.asset for table in self.tables.values()}) != len(self.tables):
            raise ValueError("领域包不能重复登记同一资产。")
        return self


def load_package(path):
    path = Path(path)
    if path.stat().st_size > 256_000:
        raise DataAgentError("领域配置超过 256 KB。")
    return DomainPackage.model_validate_json(path.read_text(encoding="utf-8-sig"))


def install_package(settings, package, source_root):
    require_role(settings, "admin")
    package = DomainPackage.model_validate(package)
    root = Path(source_root).resolve()
    lock_path = root / "manifest.json"
    if lock_path.stat().st_size > 256_000:
        raise DataAgentError("来源清单超过限制。")
    source = json.loads(lock_path.read_text(encoding="utf-8"))
    catalog, frames, hashes, grants = Catalog(settings), {}, {}, {}
    for alias, spec in package.tables.items():
        path = (root / spec.file).resolve()
        if not path.is_relative_to(root) or not path.is_file() or path.stat().st_size > 32_000_000:
            raise DataAgentError("来源文件越界、缺失或超过 32 MB。")
        payload = path.read_bytes()
        checksum = hashlib.sha256(payload).hexdigest()
        if source.get("files", {}).get(spec.file, {}).get("sha256") != checksum:
            raise DataAgentError(f"来源校验值不一致：{spec.file}")
        try:
            frame = pd.read_csv(
                io.BytesIO(payload),
                dtype=spec.dtypes,
                keep_default_na=False,
                na_values=[""],
                nrows=50_001,
            )
        except (ValueError, TypeError) as exc:
            raise DataAgentError(f"{spec.file} 与声明的字段类型不一致。") from exc
        policy = AssetPolicy(descriptions=spec.descriptions)
        prepared, fields, _ = prepare_frame(frame, policy)
        if (
            not set(spec.primary_key) <= set(prepared.columns)
            or prepared[spec.primary_key].isna().any().any()
            or prepared.duplicated(spec.primary_key).any()
        ):
            raise DataAgentError(f"{alias} 的主键缺失、为空或重复。")
        resolved = {}
        for actor, value in spec.grants.items():
            actor = settings.actor if actor == "$owner" else actor
            identifier(actor)
            if (
                actor in resolved
                or not (set(value.columns) | set(value.where_equals)) <= fields.keys()
            ):
                raise DataAgentError("领域包的行列授权无效或账号重复。")
            resolved[actor] = value.model_dump()
        if settings.actor not in resolved:
            raise DataAgentError("领域包必须为安装者声明权限。")
        frames[alias], hashes[alias], grants[alias] = frame, checksum, resolved

    # Check all business definitions and foreign keys before publishing any assets.
    with duckdb.connect(config={"enable_external_access": False}) as con:
        for alias, frame in frames.items():
            # Publish uses the same identifier normalization and masking.
            safe, _, _ = prepare_frame(
                frame, AssetPolicy(descriptions=package.tables[alias].descriptions)
            )
            con.register(alias, safe)
        schema = schema_on(con, frames)
        package.semantic.check_schema(schema)
        check_relationships(con, package.semantic.relationships)
        for edge in package.semantic.relationships:
            left = " AND ".join(
                f"l.{sql_identifier(a)}=r.{sql_identifier(b)}" for a, b in edge.keys
            )
            nonnull = " AND ".join(f"l.{sql_identifier(a)} IS NOT NULL" for a, _ in edge.keys)
            target = sql_identifier(edge.keys[0][1])
            missing = con.execute(
                f"SELECT count(*) FROM {sql_identifier(edge.left)} l "
                f"LEFT JOIN {sql_identifier(edge.right)} r ON {left} "
                f"WHERE {nonnull} AND r.{target} IS NULL"
            ).fetchone()[0]
            if missing:
                raise DataAgentError(f"关联 {edge.left} → {edge.right} 存在 {missing} 条孤立外键。")

    fingerprint = digest(
        dumps({"package": package.model_dump(mode="json"), "files": hashes}).encode()
    )
    for alias, spec in package.tables.items():
        existing = catalog.latest("asset_" + spec.asset)
        if (
            existing
            and json.loads(existing["manifest_json"]).get("source", {}).get("package_fingerprint")
            != fingerprint
        ):
            raise DataAgentError("领域资产已存在且内容或配置不同，请通过显式迁移更新，不能覆盖。")
        if existing:
            PolicyStore(catalog).authorize(existing["dataset_id"])

    result = {"package_id": package.package_id, "fingerprint": fingerprint, "assets": {}}
    service = AssetService(settings)
    for alias, spec in package.tables.items():
        existing = catalog.latest("asset_" + spec.asset)
        if existing:
            result["assets"][alias] = {
                "dataset_id": existing["dataset_id"],
                "snapshot_id": existing["snapshot_id"],
                "reused": True,
            }
            continue
        published = service.publish(
            spec.asset,
            frames[alias],
            AssetPolicy(descriptions=spec.descriptions),
            {
                "type": "csv",
                "package_id": package.package_id,
                "package_fingerprint": fingerprint,
                "sha256": hashes[alias],
                "provenance": source.get("source", {}),
                "catalog": {
                    "label": spec.label,
                    "description": spec.description,
                    "terms": spec.terms,
                    "tags": spec.tags,
                },
            },
            grants=grants[alias],
        )
        result["assets"][alias] = {
            "dataset_id": published["dataset_id"],
            "snapshot_id": published["snapshot_id"],
            "reused": False,
        }
    dataset = package.semantic.tables[package.anchor]
    governance = GovernedSemantics(settings)
    active = governance.active(dataset)
    if active and governance.draft(dataset, active).model_dump(
        mode="json"
    ) != package.semantic.model_dump(mode="json"):
        raise DataAgentError("已发布的语义版本与领域配置不同，请显式迁移。")
    if not active:
        active = governance.save(dataset, package.semantic)
        governance.publish(dataset, active)
    result.update(dataset_id=dataset, semantic_revision=active)
    return result
