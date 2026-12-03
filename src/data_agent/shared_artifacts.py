"""Replicated immutable files in PostgreSQL, with per-node verified local caches."""

import hashlib
from pathlib import PurePosixPath

from filelock import FileLock

from .common import DataAgentError, uid
from .postgres_store import connect, enabled, ensure_schema

DDL = """
CREATE TABLE IF NOT EXISTS ha_artifacts (
 artifact_key TEXT PRIMARY KEY, sha256 TEXT NOT NULL, bytes BIGINT NOT NULL, chunks INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS ha_artifact_chunks (
 artifact_key TEXT NOT NULL REFERENCES ha_artifacts(artifact_key),part INTEGER NOT NULL, data BYTEA NOT NULL,
 PRIMARY KEY(artifact_key,part));
"""
CHUNK = 1024 * 1024


def key(relative):
    value = str(relative).replace("\\", "/")
    path = PurePosixPath(value)
    if (
        path.is_absolute()
        or ".." in path.parts
        or not path.parts
        or path.parts[0] not in ("snapshots", "raw", "batches", "reports")
        or ":" in value
    ):
        raise DataAgentError("共享文件路径不在允许的归档目录内。")
    return path.as_posix()


class SharedArtifacts:
    def __init__(self, settings):
        self.settings = settings
        ensure_schema(settings, DDL)

    def publish(self, path, *, relative=None):
        import math

        relative = key(
            relative
            if relative is not None
            else path.resolve().relative_to(self.settings.home.resolve())
        )
        size = path.stat().st_size
        if size > self.settings.ha_max_artifact_bytes:
            raise DataAgentError("共享归档超过当前大小限制，请拆分数据或提高受控存储额度。")
        with path.open("rb") as stream:
            checksum = hashlib.file_digest(stream, "sha256").hexdigest()
        with connect(self.settings, write=True) as connection:
            previous = connection.execute(
                "SELECT sha256 FROM ha_artifacts WHERE artifact_key=? FOR UPDATE", [relative]
            ).fetchone()
            if previous:
                if previous[0] != checksum:
                    raise DataAgentError("不可变共享归档出现内容冲突。")
                return checksum
            connection.execute(
                "INSERT INTO ha_artifacts VALUES (?,?,?,?) ON CONFLICT DO NOTHING",
                [relative, checksum, size, math.ceil(size / CHUNK)],
            )
            actual = connection.execute(
                "SELECT sha256 FROM ha_artifacts WHERE artifact_key=? FOR UPDATE", [relative]
            ).fetchone()[0]
            if actual != checksum:
                raise DataAgentError("不可变共享归档出现内容冲突。")
            uploaded = hashlib.sha256()
            uploaded_size = 0
            with path.open("rb") as stream:
                part = 0
                while data := stream.read(CHUNK):
                    uploaded.update(data)
                    uploaded_size += len(data)
                    connection.execute(
                        "INSERT INTO ha_artifact_chunks VALUES (?,?,?) ON CONFLICT DO NOTHING",
                        [relative, part, data],
                    )
                    part += 1
            if uploaded_size != size or uploaded.hexdigest() != checksum:
                raise DataAgentError("共享归档上传期间源文件发生变化，已回滚。")
        return checksum

    def ensure(self, relative):
        relative = key(relative)
        target = (self.settings.home / relative).resolve()
        if not target.is_relative_to(self.settings.home.resolve()):
            raise DataAgentError("共享缓存路径越界。")
        with connect(self.settings) as connection:
            row = connection.execute(
                "SELECT * FROM ha_artifacts WHERE artifact_key=?", [relative]
            ).fetchone()
        if not row:
            raise DataAgentError("共享归档尚未发布；禁止回退到未登记的本机文件。")
        if target.exists():
            with target.open("rb") as stream:
                if hashlib.file_digest(stream, "sha256").hexdigest() == row["sha256"]:
                    return target
        target.parent.mkdir(parents=True, exist_ok=True)
        with FileLock(str(target) + ".download.lock", timeout=30):
            temporary = target.with_name(target.name + "." + uid("cache") + ".tmp")
            try:
                checksum = hashlib.sha256()
                size = 0
                with temporary.open("wb") as stream, connect(self.settings) as connection:
                    for part in range(row["chunks"]):
                        data = connection.execute(
                            "SELECT data FROM ha_artifact_chunks WHERE artifact_key=? AND part=?",
                            [relative, part],
                        ).fetchone()
                        if not data:
                            raise DataAgentError("共享归档分块不完整。")
                        chunk = bytes(data[0])
                        checksum.update(chunk)
                        size += len(chunk)
                        stream.write(chunk)
                if size != row["bytes"] or checksum.hexdigest() != row["sha256"]:
                    raise DataAgentError("共享归档校验失败，拒绝使用缓存。")
                temporary.replace(target)
            finally:
                temporary.unlink(missing_ok=True)
        return target


def publish_file(settings, path):
    if enabled(settings):
        SharedArtifacts(settings).publish(path)


def publish_batch(settings, manifest):
    if not enabled(settings):
        return
    store = SharedArtifacts(settings)
    for entry in manifest["files"].values():
        store.publish(settings.home / entry["path"])
        original = settings.home / "raw" / (entry["original"]["sha256"] + ".csv")
        if original.exists():
            store.publish(original)
