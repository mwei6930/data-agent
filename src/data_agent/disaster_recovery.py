"""Operator-only encrypted physical backups and quarantined restores into new directories."""

import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
from dataclasses import replace
from pathlib import Path, PurePosixPath

from filelock import FileLock

from .backup_crypto import EncryptedWriter, checksum, decrypt_file
from .common import DataAgentError, atomic_json, now, uid
from .operational_logging import observed
from .pg_archive import archive_key
from .postgres_store import enabled, raw_connect


def pg_quote(value):
    return "'" + str(value).replace("\\", "/").replace("'", "''") + "'"


def extract_safe(archive, destination, *, max_bytes=20 * 1024**3):
    total, names = 0, set()
    with tarfile.open(archive, "r:") as source:
        for item in source:
            name = PurePosixPath(item.name.replace("\\", "/"))
            if (
                name.is_absolute()
                or ".." in name.parts
                or ":" in str(name)
                or not name.parts
                or str(name) in names
            ):
                raise DataAgentError("备份包含重复或越界路径。")
            names.add(str(name))
            if not item.isdir() and not item.isfile():
                raise DataAgentError("备份包含不允许的链接或特殊文件。")
            target = destination.joinpath(*name.parts)
            if not target.resolve().is_relative_to(destination.resolve()):
                raise DataAgentError("备份路径越界。")
            total += item.size
            if total > max_bytes or len(names) > 100000:
                raise DataAgentError("备份超过当前受控恢复额度。")
            if item.isdir():
                target.mkdir(parents=True, exist_ok=True)
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                with source.extractfile(item) as stream, target.open("xb") as output:
                    shutil.copyfileobj(stream, output, 1024 * 1024)
                os.chmod(target, 0o600)


class DisasterRecovery:
    def __init__(self, settings, pg_bin):
        self.settings, self.pg_bin = settings, Path(pg_bin).resolve()
        if not settings.backup_key_file:
            raise DataAgentError(
                "请在操作员配置中设置 DATA_AGENT_BACKUP_KEY_FILE；密钥不能随备份保存。"
            )
        try:
            self.key = archive_key(settings.backup_key_file)
        except (OSError, ValueError, KeyError):
            raise DataAgentError("备份密钥文件不可读或格式无效。") from None

    def command(self, name, args, log, *, env=None):
        binary = self.pg_bin / (name + (".exe" if os.name == "nt" else ""))
        if not binary.is_file():
            raise DataAgentError("找不到 PostgreSQL 备份／恢复工具。")
        with log.open("ab") as output:
            result = subprocess.run(
                [str(binary), *map(str, args)],
                stdout=output,
                stderr=subprocess.STDOUT,
                env=env,
                timeout=1800,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        if result.returncode:
            diagnostics = self.settings.home / "operator-logs"
            diagnostics.mkdir(parents=True, exist_ok=True, mode=0o700)
            destination = diagnostics / (uid("backup") + ".log")
            shutil.copyfile(log, destination)
            os.chmod(destination, 0o600)
            raise DataAgentError("PostgreSQL 工具执行失败；请检查本次操作的私有日志。")

    @observed("backup")
    def create(self, repository):
        if not enabled(self.settings) or not self.settings.backup_dsn:
            raise DataAgentError(
                "物理备份要求共享后端，并单独配置 DATA_AGENT_BACKUP_DSN 备份账号。"
            )
        from psycopg.conninfo import conninfo_to_dict, make_conninfo

        repository = Path(repository).resolve()
        repository.mkdir(parents=True, exist_ok=True, mode=0o700)
        backup_id = uid("backup")
        published = repository / backup_id
        with (
            FileLock(str(repository / ".backup.lock"), timeout=0),
            tempfile.TemporaryDirectory(prefix=".partial-", dir=repository) as work,
        ):
            work = Path(work)
            connection = raw_connect(replace(self.settings, postgres_dsn=self.settings.backup_dsn))
            try:
                if connection.execute(
                    "SELECT spcname FROM pg_tablespace WHERE pg_tablespace_location(oid)<>''"
                ).fetchone():
                    raise DataAgentError(
                        "当前备份器拒绝外部 tablespace；请先配置经过验收的 tablespace 映射。"
                    )
                major = int(connection.execute("SHOW server_version_num").fetchone()[0]) // 10000
                recovery_parameters = {
                    name: int(connection.execute("SHOW " + name).fetchone()[0])
                    for name in (
                        "max_connections",
                        "max_wal_senders",
                        "max_worker_processes",
                        "max_prepared_transactions",
                        "max_locks_per_transaction",
                    )
                }
                config = conninfo_to_dict(self.settings.backup_dsn)
                config.update(
                    host=connection.info.host,
                    port=str(connection.info.port),
                    target_session_attrs="read-write",
                )
                config.pop("hostaddr", None)
            finally:
                connection.close()
            password = config.pop("password", None)
            environment = os.environ.copy()
            if password is not None:
                environment["PGPASSWORD"] = password
            self.command(
                "pg_basebackup",
                [
                    "--dbname",
                    make_conninfo(**config),
                    "--pgdata",
                    work / "data",
                    "--format=plain",
                    "--wal-method=stream",
                    "--checkpoint=fast",
                    "--manifest-checksums=SHA256",
                    "--no-password",
                ],
                work / "operation.log",
                env=environment,
            )
            self.command(
                "pg_verifybackup", ["--exit-on-error", work / "data"], work / "operation.log"
            )
            manifest = json.loads((work / "data/backup_manifest").read_text())
            metadata = {
                "kind": "basebackup",
                "backup_id": backup_id,
                "cluster": self.settings.cluster_id,
                "created_at": now(),
                "pg_major": major,
                "wal_ranges": manifest["WAL-Ranges"],
                "manifest_sha256": checksum(work / "data/backup_manifest"),
                "recovery_parameters": recovery_parameters,
            }
            payload = work / "payload.aesgcm"
            if (
                sum(p.stat().st_size for p in (work / "data").rglob("*") if p.is_file())
                > 20 * 1024**3
            ):
                raise DataAgentError(
                    "备份超过当前 20 GiB 恢复额度，请使用经过验收的大容量备份工具。"
                )
            with payload.open("xb") as stream:
                writer = EncryptedWriter(stream, self.key, metadata)
                with tarfile.open(fileobj=writer, mode="w|") as archive:
                    for path in sorted((work / "data").rglob("*")):
                        if path.is_symlink() or not (path.is_dir() or path.is_file()):
                            raise DataAgentError("物理备份含有外部链接或特殊文件，拒绝发布。")
                        archive.add(
                            path,
                            arcname=path.relative_to(work / "data").as_posix(),
                            recursive=False,
                        )
                writer.finish()
            atomic_json(
                work / "backup.json",
                {
                    **metadata,
                    "payload_sha256": checksum(payload),
                    "encrypted": True,
                    "status": "verified",
                },
            )
            # Publish only the authenticated payload and a non-secret index. Plain PG files/logs
            # stay in this private temporary directory and are never part of the repository.
            published.mkdir(mode=0o700)
            payload.replace(published / payload.name)
            (work / "backup.json").replace(published / "backup.json")
        return json.loads((published / "backup.json").read_text())

    def unpack(self, backup, work):
        backup = Path(backup).resolve()
        metadata = json.loads((backup / "backup.json").read_text())
        if metadata.get("status") != "verified" or checksum(
            backup / "payload.aesgcm"
        ) != metadata.get("payload_sha256"):
            raise DataAgentError("备份发布状态或密文校验失败。")
        authenticated = decrypt_file(
            backup / "payload.aesgcm", work / "verified.tar", self.key, kind="basebackup"
        )
        for field in (
            "backup_id",
            "cluster",
            "created_at",
            "pg_major",
            "wal_ranges",
            "manifest_sha256",
            "recovery_parameters",
        ):
            if metadata.get(field) != authenticated.get(field):
                raise DataAgentError("备份索引与认证内容不一致。")
        data = work / "data"
        data.mkdir(mode=0o700)
        extract_safe(work / "verified.tar", data)
        if checksum(data / "backup_manifest") != authenticated["manifest_sha256"]:
            raise DataAgentError("原生备份清单不一致。")
        self.command("pg_verifybackup", ["--exit-on-error", data], work / "verify.log")
        return data, authenticated

    @observed("backup_verify")
    def verify(self, backup):
        with tempfile.TemporaryDirectory(prefix="data-agent-verify-") as work:
            _, metadata = self.unpack(backup, Path(work))
        return {
            "status": "verified",
            "backup_id": metadata["backup_id"],
            "native_checksums": True,
            "authenticated_encryption": True,
        }

    @observed("restore")
    def restore(
        self,
        backup,
        destination,
        *,
        port,
        ca,
        cert,
        server_key,
        target_name=None,
        wal_repository=None,
        archive_python=None,
    ):
        destination = Path(destination).absolute()
        if (
            destination.exists()
            or destination.is_symlink()
            or destination.resolve() != destination
            or destination.is_relative_to(Path(backup).resolve())
        ):
            raise DataAgentError("恢复只允许使用全新的独立目录，不能覆盖备份或已有数据库。")
        if not 1024 <= port <= 65535:
            raise DataAgentError("恢复端口无效。")
        if target_name is not None and (
            not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", target_name) or wal_repository is None
        ):
            raise DataAgentError("PITR 需要有效还原点和 WAL 归档目录。")
        destination.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix=".restore-", dir=destination.parent) as work:
            data, metadata = self.unpack(backup, Path(work))
            destination.mkdir(mode=0o700)
            for path in data.iterdir():
                path.rename(destination / path.name)
        for name in (
            "standby.signal",
            "recovery.signal",
            "postgresql.auto.conf",
            "patroni.dynamic.json",
        ):
            (destination / name).unlink(missing_ok=True)
        (destination / "postgresql.auto.conf").write_text(
            "# Quarantined restore: no original cluster or replication connection.\n"
        )
        tls = destination / "tls"
        tls.mkdir(mode=0o700)
        for source, name in ((ca, "ca.crt"), (cert, "server.crt"), (server_key, "server.key")):
            shutil.copyfile(source, tls / name)
            os.chmod(tls / name, 0o600)
        config = f"listen_addresses='127.0.0.1'\nport={port}\nssl=on\nssl_ca_file={pg_quote(tls / 'ca.crt')}\nssl_cert_file={pg_quote(tls / 'server.crt')}\nssl_key_file={pg_quote(tls / 'server.key')}\narchive_mode=off\nsynchronous_standby_names=''\nmax_connections=100\nmax_wal_senders=10\nmax_worker_processes=8\nmax_prepared_transactions=0\nmax_locks_per_transaction=64\nhot_standby=on\ndefault_transaction_read_only=on\n"
        for name, value in metadata.get("recovery_parameters", {}).items():
            if (
                name
                not in (
                    "max_connections",
                    "max_wal_senders",
                    "max_worker_processes",
                    "max_prepared_transactions",
                    "max_locks_per_transaction",
                )
                or not isinstance(value, int)
                or value < 0
            ):
                raise DataAgentError("备份恢复参数无效。")
            config += f"{name}={value}\n"
        if target_name:
            python = Path(archive_python or sys.executable).resolve()
            helper = destination / "archive-helper"
            helper.mkdir()
            for name in ("pg_archive.py", "backup_crypto.py"):
                shutil.copyfile(Path(__file__).parent / name, helper / name)
            # Windows lab uses ASCII paths; Linux deployment may use shell-quoted paths.
            import shlex

            arguments = [
                str(python),
                str(helper / "pg_archive.py"),
                "get",
                "--repository",
                str(Path(wal_repository).resolve()),
                "--key-file",
                str(Path(self.settings.backup_key_file).resolve()),
                "--name",
                "%f",
                "--path",
                "%p",
            ]
            command = (
                subprocess.list2cmdline(arguments) if os.name == "nt" else shlex.join(arguments)
            )
            config += f"restore_command={pg_quote(command)}\nrecovery_target_name={pg_quote(target_name)}\nrecovery_target_action='pause'\nrecovery_target_timeline='latest'\n"
            (destination / "recovery.signal").touch()
        (destination / "postgresql.conf").write_text(config, encoding="utf-8")
        (destination / "pg_hba.conf").write_text(
            "hostssl all all 127.0.0.1/32 scram-sha-256\n", encoding="ascii"
        )
        result = {
            "status": "quarantined",
            "backup_id": metadata["backup_id"],
            "cluster": metadata["cluster"],
            "port": port,
            "pitr_target": target_name,
            "started": False,
            "loopback_only": True,
            "read_only": True,
        }
        atomic_json(destination / "data-agent-restored.json", result)
        return result
