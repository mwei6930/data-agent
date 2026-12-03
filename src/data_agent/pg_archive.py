"""PostgreSQL archive/restore command helper. Can run beside backup_crypto.py without the app."""

import argparse
import hashlib
import os
import re
import tempfile
from pathlib import Path

if __package__:
    from .backup_crypto import EncryptedWriter, checksum, decrypt_file, key_bytes
else:
    from backup_crypto import EncryptedWriter, checksum, decrypt_file, key_bytes

NAME = re.compile(
    r"(?:[0-9A-F]{24}(?:\.partial)?|[0-9A-F]{8}\.history|[0-9A-F]{24}\.[0-9A-F]{8}\.backup)\Z"
)


def archive_key(key_file=None):
    path = Path(key_file or os.environ["DATA_AGENT_BACKUP_KEY_FILE"])
    if path.is_symlink():
        raise ValueError("Archive key file must not be redirected")
    return key_bytes(path.read_text(encoding="ascii"))


def transfer(action, repository, name, path, key):
    if not NAME.fullmatch(name):
        raise ValueError("Invalid WAL archive name")
    repository = repository.resolve()
    repository.mkdir(parents=True, exist_ok=True)
    archived = repository / (name + ".aesgcm")
    if archived.is_symlink():
        raise ValueError("Archive must not be redirected")
    with tempfile.TemporaryDirectory(prefix=".wal-", dir=repository) as temporary:
        temporary = Path(temporary)
        if action == "put":
            if path.is_symlink() or not path.is_file():
                raise ValueError("WAL source must be a regular file")
            expected = checksum(path)
            if not archived.exists():
                encrypted = temporary / "encrypted"
                with encrypted.open("xb") as output, path.open("rb") as source:
                    uploaded = hashlib.sha256()
                    writer = EncryptedWriter(
                        output, key, {"kind": "wal", "name": name, "sha256": expected}
                    )
                    while data := source.read(1024 * 1024):
                        uploaded.update(data)
                        writer.write(data)
                    writer.finish()
                if uploaded.hexdigest() != expected:
                    raise ValueError("WAL source changed during archival")
                try:
                    if os.name == "nt":
                        os.rename(
                            encrypted, archived
                        )  # Windows rename refuses an existing destination.
                    else:
                        os.link(encrypted, archived)  # POSIX atomic create without overwriting.
                except FileExistsError:
                    pass
            decoded = temporary / "verified"
            metadata = decrypt_file(archived, decoded, key, kind="wal")
            if (
                metadata.get("name") != name
                or metadata.get("sha256") != expected
                or checksum(decoded) != expected
            ):
                raise ValueError("Immutable WAL archive conflict")
        elif action == "get":
            stored_name = name
            if not archived.exists() and re.fullmatch(r"[0-9A-F]{24}", name):
                stored_name = name + ".partial"
                archived = repository / (stored_name + ".aesgcm")
            if archived.is_symlink() or not archived.resolve().is_relative_to(repository):
                raise ValueError("Archive must not be redirected")
            decoded = temporary / "restored"
            metadata = decrypt_file(archived, decoded, key, kind="wal")
            if metadata.get("name") != stored_name or checksum(decoded) != metadata.get("sha256"):
                raise ValueError("WAL archive checksum mismatch")
            if path.is_symlink():
                raise ValueError("WAL restore target must not be redirected")
            path.parent.mkdir(parents=True, exist_ok=True)
            # PostgreSQL owns the explicit restore target; only publish authenticated plaintext.
            import shutil

            shutil.copyfile(decoded, path)
        else:
            raise ValueError("Unsupported archive action")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("put", "get"))
    parser.add_argument("--repository", type=Path, required=True)
    parser.add_argument("--name", required=True)
    parser.add_argument("--path", type=Path, required=True)
    parser.add_argument("--key-file", type=Path)
    args = parser.parse_args()
    try:
        transfer(args.action, args.repository, args.name, args.path, archive_key(args.key_file))
    except Exception:
        # Non-zero means PostgreSQL must retry/fail recovery. Never print keys or raw errors.
        raise SystemExit(1) from None
