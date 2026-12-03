"""Versioned AES-256-GCM envelopes. Keys are external to both backups and WAL archives."""

import base64
import hashlib
import json
import os
import struct

MAGIC = b"DAHA01\0"
CHUNK = 1024 * 1024


def key_bytes(value):
    try:
        key = base64.b64decode(value.strip(), validate=True)
        if len(key) != 32:
            raise ValueError
        return key
    except (ValueError, TypeError):
        raise ValueError(
            "Backup encryption requires an external base64-encoded 32-byte key"
        ) from None


def _derived(key, kind):
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.kdf.hkdf import HKDF

    if kind not in ("basebackup", "wal"):
        raise ValueError("Unsupported encrypted archive kind")
    return HKDF(
        algorithm=hashes.SHA256(), length=32, salt=None, info=b"data-agent-ha-v1/" + kind.encode()
    ).derive(key)


class EncryptedWriter:
    def __init__(self, stream, key, metadata):
        from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

        self.stream = stream
        nonce = os.urandom(12)
        header = json.dumps(
            {**metadata, "nonce": base64.b64encode(nonce).decode(), "format": 1}, sort_keys=True
        ).encode()
        if len(header) > 65536:
            raise ValueError("Encrypted archive header exceeds the format limit")
        aad = MAGIC + struct.pack(">I", len(header)) + header
        self.encryptor = Cipher(
            algorithms.AES(_derived(key, metadata["kind"])), modes.GCM(nonce)
        ).encryptor()
        self.encryptor.authenticate_additional_data(aad)
        self.stream.write(aad)

    def write(self, data):
        self.stream.write(self.encryptor.update(data))
        return len(data)

    def flush(self):
        self.stream.flush()

    def finish(self):
        self.stream.write(self.encryptor.finalize())
        self.stream.write(self.encryptor.tag)
        self.stream.flush()
        os.fsync(self.stream.fileno())


def decrypt_file(source, destination, key, *, kind):
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

    with source.open("rb") as stream:
        prefix = stream.read(len(MAGIC) + 4)
        if prefix[: len(MAGIC)] != MAGIC or len(prefix) != len(MAGIC) + 4:
            raise ValueError("Unsupported encrypted archive")
        length = struct.unpack(">I", prefix[-4:])[0]
        if not 1 <= length <= 65536:
            raise ValueError("Invalid encrypted archive header")
        header = stream.read(length)
        metadata = json.loads(header)
        if metadata.get("kind") != kind or metadata.get("format") != 1:
            raise ValueError("Encrypted archive purpose does not match")
        start = stream.tell()
        stream.seek(-16, 2)
        end = stream.tell()
        tag = stream.read(16)
        if end < start:
            raise ValueError("Truncated encrypted archive")
        decryptor = Cipher(
            algorithms.AES(_derived(key, kind)),
            modes.GCM(base64.b64decode(metadata["nonce"], validate=True), tag),
        ).decryptor()
        decryptor.authenticate_additional_data(prefix + header)
        stream.seek(start)
        remaining = end - start
        created = False
        try:
            with destination.open("xb") as target:
                created = True
                while remaining:
                    data = stream.read(min(CHUNK, remaining))
                    if not data:
                        raise ValueError("Truncated encrypted archive")
                    remaining -= len(data)
                    target.write(decryptor.update(data))
                target.write(decryptor.finalize())
                target.flush()
                os.fsync(target.fileno())
        except BaseException:
            if created:
                destination.unlink(missing_ok=True)
            raise
    return metadata


def checksum(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()
