"""Streaming file helpers for the release adapter (hash, gzip, SQLite).

Everything streams in chunks so multi-hundred-MB database files never sit
fully in RAM. Replacements are atomic: bytes land in a ``.tmp`` sibling,
are verified, then moved into place with ``os.replace``.
"""

from __future__ import annotations

import gzip
import hashlib
import os
import shutil
import sqlite3
from pathlib import Path

_CHUNK_SIZE = 1024 * 1024


class _FileArchiveManager:
    """Stateless file operations; all methods are static."""

    @staticmethod
    def sha256_file(path: Path | str, chunk_size: int = _CHUNK_SIZE) -> str:
        """Return the hex SHA-256 of a file, streamed in chunks."""
        digest = hashlib.sha256()
        with open(path, "rb") as handle:
            while True:
                chunk = handle.read(chunk_size)
                if not chunk:
                    break
                digest.update(chunk)
        return digest.hexdigest()

    @staticmethod
    def gzip_file(
        src: Path | str, dest_gz: Path | str, chunk_size: int = _CHUNK_SIZE, level: int = 9
    ) -> None:
        """Compress ``src`` to ``dest_gz`` without loading it into RAM.

        ``level`` is zlib 0-9: media shards of JPEG bytes use 1 (10x faster,
        same size); tabular databases use the default 9.
        """
        with open(src, "rb") as raw_in, gzip.open(dest_gz, "wb", compresslevel=level) as gz_out:
            shutil.copyfileobj(raw_in, gz_out, chunk_size)

    @staticmethod
    def gunzip_file(src_gz: Path | str, dest: Path | str) -> None:
        """Decompress ``src_gz`` to ``dest`` (atomic: tmp file + rename)."""
        dest = Path(dest)
        tmp = dest.with_name(dest.name + ".tmp")
        try:
            with gzip.open(src_gz, "rb") as gz_in, open(tmp, "wb") as raw_out:
                shutil.copyfileobj(gz_in, raw_out, _CHUNK_SIZE)
            os.replace(tmp, dest)
        finally:
            if tmp.exists():
                tmp.unlink(missing_ok=True)

    @staticmethod
    def atomic_replace_with_verify(
        tmp_path: Path | str, dest: Path | str, expected_sha256: str
    ) -> None:
        """Verify ``tmp_path`` against ``expected_sha256``, then rename over ``dest``.

        Raises ``ChecksumMismatchError`` (leaving ``dest`` untouched and
        removing ``tmp_path``) when the hash does not match.
        """
        from .exceptions import ChecksumMismatchError

        actual = _FileArchiveManager.sha256_file(tmp_path)
        if actual != expected_sha256:
            Path(tmp_path).unlink(missing_ok=True)
            raise ChecksumMismatchError(
                f"SHA-256 mismatch for {dest}: expected {expected_sha256}, got {actual}"
            )
        os.replace(tmp_path, dest)

    @staticmethod
    def wal_checkpoint(db_path: Path | str) -> None:
        """Flush WAL content into the main database file.

        Opens a short-lived connection, runs
        ``PRAGMA wal_checkpoint(TRUNCATE)``, and closes it — safe to call
        even when the database is not in WAL mode (then a no-op).
        """
        conn = sqlite3.connect(str(db_path))
        try:
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        finally:
            conn.close()

    @staticmethod
    def create_empty_db(db_path: Path | str) -> None:
        """Create a valid, empty SQLite database in WAL mode at ``db_path``."""
        db_path = Path(db_path)
        db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(db_path))
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.commit()
        finally:
            conn.close()
