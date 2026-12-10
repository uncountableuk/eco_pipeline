"""Tests for _FileArchiveManager: streaming hash/gzip, atomicity, WAL."""

import gzip
import sqlite3

import pytest

from eco_pipeline.sqlite_release.exceptions import ChecksumMismatchError
from eco_pipeline.sqlite_release.file_archive import _FileArchiveManager


def test_sha256_matches_known_digest(tmp_path):
    target = tmp_path / "data.bin"
    target.write_bytes(b"abc")
    assert (
        _FileArchiveManager.sha256_file(target)
        == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    )


def test_gzip_round_trip_preserves_bytes(tmp_path):
    src = tmp_path / "payload.bin"
    src.write_bytes(b"x" * 100_000 + b"tail")
    gz = tmp_path / "payload.bin.gz"
    out = tmp_path / "restored.bin"
    _FileArchiveManager.gzip_file(src, gz)
    assert gz.stat().st_size < src.stat().st_size
    _FileArchiveManager.gunzip_file(gz, out)
    assert out.read_bytes() == src.read_bytes()


def test_gzip_output_is_real_gzip(tmp_path):
    src = tmp_path / "a.txt"
    src.write_text("hello\n", encoding="utf-8")
    gz = tmp_path / "a.txt.gz"
    _FileArchiveManager.gzip_file(src, gz)
    with gzip.open(gz, "rt", encoding="utf-8") as handle:
        assert handle.read() == "hello\n"


def test_atomic_replace_moves_verified_file(tmp_path):
    dest = tmp_path / "final.db"
    dest.write_text("old", encoding="utf-8")
    tmp = tmp_path / "final.db.tmp"
    tmp.write_text("new", encoding="utf-8")
    _FileArchiveManager.atomic_replace_with_verify(tmp, dest, _FileArchiveManager.sha256_file(tmp))
    assert dest.read_text(encoding="utf-8") == "new"
    assert not tmp.exists()


def test_atomic_replace_rejects_bad_hash_and_keeps_dest(tmp_path):
    dest = tmp_path / "final.db"
    dest.write_text("old", encoding="utf-8")
    tmp = tmp_path / "final.db.tmp"
    tmp.write_text("evil", encoding="utf-8")
    with pytest.raises(ChecksumMismatchError):
        _FileArchiveManager.atomic_replace_with_verify(tmp, dest, "0" * 64)
    assert dest.read_text(encoding="utf-8") == "old"
    assert not tmp.exists()


def test_wal_checkpoint_flushes_into_main_file(tmp_path):
    db = tmp_path / "data.sqlite"
    conn = sqlite3.connect(str(db))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("CREATE TABLE t (v TEXT)")
    conn.executemany("INSERT INTO t VALUES (?)", [(f"row-{i}",) for i in range(100)])
    conn.commit()
    conn.close()
    _FileArchiveManager.wal_checkpoint(db)
    check = sqlite3.connect(str(db))
    try:
        assert check.execute("SELECT COUNT(*) FROM t").fetchone()[0] == 100
    finally:
        check.close()
    wal = tmp_path / "data.sqlite-wal"
    assert (not wal.exists()) or wal.stat().st_size == 0


def test_create_empty_db_is_valid_sqlite_in_wal(tmp_path):
    db = tmp_path / "sub" / "empty.sqlite"
    _FileArchiveManager.create_empty_db(db)
    conn = sqlite3.connect(str(db))
    try:
        assert conn.execute("SELECT COUNT(*) FROM sqlite_master").fetchone()[0] == 0
        mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
        assert mode.lower() == "wal"
    finally:
        conn.close()
