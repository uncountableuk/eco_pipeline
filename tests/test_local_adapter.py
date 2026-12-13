"""Local-only handle: plain file, no sync, no publish (Phase 3)."""

import sqlite3

from eco_pipeline.local_adapter import LocalReleaseAdapter


def test_write_then_read_round_trip(tmp_path):
    handle = LocalReleaseAdapter(tmp_path / "db" / "observations.sqlite", db_id="observations")
    with handle.write_path() as path:
        conn = sqlite3.connect(path)
        conn.execute("CREATE TABLE t (a TEXT)")
        conn.execute("INSERT INTO t VALUES ('x')")
        conn.commit()
        conn.close()
    with handle.read_path() as path:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        assert conn.execute("SELECT * FROM t").fetchall() == [("x",)]
        conn.close()


def test_dash_ids_only():
    import pytest

    with pytest.raises(ValueError, match="db_id"):
        LocalReleaseAdapter("/tmp/x.sqlite", db_id="Has_Caps")
