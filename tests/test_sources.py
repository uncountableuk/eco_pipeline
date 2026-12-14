"""File-source mechanics (eco#8 Slice-1 remainder): decoding + fetch rules."""

import csv
import zipfile
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from eco_pipeline.interfaces import CSVFile, JSONFile, ZippedCSV
from tests.fakes import FakeLog


def _folder(tmp_path):
    return SimpleNamespace(local_dir=tmp_path)


def _today_name() -> str:
    return f"{datetime.now(UTC).date().isoformat()}.zip"


class _ScriptedZip:
    """LiveSourceAdapter double: writes a canned zip with one CSV member."""

    def __init__(self, member: str, rows: list[dict]) -> None:
        self.member = member
        self.rows = rows
        self.calls: list = []

    def get_zip(self, dest_path):
        self.calls.append(dest_path)
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(dest_path, "w", zipfile.ZIP_DEFLATED) as archive:
            assert self.rows, "need at least one row for headers"
            import io

            buffer = io.StringIO()
            writer = csv.DictWriter(buffer, fieldnames=list(self.rows[0].keys()))
            writer.writeheader()
            writer.writerows(self.rows)
            archive.writestr(self.member, buffer.getvalue().encode("utf-8"))
        return dest_path


def _write(path, text: str, encoding="utf-8") -> None:
    path.write_text(text, encoding=encoding)


def test_csv_is_string_verbatim_and_strips_bom(tmp_path):
    _write(tmp_path / "a.csv", '\ufeffid,note\nA,"x,y"\nB,\n', encoding="utf-8")
    rows = list(CSVFile(_folder(tmp_path), "a.csv").load_records())
    assert rows == [{"id": "A", "note": "x,y"}, {"id": "B", "note": ""}]


def test_csv_missing_cells_read_as_blank(tmp_path):
    _write(tmp_path / "short.csv", "id,note\nA\n")
    assert list(CSVFile(_folder(tmp_path), "short.csv").load_records()) == [{"id": "A", "note": ""}]


def test_json_array_and_single_object(tmp_path):
    _write(tmp_path / "a.json", '[{"id": "A"}, {"id": "B"}]')
    assert list(JSONFile(_folder(tmp_path), "a.json").load_records()) == [{"id": "A"}, {"id": "B"}]
    _write(tmp_path / "one.json", '{"id": "A"}')
    assert list(JSONFile(_folder(tmp_path), "one.json").load_records()) == [{"id": "A"}]


def test_ndjson_fallback_and_bad_json_fails(tmp_path):
    _write(tmp_path / "lines.json", '{"id": "A"}\n\n{"id": "B"}\n')
    assert list(JSONFile(_folder(tmp_path), "lines.json").load_records()) == [
        {"id": "A"},
        {"id": "B"},
    ]
    _write(tmp_path / "bad.json", "[1, 2]")
    with pytest.raises(ValueError, match="list of objects"):
        list(JSONFile(_folder(tmp_path), "bad.json").load_records())
    _write(tmp_path / "broken.json", "{oops")
    with pytest.raises(ValueError):
        list(JSONFile(_folder(tmp_path), "broken.json").load_records())


def test_zipped_csv_static_member(tmp_path):
    api = _ScriptedZip("survey_form.csv", [{"id": "A", "v": "1"}])
    api.get_zip(tmp_path / "pkg.zip")
    src = ZippedCSV(_folder(tmp_path), "pkg.zip", csv_file="survey_form.csv", fetch_rule="never")
    assert list(src.load_records()) == [{"id": "A", "v": "1"}]


def test_zipped_csv_missing_member_or_zip_fails(tmp_path):
    api = _ScriptedZip("other.csv", [{"id": "A"}])
    api.get_zip(tmp_path / "pkg.zip")
    src = ZippedCSV(_folder(tmp_path), "pkg.zip", csv_file="nope.csv", fetch_rule="never")
    with pytest.raises(ValueError, match="member"):
        list(src.load_records())
    missing = ZippedCSV(_folder(tmp_path), "ghost.zip", csv_file="a.csv", fetch_rule="never")
    with pytest.raises(ValueError, match="zip not found"):
        list(missing.load_records())
    with pytest.raises(ValueError, match="csv_file"):
        list(ZippedCSV(_folder(tmp_path), "pkg.zip", csv_file="").load_records())


def test_one_per_day_reuses_todays_zip(tmp_path):
    api = _ScriptedZip("s.csv", [{"id": "A"}])
    api.get_zip(tmp_path / "zips" / _today_name())
    api.calls.clear()
    log = FakeLog()
    src = ZippedCSV(
        _folder(tmp_path),
        None,
        zip_dir="zips",
        zip_api_src=api,
        fetch_rule="one_per_day",
        csv_file="s.csv",
    ).bind_log(log)
    assert list(src.load_records()) == [{"id": "A"}]
    assert api.calls == []  # no fetch performed
    assert log.codes() == ["FETCH_REUSED_TODAY"]


def test_one_per_day_fetches_when_stale(tmp_path):
    api = _ScriptedZip("s.csv", [{"id": "B"}])
    api.get_zip(tmp_path / "zips" / "2000-01-01.zip")
    api.calls.clear()
    src = ZippedCSV(
        _folder(tmp_path),
        None,
        zip_dir="zips",
        zip_api_src=api,
        fetch_rule="one_per_day",
        csv_file="s.csv",
    ).bind_log(FakeLog())
    assert list(src.load_records()) == [{"id": "B"}]
    assert len(api.calls) == 1
    assert api.calls[0].name == _today_name()


def test_always_fetches_and_never_reads_static(tmp_path):
    api = _ScriptedZip("s.csv", [{"id": "C"}])
    src = ZippedCSV(
        _folder(tmp_path),
        None,
        zip_dir="zips",
        zip_api_src=api,
        fetch_rule="always",
        csv_file="s.csv",
    ).bind_log(FakeLog())
    assert list(src.load_records()) == [{"id": "C"}]
    assert len(api.calls) == 1
    static = _ScriptedZip("s.csv", [{"id": "D"}])
    static.get_zip(tmp_path / "fixed.zip")
    static.calls.clear()
    never = ZippedCSV(
        _folder(tmp_path), "fixed.zip", zip_api_src=static, fetch_rule="never", csv_file="s.csv"
    ).bind_log(FakeLog())
    assert list(never.load_records()) == [{"id": "D"}]
    assert static.calls == []


def test_live_without_adapter_or_static_without_file_fails(tmp_path):
    src = ZippedCSV(
        _folder(tmp_path), None, zip_dir="zips", fetch_rule="one_per_day", csv_file="s.csv"
    ).bind_log(FakeLog())
    with pytest.raises(ValueError, match="zip_api_src"):
        list(src.load_records())
    with pytest.raises(ValueError, match="zip_file"):
        list(
            ZippedCSV(_folder(tmp_path), None, fetch_rule="never", csv_file="s.csv").load_records()
        )


def test_unknown_fetch_rule_fails(tmp_path):
    src = ZippedCSV(_folder(tmp_path), "x.zip", fetch_rule="sometimes", csv_file="s.csv")
    with pytest.raises(ValueError, match="fetch_rule"):
        src.ensure_fresh(tmp_path)


def test_unbound_emit_fails_loudly(tmp_path):
    src = ZippedCSV(_folder(tmp_path), "x.zip", csv_file="s.csv")
    with pytest.raises(RuntimeError, match="not bound"):
        src._emit("FETCH_REUSED_TODAY", "INFO", "x")


def test_dated_pull_follows_bound_clock_across_days(tmp_path):
    from tests.fakes import ManualClock

    clock = ManualClock()
    api = _ScriptedZip("s.csv", [{"id": "A"}])
    src = ZippedCSV(
        _folder(tmp_path),
        None,
        zip_dir="zips",
        zip_api_src=api,
        fetch_rule="one_per_day",
        csv_file="s.csv",
        clock=clock,
    ).bind_log(FakeLog())
    assert "2026-01-01" in str(src._dated_path(tmp_path / "zips"))
    assert list(src.load_records()) == [{"id": "A"}]
    assert len(api.calls) == 1
    clock.tick(86400)  # next UTC day, same wall process
    assert "2026-01-02" in str(src._dated_path(tmp_path / "zips"))
    assert list(src.load_records()) == [{"id": "A"}]
    assert len(api.calls) == 2  # yesterday's zip is not reused
