"""RunLog behaviour.

Pins ``doc/elt/logging.md``: JSONL lines (ts/level/code/message/data),
spans (start/end/error with redacted exception detail), line-buffered
writes, retention pruning, and central adversarial secret redaction
(default key patterns plus constructor values, recursive over
mappings/lists/strings and exception messages).
"""

import json
from datetime import UTC, datetime

import pytest

from eco_pipeline.runlog import RunLog, RunLogError


def _lines(log: RunLog) -> list[dict]:
    return [json.loads(line) for line in log.path.read_text(encoding="utf-8").splitlines()]


def test_lines_carry_machine_contract(tmp_path):
    log = RunLog(tmp_path / "logs", "canary")
    log.info("BALLAST_SKIP", stage="load", data={"table": "surveys", "skipped": 3})
    (line,) = _lines(log)
    assert set(line) >= {"ts", "level", "code", "message", "data"}
    assert line["level"] == "INFO" and line["code"] == "BALLAST_SKIP"
    assert line["data"]["skipped"] == 3
    assert datetime.fromisoformat(line["ts"]).tzinfo is not None


def test_span_emits_start_and_end_with_context(tmp_path):
    log = RunLog(tmp_path / "logs", "canary")
    with log.span("transform", version="v8"):
        log.info("HASH_IDENTICAL_SKIP", stage="transform")
    kinds = [(line["code"], line["data"].get("span")) for line in _lines(log)]
    assert kinds[0][0] == "span_start" and kinds[0][1] == "transform"
    assert kinds[-1][0] == "span_end"


def test_span_error_redacts_and_reraises(tmp_path):
    log = RunLog(tmp_path / "logs", "canary", secrets=("hunter2",))
    with pytest.raises(ValueError, match="boom"), log.span("load"):
        raise ValueError("boom with hunter2 inside")
    codes = [line["code"] for line in _lines(log)]
    assert "span_error" in codes
    raw = log.path.read_text(encoding="utf-8")
    assert "hunter2" not in raw


def test_error_fails_the_run(tmp_path):
    log = RunLog(tmp_path / "logs", "canary")
    with pytest.raises(RunLogError):
        log.error("TRANSFORM_VALIDATION_FAILED", stage="transform")
    assert _lines(log)[-1]["level"] == "ERROR"


def test_adhoc_project_codes_pass_through(tmp_path):
    log = RunLog(tmp_path / "logs", "canary")
    log.info("ACME_CORRECTION_APPLIED", message="pk override", data={"pk": "A"})
    assert _lines(log)[-1]["code"] == "ACME_CORRECTION_APPLIED"


def test_redaction_covers_keys_values_and_nesting(tmp_path):
    log = RunLog(tmp_path / "logs", "canary", secrets=("s3cr3t-value", "abc123"))
    log.info(
        "load.complete",
        stage="load",
        data={
            "Authorization": "Bearer abc123",
            "nested": {"api_key": "K", "items": ["x", "token=s3cr3t-value"]},
            "note": "nothing sensitive",
        },
    )
    raw = log.path.read_text(encoding="utf-8")
    assert "abc123" not in raw and "s3cr3t-value" not in raw
    assert "[REDACTED]" in raw
    assert "nothing sensitive" in raw


def test_redaction_is_case_insensitive_on_keys(tmp_path):
    log = RunLog(tmp_path / "logs", "canary")
    log.info("load.complete", data={"Session": "AAA", "PASSWORD": "BBB", "plain": "CCC"})
    raw = log.path.read_text(encoding="utf-8")
    assert "AAA" not in raw and "BBB" not in raw and "CCC" in raw


def test_writes_are_line_buffered(tmp_path):
    log = RunLog(tmp_path / "logs", "canary")
    log.info("BALLAST_SKIP", stage="load")
    assert len(log.path.read_text(encoding="utf-8").splitlines()) == 1


def test_file_name_encodes_timestamp_host_label(tmp_path):
    log = RunLog(tmp_path / "logs", "canary")
    stem = log.path.stem
    assert stem.endswith("-canary") and len(stem.split("-")) >= 3


def test_prune_keeps_retention_window(tmp_path):
    logs = tmp_path / "logs"
    logs.mkdir()
    now = datetime.now(UTC)
    old_stamp = "2000-01-01T00-00-00-host-old"

    def _touch(name: str) -> None:
        (logs / name).write_text("{}\n", encoding="utf-8")

    _touch(f"{old_stamp}.jsonl")
    for i in range(5):
        stamp = now.strftime("%Y-%m-%dT%H-%M-%S") + f"-host-keep{i}"
        _touch(f"{stamp}.jsonl")
    log = RunLog(logs, "prune", retention_days=30, retention_runs=3)
    log.prune()
    remaining = sorted(p.name for p in logs.glob("*.jsonl"))
    assert f"{old_stamp}.jsonl" not in remaining
    assert len(remaining) == 3


def test_span_error_includes_redacted_traceback(tmp_path):
    log = RunLog(tmp_path / "logs", "canary", secrets=("hunter2",))
    with pytest.raises(ValueError, match="boom"), log.span("load"):
        raise ValueError("boom with hunter2 inside")
    (error,) = [line for line in _lines(log) if line["code"] == "span_error"]
    assert error["data"]["exc_type"] == "ValueError"
    assert "hunter2" not in error["data"]["traceback"]
    assert "[REDACTED]" in error["data"]["traceback"]
    assert "Traceback" in error["data"]["traceback"]
    raw = log.path.read_text(encoding="utf-8")
    assert "hunter2" not in raw


def test_clock_threads_stamp_ts_and_prune(tmp_path):
    from tests.fakes import ManualClock

    clock = ManualClock()
    log = RunLog(tmp_path / "logs", "canary", clock=clock)
    assert log.path.stem.startswith("2026-01-01T00-00-00-")
    clock.tick(3600)
    log.info("BALLAST_SKIP", stage="load")
    (line,) = _lines(log)
    assert line["ts"] == clock.iso()
    old = tmp_path / "logs" / "2000-01-01T00-00-00-host-old.jsonl"
    old.write_text("{}\n", encoding="utf-8")
    log.prune()
    assert not old.exists()


def test_console_output_is_redacted_like_the_file(tmp_path, capsys):
    log = RunLog(tmp_path / "logs", "canary", secrets=("hunter2",))
    log.info("load.complete", message="token hunter2 here")
    out = capsys.readouterr().out
    assert "hunter2" not in out
    assert "[REDACTED]" in out


def test_runlog_opens_lazily_and_supports_non_raising_error(tmp_path):
    from eco_pipeline.runlog import RunLog, RunLogError

    log = RunLog(tmp_path / "logs", "lazy")
    assert not log.path.exists()
    log.info("BALLAST_SKIP", "first")
    assert log.path.exists()
    log.close()
    assert log.path.exists()
    log2 = RunLog(tmp_path / "logs2", "lazy2")
    log2.error("RUN_FAILED", "no raise", raise_error=False)
    assert "RUN_FAILED" in _lines(log2)[-1]["code"]
    log2.record("WARN", "CUSTOM", "recorded", {"x": 1})
    assert _lines(log2)[-1]["code"] == "CUSTOM"
    log2.record_error("ANOTHER", "recorded error")
    assert _lines(log2)[-1]["level"] == "ERROR"
    with pytest.raises(RunLogError):
        log2.error("RUN_FAILED", "raise")
    log2.close()
