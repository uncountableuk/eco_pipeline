"""Public extension seams: LiveFetchable protocol and AssetResolver hooks."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from eco_pipeline import (
    AssetResolutionContext,
    AssetResolver,
    LiveFetchable,
    Pipeline,
    Step,
    Workflow,
)
from eco_pipeline.steps import fetch_live_source
from eco_pipeline.workflow import WorkflowRunner, _collect_touched_databases
from tests.fakes import FakeReleaseAdapterFactory, FakeSyncRunner, ManualClock


class _SyntheticAsset:
    asset_id = "synthetic:widget/one"
    kind = "synthetic"
    label = "Synthetic widget"

    def describe_markdown(self, *, dev_mode: bool = False) -> str:
        return f"### {self.label}\n\n- **Kind:** `{self.kind}`\n"


class _SyntheticResolver:
    def __init__(self, database: Any) -> None:
        self.database = database
        self.available = False
        self.resolved: list[tuple[str, bool]] = []
        self.touched_calls = 0

    def handles(self, asset: Any) -> bool:
        return isinstance(asset, _SyntheticAsset)

    def resolve_handle(self, asset: Any, context: AssetResolutionContext) -> Any:
        self.resolved.append((context.name, context.is_output))
        return f"handle:{context.name}:{context.is_output}"

    def missing_reason(self, asset: Any) -> str | None:
        return None if self.available else f"missing synthetic prerequisite {asset.asset_id}"

    def touched_databases(self, asset: Any) -> tuple[Any, ...]:
        self.touched_calls += 1
        return (self.database,)


def _pipe(tmp_path: Path) -> tuple[Pipeline, Any]:
    factory = FakeReleaseAdapterFactory(tmp_path / "releases")
    pipe = Pipeline(
        tmp_path / "data",
        run_label="extensions",
        release_adapter_factory=factory,
        sync_runner=FakeSyncRunner(),
        clock=ManualClock(),
    )
    db = pipe.register_database("records", db_id="records")
    return pipe, db


def test_third_party_asset_resolver_registration_and_workflow(tmp_path):
    pipe, db = _pipe(tmp_path)
    asset = _SyntheticAsset()
    resolver = _SyntheticResolver(db)
    assert isinstance(resolver, AssetResolver)
    assert pipe.register_asset_resolver(resolver) is resolver
    assert pipe.asset_resolver_for(asset) is resolver
    with pytest.raises(TypeError, match="handles"):
        pipe.register_asset_resolver(object())  # type: ignore[arg-type]

    seen: list[tuple[str, bool]] = []

    def consume(widget: Any) -> dict[str, int]:
        seen.append((widget, True))
        return {"ok": 1}

    workflow = pipe.register_workflow(
        Workflow("consume", [Step("consume", {"widget": asset}, {}, consume)])
    )
    assert _collect_touched_databases(pipe, workflow) == [db]
    assert resolver.touched_calls >= 1
    with pytest.raises(Exception, match="missing synthetic prerequisite"):
        pipe.run_workflow("consume")
    assert seen == []

    resolver.available = True
    result = pipe.run_workflow("consume")
    assert result["status"] == "completed"
    assert seen == [("handle:widget:False", True)]
    assert resolver.resolved == [("widget", False)]


class _LiveApi:
    asset_id = "api:live"
    kind = "api"
    label = "Live API"

    def __init__(self, result_mode: str = "ok") -> None:
        self.calls: list[tuple[Path, bool]] = []
        self.result_mode = result_mode

    def fetch_live(self, dest: Path, *, refresh: bool = False) -> Path:
        self.calls.append((dest, refresh))
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text("{}", encoding="utf-8")
        if self.result_mode == "str":
            return str(dest)  # type: ignore[return-value]
        if self.result_mode == "other":
            return dest.with_name("other.json")
        return dest


def test_live_fetchable_protocol_preferred_and_return_validated(tmp_path):
    pipe, _ = _pipe(tmp_path)
    target = pipe.local_file("inputs/live.json")
    api = _LiveApi()
    assert isinstance(api, LiveFetchable)
    pipe.register_workflow(Workflow("live", [fetch_live_source("fetch", api=api, target=target)]))
    result = pipe.run_workflow("live")
    assert result["status"] == "completed"
    assert api.calls == [(target.resolve(), False)]
    assert result["steps"][0]["metrics"]["path"] == str(target.resolve())

    for mode, match in (("str", "must return a Path"), ("other", "expected destination")):
        pipe2, _ = _pipe(tmp_path / mode)
        target2 = pipe2.local_file("inputs/live.json")
        api2 = _LiveApi(mode)
        pipe2.register_workflow(
            Workflow("live", [fetch_live_source("fetch", api=api2, target=target2)])
        )
        with pytest.raises(RuntimeError, match=match):
            pipe2.run_workflow("live")


def test_live_fetchable_signature_errors_fail_fast_and_legacy_still_works(tmp_path):
    pipe, _ = _pipe(tmp_path)
    target = pipe.local_file("inputs/live.json")

    class _BadSignature:
        asset_id = "api:bad"
        kind = "api"
        label = "Bad"

        def fetch_live(self, dest: Path) -> Path:  # missing refresh keyword
            return dest

    pipe.register_workflow(
        Workflow("bad", [fetch_live_source("fetch", api=_BadSignature(), target=target)])
    )
    with pytest.raises(RuntimeError, match="must accept"):
        pipe.run_workflow("bad")

    class _Legacy:
        asset_id = "api:legacy"
        kind = "api"
        label = "Legacy"

        def get_live_sheets_ref_data(self, dest: Path) -> Path:
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_text("{}", encoding="utf-8")
            return dest

    pipe2, _ = _pipe(tmp_path / "legacy")
    target2 = pipe2.local_file("inputs/live.json")
    pipe2.register_workflow(
        Workflow("legacy", [fetch_live_source("fetch", api=_Legacy(), target=target2)])
    )
    assert pipe2.run_workflow("legacy")["status"] == "completed"
    assert target2.resolve().is_file()


def test_builtin_resolver_chain_keeps_local_file_behaviour(tmp_path):
    pipe, _ = _pipe(tmp_path)
    local = pipe.local_file("inputs/missing.csv")
    runner = WorkflowRunner(pipe, Workflow("tmp", []))
    assert "missing file" in (runner._asset_missing(local) or "")
    assert isinstance(local, object)
