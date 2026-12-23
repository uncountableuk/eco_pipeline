"""Configuration tiers, ConfigStore and StepCache tests."""

from __future__ import annotations

import sqlite3
from datetime import UTC, date, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

from eco_pipeline.cache import StepCache
from eco_pipeline.config import (
    ConfigError,
    ConfigField,
    ConfigRegistrationError,
    ConfigStore,
    MissingRequiredConfigError,
    SiteConfig,
    StepConfig,
    coerce_config_value,
    ensure_config_field_compatible,
    resolve_config_value,
)
from tests.fakes import ManualClock


def test_site_config_validation_digest_and_frozen_rules(tmp_path):
    logo = tmp_path / "logo.png"
    logo.write_bytes(b"logo-bytes")
    site = SiteConfig(
        org_name="Meadow Trust",
        client_repo="meadow/trust-data",
        logo_path=logo,
        rules={"min_individuals_per_sample": 3, "tags": ("a", "b"), "nested": {"x": 1}},
    )
    assert site.pipeline_title == "Meadow Trust Data Pipeline"
    assert site.rules["nested"]["x"] == 1
    with pytest.raises(TypeError):
        site.rules["new"] = 1  # type: ignore[index]
    first = site.digest()
    assert len(first) == 64 and first == site.digest()
    logo.write_bytes(b"different")
    assert site.digest() != first

    with pytest.raises(ConfigError, match="org_name"):
        SiteConfig(org_name=" ", client_repo="a/b")
    with pytest.raises(ConfigError, match="client_repo"):
        SiteConfig(org_name="X", client_repo="bad")
    with pytest.raises(ConfigError, match="secret"):
        SiteConfig(org_name="X", client_repo="a/b", rules={"api_key": "x"})
    with pytest.raises(ConfigError, match="immutable"):
        SiteConfig(org_name="X", client_repo="a/b", rules={"x": [1, 2]})


def test_config_field_rejects_secret_like_and_invalid_defaults():
    with pytest.raises(ConfigError, match="secret"):
        ConfigField("access_token", "str")
    with pytest.raises(ConfigError, match="secret"):
        ConfigField("my_password", "str")
    with pytest.raises(ConfigError, match="unknown type"):
        ConfigField("x", "object")  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="choices"):
        ConfigField("mode", "str", default="x", choices=("a", "b"))
    with pytest.raises(ConfigError, match="choices"):
        ConfigField("mode", "str", choices=())


def test_all_config_field_coercions_and_today_clock():
    clock = ManualClock(datetime(2026, 7, 4, 12, tzinfo=UTC))
    cases = [
        (ConfigField("s", "str"), "  hey ", "hey"),
        (ConfigField("s_opt", "str"), "   ", None),
        (ConfigField("i", "int"), "2026", 2026),
        (ConfigField("f", "float"), "1.5", 1.5),
        (ConfigField("b", "bool"), "YES", True),
        (ConfigField("b2", "bool"), "off", False),
        (ConfigField("d", "date"), "04/07/2026", "2026-07-04"),
        (ConfigField("d2", "date"), date(2026, 7, 5), "2026-07-05"),
        (ConfigField("d3", "date"), "today", "2026-07-04"),
        (ConfigField("l", "str_list"), " A, B ,,C ", ("A", "B", "C")),
        (ConfigField("l2", "str_list"), ("X", "Y"), ("X", "Y")),
    ]
    for field_spec, raw, expected in cases:
        assert coerce_config_value(field_spec, raw, clock=clock) == expected
    for field_spec, raw in [
        (ConfigField("i", "int"), True),
        (ConfigField("i", "int"), 1.2),
        (ConfigField("f", "float"), "nan"),
        (ConfigField("b", "bool"), "maybe"),
        (ConfigField("d", "date"), "2026-99-99"),
    ]:
        with pytest.raises(ConfigError):
            coerce_config_value(field_spec, raw)


def test_step_config_immutability_require_and_digest():
    cfg = StepConfig("report", {"period": "2026", "draft": True})
    assert cfg["period"] == "2026"
    assert cfg.require("period") == "2026"
    with pytest.raises(ValueError, match=r"report.*missing"):
        cfg.require("missing")
    assert cfg.digest() == StepConfig("report", {"draft": True, "period": "2026"}).digest()
    assert cfg.digest() != StepConfig("report", {"period": "2027", "draft": True}).digest()
    with pytest.raises(TypeError):
        cfg["period"] = "2027"  # type: ignore[index]


def test_config_store_dev_prod_isolation_and_reset(tmp_path):
    prod = ConfigStore(tmp_path, dev_mode=False)
    dev = ConfigStore(tmp_path, dev_mode=True)
    assert prod.path == tmp_path / "config" / "pipeline_config.sqlite"
    assert dev.path == tmp_path / "config" / "pipeline_config.dev.sqlite"
    prod.set_values({("report", "period"): "2026"}, updated_at="t1")
    assert prod.raw_values() == {("report", "period"): "2026"}
    assert dev.raw_values() == {}
    assert prod.raw_values()[("report", "period")] == "2026"
    prod.set_value("report", "period", "2027", updated_at="t2")
    assert prod.raw_values() == {("report", "period"): "2027"}
    assert prod.delete_keys([("report", "period")]) == 1
    assert prod.raw_values() == {}
    prod.set_values({("stale", "old"): 1}, updated_at="t3")
    assert prod.clear() == 1


def test_step_cache_digest_scope_salting_no_cache_and_pruning(tmp_path):
    a = tmp_path / "a.txt"
    a.write_text("hello", encoding="utf-8")
    d1 = StepCache.digest("x", 1, b"bytes", a)
    assert d1 == StepCache.digest("x", 1, b"bytes", a)
    assert d1 != StepCache.digest(1, "x", b"bytes", a)
    a.write_text("changed", encoding="utf-8")
    assert StepCache.digest("x", 1, b"bytes", a) != d1

    cache = StepCache(tmp_path, step_name="s1", salt="site:cfg")
    assert cache.path == tmp_path / "cache" / "step_cache.sqlite"
    dev = StepCache(tmp_path, dev_mode=True, step_name="s1", salt="site:cfg")
    assert dev.path == tmp_path / "cache" / "step_cache.dev.sqlite"
    assert cache.is_fresh("k", "digest") is False
    cache.record("k", "digest", meta={"n": 1})
    assert cache.is_fresh("k", "digest") is True
    assert cache.is_fresh("k", "other") is False
    assert cache.is_fresh("k", "digest", required_path=tmp_path / "missing.csv") is False
    assert cache.is_fresh("k", "digest", required_path=a) is True

    other_salt = StepCache(tmp_path, step_name="s1", salt="site:cfg2")
    assert other_salt.is_fresh("k", "digest") is False
    other_step = StepCache(tmp_path, step_name="s2", salt="site:cfg")
    assert other_step.is_fresh("k", "digest") is False
    other_step.record("k", "digest")
    assert cache.is_fresh("k", "digest") is True

    no_cache = StepCache(tmp_path, step_name="s1", salt="site:cfg", no_cache=True)
    assert no_cache.is_fresh("k", "digest") is False
    no_cache.record("k", "new-digest")
    assert cache.is_fresh("k", "new-digest") is True

    ephemeral = StepCache(tmp_path, step_name="s1", salt="site:cfg", verify_output_paths=False)
    assert ephemeral.is_fresh("k", "new-digest", required_path=tmp_path / "absent") is True

    cache.record("old", "x")
    assert cache.prune_missing_keys(["k"]) == 1
    assert [row["key"] for row in cache.entries()] == ["k"]
    # Schema matches blueprint exactly.
    conn = sqlite3.connect(cache.path)
    try:
        cols = [row[1] for row in conn.execute("PRAGMA table_info(step_cache)")]
        assert cols == ["step_name", "cache_key", "digest", "updated_at", "meta_json"]
    finally:
        conn.close()


def test_missing_required_config_error_is_value_error_subclass():
    assert issubclass(MissingRequiredConfigError, ValueError)
    assert Path("x")


def test_config_validation_coercion_and_canonical_edges(tmp_path):
    with pytest.raises(ConfigError, match="must match"):
        ConfigField("Bad-Key", "str")
    with pytest.raises(ConfigError, match="required must be a bool"):
        ConfigField("x", "str", required=1)  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="choices must be a tuple"):
        ConfigField("x", "str", choices=["a"])  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="choices must not be empty"):
        ConfigField("x", "str", choices=())
    with pytest.raises(ConfigError, match="wants str"):
        coerce_config_value(ConfigField("s", "str"), 1)
    with pytest.raises(ConfigError, match="wants int"):
        coerce_config_value(ConfigField("i", "int"), "abc")
    with pytest.raises(ConfigError, match="wants float"):
        coerce_config_value(ConfigField("f", "float"), True)
    with pytest.raises(ConfigError, match="wants float"):
        coerce_config_value(ConfigField("f", "float"), "abc")
    with pytest.raises(ConfigError, match="wants float"):
        coerce_config_value(ConfigField("f", "float"), object())
    with pytest.raises(ConfigError, match="wants str_list"):
        coerce_config_value(ConfigField("l", "str_list"), ["A", 1])
    with pytest.raises(ConfigError, match="wants str_list"):
        coerce_config_value(ConfigField("l", "str_list"), 5)
    with pytest.raises(ConfigError, match="unknown config field type"):
        coerce_config_value(
            SimpleNamespace(name="x", type="bogus", default=None, required=False, choices=None), 1
        )
    assert (
        coerce_config_value(ConfigField("d", "date"), datetime(2026, 7, 5, 12, tzinfo=UTC))
        == "2026-07-05"
    )
    assert (
        coerce_config_value(ConfigField("d", "date"), "today")
        == datetime.now(UTC).date().isoformat()
    )
    with pytest.raises(ConfigError, match="not one of"):
        resolve_config_value(ConfigField("mode", "str", choices=("a", "b")), "c")

    with pytest.raises(ConfigError, match="non-finite"):
        SiteConfig(org_name="X", client_repo="a/b", rules={"f": float("nan")})
    with pytest.raises(ConfigError, match="keys must be strings"):
        SiteConfig(org_name="X", client_repo="a/b", rules={"m": {1: "x"}})
    with pytest.raises(ConfigError, match="eco_pipeline_repo"):
        SiteConfig(org_name="X", client_repo="a/b", eco_pipeline_repo="bad")
    with pytest.raises(ConfigError, match="rules must be a mapping"):
        SiteConfig(org_name="X", client_repo="a/b", rules=[1])  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="rule key"):
        SiteConfig(org_name="X", client_repo="a/b", rules={"Bad": 1})
    site = SiteConfig(org_name="X", client_repo="a/b", logo_path="logo.png")  # type: ignore[arg-type]
    assert isinstance(site.logo_path, Path)

    standalone = StepConfig({"a": 1})
    assert len(standalone) == 1 and standalone.step_name == ""
    with pytest.raises(TypeError, match="either"):
        StepConfig({"a": 1}, {"b": 2})
    assert "StepConfig" in repr(standalone)
    schema = {"a": ConfigField("a", "str", default="x")}
    cfg = StepConfig("s", {"a": "x"}, schema=schema)
    assert cfg.schema["a"].name == "a"
    complex_cfg = StepConfig(
        "s",
        {"items": [1, 2], "day": date(2026, 1, 2), "ts": datetime(2026, 1, 2)},
    )
    assert len(complex_cfg.digest()) == 64

    store = ConfigStore(tmp_path, dev_mode=False)
    with sqlite3.connect(store.path) as conn:
        conn.execute("INSERT INTO step_config_values VALUES ('s', 'bad', 'not-json', 't')")
    assert store.raw_values()[("s", "bad")] == "not-json"
    store.set_values({}, updated_at="t")
    assert store.delete_keys([]) == 0

    with pytest.raises(ConfigRegistrationError, match="conflicting choices"):
        ensure_config_field_compatible(
            ConfigField("k", "str", choices=("a", "b")),
            ConfigField("k", "str", choices=("a", "c")),
        )


def test_cache_digest_all_types_and_empty_salt(tmp_path):
    values = [None, True, 1.5, {"b": 1, "a": 2}, [1, 2], {1, 2}, object()]
    first = StepCache.digest(*values)
    assert first == StepCache.digest(*values)
    assert len(first) == 64
    cache = StepCache(tmp_path, step_name="s", salt="")
    assert cache.is_fresh("k", "d") is False
    cache.record("k", "d")
    assert cache.is_fresh("k", "d") is True
