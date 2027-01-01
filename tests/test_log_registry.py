"""Log-code registry sync.

Every engine code the logging spec documents exists in ``codes.py`` with
its documented severity; consumer ``<PROJECT>_*`` codes stay outside the
engine registry. Renaming an engine code is a breaking change — this test
is the tripwire.
"""

from eco_pipeline.codes import (
    ENGINE_CODES,
    is_engine_code,
    is_project_code,
)

# code -> severity, verbatim from doc/elt/logging.md code registry.
DOCUMENTED = {
    "BALLAST_SKIP": "INFO",
    "FROZEN_WRITE_REJECTED": "WARN",
    "HASH_IDENTICAL_SKIP": "INFO",
    "MEDIA_PLACEHOLDER_SUBSTITUTED": "WARN",
    "MEDIA_MISSING": "WARN",
    "MEDIA_FETCH_RETRYABLE": "WARN",
    "MEDIA_BACKFILL_STARTED": "INFO",
    "MEDIA_SHARD_PUBLISHED": "INFO",
    "MEDIA_BACKFILL_COMPLETE": "INFO",
    "RELEASE_UPLOADED": "INFO",
    "RELEASE_DOWNLOADED": "INFO",
    "RELEASE_RECOVERED": "WARN",
    "PUBLISH_DEFERRED": "INFO",
    "GITHUB_RATE_LIMITED": "WARN",
    "TRANSFORM_MAPPING_MISSING": "ERROR",
    "TRANSFORM_VALIDATION_FAILED": "ERROR",
    "PARITY_MISMATCH": "ERROR",
    "FETCH_REUSED_TODAY": "INFO",
    "FREEZE_COLLAPSE": "INFO",
    "SCHEMA_MIGRATION": "WARN",
    "RUN_FAILED": "ERROR",
    "QUARANTINE_ROW": "WARN",
    "ORPHAN_ROW_DROPPED": "INFO",
    "TRANSFORM_SCOPED": "INFO",
    "LOG_PRUNED": "INFO",
    "PRUNE_REMOTE": "INFO",
    "RAW_MIRROR_PRUNED": "INFO",
    "RECORD_CORRECTION_APPLIED": "INFO",
    "GSHEETS_WORKBOOK_FETCHED": "INFO",
    "GSHEETS_TAB_PUBLISHED": "INFO",
    "SHEET_PUBLISH_SKIPPED_DEV": "INFO",
    "WORKFLOW_STARTED": "INFO",
    "WORKFLOW_COMPLETED": "INFO",
    "CONFIG_UPDATED": "INFO",
    "DASHBOARD_ACTION_EXECUTED": "INFO",
    "EPICOLLECT_TOKEN_REFRESHED": "INFO",
    "EPICOLLECT_PROJECT_FETCHED": "INFO",
    "EPICOLLECT_EXPORT_FETCHED": "INFO",
    "EPICOLLECT_PULL_PACKED": "INFO",
    "EPICOLLECT_MEDIA_FETCHED": "INFO",
    "EPICOLLECT_MEDIA_MISSING": "INFO",
    "EPICOLLECT_MEDIA_SKIPPED_STALE": "INFO",
    "EPICOLLECT_RATE_LIMITED": "WARN",
}


def test_registry_matches_documented_codes():
    assert ENGINE_CODES == DOCUMENTED


def test_engine_codes_are_bare_names():
    for code in ENGINE_CODES:
        assert code.isupper() and code.replace("_", "").isalnum(), code


def test_project_codes_live_outside_registry():
    assert is_project_code("ACME_CORRECTION_APPLIED")
    assert is_project_code("ACME_FETCH_RETRYABLE")
    assert not is_project_code("BALLAST_SKIP")
    assert is_engine_code("BALLAST_SKIP")
    assert not is_engine_code("ACME_CORRECTION_APPLIED")


def test_every_emitted_engine_code_is_registered():
    """AST tripwire: every uppercase code literal passed to a log sink exists.

    Catches unregistered emissions like the `PRUNE_REMOTE` gap at the source
    instead of at runtime (sinks never validate — the registry is the contract).
    Scans subpackages recursively too.
    """
    import ast
    from pathlib import Path

    src = Path(__file__).resolve().parents[1] / "src" / "eco_pipeline"
    emitted: set[tuple[str, str]] = set()
    for path in sorted(src.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
                continue
            if node.func.attr not in ("info", "warn", "error", "_emit") or not node.args:
                continue
            first = node.args[0]
            if isinstance(first, ast.Constant) and isinstance(first.value, str):
                code = first.value
                if code.isupper() and code.replace("_", "").isalnum():
                    emitted.add((path.relative_to(src).as_posix(), code))
    unknown = sorted(
        f"{code} ({fname})"
        for fname, code in emitted
        if not is_project_code(code) and code not in ENGINE_CODES
    )
    assert not unknown, f"unregistered engine log codes: {unknown}"
