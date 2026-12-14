"""Log-code registry sync (eco#8 Phase 0).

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
    assert is_project_code("GG_CORRECTION_APPLIED")
    assert is_project_code("ACME_FETCH_RETRYABLE")
    assert not is_project_code("BALLAST_SKIP")
    assert is_engine_code("BALLAST_SKIP")
    assert not is_engine_code("GG_CORRECTION_APPLIED")
