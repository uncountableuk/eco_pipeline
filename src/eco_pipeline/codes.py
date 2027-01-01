"""Stable log-code registry (engine).

Part of the ELT set: every engine-emitted code exists here with its
documented severity. Renaming a code is a breaking change. Consumer
projects emit ``<PROJECT>_*`` codes (e.g. ``ACME_*``) — namespaced,
documented in the consumer's skills doc, outside the engine sync test.
"""

from __future__ import annotations

REDACTION_TOKEN = "[REDACTED]"  # noqa: S105 - not a credential: the literal redaction marker

# Case-insensitive key-name patterns (matched as substrings unless the
# pattern carries regex syntax). Mirrors doc/elt/logging.md.
DEFAULT_REDACT_KEY_PATTERNS: tuple[str, ...] = (
    "secret",
    "token",
    "passwd",
    "password",
    r"api[_-]?key",
    "auth",
    "bearer",
    "session",
)

# Engine code -> severity. Source of truth for the registry sync test and
# for RunLog validation. Severities per doc/elt/logging.md.
ENGINE_CODES: dict[str, str] = {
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
    "EPICOLLECT_TOKEN_REFRESHED": "INFO",
    "EPICOLLECT_PROJECT_FETCHED": "INFO",
    "EPICOLLECT_EXPORT_FETCHED": "INFO",
    "EPICOLLECT_PULL_PACKED": "INFO",
    "EPICOLLECT_MEDIA_FETCHED": "INFO",
    "EPICOLLECT_MEDIA_MISSING": "INFO",
    "EPICOLLECT_MEDIA_SKIPPED_STALE": "INFO",
    "EPICOLLECT_RATE_LIMITED": "WARN",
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
}


def is_engine_code(code: str) -> bool:
    """True for bare engine codes owned by this registry."""
    return code in ENGINE_CODES


def is_project_code(code: str) -> bool:
    """True for consumer-namespaced codes (``<PROJECT>_*``, e.g. ``ACME_*``)."""
    if is_engine_code(code):
        return False
    prefix, sep, _ = code.partition("_")
    return bool(sep) and prefix.isalpha() and prefix.isupper()


__all__ = [
    "DEFAULT_REDACT_KEY_PATTERNS",
    "ENGINE_CODES",
    "REDACTION_TOKEN",
    "is_engine_code",
    "is_project_code",
]
