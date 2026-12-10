"""Shared value types for the SQLite release adapter."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ReleaseMetadata:
    """Manifest describing one published snapshot (``{db_id}.metadata.json``).

    ``released_on`` is an ISO-8601 UTC timestamp with offset (``+00:00``).
    """

    db_id: str
    released_on: str
    git_commit: str
    sha256_uncompressed: str
    sha256_compressed: str

    def to_dict(self) -> dict[str, str]:
        """Serialize to the on-the-wire manifest mapping."""
        return {
            "db_id": self.db_id,
            "released_on": self.released_on,
            "git_commit": self.git_commit,
            "sha256_uncompressed": self.sha256_uncompressed,
            "sha256_compressed": self.sha256_compressed,
        }

    @classmethod
    def from_dict(cls, data: dict[str, str]) -> ReleaseMetadata:
        """Parse a manifest mapping; raises ``KeyError`` when incomplete."""
        return cls(
            db_id=data["db_id"],
            released_on=data["released_on"],
            git_commit=data["git_commit"],
            sha256_uncompressed=data["sha256_uncompressed"],
            sha256_compressed=data["sha256_compressed"],
        )


@dataclass(frozen=True)
class ReleaseInfo:
    """One row of ``list_releases()``: tag plus its manifest timestamp."""

    tag: str
    released_on: str | None


@dataclass(frozen=True)
class AdapterStatus:
    """Point-in-time inspection snapshot from ``status()``."""

    db_id: str
    dev_mode: bool
    active_db_path: str
    local_sha256: str | None
    remote_sha256: str | None
    remote_released_on: str | None
    local_git_commit: str | None
    remote_git_commit: str | None
    is_git_clean: bool | None
    is_code_up_to_date: bool | None
