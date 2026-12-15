"""Shared value types for the SQLite release adapter."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ReleaseMetadata:
    """Manifest describing one published snapshot (``{db_id}.metadata.json``).

    ``released_on`` is an ISO-8601 UTC timestamp with offset (``+00:00``).
    ``gz_asset`` names the payload asset (defaults to ``{db_id}.sqlite.gz``);
    ``content_sha256`` is the optional content hash used for snapshot
    gating (full-DB hash is the fallback when either side lacks it).
    """

    db_id: str
    released_on: str
    git_commit: str
    sha256_uncompressed: str
    sha256_compressed: str
    gz_asset: str | None = None
    content_sha256: str | None = None

    def to_dict(self) -> dict[str, object]:
        """Serialize to the on-the-wire manifest mapping (omits unset optionals)."""
        payload: dict[str, object] = {
            "db_id": self.db_id,
            "released_on": self.released_on,
            "git_commit": self.git_commit,
            "sha256_uncompressed": self.sha256_uncompressed,
            "sha256_compressed": self.sha256_compressed,
        }
        if self.gz_asset is not None:
            payload["gz_asset"] = self.gz_asset
        if self.content_sha256 is not None:
            payload["content_sha256"] = self.content_sha256
        return payload

    @classmethod
    def from_dict(cls, data: dict[str, object]) -> ReleaseMetadata:
        """Parse a manifest mapping; raises ``KeyError`` when incomplete."""
        if not all(
            isinstance(data.get(key), str)
            for key in (
                "db_id",
                "released_on",
                "git_commit",
                "sha256_uncompressed",
                "sha256_compressed",
            )
        ):
            raise KeyError(f"release manifest is missing required fields: {sorted(data)}")
        gz_asset = data.get("gz_asset")
        content_sha256 = data.get("content_sha256")
        return cls(
            db_id=str(data["db_id"]),
            released_on=str(data["released_on"]),
            git_commit=str(data["git_commit"]),
            sha256_uncompressed=str(data["sha256_uncompressed"]),
            sha256_compressed=str(data["sha256_compressed"]),
            gz_asset=gz_asset if isinstance(gz_asset, str) else None,
            content_sha256=content_sha256 if isinstance(content_sha256, str) else None,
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
