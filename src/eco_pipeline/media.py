"""Media archive + read side (Slice 3: backfill, serve, retry live).

``register_media_archive`` is declarative and factory-built; backfill runs
as an explicit stage (after the tabular publish); the read side serves
from the central index. Transform-time allocation (pending index rows,
zero network) works against ``media_index``.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import tempfile
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING, Any

from eco_pipeline.interfaces import (
    BatchReport,
    MediaArchive as _MediaArchive,
    MediaResult,
    MediaService as _MediaService,
    MediaSourceAdapter,
)
from eco_pipeline.rawstore import ensure_schema

if TYPE_CHECKING:
    from eco_pipeline.tables import TableSet

ARCHIVE_SECTION_MARKER = "-- -- section: archive --"


def ensure_archive_schema(conn: sqlite3.Connection) -> None:
    """Apply the archive-section DDL (blobs + blob_names) idempotently."""
    from eco_pipeline.rawstore import SCHEMA_PATH, _section_sql

    ensure_archive_sql(conn, _section_sql(SCHEMA_PATH.read_text(encoding="utf-8"), "archive"))


def ensure_archive_sql(conn: sqlite3.Connection, sql: str) -> None:
    """Apply the given archive DDL script (seam for tests; production reads the file)."""
    conn.executescript(sql)


class MediaArchive(_MediaArchive):
    """Configured archive handle (shards derive via the factory in Slice 3)."""

    def __init__(
        self,
        archive_id: str,
        *,
        publish_to_github: bool = False,
        source_adapter: MediaSourceAdapter | None = None,
        placeholders_dir: str | Path | None = None,
        default_placeholder: str | None = None,
        max_archive_bytes: int = 1_000_000_000,
        release_adapter_factory: Any = None,
        max_media_age_days: int | None = None,
    ) -> None:
        self.archive_id = archive_id
        self.publish_to_github = publish_to_github
        self.source_adapter = source_adapter
        self.placeholders_dir = Path(placeholders_dir) if placeholders_dir is not None else None
        self.default_placeholder = default_placeholder
        self.max_archive_bytes = max_archive_bytes
        self._factory = release_adapter_factory
        self.max_media_age_days = max_media_age_days

    def shard_db_id(self, seq: int) -> str:
        """Release db_id for a numbered shard (adapter-safe dashes)."""
        return f"{self.archive_id}-{seq:04d}"

    def archive_handle(self, seq: int) -> Any:
        """Factory handle for one shard; fail loudly without a factory."""
        if self._factory is None:
            raise RuntimeError(
                f"media archive {self.archive_id!r} has no release_adapter_factory:"
                " pass Pipeline's factory at register_media_archive"
            )
        return self._factory(self.shard_db_id(seq))

    def archive_exists(self, seq: int) -> bool:
        """Side-effect-free shard presence for rebuild probing.

        Handle construction can create (resolve-or-create) and read can cost
        a network round-trip, so probing must never go through them: the
        factory's `exists` answers from local presence alone. Factories
        without `exists` fall back to the legacy construct-and-check probe.
        """
        if self._factory is None:
            raise RuntimeError(
                f"media archive {self.archive_id!r} has no release_adapter_factory:"
                " pass Pipeline's factory at register_media_archive"
            )
        exists = getattr(self._factory, "exists", None)
        if exists is None:
            with self.archive_handle(seq).read_path() as path:
                return Path(path).exists()
        return bool(exists(self.shard_db_id(seq)))


class MediaService(_MediaService):
    """Read side + backfill against one tableset DB (Slice 3).

    Backfill order honours the publish rule: archive shards are written
    through their own handles first; the main-DB index lands last, so a
    crash can never point the published index at an unpublished archive.
    """

    def __init__(self, tableset: TableSet) -> None:
        self._tableset = tableset
        self._sealed: set[int] = set()  # shards sealed this process; never reused

    def _archive(self) -> MediaArchive:
        archive = self._tableset._media_archive
        if archive is None:
            raise RuntimeError(
                f"tableset {self._tableset.name!r} has no media archive:"
                " pass media_archive= at register_tableset"
            )
        if not isinstance(archive, MediaArchive):
            raise RuntimeError(
                f"tableset {self._tableset.name!r} media archive is not"
                " a concrete eco_pipeline.media.MediaArchive"
            )
        return archive

    @staticmethod
    def _parse_seq(archive: MediaArchive, archive_name: str | None) -> int | None:
        prefix = archive.archive_id + "-"
        if not archive_name or not archive_name.startswith(prefix):
            return None
        try:
            return int(archive_name[len(prefix) :])
        except ValueError:
            return None

    def _known_seqs(self, conn: sqlite3.Connection, archive: MediaArchive) -> list[int]:
        seqs = {
            seq
            for (name,) in conn.execute("SELECT DISTINCT archive_name FROM media_index")
            if name is not None and (seq := self._parse_seq(archive, name)) is not None
        }
        return sorted(seqs)

    def _discover_seqs(self, conn: sqlite3.Connection, archive: MediaArchive) -> list[int]:
        """Archive seqs: index-known plus blank-index rebuild probing.

        A blank index with shipped archives (fresh-machine rebuild) probes
        ``0001, 0002, …`` until the first missing handle. Probing stops at
        the first gap, so a populated index never triggers extra probes.
        Probing goes through `archive_exists` (side-effect-free): handle
        construction can resolve-or-create, which would otherwise make the
        probe loop create what it looks for, forever.
        """
        seqs = set(self._known_seqs(conn, archive))
        if not seqs:
            probe = 1
            while archive.archive_exists(probe):
                seqs.add(probe)
                probe += 1
        return sorted(seqs)

    def _register_placeholders(self, conn: sqlite3.Connection, archive: MediaArchive) -> int:
        """Hash the placeholders dir into media_placeholders (additive)."""
        if archive.placeholders_dir is None:
            return 0
        directory = Path(archive.placeholders_dir)
        if not directory.is_dir():
            return 0
        loaded = 0
        for path in sorted(directory.iterdir()):
            if not path.is_file():
                continue
            blob = path.read_bytes()
            digest = hashlib.sha256(blob).hexdigest()
            is_default = 1 if path.name == archive.default_placeholder else 0
            conn.execute(
                "INSERT INTO media_placeholders (sha256, filename, is_default, blob)"
                " VALUES (?, ?, ?, ?) ON CONFLICT (sha256) DO UPDATE SET"
                " is_default = MAX(is_default, excluded.is_default)",
                (digest, path.name, is_default, blob),
            )
            loaded += 1
        return loaded

    def _placeholder_blob(self, conn: sqlite3.Connection, sha256: str) -> bytes | None:
        row = conn.execute(
            "SELECT blob FROM media_placeholders WHERE sha256 = ?", (sha256,)
        ).fetchone()
        return bytes(row[0]) if row is not None else None

    def _default_blob(self, conn: sqlite3.Connection, archive: MediaArchive) -> bytes | None:
        row = conn.execute(
            "SELECT blob FROM media_placeholders WHERE is_default = 1 LIMIT 1"
        ).fetchone()
        if row is not None:
            return bytes(row[0])
        if archive.default_placeholder is None or archive.placeholders_dir is None:
            return None
        candidate = Path(archive.placeholders_dir) / archive.default_placeholder
        if candidate.is_file():
            return candidate.read_bytes()
        return None

    def _index_row(self, conn: sqlite3.Connection, ref: int | str) -> tuple[Any, ...] | None:
        if isinstance(ref, bool):
            raise KeyError(f"unknown media ref {ref!r}")
        row: tuple[Any, ...] | None
        if isinstance(ref, int):
            row = conn.execute(
                "SELECT media_id, name, status, archive_name, blob_hash FROM media_index"
                " WHERE media_id = ?",
                (ref,),
            ).fetchone()
        else:
            row = conn.execute(
                "SELECT media_id, name, status, archive_name, blob_hash FROM media_index"
                " WHERE name = ?",
                (ref,),
            ).fetchone()
        return row

    def _blob_from_archive(
        self, archive: MediaArchive, archive_name: str, blob_hash: str
    ) -> bytes | None:
        seq = self._parse_seq(archive, archive_name)
        if seq is None:
            return None
        handle = archive.archive_handle(seq)
        with handle.read_path() as path:
            if not Path(path).exists():
                return None
            conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
            try:
                row = conn.execute(
                    "SELECT data FROM blobs WHERE blob_hash = ?", (blob_hash,)
                ).fetchone()
                return bytes(row[0]) if row is not None else None
            finally:
                conn.close()

    def serve(self, ref: int | str) -> MediaResult:
        """Serve a blob or the registered default (never raises, except unknown refs)."""
        archive = self._archive()
        with self._tableset.open_db() as db_path:
            conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
            try:
                row = self._index_row(conn, ref)
                if row is None:
                    raise KeyError(f"unknown media ref {ref!r}")
                media_id, name, status, archive_name, blob_hash = row
                if status == "present" and archive_name and blob_hash:
                    data = self._blob_from_archive(archive, archive_name, blob_hash)
                    if data is not None:
                        return MediaResult(
                            data=data,
                            status="present",
                            is_placeholder=False,
                            name=name,
                            media_id=media_id,
                            blob_hash=blob_hash,
                        )
                if status == "placeholder" and blob_hash:
                    data = self._placeholder_blob(conn, blob_hash)
                    if data is not None:
                        return MediaResult(
                            data=data,
                            status="placeholder",
                            is_placeholder=True,
                            name=name,
                            media_id=media_id,
                            blob_hash=blob_hash,
                        )
                return MediaResult(
                    data=self._default_blob(conn, archive),
                    status=status,
                    is_placeholder=True,
                    name=name,
                    media_id=media_id,
                    blob_hash=blob_hash,
                )
            finally:
                conn.close()

    def retry(self, names: Sequence[str] | None = None) -> BatchReport:
        """Client-paced re-request of missing/placeholder rows."""
        return self.backfill(names=names, only_statuses=("missing", "placeholder"))

    def backfill(
        self, names: Sequence[str] | None = None, only_statuses: tuple[str, ...] = ("pending",)
    ) -> BatchReport:
        """Fetch pending blobs into size-rolling shards; never fails the run.

        Per name: re-attach by name from known archives (zero downloads) →
        scratch → ``adapter.download`` → SHA-256 → placeholder? flag-only
        entry : store in the current shard + index ``present``.
        ``False`` (404) → ``missing`` + ``MEDIA_MISSING``; raising
        (transient) → status untouched + ``MEDIA_FETCH_RETRYABLE`` +
        ``last_attempt_at``. Writes a ``kind='media'`` receipt with
        ``tables_affected=[]`` so the tabular predicate is untouched.
        """
        archive = self._archive()
        if archive.source_adapter is None:
            raise RuntimeError(
                f"media archive {archive.archive_id!r} has no source_adapter:"
                " backfill needs a download function"
            )
        adapter = archive.source_adapter
        log = self._tableset._log
        clock_now = self._tableset._clock.utcnow().isoformat()
        code_commit = self._tableset._code_commit
        with self._tableset._handle.write_path() as db_path:
            conn = sqlite3.connect(str(db_path))
            try:
                conn.execute("PRAGMA foreign_keys = ON")
                ensure_schema(conn)
                placeholders = self._register_placeholders(conn, archive)
                if names is None:
                    placeholders_in = ", ".join(["?"] * len(only_statuses))
                    wanted = [
                        r[0]
                        for r in conn.execute(
                            "SELECT name FROM media_index WHERE status IN"  # noqa: S608 - count-only
                            f" ({placeholders_in})",
                            tuple(only_statuses),
                        ).fetchall()
                    ]
                else:
                    wanted = [name for name in names if name]
                    unknown = [
                        name
                        for name in wanted
                        if conn.execute(
                            "SELECT 1 FROM media_index WHERE name = ?", (name,)
                        ).fetchone()
                        is None
                    ]
                    if unknown:
                        raise ValueError(f"backfill: unknown media names {unknown}")
                captured_by_name: dict[str, Any] = {}
                if wanted:
                    wanted_set = set(wanted)
                    captured_by_name = {
                        r[0]: r[1]
                        for r in conn.execute(
                            "SELECT name, captured_at FROM media_index"
                        ).fetchall()
                        if r[0] in wanted_set
                    }
                attached = downloaded = flagged = missing = retried = skipped = 0
                for name in wanted:
                    if self._is_stale_capture(name, captured_by_name.get(name), archive, log):
                        skipped += 1
                        continue
                    outcome = self._backfill_one(conn, archive, adapter, name, log)
                    if outcome == "attached":
                        attached += 1
                    elif outcome == "downloaded":
                        downloaded += 1
                    elif outcome == "placeholder":
                        flagged += 1
                    elif outcome == "missing":
                        missing += 1
                    else:
                        retried += 1
                detail = {
                    "archive": archive.archive_id,
                    "requested": len(wanted),
                    "attached": attached,
                    "downloaded": downloaded,
                    "placeholders": flagged,
                    "missing": missing,
                    "retried": retried,
                    "skipped_stale": skipped,
                    "placeholder_files": placeholders,
                }
                batch_id = conn.execute(
                    "INSERT INTO batches (kind, ok, code_commit, started_at, finished_at,"
                    " detail_json) VALUES ('media', 1, ?, ?, ?, ?)",
                    (code_commit, clock_now, clock_now, json.dumps(detail)),
                ).lastrowid
                if batch_id is None:
                    raise RuntimeError("media batch INSERT produced no rowid")
                conn.commit()
                return BatchReport(
                    batch_id=batch_id,
                    kind="media",
                    tables_affected=[],
                    inserted=attached + downloaded,
                )
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def _is_stale_capture(
        self, name: str, captured_at: str | None, archive: MediaArchive, log: Any
    ) -> bool:
        """True when the archive's age gate excuses this name from fetching.

        Unconfigured gate or unknown capture date means fresh: fetch. Old
        placeholders are never replaced, so re-fetching them only burns
        quota — skip without touching the adapter.
        """
        max_days = archive.max_media_age_days
        if max_days is None or captured_at is None:
            return False
        try:
            captured = date.fromisoformat(captured_at)
        except ValueError:
            return False
        today = self._tableset._clock.utcnow().date()
        age_days = (today - captured).days
        if age_days <= max_days:
            return False
        log.info(
            "MEDIA_SKIPPED_STALE",
            f"media skipped as stale ({name!r}: captured {captured_at}, "
            f"{age_days}d old, limit {max_days}d)",
            {"name": name, "captured_at": captured_at, "age_days": age_days},
        )
        return True

    def _backfill_one(
        self,
        conn: sqlite3.Connection,
        archive: MediaArchive,
        adapter: Any,
        name: str,
        log: Any,
    ) -> str:
        """Resolve one name; returns attached/downloaded/placeholder/missing/retried."""
        for seq in self._discover_seqs(conn, archive):
            handle = archive.archive_handle(seq)
            with handle.read_path() as path:
                if not Path(path).exists():
                    continue
                probe = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
                try:
                    row = probe.execute(
                        "SELECT blob_hash FROM blob_names WHERE name = ?", (name,)
                    ).fetchone()
                    if row is None:
                        continue
                    blob = probe.execute(
                        "SELECT data FROM blobs WHERE blob_hash = ?", (row[0],)
                    ).fetchone()
                    if blob is None:
                        continue
                finally:
                    probe.close()
            conn.execute(
                "UPDATE media_index SET status = 'present', archive_name = ?,"
                " blob_hash = ?, last_attempt_at = ? WHERE name = ?",
                (
                    archive.shard_db_id(seq),
                    row[0],
                    self._tableset._clock.utcnow().isoformat(),
                    name,
                ),
            )
            return "attached"
        with tempfile.TemporaryDirectory(prefix="eco-media-") as scratch:
            dest = Path(scratch) / name
            try:
                fetched = adapter.download(name, dest)
            except Exception as exc:
                conn.execute(
                    "UPDATE media_index SET last_attempt_at = ? WHERE name = ?",
                    (self._tableset._clock.utcnow().isoformat(), name),
                )
                log.warn(
                    "MEDIA_FETCH_RETRYABLE",
                    f"media fetch retryable for {name!r}: {exc}",
                    {"name": name},
                )
                return "retried"
            if not fetched:
                conn.execute(
                    "UPDATE media_index SET status = 'missing', last_attempt_at = ? WHERE name = ?",
                    (self._tableset._clock.utcnow().isoformat(), name),
                )
                log.warn("MEDIA_MISSING", f"media missing for {name!r}", {"name": name})
                return "missing"
            digest = hashlib.sha256(dest.read_bytes()).hexdigest()
            placeholder = conn.execute(
                "SELECT 1 FROM media_placeholders WHERE sha256 = ?", (digest,)
            ).fetchone()
            if placeholder is not None:
                conn.execute(
                    "UPDATE media_index SET status = 'placeholder', archive_name = NULL,"
                    " blob_hash = ?, last_attempt_at = ? WHERE name = ?",
                    (digest, self._tableset._clock.utcnow().isoformat(), name),
                )
                log.warn(
                    "MEDIA_PLACEHOLDER_SUBSTITUTED",
                    f"media placeholder for {name!r}",
                    {"name": name},
                )
                return "placeholder"
            self._store_blob(conn, archive, name, digest, dest.read_bytes())
            return "downloaded"

    def _shard_size(self, archive: MediaArchive, seq: int) -> int:
        """Current archive file size (0 when absent)."""
        with archive.archive_handle(seq).read_path() as path:
            if not Path(path).exists():
                return 0
            return Path(path).stat().st_size

    def _store_blob(
        self,
        conn: sqlite3.Connection,
        archive: MediaArchive,
        name: str,
        digest: str,
        data: bytes,
    ) -> None:
        """Store bytes in the current shard, sealing past ``max_archive_bytes``."""
        seqs = self._discover_seqs(conn, archive)
        seq = max(seqs) if seqs else 1
        while seq in self._sealed or self._shard_size(archive, seq) > archive.max_archive_bytes:
            seq += 1
        handle = archive.archive_handle(seq)
        with handle.write_path() as path:
            path = Path(path)
            store = sqlite3.connect(str(path))
            try:
                ensure_archive_schema(store)
                store.execute(
                    "INSERT OR IGNORE INTO blobs (blob_hash, data, stored_at) VALUES (?, ?, ?)",
                    (digest, data, self._tableset._clock.utcnow().isoformat()),
                )
                store.execute(
                    "INSERT OR IGNORE INTO blob_names (name, blob_hash) VALUES (?, ?)",
                    (name, digest),
                )
                store.commit()
            finally:
                store.close()
            if path.exists() and path.stat().st_size > archive.max_archive_bytes:
                self._sealed.add(seq)
                with archive.archive_handle(seq + 1).write_path() as fresh:
                    fresh_store = sqlite3.connect(str(Path(fresh)))
                    try:
                        ensure_archive_schema(fresh_store)
                        fresh_store.commit()
                    finally:
                        fresh_store.close()
        conn.execute(
            "UPDATE media_index SET status = 'present', archive_name = ?,"
            " blob_hash = ?, last_attempt_at = ? WHERE name = ?",
            (
                archive.shard_db_id(seq),
                digest,
                self._tableset._clock.utcnow().isoformat(),
                name,
            ),
        )


__all__ = ["MediaArchive", "MediaService"]
