"""Media archive + read side: backfill, serve, retry.

``register_media_archive`` is declarative and factory-built; backfill runs
as an explicit stage (after the tabular publish); the read side serves
from the central index. Transform-time allocation (pending index rows,
zero network) works against ``media_index``.
"""

from __future__ import annotations

import hashlib
import inspect
import json
import os
import shutil
import sqlite3
import tempfile
from collections.abc import Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any

from eco_pipeline.interfaces import (
    BatchReport,
    MediaResult,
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


class MediaArchive:
    """Configured archive handle with factory-built shards."""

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
    ) -> None:
        self.archive_id = archive_id
        self.publish_to_github = publish_to_github
        self.source_adapter = source_adapter
        self.placeholders_dir = Path(placeholders_dir) if placeholders_dir is not None else None
        self.default_placeholder = default_placeholder
        self.max_archive_bytes = max_archive_bytes
        self._factory = release_adapter_factory
        self.code_repo_path: str | Path | None = None
        self.github_repo: str | None = None
        self.github_token: str | None = None
        self.factory_injected = False

    @property
    def asset_id(self) -> str:
        return f"media:{self.archive_id}"

    @property
    def kind(self) -> str:
        return "media"

    @property
    def label(self) -> str:
        return f"Media archive: {self.archive_id}"

    def describe_markdown(self, *, dev_mode: bool = False) -> str:
        return "\n".join(
            [
                f"### {self.label}",
                "",
                f"- **Asset ID:** `{self.asset_id}`",
                f"- **Kind:** `{self.kind}`",
                f"- **Publish to GitHub:** `{self.publish_to_github}`",
                f"- **Repo:** `{self.github_repo or 'default'}`",
                f"- **Max archive bytes:** `{self.max_archive_bytes}`",
            ]
        )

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

    def remote_exists(self, seq: int) -> bool:
        """Remote shard presence for blank-index discovery (network-touching).

        Only consulted when the local index is blank; factories without
        support report False. Transport errors report False, but GitHub API
        errors (bad token, rate limit, outage) propagate and fail the run
        fast rather than misreading them as "no remote shards".
        """
        if self._factory is None:
            raise RuntimeError(
                f"media archive {self.archive_id!r} has no release_adapter_factory:"
                " pass Pipeline's factory at register_media_archive"
            )
        probe = getattr(self._factory, "remote_exists", None)
        if probe is None:
            return False
        return bool(probe(self.shard_db_id(seq)))


class _ShardWriter:
    """One open write handle per touched seq; closed (published) once per backfill.

    Opening a shard is what publishes it (on ``write_path`` exit), so holding
    exactly one open writer per touched shard turns N photo publishes into one
    publish per shard. In workflow mode ``defer_publish=True`` keeps the write
    context open and records it for deferred publishing.
    """

    def __init__(
        self,
        archive: MediaArchive,
        seq: int,
        *,
        defer_publish: bool = False,
        deferred_sessions: list[tuple[Any, Any]] | None = None,
    ) -> None:
        self._archive = archive
        self.seq = seq
        self._ctx: Any = None
        self._handle: Any = None
        self._deferred = False
        self._defer_publish = defer_publish
        self._deferred_sessions = deferred_sessions
        self.conn: sqlite3.Connection | None = None
        self.blobs = 0
        self.added = 0
        self._seen: set[str] = set()
        self.initial = 0

    def store(self, name: str, digest: str, data: bytes, stored_at: str) -> None:
        """Append one blob (idempotent by hash); commit per blob for durability."""
        conn = self.conn
        if self._ctx is None or conn is None:
            handle = self._archive.archive_handle(self.seq)
            self._handle = handle
            if self._defer_publish:
                try:
                    ctx = handle.write_path(defer_publish=True)
                    self._deferred = True
                except TypeError:
                    ctx = handle.write_path()
                    self._deferred = False
            else:
                ctx = handle.write_path()
            path = ctx.__enter__()
            self._ctx = ctx
            self.initial = Path(path).stat().st_size if Path(path).exists() else 0
            conn = sqlite3.connect(str(path))
            conn.execute("PRAGMA busy_timeout = 5000")
            try:
                ensure_archive_schema(conn)
            except Exception:
                conn.close()
                raise
            self.conn = conn
        conn.execute(
            "INSERT OR IGNORE INTO blobs (blob_hash, data, stored_at) VALUES (?, ?, ?)",
            (digest, data, stored_at),
        )
        conn.execute(
            "INSERT OR IGNORE INTO blob_names (name, blob_hash) VALUES (?, ?)",
            (name, digest),
        )
        conn.commit()
        if digest not in self._seen:
            self._seen.add(digest)
            self.added += len(data)
        self.blobs += 1

    @property
    def size(self) -> int:
        """Current shard bytes as tracked in memory (no re-stat, no network)."""
        return self.initial + self.added

    def close(self) -> None:
        """Commit and close the shard; publish immediately unless deferred."""
        if self._ctx is None:
            return
        ctx, self._ctx = self._ctx, None
        try:
            if self.conn is not None:
                self.conn.close()
                self.conn = None
        finally:
            if self._deferred and self._deferred_sessions is not None:
                self._deferred_sessions.append((self._handle, ctx))
            else:
                ctx.__exit__(None, None, None)


class _ShardSet:
    """Per-backfill shard handles: held-open readers + one writer per touched seq."""

    def __init__(
        self,
        archive: MediaArchive,
        seqs: list[int],
        sealed: set[int],
        *,
        defer_publish: bool = False,
        deferred_sessions: list[tuple[Any, Any]] | None = None,
    ) -> None:
        self._archive = archive
        self.seqs = list(seqs)
        self._sealed = sealed
        self._defer_publish = defer_publish
        self._deferred_sessions = deferred_sessions
        self._readers: dict[int, sqlite3.Connection | None] = {}
        self._writers: dict[int, _ShardWriter] = {}

    def probe(self, name: str) -> tuple[int, str, bytes] | None:
        """First ``(seq, blob_hash, data)`` holding ``name``; each shard opened once."""
        for seq in self.seqs:
            if seq not in self._readers:
                self._readers[seq] = self._open_reader(seq)
            reader = self._readers[seq]
            if reader is None:
                continue
            try:
                row = reader.execute(
                    "SELECT blob_hash FROM blob_names WHERE name = ?", (name,)
                ).fetchone()
            except sqlite3.OperationalError:
                continue  # uninitialized/partial shard file: treat as absent
            if row is None:
                continue
            blob = reader.execute(
                "SELECT data FROM blobs WHERE blob_hash = ?", (row[0],)
            ).fetchone()
            if blob is None:
                continue
            return seq, row[0], blob[0]
        return None

    def _open_reader(self, seq: int) -> sqlite3.Connection | None:
        handle = self._archive.archive_handle(seq)
        with handle.read_path() as path:
            if not Path(path).exists():
                return None
            probe = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
            try:
                probe.execute("SELECT 1 FROM blob_names LIMIT 1")
            except sqlite3.OperationalError:
                probe.close()
                return None
            return probe

    def store_new(self, name: str, digest: str, data: bytes, stored_at: str) -> int:
        """Store one fetched blob in the current target seq (sealing past max).

        The target always accepts at least one blob before any seal check, so
        rollover terminates even when a fresh shard already exceeds the cap.
        """
        candidates = [s for s in self.seqs if s not in self._sealed]
        if candidates:
            seq = max(candidates)
        else:
            seq = max(self.seqs) + 1 if self.seqs else 1
            self.seqs.append(seq)
        writer = self._writers.get(seq)
        if writer is None:
            writer = _ShardWriter(
                self._archive,
                seq,
                defer_publish=self._defer_publish,
                deferred_sessions=self._deferred_sessions,
            )
            self._writers[seq] = writer
        writer.store(name, digest, data, stored_at)
        if writer.size > self._archive.max_archive_bytes:
            self._sealed.add(seq)
        return seq

    def close_readers(self) -> None:
        for reader in self._readers.values():
            if reader is not None:
                reader.close()
        self._readers.clear()

    def close_writers(self, log: Any) -> list[dict[str, Any]]:
        """Publish each touched shard exactly once; report per-shard stats."""
        reports = []
        for seq in sorted(self._writers):
            writer = self._writers[seq]
            writer.close()
            reports.append({"seq": seq, "blobs": writer.blobs, "bytes": writer.added})
            log.info(
                "MEDIA_SHARD_PUBLISHED",
                f"media shard {seq:04d} published ({writer.blobs} blobs)",
                {"archive": self._archive.archive_id, "seq": seq, "blobs": writer.blobs},
            )
        self._writers.clear()
        return reports


@contextmanager
def _media_db_conn(
    service: MediaService,
    *,
    connection: sqlite3.Connection | None,
    write_path: Any,
) -> Any:
    if connection is not None:
        yield connection, False
        return
    owner = service._tableset._handle
    cm = write_path() if write_path is not None else owner.write_path()
    with cm as db_path:
        conn = sqlite3.connect(str(db_path))
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 5000")
        try:
            yield conn, True
        finally:
            conn.close()


class MediaService:
    """Read side + backfill against one tableset DB.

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
        ``0001, 0002, …`` locally first, then remotely, stopping at the first
        gap on each side — a populated index never triggers extra probes.
        Local probing goes through `archive_exists` (side-effect-free);
        remote probing goes through `remote_exists` (network, blank index
        only, errors report False). Neither probe ever creates what it looks
        for, which would otherwise make the probe loop create shards forever.
        """
        seqs = set(self._known_seqs(conn, archive))
        if not seqs:
            probe = 1
            while archive.archive_exists(probe) or archive.remote_exists(probe):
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
        if isinstance(ref, int):
            fetched = conn.execute(
                "SELECT media_id, name, status, archive_name, blob_hash FROM media_index"
                " WHERE media_id = ?",
                (ref,),
            ).fetchone()
        else:
            fetched = conn.execute(
                "SELECT media_id, name, status, archive_name, blob_hash FROM media_index"
                " WHERE name = ?",
                (ref,),
            ).fetchone()
        # fetchone() is untyped (Any); materialise the tuple so the declared
        # return type stays honest under strict mypy (warn_return_any).
        return tuple(fetched) if fetched is not None else None

    def _blob_from_archive(
        self, archive: MediaArchive, archive_name: str, blob_hash: str
    ) -> bytes | None:
        seq = self._parse_seq(archive, archive_name)
        if seq is None:
            return None
        handle = archive.archive_handle(seq)

        def _read_from_path(path: Path) -> bytes | None:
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

        # Immutable content-addressed shards: a local hit can never be
        # invalidated by a sync, so try the local file first (sync=False)
        # when the handle supports it; handles without a sync flag
        # (local/fake adapters) take a single plain read.
        try:
            with handle.read_path(sync=False) as path:
                hit = _read_from_path(Path(path))
                if hit is not None:
                    return hit
        except TypeError:
            with handle.read_path() as path:
                return _read_from_path(Path(path))
        with handle.read_path(sync=True) as path:
            return _read_from_path(Path(path))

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

    def blob_hash(self, ref: int | str) -> str | None:
        """Index-only blob hash lookup (no media-shard I/O)."""
        with self._tableset._handle.read_path() as db_path:
            if not Path(db_path).exists():
                return None
            conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
            try:
                if isinstance(ref, int) and not isinstance(ref, bool):
                    row = conn.execute(
                        "SELECT blob_hash FROM media_index WHERE media_id = ?", (ref,)
                    ).fetchone()
                elif isinstance(ref, str):
                    row = conn.execute(
                        "SELECT blob_hash FROM media_index WHERE name = ?", (ref,)
                    ).fetchone()
                else:
                    return None
            except sqlite3.OperationalError:
                return None
            finally:
                conn.close()
        if row is None or row[0] is None:
            return None
        return str(row[0])

    def retry(
        self,
        names: Sequence[str] | None = None,
        *,
        max_age_days: int | None = None,
    ) -> BatchReport:
        """Client-paced re-request of missing/placeholder rows."""
        return self.backfill(
            names=names,
            only_statuses=("missing", "placeholder"),
            max_age_days=max_age_days,
        )

    def backfill(
        self,
        names: Sequence[str] | None = None,
        only_statuses: tuple[str, ...] = ("pending",),
        *,
        max_age_days: int | None = None,
        export_new_dir: str | Path | None = None,
        _write_path: Any = None,
        _connection: sqlite3.Connection | None = None,
        _commit: bool = True,
        _deferred_shard_sessions: list[tuple[Any, Any]] | None = None,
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
        with _media_db_conn(self, connection=_connection, write_path=_write_path) as (
            conn,
            owns_conn,
        ):
            try:
                ensure_schema(conn)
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
                    wanted = list(dict.fromkeys(name for name in names if name))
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
                log.info(
                    "MEDIA_BACKFILL_STARTED",
                    f"media backfill: {len(wanted)} pending",
                    {"archive": archive.archive_id, "requested": len(wanted)},
                )
                if not wanted:
                    return BatchReport(batch_id=None, kind="media", tables_affected=[])
                placeholders = self._register_placeholders(conn, archive)
                seqs = self._discover_seqs(conn, archive)
                shards = _ShardSet(
                    archive,
                    seqs,
                    self._sealed,
                    defer_publish=_deferred_shard_sessions is not None,
                    deferred_sessions=_deferred_shard_sessions,
                )
                attached = downloaded = flagged = missing = retried = 0
                try:
                    for name in wanted:
                        outcome = self._backfill_one(
                            conn,
                            archive,
                            adapter,
                            name,
                            log,
                            captured_by_name.get(name),
                            shards,
                            max_age_days=max_age_days,
                            export_new_dir=export_new_dir,
                        )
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
                finally:
                    shards.close_readers()
                    shards.close_writers(log)
                detail = {
                    "archive": archive.archive_id,
                    "requested": len(wanted),
                    "attached": attached,
                    "downloaded": downloaded,
                    "placeholders": flagged,
                    "missing": missing,
                    "retried": retried,
                    "placeholder_files": placeholders,
                }
                batch_id = conn.execute(
                    "INSERT INTO batches (kind, ok, code_commit, started_at, finished_at,"
                    " detail_json) VALUES ('media', 1, ?, ?, ?, ?)",
                    (code_commit, clock_now, clock_now, json.dumps(detail)),
                ).lastrowid
                if batch_id is None:
                    raise RuntimeError("media batch INSERT produced no rowid")
                if _commit or owns_conn:
                    conn.commit()
                log.info(
                    "MEDIA_BACKFILL_COMPLETE",
                    f"media backfill: {attached + downloaded} stored",
                    {"archive": archive.archive_id, "batch_id": batch_id, **detail},
                )
                return BatchReport(
                    batch_id=batch_id,
                    kind="media",
                    tables_affected=[],
                    inserted=attached + downloaded,
                )
            except Exception:
                conn.rollback()
                raise

    def _backfill_one(
        self,
        conn: sqlite3.Connection,
        archive: MediaArchive,
        adapter: Any,
        name: str,
        log: Any,
        captured_at: str | None,
        shards: _ShardSet,
        *,
        max_age_days: int | None = None,
        export_new_dir: str | Path | None = None,
    ) -> str:
        """Resolve one name; returns attached/downloaded/placeholder/missing/retried."""
        hit = shards.probe(name)
        if hit is not None:
            seq, digest, _data = hit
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
            return "attached"
        with tempfile.TemporaryDirectory(prefix="eco-media-") as scratch:
            dest = Path(scratch) / name
            try:
                fetched = _call_download(
                    adapter, name, dest, captured_at=captured_at, max_age_days=max_age_days
                )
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
            self._store_new_blob(conn, archive, name, digest, dest.read_bytes(), shards)
            if export_new_dir is not None:
                export_root = Path(export_new_dir)
                target = export_root / name
                target.parent.mkdir(parents=True, exist_ok=True)
                tmp = target.with_name(target.name + ".tmp")
                shutil.copyfile(dest, tmp)
                os.replace(tmp, target)
            return "downloaded"

    def _store_new_blob(
        self,
        conn: sqlite3.Connection,
        archive: MediaArchive,
        name: str,
        digest: str,
        data: bytes,
        shards: _ShardSet,
    ) -> None:
        """Store fetched bytes in the current target shard (sealing past max)."""
        seq = shards.store_new(name, digest, data, self._tableset._clock.utcnow().isoformat())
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


def _call_download(
    adapter: Any,
    name: str,
    dest: Path,
    *,
    captured_at: str | None,
    max_age_days: int | None,
) -> bool:
    """Call adapter.download with max_age_days when the adapter supports it."""
    if max_age_days is not None:
        try:
            signature = inspect.signature(adapter.download)
        except (TypeError, ValueError):
            signature = None
        if signature is not None and (
            "max_age_days" in signature.parameters
            or any(
                param.kind is inspect.Parameter.VAR_KEYWORD
                for param in signature.parameters.values()
            )
        ):
            return bool(
                adapter.download(name, dest, captured_at=captured_at, max_age_days=max_age_days)
            )
    return bool(adapter.download(name, dest, captured_at=captured_at))


__all__ = ["MediaArchive", "MediaService"]
