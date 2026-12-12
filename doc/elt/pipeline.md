# `Pipeline` — the unit of work (engine)

Part of the [ELT set](README.md). The **only** class a client instantiates. Owns the
transaction scope, the publish decision, and the factories for everything else.

## Construction (canonical — implementation must match)

```python
pipe = Pipeline(data_root, drive_folder_id,
                dev_drive_folder_id=None,      # required iff dev_mode (fail-loud otherwise)
                dev_mode=False,
                run_label="pipeline",
                secrets_to_redact=(),          # values RunLog scrubs centrally
                release_adapter_factory=None,  # ReleaseAdapterFactory; default builds real
                                               # SQLiteReleaseAdapter(db_id=...) per handle,
                                               # respecting dev_mode
                release_repo=None,             # else env ECO_RELEASE_REPO (GG binds its repo)
                release_token=None,            # else env ECO_RELEASE_TOKEN (GG binds GH_TOKEN)
                code_repo_path=None,           # default: cwd; batches.code_commit = HEAD sha,
                                               # "+dirty" suffix if the tree is dirty
                sync_runner=None,              # SyncRunner protocol; default = real rclone
                clock=None)  # Clock protocol (UTC); default = system clock
```

- `data_root` holds `db/` (release-published, never synced) and `gdrive/` (synced tree).
  `dev_mode=True` reroutes to the sibling dev tree, synced to `dev_drive_folder_id`.
  Init asserts `dev_remote != prod_remote`; a copy-paste env error fails before any IO.
- `dev_mode=True` publishes DB snapshots to the **dev release target, never prod** — or
  local-only when no dev target is configured (the adapter's never-publish-to-prod guarantee
  always holds).
- Release handles come from a factory matching the real db_id-bound adapter:

```python
class ReleaseAdapter(Protocol):   # wraps the real SQLiteReleaseAdapter API verbatim
    def read_path(self) -> AbstractContextManager[Path]: ...
    def write_path(self) -> AbstractContextManager[Path]: ...

ReleaseAdapterFactory = Callable[[str], ReleaseAdapter]
# factory("main"), factory("media-current"), factory("media-0001"), ...

Clock = the injected UTC clock: `def utcnow(self) -> datetime` returning a
timezone-aware (`datetime.timezone.utc`) datetime — never naive, never local
(avoids `datetime.utcnow()` deprecation pitfalls).
```

  The default factory constructs real `SQLiteReleaseAdapter(db_id=..., github_repo=...,
  github_token=..., code_repo_path=..., dev_mode=...)` per handle (db_ids obey
  `^[a-z0-9-]+$` — dashes, never underscores; repo/token/code-path come from the
  constructor params or their `ECO_*` env fallbacks). Tests inject a 10-line fake mapping each
  `db_id` to a temp file while recording publish/abort events. Publishing requires a clean
  code tree (the adapter enforces it); `batches.code_commit` records `HEAD` (+`"+dirty"`)
  so dirty-tree local runs stay attributable without ever publishing.
- `pipe` builds and holds: `project_folder`, `log`, plus internal `RawStore`, orchestrator
  and `Media` instances sharing one connection source. Test doubles inject via the three
  protocol params (plus `MediaSourceAdapter`/`LiveSourceAdapter` supplied at use sites) —
  never by monkeypatching internals. "Today" (dated packages) is a UTC calendar day from
  `clock`.

## Registration (flat; call order is load order)

```python
pipe.register_table(name, schema: list[FieldSpec]) -> None
pipe.register_package(version, source, tables: dict[str, TableBinding],
                      *, frozen_target: bool) -> None
# source: str MUST be relative to project_folder (absolute/.. fails loudly), or a
# LiveSourceAdapter. frozen_target is explicit — never inferred from source type.
pipe.configure_media(*, source_adapter, placeholders_dir,   # all paths relative
                     default_placeholder, max_archive_bytes=1_000_000_000) -> None
```

## Stages and production order (canonical)

```python
pipe.fetch() -> None                        # live adapters -> today's dated package (or reuse)
pipe.load() -> BatchReport                  # ordered package replay -> raw + ingest rows
pipe.transform(table=None, version=None, pks=None) -> BatchReport
pipe.backfill_media(names=None) -> None     # pending -> blobs/placeholder/missing
pipe.run_all() -> None                      # fetch+load+transform, ONE publish, then backfill
pipe.publish_outputs() -> None              # flush output/ -> Drive; refuses unless DB published this run (dev exempt)
with pipe.open_db() as db_path: ...         # read-only accessor for downstream consumers
                                            # (sqlite3 or SQLAlchemy URL); writers use the pipeline
```

- `fetch()` hands each live adapter the exact target inside `project_folder` —
  `source_packages/<version>/<YYYY-MM-DD>.zip` (UTC day from `clock`) — and the adapter
  writes (or reuses) and returns that path. `load()`/`rebuild_all()` replay **all** dated
  zips per live version in chronological order (hash-identical pulls skip silently).
- `run_all()` = `fetch → load → transform` in **one atomic transaction + one publish**,
  then `backfill_media()` in its own transactions (network flakes must never roll back
  tabular data). `run_all()` does **not** call `publish_outputs()`: downstream report
  builders run between the two (see GG `pipeline-guide.md`), and the guard flag
  (`_db_published_this_run`) makes out-of-order calls fail loudly.
- Media backfill updates `media_index` in the main DB. **Ordering invariant:** modified or
  newly sealed archives publish **first**; only then is the main DB re-published — a crash
  mid-backfill can never leave the published index pointing at an unpublished archive or a
  missing `blob_hash`. A standalone later backfill writes its own `kind='media'` receipt
  row (`tables_affected=[]`, so the tabular predicate is untouched) and the audit trail
  stays complete.
- Standalone stage calls are dev/diagnosis/test entrypoints — local-only, never publishing
  in prod. Manual re-pull (delete today's package + rerun) goes through `run_all()`.
- Sync lifecycle (no context-manager needed): `copy_from_remote` runs at `Pipeline` init and
  on every `project_folder.open()` enter; `copy_to_remote` (excluding `output/`) runs on
  `open()` exit **in a finally block, best-effort** — a crashing run still syncs its
  `RUN_FAILED` JSONL (exit-sync failures log `WARN`, never mask the original error; the next
  run's enter-sync heals). `publish_outputs()` is the only path that syncs `output/`
  (`copy_to_remote` restricted to that subtree). Log retention pruning runs at run start:
  local logs beyond retention are deleted **and** their remote copies removed via
  `delete_remote`, so pruned logs are never resurrected.

## Audited operational helpers (canonical)

```python
pipe.is_consumable() -> bool                # per-table predicate below, all tables
pipe.unfreeze(version, *, reason) -> None    # frozen 1->0 + migration batch row with reason
pipe.freeze_collapse(version, allow_partial=False) -> BatchReport
                                            # completeness assert -> inventory-logged
                                            # migration batch -> promote single zip ->
                                            # delete_remote predecessors -> frozen=1
                                            # (missing PKs: abort by default; allow_partial
                                            # keeps the full dated directory, frozen as a set)
pipe.delete_today_package(version) -> bool  # explicit re-pull helper (local + remote)
```

**Consumable predicate** (downstream readers only touch DBs satisfying this, for every
registered table):

```sql
SELECT COALESCE(MAX(CASE WHEN b.kind='transform' AND b.ok=1 THEN b.batch_id END),0)
    >= COALESCE(MAX(CASE WHEN b.kind='ingest' AND b.ok=1 THEN b.batch_id END),0)
FROM batches b JOIN batch_tables bt ON bt.batch_id=b.batch_id
WHERE bt.table_id = :table_id;
```

`migration` never satisfies it. Receipt rule (normative): `transform()` **always computes**
the new table state and compares its canonical hash against the existing standard table.
It writes its receipt row when a newer ingest was reconciled **or** the rows changed
(code/`map_fn`/`corrections`/`exclusions` edits with no new ingest); only a true no-op
(nothing newer *and* identical rows) writes file-log only. Failed runs write no batch row
(their transaction rolls back; `ok` stays `1` on every written row) — the durable failure
record is `RUN_FAILED` in the run's JSONL. A schema evolution inside `transform()` writes
**both** a `kind='migration'` receipt (the DDL swap) **and** a `kind='transform'` receipt
(the populated rows) in the same transaction, so a freshly migrated DB stays consumable.

See also: `transform-orchestrator.md` · `raw-store.md` · `project-folder.md` ·
`logging.md` · `media.md` · GG `pipeline-guide.md` (worked usage).
