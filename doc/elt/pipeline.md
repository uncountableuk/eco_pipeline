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
                release_adapter=None,          # ReleaseAdapter protocol; default = real
                sync_runner=None,              # SyncRunner protocol; default = real rclone
                clock=None)                    # Clock protocol (UTC); default = system clock
```

- `data_root` holds `db/` (release-published, never synced) and `gdrive/` (synced tree).
  `dev_mode=True` reroutes to the sibling dev tree, synced to `dev_drive_folder_id`.
  Init asserts `dev_remote != prod_remote`; a copy-paste env error fails before any IO.
- `dev_mode=True` publishes DB snapshots to the **dev release target, never prod** — or
  local-only when no dev target is configured (the adapter's never-publish-to-prod guarantee
  always holds).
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
```

- `run_all()` = `fetch → load → transform` in **one atomic transaction + one publish**,
  then `backfill_media()` in its own transactions (network flakes must never roll back
  tabular data). `run_all()` does **not** call `publish_outputs()`: downstream report
  builders run between the two (see GG `pipeline-guide.md`), and the guard flag
  (`_db_published_this_run`) makes out-of-order calls fail loudly.
- Media backfill updates `media_index` in the main DB; when index rows changed, the main DB
  is re-published through the same mechanism (archives publish independently). A standalone
  later backfill writes its own `kind='transform'` receipt row (`tables_affected=[]`,
  `detail={backfill_only: true}`) so the audit trail stays complete.
- Standalone stage calls are dev/diagnosis/test entrypoints — local-only, never publishing
  in prod. Manual re-pull (delete today's package + rerun) goes through `run_all()`.

## Audited operational helpers (canonical)

```python
pipe.is_consumable() -> bool                # per-table predicate below, all tables
pipe.unfreeze(version, *, reason) -> None    # frozen 1->0 + migration batch row with reason
pipe.freeze_collapse(version) -> BatchReport # completeness assert -> inventory-logged
                                            # migration batch -> promote single zip ->
                                            # delete_remote predecessors -> frozen=1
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

`migration` never satisfies it. A transform that reconciled a newer ingest always writes its
receipt row (even with zero standard-row mutations); pure no-ops (nothing newer) write
file-log only. Failed runs record `ok=0` rows with the error code in `detail` (the predicate
only counts `ok=1`).

See also: `transform-orchestrator.md` · `raw-store.md` · `project-folder.md` ·
`logging.md` · `media.md` · GG `pipeline-guide.md` (worked usage).
