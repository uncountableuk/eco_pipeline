# `Pipeline` — the unit of work (engine)

Part of the [ELT set](README.md). The **only** object a client constructs. Owns the
transaction scope, the publish decision, and the factories for everything else.

## Construction

```python
pipe = Pipeline(data_root, drive_folder_id,
                dev_drive_folder_id=None,   # required iff dev_mode=True (fail-loud otherwise)
                dev_mode=False)
```

- `data_root` holds `db/` (release-published, never synced) and `gdrive/` (the synced
  tree). `dev_mode=True` routes all project writes to a sibling dev tree
  (`<data_root>/gdrive_dev/`, seeded from prod on first use) synced to `dev_drive_folder_id`.
  Init asserts `dev_remote != prod_remote`; a copy-paste env error fails before any IO.
- `pipe` builds and holds: `project_folder` (`ProjectFolder` rooted at the active tree),
  `log` (`RunLog` for this run), plus internal `RawStore`, orchestrator and `Media`
  instances sharing one connection source. The client never constructs those.

## Run methods (each all-or-nothing; exceptions to the caller)

```python
pipe.fetch()              # live adapters -> today's dated package (or reuse)
pipe.load()               # ordered package replay -> raw + ingest batch rows
pipe.transform()          # mappings -> standard + pending media PKs + transform batch rows
pipe.backfill_media()     # pending -> blobs/placeholder/missing (own transactions)
pipe.publish_outputs()    # flush derived outputs to Drive — only after the DB published
pipe.run_all()            # the production bundle: all of the above, one write_path()
```

- `run_all()` owns the single `SQLiteReleaseAdapter.write_path()` (one atomic publish).
  **In production only `run_all()` (or another transform-inclusive run) publishes.**
  Standalone stage calls are dev/diagnosis/test entrypoints — local-only, never publishing —
  so a half-built DB can never clobber the shared snapshot. Manual re-pull (delete today's
  package + rerun) goes through `run_all()`; the package lands on Drive, the load publishes
  with its transform as usual.
- **Consumable predicate** (for downstream readers): for every registered table,
  `MAX(batch kind='transform', ok) >= MAX(batch kind='ingest')`; `migration` never
  satisfies it. A transform reconciling a newer ingest always writes its receipt row, even
  with zero standard-row mutations; pure no-ops (nothing newer) log to file only.

## Registration (delegated, flat)

```python
pipe.register_table(name, schema: list[FieldSpec])
pipe.register_package(version, source, tables: dict[str, TableBinding])
# TableBinding(member, pk_rule, map_fn, corrections={}, exclusions=[], hash_exclude=[])
```

`Pipeline` validates shape and delegates storage to `RawStore`/orchestrator (see
`transform-orchestrator.md`). `version` strings are opaque; `source` is an exact path (frozen
file) or a live-adapter object yielding dated packages. All registrations run in call order.

See also: `transform-orchestrator.md` · `raw-store.md` · `project-folder.md` ·
`logging.md` · GG `pipeline-guide.md` (worked usage).
