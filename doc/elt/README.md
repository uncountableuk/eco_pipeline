# ELT spec set — index (engine)

Part of `connectedblue/eco_pipeline`, `doc/elt/`, branch `issue-7`. Cold-reader rule: these
docs are implementable with no knowledge of any issue thread. (Decision history lives on
`connectedblue/eco_pipeline#7` and `gloriousgrasslands/glorious-grasslands#27`; it explains
*why*, never required to build.)

## The object model (read this first — every doc below uses these names)

The client touches a small graph, all rooted at one entry point:

```python
pipe = Pipeline(data_root, dev_mode=False, ...)         # no storage opinions
archive = pipe.register_media_archive("survey-media", db=SQLiteReleaseAdapter.connect(...))
surveys = pipe.register_tableset("survey_data", db_id="survey-data", publish_to_github=True,
                                  github_repo=..., github_token=..., media_archive=archive)
gdrive  = pipe.register_cloud_folder(GoogleDrive(credentials={...}), local_dir="gdrive",
                                     remote_id="<folder-id>", sync_type="twoway", ...)
tbl = surveys.register_table("surveys", schema=[...])   # TableSpec: list[FieldSpec]
src = tbl.register_data_source(version="ec5-package-4", source=ZippedCSV(...),
                               map_fn=..., pk_rule=..., frozen=True)
tbl.data_source_load_order(src_a, src_b)                # default: registration order
tbl.load_all_data_sources() / surveys.load_all() / pipe.run_all()   # granularity choice
pipe.publish_outputs()    # guarded: every tableset consumable
```

Everything else — `RawStore`, orchestrator internals, media backfill, triggers, `rclone`,
shard routing — lives behind those calls and is specified only here. Rule of the set: **GG
docs show calls, eco docs show implementations.**

## Reading orders

- **Cold start:** this index → `interfaces.md` (the complete contract) → `elt-principles.md`
  → `pipeline.md` → the service your task touches.
- **GG client author:** GG `doc/elt/README.md` → `pipeline-guide.md` → `gg-registration.md`.
- **Engine implementer:** `interfaces.md` → `pipeline.md` → `tables.md` → `raw-store.md` →
  `transform-orchestrator.md` → `media.md` → `cloud-folders.md` → `logging.md`;
  `consumer-guide.md` + `testing.md` last.

## Docs

| Doc | Owns |
|---|---|
| `interfaces.md` | Canonical surface: value objects, ABCs, protocols, full class APIs |
| `elt-principles.md` | Generic ELT principles, non-goals, terminology, dependency posture |
| `pipeline.md` | `Pipeline`: registry, run methods, transaction/publish rules, factories |
| `tables.md` | `TableSet`/`Table`/`DataSource` lifecycle, ordering, managed writes |
| `cloud-folders.md` | Providers, registered folders, sync semantics, dev remotes |
| `raw-store.md` | `RawStore`: tables, triggers, canonicalisation, load rule, hydration, receipts |
| `transform-orchestrator.md` | Free-form mapping execution, validation, swap migration, scoped runs |
| `media.md` | `media_index`, size-rolling archives, pending/backfill, `serve`, placeholders, retry |
| `logging.md` | `RunLog`: JSONL, code registry (+`<PROJECT>_*`), redaction, retention |
| `testing.md` | Seams, slice verification matrix, CI gates |
| `consumer-guide.md` | Distribution, AGENTS.md assembly, skills contract, pinning, slice order |

Companion GG set: `gloriousgrasslands/glorious-grasslands`, `doc/elt/` (client calls only).
