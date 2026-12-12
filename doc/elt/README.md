# ELT spec set — index (engine)

Part of `connectedblue/eco_pipeline`, `doc/elt/`, branch `issue-7`. Cold-reader rule: these
docs are implementable with no knowledge of any issue thread. (Decision history lives on
`connectedblue/eco_pipeline#7` and `gloriousgrasslands/glorious-grasslands#27`; it explains
*why*, never required to build.)

## The object model (read this first — every doc below uses these names)

The client ever touches four things, all from one entry point:

```python
pipe = Pipeline(data_root, drive_folder_id, dev_drive_folder_id=None, dev_mode=False)
pipe.register_table(name, schema)                  # TableSpec: list[FieldSpec]
pipe.register_package(version, source, tables={...},
                      frozen_target=True)          # flat; exact relative paths, fn refs
pipe.configure_media(source_adapter=..., placeholders_dir=..., default_placeholder=...)
pipe.fetch/load/transform/backfill_media/publish_outputs/run_all()
pipe.project_folder   # file IO + sync (context manager)
pipe.media            # read side: serve(ref), retry(...)
pipe.log              # RunLog for this run
```

Everything else — `RawStore`, orchestrator internals, media backfill, triggers, `rclone`,
shard routing — lives behind those calls and is specified only here. Rule of the set: **GG
docs show calls, eco docs show implementations.**

## Reading orders

- **Cold start:** this index → `elt-principles.md` → `pipeline.md` → the service your task
  touches (`raw-store`, `transform-orchestrator`, `media`, `project-folder`, `logging`).
- **GG client author:** GG `doc/elt/README.md` → `pipeline-guide.md` → `gg-registration.md`.
- **Engine implementer:** `pipeline.md` → `raw-store.md` → `transform-orchestrator.md` →
  `media.md` → `project-folder.md` → `logging.md`; `consumer-guide.md` last.

## Docs

| Doc | Owns |
|---|---|
| `elt-principles.md` | Generic ELT principles, non-goals, terminology, dependency posture |
| `pipeline.md` | `Pipeline`: construction, run methods, transaction/publish rules, factories |
| `project-folder.md` | `ProjectFolder`: root scoping, `copy` sync, `delete_remote`, dev remote, output deferral |
| `raw-store.md` | `RawStore`: tables, triggers, canonicalisation, load rule, hydration, receipts |
| `transform-orchestrator.md` | Registration, boundaries, validation, swap migration, scoped runs |
| `media.md` | `media_index`, size-rolling archives, pending/backfill, `serve`, placeholders, retry |
| `logging.md` | `RunLog`: JSONL, code registry, redaction, retention |
| `testing.md` | Seams, slice verification matrix, CI gates |
| `consumer-guide.md` | Distribution, AGENTS.md assembly, skills contract, pinning, slice order |

Companion GG set: `gloriousgrasslands/glorious-grasslands`, `doc/elt/` (client calls only).
