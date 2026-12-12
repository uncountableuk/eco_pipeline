# `ProjectFolder` — scoped file IO + sync (engine)

Part of the [ELT set](README.md). The only way client code touches files. Obtained as
`pipe.project_folder` — never constructed directly, never bare paths.

## Object

```python
with pipe.project_folder.open("source_packages") as d:  # scoped to the active tree
    ...read/write via d...
pipe.project_folder.delete_remote(rel_path)  # explicit delete propagation ONLY
```

- Root is scoped to the synced tree (`<data_root>/gdrive/`, or the dev tree in dev mode):
  this object **cannot address `db/`**. Transport is `rclone copy` (non-destructive) on
  creation and on context exit; `rclone sync` is banned. Deletes never propagate implicitly
  (otherwise the next `open()` would resurrect a file deleted for re-pull, freeze-collapse
  or log prune) — intentional deletes go through `delete_remote`.
- `output/` (derived artefacts) is excluded from routine exit-syncs; `pipe.publish_outputs()`
  flushes it once, after the DB has published (Drive never shows spreadsheets from an
  unpublished DB). Inputs and logs sync early/exit.
- Interruption recovery = re-run: `copy` is per-file and idempotent; no remote state to
  corrupt (this is why `bisync` was rejected).

## Dev routing

`dev_mode` reroutes every call to the sibling dev tree + separate dev remote (never nested
inside production: no recursion, no `db/` leakage). First use seeds dev from prod;
afterwards dev resumes from its own remote. `delete_remote()` in dev mode targets the dev
remote only.

## Test seams

`SyncRunner` protocol (real `rclone` vs in-process fake); fake trees as fixtures; dev
routing, delete propagation and output deferral unit-tested without network.

See also: `pipeline.md` (ownership, publish rules) · GG `pipeline-guide.md` (GG layout).
