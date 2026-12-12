# Project-folder service (engine side)

Draft 2 — revised per architectural review (copy semantics, root scoping, deferred outputs).
For iteration in `eco#7`.

## Object (pseudocode — the contract)

```python
proj = ProjectFolder(root, dev_mode=False, dev_remote=None,
                     sync=SyncConfig(tool="rclone", on_enter="copy", on_exit="copy"))
with proj.open("source_packages") as d:   # scoped to root; dev-aware
    ...client file IO via d...
proj.delete_remote(rel_path)   # explicit propagation of intentional deletes ONLY
proj.flush_outputs()           # derived artefacts, called post-publish by the pipeline
```

- `root` is scoped to the synced tree (e.g. `gdrive/`), never the data root — this object
  cannot address `db/`. Transport is `rclone copy` (non-destructive) on creation and on
  context exit. `rclone sync` is banned. Deletes never propagate implicitly: removing a
  local file (live-pull re-fetch, freeze-collapse, log prune) requires an explicit
  `delete_remote`, otherwise the next `open()` would resurrect it from Drive.
- `dev_mode=True` reroutes writes to a dev tree that stays cloud-browsable via a **separate
  dev remote** — never nested inside the production tree (no recursion, no `db/` leakage).
  Set once at pipeline init, passed to every adapter.
- `output/` (derived artefacts) is excluded from routine exit-syncs and flushed once by
  `flush_outputs()` **after** the DB publishes to GitHub (Drive must never show new
  spreadsheets from an unpublished DB).
- Interruption recovery = re-run: `copy` is per-file and idempotent; no remote state to
  corrupt (this is why `bisync` was rejected).

## Test seams

`SyncRunner` protocol (real `rclone` vs in-process fake); fake trees as fixtures;
dev-routing, delete-propagation, and output-deferral unit-tested without network.
