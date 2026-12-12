# Project-folder service (engine side)

First draft — for iteration in `eco#7`. Generic directory object with dev-mode routing and
delegated sync. Knows nothing of GG layout beyond what the client passes in.

## Object (pseudocode — the contract)

```python
proj = ProjectFolder(root, dev_mode=False, dev_name="dev",
                     sync=SyncConfig(tool="rclone", remote=..., on_enter=True, on_exit=True))
with proj.open("some/subdir") as d:   # path object scoped to real-or-dev location
    ...client file IO via d...
# on exit: sync local -> cloud (never dev -> prod on entry; dev is a copy, not a view)
```

- `dev_mode=True` copies the tree to `<root>/<dev_name>/` on first use; all writes reroute
  there; `dev/` itself syncs to the cloud (browsable work) but never back into production.
  Set once at pipeline init; passed to every adapter (including the release adapter and this
  object).
- The object owns path resolution + dev routing + sync invocation; the client owns *what* to
  read/write. No bare paths in client code.

## Sync discipline

- Transport is `rclone` (external binary; runner injectable for tests — unit tests never
  shell out). Sync on object creation (start current) and on context exit (propagate work);
  client scripts additionally sync early/end of runs.
- Conflict policy: last-writer-wins via rclone, single-writer discipline assumed. No
  bespoke conflict machinery (locked decision).
- The service is unopinionated about tree layout beyond its own conventions (sidecar files,
  dev copies). What syncs vs what versions elsewhere (DB via Releases, logs via Drive) is
  the *client's* topology decision.

## Test seams

`SyncRunner` protocol (real rclone vs in-process fake); fake filesystem trees as fixtures;
dev-routing unit-tested without network.
