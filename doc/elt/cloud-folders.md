# Cloud folders & providers (engine)

Part of the [ELT set](README.md). Project file trees synced to cloud remotes. Clients
register folders; providers implement transports. Canonical surface: `interfaces.md`.

## Provider ABC (one interface, many transports — only GDrive in v1)

```python
class CloudProvider(EmitsRunLog, ABC):
    @abstractmethod
    def sync(self, local_dir: Path, remote_id: str, direction: SyncDirection) -> None: ...
    @abstractmethod
    def delete_remote(self, remote_id: str, rel_path: str) -> None: ...

GoogleDrive(credentials={"GOOGLE_DRIVE_CLIENT_ID": ...,      # user-OAuth only;
                          "GOOGLE_DRIVE_CLIENT_SECRET": ...,   # no service accounts
                          "GOOGLE_DRIVE_OAUTH_TOKEN_B64": ...})

# Or share one GoogleOAuth handle (parses/refreshes the token lazily):
google_auth = pipe.register_google_auth(
    "google-default",
    client_id=os.environ.get("GOOGLE_DRIVE_CLIENT_ID", ""),
    client_secret=os.environ.get("GOOGLE_DRIVE_CLIENT_SECRET", ""),
    oauth_token_b64=os.environ.get("GOOGLE_DRIVE_OAUTH_TOKEN_B64", ""),
)
GoogleDrive(auth=google_auth)
```

`GoogleDrive.sync` shells to `rclone copy` (via the injectable `SyncRunner` seam —
`copy_from_remote`/`copy_to_remote`/`delete_remote`/`list_remote_files`,
subdirs-restricted, excludes for deferred trees). Every `rclone` invocation carries
`--config <config-path>` (never the ambient default). `rclone sync` and `bisync` are
banned. `RcloneSyncRunner` is provider-neutral: it asks the provider supplied on the
call (`provider=...`) for `rclone_address(remote_id, relative_subdir)` (target plus
address-scoped flags), `rclone_flags(operation)` and optional `rclone_push_flags()`.
`GoogleDrive` owns the Drive-specific addressing, `--drive-root-folder-id`, abuse and
gdocs options; a non-Drive provider receives none of those flags. Shared helpers
(path-escape guards, redacted logging) live on the base class so S3/Dropbox
specialisms inherit them. The pipeline binds its runner at registration (live
`RcloneSyncRunner` by default); first live use writes the configured `rclone.conf`
from the registered credentials when missing (same shape as the legacy setup), and
rewrites it when the credentials rotate. Injected fakes skip config-file generation
entirely (single-double tests).

## Registered folders (client-owned paths, framework-executed sync)

```python
gdrive = pipe.register_cloud_folder(GoogleDrive(credentials={...}),
                                    local_dir="gdrive", remote_id="<folder-id>",
                                    sync_type="twoway", dev_remote_id="<dev-folder-id>")
```

- `local_dir` is resolved under `data_root` and **cannot address `db/`** (path escapes and
  `..` fail loudly). `sync_type`: `twoway` (pull at run start, push at run end),
  `push` / `pull` (one direction only: `pull` skips push, `push` skips pull).
  `deferred_subdirs` (e.g. `("output",)`) are excluded from routine explicit syncs and
  pushed by `publish_outputs()`; workflow completion always pushes every folder with
  `include_deferred=True`.
- One `rclone` invocation per `sync()` call; crash-safe by idempotent re-run (convergence),
  **not** by transactions — "atomic" here means a single converged command, and callers sync
  again after interruptions. Exit-syncs run in a `finally` (best-effort, logged, never
  masking the original error) so a `RUN_FAILED` JSONL still reaches the remote.
- `dev_mode` reroutes to the sibling dev tree + `dev_remote_id` (required in dev mode;
  fail-loud on prod/dev remote equality). `delete_remote()` in dev targets dev only.
- `output/` deferral is ordering, not a folder role: reports generate from published DBs,
  then guarded publishing pushes outputs. No bare paths in client code — all file IO goes
  through `pipe`'s registered folders or declared local assets.

- `LocalFile` / `LocalDir` assets declared with `pipe.local_file(...)` /
  `pipe.local_dir(...)`, or `folder.file(...)` / `folder.subdir(...)`, resolve
  to `Path` handles for steps. With `repo_static=...`, resolution is read-only
  to that repository path in both dev and prod modes.
- Workflow completion owns publishing: `WorkflowRunner` pulls every registered
  folder at entry and pushes every registered folder at completion with
  `include_deferred=True` (in both prod and dev). After the push, report-owned
  output directories with a `.keep_manifest.json` are pruned strictly within
  that folder-relative subdir via `pipe.prune_remote_dir(...)`; the manifest
  file itself is excluded from `rclone copy`.
- Directional `sync_type` no-ops still apply during workflow boundary syncs.

See also: `interfaces.md` · `pipeline.md` (bracketing, guards) · `composition.md`.
