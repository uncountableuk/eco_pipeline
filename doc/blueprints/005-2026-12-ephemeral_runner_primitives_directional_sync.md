# Architectural Blueprint: Ephemeral CI Runner Primitives & Directional Sync Flow

**Status:** DRAFT
**Note:** Most primitives shipped in `v0.3.0`; `remote_subdir` remains pending before this blueprint is complete.

**Target Repository:** `uncountableuk/eco_pipeline` (generic, stdlib-only Python ELT engine — target `v0.5.0`)

**Companion Documents:**
- `001-2026-12-eco_pipeline_state_of_the_union.md`
- `002-2026-12-composable_steps_workflows_live_frozen_engine.md` (`CloudFolder` boundary sync, `Step`/`Workflow` runner, `archive_media`)
- `003-2026-12-first_class_configuration_and_step_cache.md` (`StepCache`, `ConfigStore`, `--ephemeral-outputs`)

**Audience:** Cold-reader engineers and AI coding agents implementing `v0.5.0` without prior conversation context.

---

## 1. Context & Problem Statement

Projects with living field-data pipelines often want scheduled refreshes during
the working day, without burning paid or quota-limited development-machine
compute hours on idle runs. An ephemeral CI runner (`ubuntu-24.04` or similar)
is attractive because it starts fresh, reaches GitHub Releases in-network at
low latency, and disappears afterward — but the current engine assumptions
break down on such a runner:

1. **`CloudFolder` transfers whole remote trees.** A runner only needs a tiny
   live input subfolder and a push-only delta into a shared output folder, not
   a multi-gigabyte pull of historical media or archive folders. The engine
   must keep its unconditional boundary-sync rule while allowing direction and
   subpath scoping.
2. **Media backfill only packs shards.** A runner needs to mirror newly
   downloaded genuine media files back to a cloud staging folder without
   pulling existing media down.
3. **Cache verification assumes local files exist.** An ephemeral runner
   restores `step_cache.sqlite` from CI cache but has no historically
   generated local outputs; without trusting cache digests, it would
   re-render every unchanged report.
4. **Remote output pruning needs an explicit keep-set.** Additive copy-only
   syncs never delete renamed/removed outputs, yet cache-skipped outputs that
   exist only on the remote must not be deleted either.
5. **CI runs need a machine-readable summary.** Human reviewers and CI pages
   benefit from a concise Markdown run summary written to the step summary
   file.

## 2. Options Considered

| Option | Assessment |
| --- | --- |
| Wake a long-lived development machine or VM on a schedule | Burns quota/storage, needs machine lifecycle credentials and retention babysitting, and runs unnecessary boot/sync overhead every cycle. **Rejected.** |
| Run a destructive `rclone sync` of whole cloud trees on CI | Pulls gigabytes of historical data and risks deleting remote files that were intentionally skipped locally. **Rejected.** |
| Add a separate CI-only runner implementation or workflow class | Breaks the uniform `WorkflowRunner` contract and duplicates publish/lock/cache semantics. **Rejected.** |
| **Chosen:** extend existing engine primitives (directional/subpath `CloudFolder`, media export, `StepCache` ephemeral mode, keep-set pruning, Markdown summary) so the same workflow runs on interactive machines and ephemeral CI runners | Keeps one execution model and one sync rule; CI pipelines are declarative registrations of the same `Step`/`Workflow` objects. |

## 3. Directional Subpath `CloudFolder`s

Blueprint `002` locks the invariant:

> Every `Workflow` unconditionally syncs all `CloudFolder`s registered on its
> `Pipeline` at workflow start (`pull`) and workflow end (`push`).

Preserve that rule by extending `register_cloud_folder(...)` / `CloudFolder`
with two optional fields:

```python
pipe.register_cloud_folder(
    GoogleDrive(auth=google_auth),
    local_dir="drive/new_media",
    remote_id=os.environ["PROJECT_DRIVE_FOLDER_ID"],
    dev_remote_id=os.environ.get("PROJECT_DEV_DRIVE_FOLDER_ID"),
    remote_subdir="media",   # scopes rclone to `drive:media` under --drive-root-folder-id
    sync_type="push",        # "twoway" | "pull" | "push"
)
```

- **`remote_subdir: str = ""`:** scopes `pull()`, `push()`, and
  `prune_remote_dir()` to a subpath beneath the registered `remote_id`, so no
  new Drive folder IDs are required. Addressing is expressed through the
  provider-owned `(remote_id, remote_subdir)` contract described in blueprint
  `007` §3.5 (`GoogleDrive` owns the Drive-specific `drive:<sub>` +
  `--drive-root-folder-id <remote_id>` rules; `RcloneSyncRunner` stays
  backend-neutral). **Sequencing:** land blueprint `007` §3.5 first (or
  implement it together with this change) instead of writing Drive-specific
  `remote_subdir` logic into the generic runner and immediately refactoring it
  out.
- **`sync_type: "twoway" | "pull" | "push"` (default `"twoway"`):**
  - `"twoway"`: `pull()` and `push()` both run additive copy.
  - `"pull"`: `push()` is a no-op.
  - `"push"`: `pull()` is a no-op; `push()` runs `rclone copy` local → remote.
- **Uniform runner behaviour:** Phase 2 `folder.pull()` and Phase 5
  `folder.push()` still run for every registered folder; no-op directions make
  zero network calls. Dev/prod remote routing remains unchanged.

## 4. New-Media Export Hook (`export_new_dir`)

In `MediaService._backfill_one` (`src/eco_pipeline/media.py`), when
`adapter.download(name, dest, captured_at=...)` returns `True` and the SHA-256
check confirms the file is genuine media (not a registered placeholder):

- `steps.archive_media(..., export_new_dir: LocalDir | None = None)` accepts an
  optional `LocalDir` output asset and passes it into the media backfill.
- Whenever a new blob is stored (`outcome == "downloaded"`), `MediaService`
  atomically copies `dest` to `export_new_dir / name`.
- Re-attached shard hits (`"attached"`), missing downloads (`"missing"`), and
  placeholder hits (`"placeholder"`) are **not** copied — only genuinely new
  media files are exported for cloud push.
- Duplicate downloads are naturally avoided by the existing media index.
- Combined with a `sync_type="push"` `CloudFolder` mounting `export_new_dir`
  onto the remote media subpath, a CI run uploads only new media deltas while
  pulling zero existing media files.

## 5. Index-Only Media Hash Lookup

Add `MediaReader.blob_hash(ref: int | str) -> str | None`:

- Queries `SELECT status, blob_hash FROM media_index` directly through the
  database read connection (zero media-shard I/O).
- Used by consumer report steps to compute per-output `StepCache` digests from
  media hashes without opening billion-byte shards unless a cache miss
  actually requires serving bytes.
- Returns `None` when the reference is unknown or has no stored blob hash.

## 6. Ephemeral `StepCache` Mode & Active Keep-Set Remote Pruning

### 6.1 `--ephemeral-outputs` (`verify_output_paths=False`)

- Interactive default (`verify_output_paths=True`): `cache.is_fresh(...,
  required_path=xlsx_path)` verifies `xlsx_path.is_file()` locally, so deleting
  a local output triggers regeneration.
- Ephemeral CI mode (`--ephemeral-outputs` →
  `verify_output_paths=False`): trusts the restored `step_cache.sqlite` digest
  so unchanged outputs are skipped without pulling existing output files from
  the cloud folder. `cache.record(...)` still updates stored digests on cache
  misses.
- `--no-cache` continues to bypass freshness checks in either mode.

### 6.2 Active Keep-Set Manifest (`.keep_manifest.json`)

Blueprint `002` Phase 5 already defines scoped keep-set remote pruning for
step-owned output directories using `<out_dir>/.keep_manifest.json`. Wave 4
extends that mechanism to ephemeral cache mode:

- When a report step owns a `LocalDir` output and skips cached items under
  `--ephemeral-outputs`, it still writes `<out_dir>/.keep_manifest.json`
  (excluded from `rclone copy`) listing all active relative output paths —
  both newly created and cache-skipped.
- During Phase 5, `WorkflowRunner` reads the manifest and passes the keep-list
  to `pipe.prune_remote_dir(...)`, which removes remote paths inside the
  synced subdir that are absent from the keep-list.
- This prunes renamed/deleted outputs while guaranteeing cache-skipped outputs
  that remain on the remote and were not recreated locally are never deleted.
- Manifest format: JSON object with at least
  `{"version": 1, "paths": ["relative/path", ...]}`; paths are validated to be
  relative, normalized, and inside the local output root.

### 6.3 Markdown Run Summary (`--summary-out PATH`)

- `WorkflowRunner` optionally writes a concise GFM summary to `PATH` (e.g. CI
  `$GITHUB_STEP_SUMMARY`) containing:
  - workflow name, mode (dev/prod), status, duration;
  - per-step status, metrics returned by the step, and counts of created/
    skipped-cached outputs;
  - quarantine warnings and test/triage summary counts where available;
  - feature-detected sections only (no consumer-specific jargon hardcoded in
    the engine).
- Failures still emit a clear summary line when the optional writer is
  available.

## 7. Deterministic Ephemeral Configuration

On ephemeral runners there is no persistent `ConfigStore` file:

- Committed `SiteConfig` + step `ConfigField` code defaults define all static
  configuration.
- The CI command line passes explicit one-shot overrides (e.g. `--set
  refresh=true --set max_media_age_days=21`) without persisting anything.
- `actions/cache` (or equivalent CI cache) restores `<data_root>/cache`
  containing `step_cache.sqlite`, keyed per mode and workflow; the engine
  remains agnostic to the CI provider.

## 8. Cross-Machine Concurrency & Failure Semantics

Local `fcntl.flock` protects processes inside one container; across machines:

1. **`SQLiteReleaseAdapter` optimistic concurrency (`RemoteConflictError`)**
   compares the base uncompressed SHA-256 against the live remote manifest so
   a simultaneous run fails cleanly without corrupting or clobbering releases
   and converges on the next `sync()`.
2. **Additive `rclone copy`** merges dated archives, new media, and report
   outputs additively without destructive bisync.
3. **Quarantine policy:** ephemeral runs default to
   `strict_quarantine=False` so malformed live rows do not fail scheduled runs
   whose valid rows can still flow downstream; quarantine counts surface in
   logs and the run summary. `--strict-quarantine` remains available for
   validation gates.

## 9. Impact Assessment (`uncountableuk/eco_pipeline`)

| Module / File | Change | Scope |
| --- | --- | --- |
| `src/eco_pipeline/folders.py` & provider sync contract (`rclone.py` only after blueprint `007` §3.5) | **Modify** | Add `remote_subdir: str = ""` and `sync_type: str = "twoway"` to `register_cloud_folder` / `CloudFolder`, scoping `pull()`, `push()`, and `prune_remote_dir()` to the subpath and direction through the provider-owned `(remote_id, remote_subdir)` contract. |
| `src/eco_pipeline/media.py` & `steps.py` | **Modify** | Add `MediaReader.blob_hash(ref)` (index-only) and `export_new_dir: LocalDir | None = None` on `archive_media` / `MediaService.backfill()`. |
| `src/eco_pipeline/cache.py` & `cli.py` | **Modify** | Add `--ephemeral-outputs` (`verify_output_paths=False`), keep-manifest-aware pruning support, and `--summary-out` Markdown writer. |
| `src/eco_pipeline/workflow.py` | **Modify** | Pass keep manifests from Phase 4 to Phase 5 `prune_remote_dir`; emit summary metrics. |
| `src/eco_pipeline/codes.py`, `doc/elt/*.md`, `tests/test_log_registry.py` | **Modify** | Register any new log codes; document directional folders/export/ephemeral modes; keep AST registry test recursive. |

### Testing & gates

- Unit tests cover: subpath addressing and direction no-ops in both prod/dev
  modes; pruning restricted to subpath; `export_new_dir` copies only
  `"downloaded"` outcomes (not attached/missing/placeholder); index-only
  `blob_hash`; `--ephemeral-outputs` freshness semantics with absent required
  paths; keep-manifest pruning preserving cached remote files while removing
  stale ones; path-traversal rejection in manifests; `--summary-out` content
  on success and failure.
- Gates: `make lint`, `make mypy`, `make test` (zero skips),
  `make coverage-gate` (≥ 80%), `make sync-check`.
- Live E2E remains opt-in (existing `make e2e` regression proof); scheduled
  runner verification happens in a consumer repo with `workflow_dispatch` in
  dev then prod.

## 10. Consequences & Roadmap Implications

- **Easier:** any consumer can run the exact same registered workflow on
  ephemeral CI runners with zero pull of historical cloud data and zero
  re-render of unchanged outputs; scheduled daytime refreshes cost only CI
  runner minutes.
- **Harder / migration notes:** `CloudFolder` gains direction/subpath
  semantics that must be reflected in `.describe()` and public docs;
  report-step authors who want keep-set pruning must write
  `.keep_manifest.json` for their owned `LocalDir` outputs.
- **Unblocks:** ephemeral runner engine release `v0.5.0` (W4-1) and parallel
  consumer side minimal-runner workflow registration (W4-2), without
  changing any existing `twoway` folder behaviour.
