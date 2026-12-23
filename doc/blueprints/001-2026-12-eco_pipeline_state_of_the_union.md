# State of the Union & Master Roadmap: `eco_pipeline`

**Date:** December 2026

**Status:** Architecture locked (`002`–`005`) — Ready for Wave 2–4 planning and implementation

**Target Repository:** `uncountableuk/eco_pipeline` (public, MIT-licensed, generic ecological ELT engine)

## 1. Executive Summary & Blueprint Set Index

`eco_pipeline` is a generic, stdlib-only Python engine for ecological field
and monitoring projects. It owns the reusable machinery — cloud folder sync,
raw staging and lifecycle control, schema validation, media sharding,
serverless SQLite persistence on GitHub Releases, audit logging, composable
workflows, configuration, and a local web control plane — while consuming
project repositories keep their own forms, schemas, mappings, business rules,
and reports.

The engine has reached a stable public baseline (`v0.2.0` → `v0.2.1`):
- a deterministic SQLite System of Record synced through GitHub Releases with
  Git-ancestry provenance;
- canonical raw staging with freeze triggers, first-version-wins ballast,
  quarantine, and replay-safe transformations;
- size-rolling media shards with hash-based placeholder detection;
- `rclone`-backed cloud folders with dev/prod isolation;
- an Epicollect transport client and secret-redacted JSONL run logs.

The Generation 2 engine work is now locked across this blueprint set:

| Blueprint File | Architectural Role |
| --- | --- |
| **`001-2026-12-eco_pipeline_state_of_the_union.md`** *(this document)* | Project trajectory, current state, target users/scope, locked engine principles, SemVer release strategy, and the high-level Wave 2–4 change roadmap. |
| **`002-2026-12-composable_steps_workflows_live_frozen_engine.md`** | `Database` ⊃ `TableSet` ⊃ `Table` hierarchy, `LocalFile`/`LocalDir` assets, live mirroring, `CorrectionSet`, `PipelineLock`, local dev copy-on-write, `GoogleOAuth` + Google Sheets adapters, `Step`/`Workflow` runner, CLI, client design guide, and `.describe()` Markdown/Mermaid introspection. |
| **`003-2026-12-first_class_configuration_and_step_cache.md`** | Four-tier configuration posture: `SiteConfig`, `ConfigField`/`StepConfig`, per-machine SQLite `ConfigStore`, secret-prevention guardrails, and auto-salted per-machine SQLite `StepCache`. |
| **`004-2026-12-built_in_web_dashboard_client_tabs.md`** | Built-in localhost/Codespaces web control plane: stdlib HTTP server, governed `markdown-it-py` + vendored browser assets, `DEV`/`PRODUCTION` switcher, standard engine tabs, and declarative client `DashboardTab`/`UIBlock` API. |
| **`005-2026-12-ephemeral_runner_primitives_directional_sync.md`** | Ephemeral CI-runner support: directional `remote_subdir`/`sync_type` `CloudFolder`s, new-media export hook, index-only media hash lookup, ephemeral `StepCache` output mode, active keep-set remote pruning, and Markdown run summaries. |

## 2. Project Trajectory on `main`

### 2.1 Generation 1 — Generic ELT Foundation (`v0.2.0`, `v0.2.1`)

- **`v0.2.0`** established the generic engine services:
  `SQLiteReleaseAdapter` (serverless database snapshots on GitHub Releases with
  optimistic concurrency, conditional polling, and Git commit ancestry checks),
  `RawStore` (canonical JSON staging, freeze triggers, freeze collapse,
  quarantine, and first-version-wins deduplication), `FieldSpec` validation and
  transactional standard-table projection, `MediaArchive`/`MediaService`
  (size-rolling ≤ 1 GB SQLite shards, placeholder hashing, age-gated backfill,
  and rebuild re-attachment), `CloudFolder`/`GoogleDrive` (`rclone` sync with
  dev-tree isolation), `EpicollectProject` transport, and `RunLog` (secret
  redaction and JSONL audit trail).
- **`v0.2.1`** made the repository a standalone public open-source project:
  MIT license, public metadata and docs, standalone devcontainer, and fully
  offline unit suites with opt-in live E2E tests.

### 2.2 Generation 2 — Composable Engine, Configuration, Dashboard & Runner Support (`v0.3.0`–`v0.5.0`)

The next three minor releases fill the structural gaps that currently force
consumers to write bespoke orchestration around the engine:

1. **`v0.3.0` — Composable Core & Configuration (`002` + `003`):** physical
   `Database` vs. logical `TableSet` vs. atomic `Table`; declarative `Step`s
   and named `Workflow`s with a six-phase runner; OS-level `PipelineLock`;
   local adapter copy-on-write dev sandbox; live-source deletion mirroring and
   audited frozen `CorrectionSet`; stdlib `GoogleOAuth` and Google Sheets
   v4 read/write adapters; `SiteConfig`/`StepConfig`/`ConfigStore`; per-machine
   `StepCache`; `.describe()` Markdown/Mermaid topology; unified CLI.
2. **`v0.4.0` — Built-In Web Dashboard (`004`):** a localhost/Codespaces web
   control plane branded from `SiteConfig`, with a `DEV SANDBOX` ↔
   `PRODUCTION` switcher, workflow/config forms, run logs, data health,
   table/file browsing, topology diagrams, and a declarative client tab API.
3. **`v0.5.0` — Ephemeral Runner Primitives (`005`):** directional cloud
   subpath mounts, new-media export, index-only media hash lookup, ephemeral
   output caching, keep-set remote pruning, and Markdown run summaries so
   scheduled production runs execute cleanly on ephemeral CI runners.

## 3. Target Users & Scope

### Primary Focus (Active Scope for `v0.3.0`–`v0.5.0`)

- **Open-source ecological project adopters:** conservation trusts, wildlife
  monitoring groups, research teams, and individual data scientists who need
  an auditable local-first ELT and reporting foundation without operating a
  database server or cloud infrastructure. Projects install a pinned release
  tag and register their own schemas, mappings, configuration, and reports.
- **Pipeline developers and AI coding agents:** a small, typed, stdlib-first
  API with explicit asset handles, deterministic execution, self-describing
  topology, and machine-readable run logs suitable for triage skills.
- **Non-technical ecologists (later mode):** operators who configure
  workflows through a browser dashboard and plain-language assistance while
  the engine enforces safety guards (single-writer locks, dev/prod isolation,
  placeholders and triage instead of silent data loss).

### Explicitly Deferred Scope (Post-`v0.5.0` Backlog)

- Automated project bootstrapper / onboarding wizard.
- Zero-OAuth local-folder onboarding path.
- Full ecologist-mode skill autonomy with unattended methodology changes.
- Migrating custom Docker base-image build files into this repository so the
  image evolves in lockstep with the engine and skills.

## 4. Current-State Technical Gaps Retired by These Blueprints

1. **No Composable Orchestration:** everything after raw ingestion and table
   projection must be stitched together by consumer scripts; there is no
   `Step`/`Workflow` abstraction, no pre-flight prerequisite check, no
   single-writer process lock, and no unified CLI.
2. **Reference Data and Live Sources Lack Mirroring/Correction Seams:** live
   sources never prune upstream deletions; frozen archives have no audited
   patch mechanism for discovered data-entry errors; Google authentication
   and Sheets access are left to consumer code.
3. **No First-Class Configuration or Caching:** workflow filters and domain
   rules get mixed with secrets in environment variables; outputs are
   recalculated on every run; no typed schema/validation exists for runtime
   options.
4. **Physical and Logical Storage Conflated:** `TableSet` represents both a
   physical SQLite file and a logical table namespace; the local release
   adapter has no dev copy-on-write sandbox.
5. **No Built-In Visual Control Plane:** consumers cannot inspect topology,
   configuration, run progress, data health, or outputs without bespoke
   tools.
6. **Scheduled CI Support Incomplete:** `CloudFolder` has no directional
   remote-subpath scoping, media backfill cannot export only new blobs, and
   cache/output verification assumes a long-lived machine.

## 5. Locked Engine Decisions

Implementation issues for Waves 2–4 must adhere to these decisions:

1. **Harden `eco_pipeline`; Do Not Adopt Third-Party Orchestrators:**
   external frameworks add operational bloat without providing GitHub Release
   SQLite storage, rolling media shards, freeze/ballast semantics, or
   AI-oriented JSONL audit logs.
2. **Handle-Based Boundaries — Never `pandas.DataFrame`:** steps receive
   lightweight handles (`ReadTable`, `WriteTable`, `Path`, `MediaReader`,
   `MediaWriter`, `SheetTabSink`, `StepCache`, read-only `StepConfig`,
   `SiteConfig`). Consumers may use `sqlite3`, dataclasses, or `pandas`
   internally.
3. **Two-Tier Dependency Governance:** core ELT modules remain **100%
   Python stdlib-only**. Pure-Python, `py.typed`, permissive foundational
   libraries are permitted only in explicitly allowlisted modules under
   version pinning and dependency automation — specifically
   `markdown-it-py>=3.0,<4.0` in the dashboard Markdown renderer, paired with
   SHA-256-verified vendored browser assets (`htmx.min.js`, `pico.min.css`,
   `mermaid.min.js`).
4. **Three-Level Storage Hierarchy (`Database` ⊃ `TableSet` ⊃ `Table`):**
   `Database` owns a physical `.sqlite` file and its release/sandbox
   lifecycle; `TableSet` groups related tables logically; `Table` is the
   atomic step input/output currency across any `TableSet` or `Database`.
5. **Asymmetric Lifecycle: Live Mirror vs. Frozen Immutability + Correction:**
   `frozen=False` sources mirror upstream deletions within their slice
   (guarded by an empty-source circuit breaker) and clear resolved ingest
   quarantine; `frozen=True` sources are immutable at trigger level, skipped
   in 0 ms once frozen, and corrected between `raw` and mapping via audited
   `CorrectionSet` declarations.
6. **Asset-Decoupled `Step`s & `Workflow`-Only Execution:** `Step`s have no
   `.run()` method, no `if dev_mode:` branches, no runtime
   `Step -> Workflow` calls, and no inter-step databag. `Workflow`s support
   static declaration-time flattening, derived configuration schemas,
   fail-fast pre-flight prerequisite checks, and coalesced end-of-workflow
   publishing.
7. **Unconditional Root-Level `CloudFolder` Boundary Sync:** every workflow
   pulls all registered folders at entry and pushes all at completion — in
   both dev and production modes. Directional `sync_type`
   (`twoway`/`pull`/`push`) and `remote_subdir` scope the transfer without
   breaking the rule.
8. **First-Class Configuration with Strict Environment Boundary:**
   `os.environ` is restricted to credentials and infrastructure folder mounts;
   sitewide identity/business rules live in code-registered `SiteConfig`;
   operator-tunable options live on `Step` `ConfigField`s, persist per machine
   in SQLite `ConfigStore`, and override per run via `--set`. Secret-like keys
   are rejected at registration time.
9. **Per-Machine `StepCache` Auto-Salted by Config:** cache entries are
   scoped to the step and auto-salted with `SiteConfig` + `StepConfig`
   digests, stored locally outside synced folders and releases.
10. **Self-Describing Topology (`.describe()`):** every asset, `SiteConfig`,
    `Step`, `Workflow`, and `Pipeline` emits deterministic Markdown plus
    Mermaid `flowchart LR` diagrams from its registered definitions.
11. **Built-In Web Control Plane with Client Tabs:** the engine ships a
    standard localhost/Codespaces dashboard with four engine tabs and a
    declarative `DashboardTab`/`UIBlock` extension API; branded from
    `SiteConfig` and guarded by a persistent `DEV`/`PRODUCTION` mode switcher.
12. **Ephemeral CI Runner Support Without New Sync Rules:** scheduled runs on
    ephemeral runners reuse the exact same workflow engine, directional
    `CloudFolder`s, `StepCache`, and deterministic config defaults.
13. **Custom Docker Image as a Framework Pillar:** the framework comprises
    (a) the stdlib-only Python engine, (b) canonical AI methodology/skills,
    and (c) custom base images delivering system-level tooling (e.g., `rclone`,
    Node) while keeping Python runtime code portable.

## 6. Versioning & Release Strategy

- **`main` is the sole long-lived branch.** Feature branches (`issue-NNN`)
  branch off `main` and squash-merge back.
- **Tags live strictly on `main`.** SemVer tags `vX.Y.Z` are cut via the
  release workflow; `CHANGELOG.md` `[Unreleased]` is stamped on release.
- **Consumers pin immutable SemVer tags**, never floating branches.
- **Backwards compatibility:** minor releases are additive; existing public
  `v0.2.x` contracts remain valid unless a documented deprecation ships in
  the release notes and `CHANGELOG.md`.

| Wave | Engine Tag | Blueprints Delivered | Deliverable |
| --- | --- | --- | --- |
| **Baseline** | `v0.2.0` → `v0.2.1` | Pre-blueprint baseline | Generic ELT engine, public MIT release, standalone devcontainer. |
| **Wave 2: Composable Core & Configuration** | **`v0.3.0`** | **`002`**, **`003`** | `Database`/`TableSet`/`Table`, `Step`/`Workflow` runner, live mirror pruning + `CorrectionSet`, `GoogleOAuth`/Sheets adapters, `PipelineLock`, local dev CoW, `SiteConfig`/`StepConfig`/`ConfigStore`, `StepCache`, `.describe()`, CLI. |
| **Wave 3: Built-In Web Dashboard** | **`v0.4.0`** | **`004`** | Dependency governance, Markdown/Mermaid renderer, vendored assets, dashboard server, `DEV`/`PROD` switcher, 4 standard tabs, `DashboardTab` API. |
| **Wave 4: Ephemeral Runner Primitives** | **`v0.5.0`** | **`005`** | Directional `remote_subdir` `CloudFolder`s, new-media export, index-only media hashes, ephemeral `StepCache`/keep-set pruning, `--summary-out`. |

## 7. High-Level Implementation Roadmap

Work executes in waves, with one independently mergeable issue per coherent
package (or documented issue split), gated by `make lint`, `make mypy`,
`make test` (zero skips), and `make coverage-gate` (≥ 80%).

### Wave 2 (`v0.3.0`) — `002` + `003`

1. **Safety & storage primitives:** `PipelineLock` + `PipelineLockedError`,
   `LocalReleaseAdapter` dev copy-on-write sandbox, `RawStore` live mirror
   pruning + `EmptyLiveSourceError` + quarantine cleanup, `CorrectionSet`.
2. **Google authentication & Sheets adapters:** stdlib `GoogleOAuth`,
   `GoogleSheetsWorkbook` (`values:batchGet` → `ref_data.json`), `BundledJSON`,
   `GoogleSheetTab` outbound writer with dev preview mode.
3. **Core composition & configuration (tag `v0.3.0`):** `Database`/`TableSet`/
   `Table`, `LocalFile`/`LocalDir`, `SiteConfig`/`ConfigField`/`StepConfig`/
   `ConfigStore`, `StepCache`, `Step`/`Workflow` + `WorkflowRunner`, built-in
   step constructors, CLI (`run`, `config`, `describe`), `.describe()`,
   log-code registry and generic doc/skill reconciliation.

### Wave 3 (`v0.4.0`) — `004`

1. **Dependency governance & assets:** two-tier import guard, `markdown-it-py`
   + Mermaid fence renderer, SHA-256-verified vendored assets, vendor script.
2. **Dashboard server & extension API (tag `v0.4.0`):** route table, security
   guards, branding, mode switcher, subprocess runner, `UIBlock` kit, four
   standard tabs, client `DashboardTab` registration.

### Wave 4 (`v0.5.0`) — `005`

1. **Directional sync & media export:** `remote_subdir` + `sync_type` on
   `CloudFolder`, `MediaReader.blob_hash`, `export_new_dir` on media
   backfill.
2. **Ephemeral runner support (tag `v0.5.0`):** `--ephemeral-outputs`,
   `.keep_manifest.json` keep-set pruning, `--summary-out` Markdown summary.

Each wave's issues are raised only after its blueprints are reviewed and
signed off. Blueprints are binding: if implementation reveals drift, halt
and ask the operator rather than silently diverging.
