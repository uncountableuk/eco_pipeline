# ELT principles (engine)

Part of the [ELT set](README.md). Project-neutral rules every consumer inherits.

## Principles

1. **Stage raw, transform late.** Ingest writes source-faithful rows; interpretation lives in
   versioned client functions. Raw is never edited to fix meaning.
2. **Latest-only raw, free-form standard.** One row per `(table, version, source_pk)`;
   live updates overwrite in place, hash-gated (identical re-ingest = no-op). No history
   tables — replays from retained packages could never reconstruct them. Mapping output is
   unconstrained (1:1 rows, filtered subsets, fan-outs, aggregations): the old 1:1
   raw→standard rule is gone.
3. **Frozen means frozen.** Code + DB trigger. Post-freeze arrivals are rejected or skipped +
   counted, never applied. Unfreeze is explicit and audited.
4. **Idempotent ordered loads.** Versions process in registration order; a row known from any
   earlier version is ballast-skipped under the default `first_version_wins` merge policy
   (`latest_version_wins` / `append_only` are per-source opt-ins for other domains).
   Rebuild-from-blank is ordered package replay verified
   by logical state equivalence (canonical row hash), never byte-exact files.
5. **Batch-level provenance.** No per-row source pointers. Every mutating run writes a
   `batches(kind ∈ ingest|transform|migration|media)` row in its own transaction; overwritten PKs
   and changed fields go in the row's detail. No-op runs log to file only.
6. **Atomic handoff.** Raw upserts, standard writes and batch rows share one transaction in
   one database per run. The pipeline never observes a torn pair.
7. **Single writer.** One operator, one environment at a time — enforced by the
   OS-level `PipelineLock` (`<data_root>/.pipeline.lock`), with remote
   `SQLiteReleaseAdapter` optimistic concurrency guarding cross-machine writes.
8. **Fail loudly (with one audited escape hatch).** Violations raise and fail the run with
   stable machine-readable codes. Silent quarantine is banned; filtering, overrides and
   retirements live in versioned client mapping code (replays stay deterministic). The sole
   exception is opt-in `on_error="quarantine"` per data source: offending rows go to the
   audited `raw_quarantine` table with a `QUARANTINE_ROW` count, valid rows proceed —
   quarantine is a triage queue the AI inspects, never a silent drop.
9. **Ballast-only reuse (default policy).** Old keys reappearing in later packages are skipped,
   never merged — unless the source opts into `latest_version_wins` / `append_only`.
10. **Handle-based, declarative composition.** Steps receive explicit asset
    handles (`ReadTable`/`WriteTable`, `Path`, media/sheet handles, `StepConfig`,
    `SiteConfig`, `StepCache`) and are executed only through registered
    `Workflow`s. Configuration is code-registered `SiteConfig` plus per-machine
    `StepConfig`/`ConfigStore`; cache salting is automatic.

## Non-goals

Multi-writer concurrency; multi-project single-DB tenancy; real-time (non-batch) ingest;
non-SQLite backends. Live sources are batch-real-time only (dated pulls).

## Terminology

**Table** (standardised entity) · **Version** (client-owned opaque source lineage + frozen
state) · **Payload** (canonical source-faithful JSON) · **Package** (physical source unit
per version: one immutable file frozen, dated-pull directory live) · **System tables**
(`versions`, `batches` — engine-managed) · **Data tables** (`raw`, standard —
contract-managed).

## Dependency posture

Engine runtime is stdlib-only (no third-party imports in `src/`). The waiver path exists —
a consumer may prove an ORM/frame dependency earns its keep — but the decision is recorded
on that consumer's issue, never assumed. External transports (`rclone` binary) are invoked,
never reimplemented, behind injectable seams for tests.

See also: `pipeline.md` (how the principles are executed) · `raw-store.md` · `composition.md`.
