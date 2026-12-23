# Testing strategy (engine)

Part of the [ELT set](README.md). Reliability is engineered in via dependency injection
and invariant tests from Slice 1 — never by mocking internals or subprocess.

## Seams (all injected at `Pipeline` construction or use sites)

| Seam | Production | Test double |
|---|---|---|
| `SyncRunner` | real `rclone copy`/`delete` | local temp-dir copy |
| `ReleaseAdapterFactory` | per-`db_id` real adapters | maps each `db_id` to a temp file, records publish/abort events |
| `Clock` | system UTC | fixed/manual clock |
| `LiveSourceAdapter` / `MediaSourceAdapter` | HTTP clients | scripted bytes / errors (incl. placeholder bytes, 404s, 500/429s) |

## Slice verification matrix

- **Slice 1 (core tabular loop):** canonical-JSON/hash unit tests (incl. `hash_exclude`
  verbatim-stored/unhashed, unknown-name fails); `pk_rule` edge cases (composite, null,
  dup-in-member); merge-policy matrix (`first_version_wins` skips ballast, `latest_version_wins`
  overwrites across versions, `append_only` widens uniqueness + latest=max timestamp);
  streaming ingest (generator `load_records` + chunked `executemany`, never materialized);
  `RunLog` schema/line-buffering/retention + adversarial secret-redaction
  tests; trigger tests executing raw SQL against frozen triples (INSERT/UPDATE/DELETE all
  blocked); atomic-handoff fault injection (mid-transform exception ⇒ full rollback);
  normative load/idempotency sequences (frozen→live→update→ballast) with exact skip counts;
  quarantine-mode runs (bad rows land in `raw_quarantine` + `QUARANTINE_ROW`, valid rows proceed);
  consumable-predicate truth table; **rebuild-equivalence gold test** (complex lifecycle →
  canonical hash → wipe → replay → identical hash).
- **Slice 2 (evolution, parity, drift):** `<table>__new` additive-only swap
  (added columns copy over, dropped/altered refuse; `migration`+`transform`
  dual receipts); `FieldSpec` new types (`json` canonicalization, logical
  `fk` with topological build order + `on_orphan` fail/quarantine/drop);
  scoped upsert transform (version/pks, never deletes unmapped);
  parity comparator fixtures (null-vs-empty, float precision/coercion,
  missing keys, ignored metadata).
- **Slice 3 (media):** `transform()` with a network-forbidding media double (zero-IO proof);
  tiny `max_archive_bytes` forcing multi-archive rollover (sealed archives immutable;
  routed `serve`; rebuild re-attach without re-download); placeholder/blank/retry lifecycle;
  publish-ordering faults (archive-publish failure ⇒ main never re-published; main-publish
  failure ⇒ re-run finishes idempotently).
- **Slice 4 (folders, dev, freeze ceremony, log pruning):** path-escape attempts
  fail; dev/prod remote confusion fails before IO; dev seeding never writes
  prod; dev `delete_remote` targets dev only; `output/` excluded from
  exit-syncs until `publish_outputs()`; real-`rclone`-against-tempdirs smoke
  test (no credentials needed); `freeze_collapse` promotes the newest dated
  zip to the static package, removes superseded dated pulls, flips every
  `(table, version, branch)` frozen + writes a `kind='freeze'` receipt;
  unknown/already-frozen/never-staged versions fail loudly;
  `allow_partial` keeps the dated dir; `unfreeze` requires a reason;
  `delete_today_package` removes only today's pull; remote log pruning
  mirrors local retention and refuses unsynced trees.
- **Cross-slice:** multi-day live replay + `freeze_collapse` abort-on-gap (Day1 A,B → Day2
  B-updated+C → Day3 A-dropped); code-change-without-ingest transform updates + predicate
  holds; migration writes both receipts with predicate true immediately; 20k–50k-row
  full-replace scale benchmark (non-blocking).

## CI gates (from commit 1)

1. **Zero-dependency guard:** test suite runs in a stdlib-only venv (plus an AST import
   check over `src/`); 2. **log-code registry sync test** (every emitted engine code exists
   with the documented severity; `<PROJECT>_*` codes are the consumer's business); 3. **canary
   fixture**: tiny synthetic project — two tablesets (input + local-only output), one media
   archive, one fake remote — driven exclusively through the public `Pipeline` API, covering
   managed writes via `write_connection` + `record_managed_write` receipts and
   `__source_pk__`-dropping mappings (errors attributed by ordinal).

See also: `pipeline.md` (seams, stages) · `consumer-guide.md` (slice order).


## Composition, configuration and cache verification

- Unit suites cover `SiteConfig`/`ConfigField`/`StepConfig` coercions, secret
  rejection, ConfigStore dev/prod isolation and stale rows, StepCache salting
  and ephemeral output mode, Database/TableSet/Table compatibility and asset
  handles, Workflow six-phase behaviour (lock, prerequisites, deferred publish
  and `.wf-bak` rollback, strict quarantine, keep-manifest pruning, summary),
  media `max_age_days` propagation, `.describe()` snapshots and CLI commands.
- `make sync-check` runs read-only on fresh checkouts (canonical validation
  when the generated harness tree is absent; drift fails once it exists).
