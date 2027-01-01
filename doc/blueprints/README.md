# Blueprints

Architecture blueprints for the `eco_pipeline` engine: broad principles
and synthesis of direction, not documentation for individual issues.

- **High-level ADRs.** A blueprint records a project-wide architecture
  decision. Issues and their comments are the low-level decision records
  for individual changes.
- **Naming:** `NNN-YYYY-MM-slug.ext` — zero-padded sequence shared by
  every file here, month of release, short snake_case summary.
- **Append-only for released documents.** Never edit or rename an
  implemented/informational blueprint. A revision is a new number stating
  `Supersedes NNN` / `Amends NNN`; the old file stays as the historic
  record. **DRAFT** blueprints may be modified at any time.
- **Status lifecycle:** every blueprint markdown document carries
  `**Status:** DRAFT | INFORMATIONAL | IMPLEMENTED | SUPERSEDED | WITHDRAWN`
  near the top. New blueprints start `DRAFT`; the implementing issue moves
  them to `IMPLEMENTED` with `**Implemented in:**` release tag, or
  `SUPERSEDED` with `**Superseded by:**`; `INFORMATIONAL` is for approved
  reference documents (e.g. state of the union); `WITHDRAWN` may be used
  before or after implementation.
- **Dependencies:** add `**Depends on:**` naming another blueprint when a
  blueprint relies on it being implemented first (include repository when
  cross-repo).
- **Binding guidance.** Issues may cite a blueprint as guiding
  principles; if work drifts from it, halt and ask the operator. When a
  solution has strategic gaps or competing binding approaches, propose a
  blueprint activity.
- **Standalone public record.** This repository is public. Every
  blueprint must read and make complete sense on its own to someone who
  knows nothing about any consumer project or its history. Use generic
  examples only; never include consumer-specific names, identifiers,
  domain schemas, data, credentials, or references.

Full lifecycle and writing rules: the generic `blueprints` skill
(`ai-tools/skills/blueprints/SKILL.md`). Start with
`001-2026-12-eco_pipeline_state_of_the_union.md` for the project history,
current state, locked decisions, and roadmap.
