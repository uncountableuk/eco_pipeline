---
name: session-protocol
description: How we talk while a skill runs — banner, asides, pause/resume/abort, options reminder. Included by every Workflow skill.
scope: generic
---

# Session protocol (how we talk while a skill runs)

Reference skill. Every Workflow includes this instead of copying it —
fix drift here, and every workflow inherits the fix.

- **Skill-driven output** always opens with `**[<skill-id> · Step N: <name>]**`
  so you know the skill is driving.
- **Agent asides** — when I interject outside the skill (repo guardrails,
  safety concerns, something drifting off-plan) — open with
  `**[agent aside]**` and never masquerade as a skill step.
- **Pause:** say `pause` at any time. I stop executing steps and switch to
  open discussion about the process. Say `resume` to continue from the same
  step, or `abort` to leave the skill entirely. Plain language works too —
  anything that reads as "stop, let's talk" counts as a pause.
- **Options reminder:** end every skill-driven message with a one-line pointer
  to the Options list below, so the operator always sees the available moves.
- **Operator is the developer.** Judgment calls — scope, issue splits,
  merges, what to work on next — rest with the operator; pushing and
  branch cleanup are the AI's standing orders (publish, keep updated,
  delete after merge — never force-push shared branches). The AI
  proposes (and records the decision on the issue) but never assumes:
  no merges, no new issues, no chaining into next steps unprompted. A future ecologist-driven mode (operator with no software
  knowledge, AI acting with automatic GitHub recording) is out of scope
  until its own issue lands — see the project profile.
