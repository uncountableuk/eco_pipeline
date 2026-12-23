#!/usr/bin/env python3
"""Tests for scripts/ai-tools/sync_skills.py.

Plain assert-based runner (no unittest/pytest dependency) so the suite runs
on minimal container Pythons. Exit 0 when all cases pass, 1 otherwise.

Usage:
    python3 scripts/ai-tools/tests/test_sync_skills.py
"""

import os
import stat
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sync_skills import (
    SyncError,
    check_agent_context,
    check_merged,
    check_tree,
    collect_projects,
    collect_technologies,
    resolve_library,
    rmtree,
    sync_agent_context,
    sync_merged,
    sync_tree,
    validate_canonical,
)

FRONTMATTER = (
    "---\nname: {name}\ndescription: {desc}\nscope: {scope}\n{project_line}---\n\n# {title}\n"
)
SCRATCH_BASE = Path("/tmp/opencode/sync-skills-tests")  # noqa: S108 - designated scratch root


def make_skill(
    canonical,
    dirname,
    name="demo",
    desc="Demo skill.",
    body="body\n",
    scope="project",
    project="demo",
    requires=None,
):
    skill_dir = canonical / dirname
    skill_dir.mkdir(parents=True, exist_ok=True)
    project_line = f"project: {project}\n" if scope == "project" else ""
    requires_line = "requires: {}\n".format(", ".join(requires)) if requires else ""
    (skill_dir / "SKILL.md").write_text(
        FRONTMATTER.format(name=name, desc=desc, title=name, scope=scope, project_line=project_line)
        + body,
        encoding="utf-8",
    )
    if requires_line:
        skill_file = skill_dir / "SKILL.md"
        skill_file.write_text(
            skill_file.read_text(encoding="utf-8").replace(
                f"scope: {scope}\n",
                f"scope: {scope}\n{requires_line}",
                1,
            ),
            encoding="utf-8",
        )
    return skill_dir


def fresh_env(case):
    case_dir = SCRATCH_BASE / case
    if case_dir.exists():
        rmtree(case_dir)
    canonical = case_dir / "ai-tools" / "skills"
    canonical.mkdir(parents=True)
    return case_dir, canonical, case_dir / ".opencode" / "skills"


def generated_bytes(generated):
    return {
        str(p.relative_to(generated)): p.read_bytes()
        for p in sorted(generated.rglob("*"))
        if p.is_file()
    }


def check_round_trip():
    _case, canonical, generated = fresh_env("round-trip")
    make_skill(canonical, "alpha")
    (canonical / "alpha" / "extra.md").write_text("extra\n", encoding="utf-8")
    assert sync_tree(canonical, generated) == ["alpha"]
    out = generated / "alpha" / "SKILL.md"
    assert out.is_file()
    text = out.read_text(encoding="utf-8")
    assert "GENERATED — do not edit" in text
    assert "ai-tools/skills/alpha/SKILL.md" in text
    assert (generated / "alpha" / "extra.md").is_file()


def check_idempotent():
    _case, canonical, generated = fresh_env("idempotent")
    make_skill(canonical, "alpha")
    sync_tree(canonical, generated)
    before = generated_bytes(generated)
    sync_tree(canonical, generated)
    assert generated_bytes(generated) == before


def check_read_only():
    _case, canonical, generated = fresh_env("read-only")
    make_skill(canonical, "alpha")
    sync_tree(canonical, generated)
    files = [p for p in generated.rglob("*") if p.is_file()]
    assert files, "expected generated files"
    for path in files:
        mode = stat.S_IMODE(os.stat(path).st_mode)
        assert mode == 0o444, f"{path} has mode {mode:o}"


def check_shared_excluded():
    _case, canonical, generated = fresh_env("shared")
    shared = canonical / "_shared"
    shared.mkdir()
    (shared / "contract.md").write_text("contract\n", encoding="utf-8")
    make_skill(canonical, "alpha")
    sync_tree(canonical, generated)
    assert not (generated / "_shared").exists()


def expect_sync_error(setup):
    _case, canonical, _generated = fresh_env(setup.__name__)
    setup(canonical)
    try:
        validate_canonical(canonical)
    except SyncError:
        return
    raise AssertionError(f"expected SyncError from {setup.__name__}")


def setup_no_frontmatter(canonical):
    skill_dir = canonical / "alpha"
    skill_dir.mkdir()
    (skill_dir / "SKILL.md").write_text("# No frontmatter\n", encoding="utf-8")


def setup_no_name(canonical):
    skill_dir = canonical / "alpha"
    skill_dir.mkdir()
    (skill_dir / "SKILL.md").write_text(
        "---\ndescription: Only a description.\n---\n\n# x\n",
        encoding="utf-8",
    )


def setup_duplicate(canonical):
    make_skill(canonical, "aaa", name="same")
    make_skill(canonical, "bbb", name="same")


def setup_forbidden_ref(canonical):
    make_skill(canonical, "alpha", body="see .opencode/skills/other\n")


def setup_no_scope(canonical):
    skill_dir = canonical / "alpha"
    skill_dir.mkdir()
    (skill_dir / "SKILL.md").write_text(
        "---\nname: alpha\ndescription: No scope.\n---\n\n# x\n",
        encoding="utf-8",
    )


def setup_bad_scope(canonical):
    make_skill(canonical, "alpha", scope="multiverse")


def setup_no_project(canonical):
    skill_dir = canonical / "alpha"
    skill_dir.mkdir()
    (skill_dir / "SKILL.md").write_text(
        "---\nname: alpha\ndescription: Scopeless project.\nscope: project\n---\n\n# x\n",
        encoding="utf-8",
    )


def setup_bad_project(canonical):
    make_skill(canonical, "alpha", project="Not_A-Project")


def setup_project_on_generic(canonical):
    skill_dir = canonical / "alpha"
    skill_dir.mkdir()
    (skill_dir / "SKILL.md").write_text(
        "---\nname: alpha\ndescription: Generic with project.\n"
        "scope: generic\nproject: demo\n---\n\n# x\n",
        encoding="utf-8",
    )


def check_failures():
    expect_sync_error(setup_no_frontmatter)
    expect_sync_error(setup_no_name)
    expect_sync_error(setup_duplicate)
    expect_sync_error(setup_forbidden_ref)
    expect_sync_error(setup_no_scope)
    expect_sync_error(setup_bad_scope)
    expect_sync_error(setup_no_project)
    expect_sync_error(setup_bad_project)
    expect_sync_error(setup_project_on_generic)
    expect_sync_error(setup_bad_technology)
    expect_sync_error(setup_bad_requires)
    expect_sync_error(setup_bad_requires_slug)


def check_check_mode():
    _case, canonical, generated = fresh_env("check-mode")
    make_skill(canonical, "alpha")
    # Fresh checkout (no generated tree): canonical validation only.
    assert check_tree(canonical, generated) == []
    sync_tree(canonical, generated)
    assert check_tree(canonical, generated) == []
    target = generated / "alpha" / "SKILL.md"
    target.chmod(0o644)
    target.write_text("tampered\n", encoding="utf-8")
    assert check_tree(canonical, generated) != []
    rmtree(generated)
    assert check_tree(canonical, generated) == []


def check_frontmatter_first():
    _case, canonical, generated = fresh_env("frontmatter-first")
    make_skill(canonical, "alpha")
    (canonical / "alpha" / "rule.md").write_text(
        "---\nid: rule-x\n---\n\nRule body.\n", encoding="utf-8"
    )
    sync_tree(canonical, generated)
    for path in (generated / "alpha" / "SKILL.md", generated / "alpha" / "rule.md"):
        lines = path.read_text(encoding="utf-8").splitlines()
        assert lines[0] == "---", path
        assert lines[1] != "<!-- GENERATED", path
        assert any(line.startswith("<!-- GENERATED") for line in lines), path


def check_list_projects():
    _case, canonical, _generated = fresh_env("list-projects")
    make_skill(canonical, "aaa", name="aaa-skill", project="alpha-proj")
    make_skill(canonical, "bbb", project="beta-proj")
    make_skill(canonical, "ggg", scope="generic")
    assert collect_projects(canonical) == ["alpha-proj", "beta-proj"]


def setup_bad_technology(canonical):
    skill_dir = canonical / "alpha"
    skill_dir.mkdir()
    (skill_dir / "SKILL.md").write_text(
        "---\nname: alpha\ndescription: Bad tech.\n"
        "scope: generic\ntechnology: Not_A_Tech\n---\n\n# x\n",
        encoding="utf-8",
    )


def setup_bad_requires(canonical):
    make_skill(canonical, "alpha", requires=["no-such-skill"])


def setup_bad_requires_slug(canonical):
    skill_dir = canonical / "alpha"
    skill_dir.mkdir()
    (skill_dir / "SKILL.md").write_text(
        "---\nname: alpha\ndescription: Bad dep.\n"
        "scope: generic\nrequires: Not_A_Skill\n---\n\n# x\n",
        encoding="utf-8",
    )


def check_requires():
    _case, canonical, generated = fresh_env("requires")
    make_skill(canonical, "base", name="base-skill")
    make_skill(canonical, "top", name="top-skill", requires=["base-skill"])
    assert validate_canonical(canonical) == ["base", "top"]
    assert sync_tree(canonical, generated) == ["base", "top"]


def check_list_technologies():
    _case, canonical, _generated = fresh_env("list-technologies")
    make_skill(canonical, "aaa")
    skill_file = canonical / "aaa" / "SKILL.md"
    skill_file.write_text(
        skill_file.read_text(encoding="utf-8").replace(
            "project: demo", "project: demo\ntechnology: wordpress"
        ),
        encoding="utf-8",
    )
    make_skill(canonical, "bbb", name="bbb-skill", project="other-proj")
    make_skill(canonical, "ggg", name="ggg-skill", scope="generic")
    assert collect_technologies(canonical) == ["wordpress"]
    # generic + technology (no project) is valid and collectable
    tech_only = canonical / "ggg" / "SKILL.md"
    tech_only.write_text(
        tech_only.read_text(encoding="utf-8").replace(
            "scope: generic", "scope: generic\ntechnology: node"
        ),
        encoding="utf-8",
    )
    assert validate_canonical(canonical) == ["aaa", "bbb", "ggg"]
    assert collect_technologies(canonical) == ["node", "wordpress"]


def check_context_round_trip():
    case_dir = SCRATCH_BASE / "context-round-trip"
    if case_dir.exists():
        rmtree(case_dir)
    src_dir = case_dir / "ai-tools"
    src_dir.mkdir(parents=True)
    (src_dir / "agent-initial-context.md").write_text("# Context\n\nBody.\n", encoding="utf-8")
    dest = sync_agent_context(case_dir)
    lines = dest.read_text(encoding="utf-8").splitlines()
    assert lines[0].startswith("<!-- GENERATED"), lines[0]
    assert "# Context\n\nBody.\n" in dest.read_text(encoding="utf-8")
    assert check_agent_context(case_dir) == []


def check_context_drift():
    case_dir = SCRATCH_BASE / "context-drift"
    if case_dir.exists():
        rmtree(case_dir)
    src_dir = case_dir / "ai-tools"
    src_dir.mkdir(parents=True)
    (src_dir / "agent-initial-context.md").write_text("# Context\n", encoding="utf-8")
    assert check_agent_context(case_dir) == []  # fresh checkout: dest not generated yet
    sync_agent_context(case_dir)
    assert check_agent_context(case_dir) == []
    dest = case_dir / "AGENTS.md"
    dest.chmod(0o644)
    dest.write_text("tampered\n", encoding="utf-8")
    assert check_agent_context(case_dir) != []
    dest.chmod(0o444)  # read-only dest must still re-sync (regression)
    sync_agent_context(case_dir)
    assert check_agent_context(case_dir) == []


def check_upstream_project_skills_stay_home():
    case_dir = SCRATCH_BASE / "upstream-project-stays"
    if case_dir.exists():
        rmtree(case_dir)
    local = case_dir / "local" / "ai-tools" / "skills"
    upstream = case_dir / "up" / "ai-tools" / "skills"
    local.mkdir(parents=True)
    upstream.mkdir(parents=True)
    make_skill(local, "changelog", name="changelog", scope="project", project="demo")
    make_skill(upstream, "changelog", name="changelog", scope="project", project="up")
    make_skill(upstream, "shared", name="shared", scope="generic", project="")
    resolved, strict = resolve_library(local, upstream)
    assert strict is True
    assert sorted(resolved) == ["changelog", "shared"]
    assert resolved["changelog"][0].parent.parent.parent == local.parent.parent


def test_upstream_pointer_file_used_when_flag_omitted():
    from sync_skills import default_upstream

    case_dir = SCRATCH_BASE / "upstream-pointer"
    if case_dir.exists():
        rmtree(case_dir)
    (case_dir / "ai-tools").mkdir(parents=True)
    assert default_upstream(case_dir) is None
    (case_dir / "ai-tools" / "upstream.txt").write_text(
        "# comment\n\n../eco_pipeline/ai-tools/skills\n", encoding="utf-8"
    )
    assert default_upstream(case_dir) == "../eco_pipeline/ai-tools/skills"


def check_upstream_prefers_upstream_generics():
    case_dir = SCRATCH_BASE / "upstream-resolve"
    if case_dir.exists():
        rmtree(case_dir)
    local = case_dir / "local" / "ai-tools" / "skills"
    upstream = case_dir / "up" / "ai-tools" / "skills"
    local.mkdir(parents=True)
    upstream.mkdir(parents=True)
    make_skill(local, "mine", name="mine", scope="project", project="demo")
    make_skill(upstream, "shared", name="shared", scope="generic", project="")
    generated = case_dir / ".opencode" / "skills"
    resolved, strict = resolve_library(local, upstream)
    assert strict is True
    assert sorted(resolved) == ["mine", "shared"]
    assert sync_merged(resolved, generated, case_dir) == ["mine", "shared"]
    shared_text = (generated / "shared" / "SKILL.md").read_text(encoding="utf-8")
    assert "(upstream)" in shared_text
    assert check_merged(resolved, generated, case_dir) == []


def check_upstream_shadow_is_loud():
    case_dir = SCRATCH_BASE / "upstream-shadow"
    if case_dir.exists():
        rmtree(case_dir)
    local = case_dir / "local" / "ai-tools" / "skills"
    upstream = case_dir / "up" / "ai-tools" / "skills"
    local.mkdir(parents=True)
    upstream.mkdir(parents=True)
    make_skill(local, "shared", name="shared", scope="generic", project="")
    make_skill(upstream, "shared", name="shared", scope="generic", project="")
    try:
        resolve_library(local, upstream)
    except SyncError as exc:
        assert "shadows the upstream copy" in str(exc)
    else:
        raise AssertionError("shadowing local generic must fail")


def check_upstream_missing_falls_back_with_warning():
    case_dir = SCRATCH_BASE / "upstream-missing"
    if case_dir.exists():
        rmtree(case_dir)
    local = case_dir / "local" / "ai-tools" / "skills"
    local.mkdir(parents=True)
    make_skill(local, "mine", name="mine", scope="project", project="demo", requires=["shared"])
    resolved, strict = resolve_library(local, case_dir / "nope")
    assert strict is False  # unknown requires warn, not fail
    assert sorted(resolved) == ["mine"]


CASES = [
    ("round-trip layout + header", check_round_trip),
    ("idempotent double run", check_idempotent),
    ("generated files read-only", check_read_only),
    ("_shared excluded", check_shared_excluded),
    ("validation failures", check_failures),
    ("check mode clean/dirty/fresh", check_check_mode),
    ("frontmatter stays first", check_frontmatter_first),
    ("list-projects", check_list_projects),
    ("requires refs", check_requires),
    ("list-technologies", check_list_technologies),
    ("context round-trip", check_context_round_trip),
    ("context drift", check_context_drift),
    ("upstream prefers upstream generics", check_upstream_prefers_upstream_generics),
    ("upstream shadow is loud", check_upstream_shadow_is_loud),
    ("upstream missing falls back", check_upstream_missing_falls_back_with_warning),
    ("upstream project skills stay home", check_upstream_project_skills_stay_home),
    ("upstream pointer file", test_upstream_pointer_file_used_when_flag_omitted),
]


def main():
    if SCRATCH_BASE.exists():
        rmtree(SCRATCH_BASE)
    SCRATCH_BASE.mkdir(parents=True)
    failures = 0
    for label, case in CASES:
        try:
            case()
        except Exception as exc:
            failures += 1
            print(f"FAIL {label}: {type(exc).__name__}: {exc}")
        else:
            print(f"PASS {label}")
    rmtree(SCRATCH_BASE)
    print(f"{len(CASES) - failures}/{len(CASES)} passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
