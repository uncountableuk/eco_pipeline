#!/usr/bin/env python3
"""One-way sync: canonical skill library -> generated OpenCode view.

Canonical source of truth:  ai-tools/skills/<skill-id>/SKILL.md
Generated harness view:      .opencode/skills/<skill-id>/SKILL.md  (DO NOT EDIT)

The generated tree is wiped and rebuilt on every run. Generated files carry
a DO-NOT-EDIT header and read-only (444) permission bits so mid-workflow
edits to the harness view fail visibly instead of being silently lost.
All real edits belong in ai-tools/skills/, followed by a re-run of this
script (no container rebuild needed for content changes).

Portability: stdlib-only, restricted to modules present in minimal
container Pythons (os/pathlib/hashlib/re/argparse/stat/sys/json).
No shutil / tempfile / unittest dependency.

Usage:
    python3 scripts/ai-tools/sync_skills.py [--check] [--root PATH]

--check regenerates into a temp dir and diffs against the committed
generated tree (non-zero exit on any difference).
"""

import argparse
import hashlib
import os
import re
import stat
import sys
from pathlib import Path

CANONICAL_SUBDIR = Path("ai-tools/skills")
GENERATED_SUBDIR = Path(".opencode/skills")
FRAGMENTS_DIRNAME = "_shared"
SKILL_FILENAME = "SKILL.md"
CONTEXT_CANONICAL = Path("ai-tools/agent-initial-context.md")
CONTEXT_GENERATED = Path("AGENTS.md")

HEADER_TEMPLATE = (
    "<!-- GENERATED — do not edit. "
    "Source: {source}. "
    "Edit the canonical file, then re-run: "
    "python3 scripts/ai-tools/sync_skills.py -->\n"
)

CONTEXT_HEADER_TEMPLATE = (
    "<!-- GENERATED — do not edit. "
    "Source: ai-tools/agent-initial-context.md. "
    "Edit the canonical file, then re-run: "
    "python3 scripts/ai-tools/sync_skills.py -->\n"
)

FRONTMATTER_RE = re.compile(r"\A---\n(.*?)\n---\n", re.DOTALL)
NAME_RE = re.compile(r"^name:\s*(.+?)\s*$", re.MULTILINE)
DESC_RE = re.compile(r"^description:\s*(.+?)\s*$", re.MULTILINE)
SCOPE_RE = re.compile(r"^scope:\s*(.+?)\s*$", re.MULTILINE)
PROJECT_RE = re.compile(r"^project:\s*(.+?)\s*$", re.MULTILINE)
TECHNOLOGY_RE = re.compile(r"^technology:\s*(.+?)\s*$", re.MULTILINE)
REQUIRES_RE = re.compile(r"^requires:\s*(.+?)\s*$", re.MULTILINE)
VALID_SCOPES = ("generic", "project")
SLUG_RE = re.compile(r"^[a-z0-9-]+$")
FORBIDDEN_REFS = (".github/skills", ".opencode/skills")


class SyncError(Exception):
    """Fatal sync validation failure."""


def find_repo_root(explicit=None):
    if explicit:
        return Path(explicit).resolve()
    # scripts/ai-tools/sync_skills.py -> repo root is two levels up.
    return Path(__file__).resolve().parents[2]


def rmtree(path):
    """shutil.rmtree equivalent for minimal stdlibs (bottom-up walk)."""
    for dirpath, dirnames, filenames in os.walk(path, topdown=False):
        for name in filenames:
            entry = Path(dirpath) / name
            if entry.is_symlink() or entry.is_file():
                entry.chmod(stat.S_IRUSR | stat.S_IWUSR)
                entry.unlink()
        for name in dirnames:
            sub = Path(dirpath) / name
            if sub.is_symlink():
                sub.unlink()
            else:
                sub.rmdir()
    Path(path).rmdir()


def read_skill_meta(skill_file):
    text = skill_file.read_text(encoding="utf-8")
    match = FRONTMATTER_RE.match(text)
    if not match:
        raise SyncError(f"{skill_file}: missing YAML frontmatter block")
    name = NAME_RE.search(match.group(1))
    desc = DESC_RE.search(match.group(1))
    if not name:
        raise SyncError(f"{skill_file}: frontmatter has no 'name:' field")
    if not desc:
        raise SyncError(f"{skill_file}: frontmatter has no 'description:' field")
    scope = SCOPE_RE.search(match.group(1))
    if not scope:
        raise SyncError(f"{skill_file}: frontmatter has no 'scope:' field (generic|project)")
    if scope.group(1) not in VALID_SCOPES:
        raise SyncError(f"{skill_file}: scope '{scope.group(1)}' invalid (generic|project)")
    project = PROJECT_RE.search(match.group(1))
    if scope.group(1) == "project":
        if not project:
            raise SyncError(
                f"{skill_file}: project-scoped skill has no 'project:' field "
                "(e.g. project: eco-pipeline)"
            )
        if not SLUG_RE.match(project.group(1)):
            raise SyncError(
                f"{skill_file}: project '{project.group(1)}' invalid "
                "(lowercase letters, digits, dashes)"
            )
    elif project:
        raise SyncError(f"{skill_file}: generic skill must not declare 'project:'")
    technology = TECHNOLOGY_RE.search(match.group(1))
    if technology and not SLUG_RE.match(technology.group(1)):
        raise SyncError(
            f"{skill_file}: technology '{technology.group(1)}' invalid "
            "(lowercase letters, digits, dashes)"
        )
    return name.group(1), desc.group(1)


def read_skill_requires(skill_file):
    """Optional `requires: [ids]` frontmatter (comma/space separated).

    Returns the declared dependency ids. Unknown ids fail in
    validate_canonical; cycles are allowed (contracts reference each
    other) — only existence is checked. Lenient: a missing file or a
    file without frontmatter yields [].
    """
    if not skill_file.is_file():
        return []
    text = skill_file.read_text(encoding="utf-8")
    match = FRONTMATTER_RE.match(text)
    if not match:
        return []
    found = REQUIRES_RE.search(match.group(1))
    if not found:
        return []
    return [part for part in re.split(r"[\s,]+", found.group(1).strip()) if part]


def validate_canonical(canonical_dir):
    """Fail loudly on structural problems. Returns ordered skill dir names."""
    if not canonical_dir.is_dir():
        raise SyncError(f"canonical dir missing: {canonical_dir}")
    skill_dirs = sorted(
        p
        for p in canonical_dir.iterdir()
        if p.is_dir() and not p.name.startswith(".") and p.name != FRAGMENTS_DIRNAME
    )
    if not skill_dirs:
        raise SyncError(f"no skills found in {canonical_dir}")
    seen_names = {}
    for skill_dir in skill_dirs:
        skill_file = skill_dir / SKILL_FILENAME
        if not skill_file.is_file():
            raise SyncError(f"{skill_dir}: missing {SKILL_FILENAME}")
        name, _desc = read_skill_meta(skill_file)
        if name in seen_names:
            raise SyncError(f"duplicate skill name '{name}': {seen_names[name]} and {skill_dir}")
        seen_names[name] = skill_dir
        for md_file in sorted(skill_dir.rglob("*.md")):
            text = md_file.read_text(encoding="utf-8")
            for forbidden in FORBIDDEN_REFS:
                if forbidden in text:
                    raise SyncError(
                        f"{md_file}: references forbidden path '{forbidden}' "
                        "(canonical must use ai-tools/skills/)"
                    )
    for skill_dir in skill_dirs:
        skill_file = skill_dir / SKILL_FILENAME
        for dep in read_skill_requires(skill_file):
            if not SLUG_RE.match(dep):
                raise SyncError(
                    f"{skill_file}: requires '{dep}' invalid (lowercase letters, digits, dashes)"
                )
            if dep not in seen_names:
                raise SyncError(f"{skill_file}: requires unknown skill '{dep}'")
    return [p.name for p in skill_dirs]


def emit_file(source_file, dest_file, rel_source):
    dest_file.parent.mkdir(parents=True, exist_ok=True)
    text = source_file.read_text(encoding="utf-8")
    if source_file.suffix == ".md":
        # Frontmatter must stay at byte zero for harness parsing: insert
        # the notice AFTER the closing ---, never before it.
        match = FRONTMATTER_RE.match(text)
        if match:
            text = (
                text[: match.end()]
                + HEADER_TEMPLATE.format(source=rel_source)
                + text[match.end() :]
            )
        else:
            text = HEADER_TEMPLATE.format(source=rel_source) + text
    dest_file.write_text(text, encoding="utf-8")
    dest_file.chmod(stat.S_IRUSR | stat.S_IRGRP | stat.S_IROTH)  # 444


def iter_files(tree_dir):
    for dirpath, _dirnames, filenames in os.walk(tree_dir):
        for name in filenames:
            yield Path(dirpath) / name


def sync_tree(canonical_dir, generated_dir):
    skill_names = validate_canonical(canonical_dir)
    if generated_dir.exists():
        rmtree(generated_dir)
    generated_dir.mkdir(parents=True)
    root = canonical_dir.parent.parent  # ai-tools/skills -> repo root
    for name in skill_names:
        for source in sorted(iter_files(canonical_dir / name)):
            rel_source = source.relative_to(root).as_posix()
            dest = generated_dir / name / source.relative_to(canonical_dir / name)
            emit_file(source, dest, rel_source)
    return skill_names


def collect_projects(canonical_dir):
    """Configured project names across the library (for the pick-from-list
    fallback). Lenient: reads raw frontmatter, skips unparseable files."""
    names = set()
    if not canonical_dir.is_dir():
        return []
    for skill_dir in sorted(canonical_dir.iterdir()):
        skill_file = skill_dir / SKILL_FILENAME
        if not skill_dir.is_dir() or not skill_file.is_file():
            continue
        text = skill_file.read_text(encoding="utf-8")
        match = FRONTMATTER_RE.match(text)
        if not match:
            continue
        project = PROJECT_RE.search(match.group(1))
        if project:
            names.add(project.group(1))
    return sorted(names)


def collect_technologies(canonical_dir):
    """Technology slugs declared across the library (for stack-filtered
    views and the future per-tech export). Lenient like collect_projects."""
    names = set()
    if not canonical_dir.is_dir():
        return []
    for skill_dir in sorted(canonical_dir.iterdir()):
        skill_file = skill_dir / SKILL_FILENAME
        if not skill_dir.is_dir() or not skill_file.is_file():
            continue
        text = skill_file.read_text(encoding="utf-8")
        match = FRONTMATTER_RE.match(text)
        if not match:
            continue
        technology = TECHNOLOGY_RE.search(match.group(1))
        if technology:
            names.add(technology.group(1))
    return sorted(names)


def dir_hash(tree_dir):
    digest = hashlib.sha256()
    for path in sorted(iter_files(tree_dir)):
        digest.update(path.relative_to(tree_dir).as_posix().encode())
        digest.update(path.read_bytes())
    return digest.hexdigest()


def check_tree(canonical_dir, generated_dir):
    tmp_root = os.environ.get("TMPDIR", "/tmp")  # noqa: S108 - env-overridable fallback
    scratch = Path(tmp_root) / "opencode-skills-check"
    if scratch.exists():
        rmtree(scratch)
    scratch.mkdir(parents=True)
    try:
        fresh = scratch / "skills"
        sync_tree(canonical_dir, fresh)
        if not generated_dir.is_dir():
            return [f"generated tree missing: {generated_dir}"]
        if dir_hash(fresh) != dir_hash(generated_dir):
            return ["generated tree differs from canonical (run sync)"]
    finally:
        if scratch.exists():
            rmtree(scratch)
    return []


def sync_agent_context(root):
    """Regenerate the harness bootstrap (AGENTS.md) from canonical source."""
    source = root / CONTEXT_CANONICAL
    dest = root / CONTEXT_GENERATED
    if not source.is_file():
        raise SyncError(f"agent context source missing: {source}")
    text = source.read_text(encoding="utf-8")
    if not text.strip():
        raise SyncError(f"agent context source empty: {source}")
    if dest.exists() and not os.access(dest, os.W_OK):
        dest.chmod(stat.S_IRUSR | stat.S_IWUSR)
    dest.write_text(CONTEXT_HEADER_TEMPLATE + text, encoding="utf-8")
    dest.chmod(stat.S_IRUSR | stat.S_IRGRP | stat.S_IROTH)  # 444
    return dest


def check_agent_context(root):
    source = root / CONTEXT_CANONICAL
    dest = root / CONTEXT_GENERATED
    try:
        if not source.is_file():
            return [f"agent context source missing: {source}"]
        text = source.read_text(encoding="utf-8")
        if not text.strip():
            return [f"agent context source empty: {source}"]
        if not dest.is_file():
            return [f"generated bootstrap missing: {dest} (run sync)"]
        if dest.read_text(encoding="utf-8") != CONTEXT_HEADER_TEMPLATE + text:
            return ["generated bootstrap differs from canonical (run sync)"]
    except OSError as exc:
        return [f"agent context check failed: {exc}"]
    return []


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check", action="store_true", help="verify generated tree matches canonical"
    )
    parser.add_argument(
        "--list-projects", action="store_true", help="print configured project names, one per line"
    )
    parser.add_argument(
        "--list-technologies",
        action="store_true",
        help="print declared technology slugs, one per line",
    )
    parser.add_argument(
        "--root", default=None, help="repo root (default: derived from script path)"
    )
    args = parser.parse_args(argv)

    root = find_repo_root(args.root)
    canonical = root / CANONICAL_SUBDIR
    generated = root / GENERATED_SUBDIR

    if args.list_projects:
        for name in collect_projects(canonical):
            print(name)
        return 0
    if args.list_technologies:
        for name in collect_technologies(canonical):
            print(name)
        return 0

    try:
        if args.check:
            diffs = check_tree(canonical, generated)
            diffs += check_agent_context(root)
            if diffs:
                for line in diffs:
                    print(f"skills-check FAILED: {line}", file=sys.stderr)
                return 1
            print("skills-check OK: generated tree + bootstrap match canonical")
            return 0
        names = sync_tree(canonical, generated)
        print(f"synced {len(names)} skills -> {generated}")
        dest = sync_agent_context(root)
        print(f"synced bootstrap -> {dest}")
        return 0
    except SyncError as exc:
        print(f"skills-sync FAILED: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
