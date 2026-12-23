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
                                           [--upstream PATH]

--check regenerates into a temp dir and diffs against the generated tree
(non-zero exit on any difference). Because the generated tree is gitignored,
a fresh checkout has nothing to diff: in that case --check still validates
the canonical library (upstream resolution, requires graph, structure) and
exits 0; whenever a generated tree exists, drift fails.

--upstream PATH points at another repo's ai-tools/skills dir: generic
skills resolve from there (single home), project-scoped skills always
resolve locally, and a local generic skill shadowing an upstream id is
a loud error (delete the local copy). A missing upstream dir falls back
to local-only with a warning (standalone CI); unknown `requires:` ids
then warn instead of failing — the full strict run happens pre-PR where
the sibling checkout exists.
"""

import argparse
import hashlib
import os
import re
import stat
import sys
from pathlib import Path

CANONICAL_SUBDIR = Path("ai-tools/skills")
UPSTREAM_FILE = Path("ai-tools/upstream.txt")
GENERATED_SUBDIR = Path(".opencode/skills")
FRAGMENTS_DIRNAME = "_shared"
SKILL_FILENAME = "SKILL.md"
CONTEXT_CANONICAL = Path("ai-tools/agent-initial-context.md")
CONTEXT_GENERATED = Path("AGENTS.md")

HEADER_TEMPLATE = (
    "<!-- GENERATED — do not edit. "
    "Source: {source}. "
    "Edit the canonical file, then re-run: "
    "make sync -->\n"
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


def read_skill_scope(skill_file):
    """Frontmatter scope (generic|project); validated fully in read_skill_meta."""
    text = skill_file.read_text(encoding="utf-8")
    match = FRONTMATTER_RE.match(text)
    if not match:
        return ""
    scope = SCOPE_RE.search(match.group(1))
    return scope.group(1) if scope else ""


def validate_canonical(canonical_dir):
    """Fail loudly on structural problems. Returns ordered skill dir names."""
    names, _by_id = _collect_merged([(canonical_dir, "local")], strict=True)
    return names


def _collect_merged(sources, strict):
    """Validate one or more canonical dirs as a single library.

    `sources` is [(dir, origin)] with origin "local"/"upstream". Returns
    (ordered skill names, {name: (skill_dir, origin)}). Duplicate ids
    across origins are always an error (single home); unknown `requires:`
    ids error when strict, warn otherwise (standalone fallback without
    the upstream).
    """
    by_id: dict[str, tuple[Path, str]] = {}
    order: list[str] = []
    for canonical_dir, origin in sources:
        if not canonical_dir.is_dir():
            raise SyncError(f"canonical dir missing: {canonical_dir}")
        skill_dirs = sorted(
            p
            for p in canonical_dir.iterdir()
            if p.is_dir() and not p.name.startswith(".") and p.name != FRAGMENTS_DIRNAME
        )
        if not skill_dirs and origin == "local":
            raise SyncError(f"no skills found in {canonical_dir}")
        for skill_dir in skill_dirs:
            skill_file = skill_dir / SKILL_FILENAME
            if not skill_file.is_file():
                raise SyncError(f"{skill_dir}: missing {SKILL_FILENAME}")
            name, _desc = read_skill_meta(skill_file)
            if origin == "upstream" and read_skill_scope(skill_file) != "generic":
                continue  # upstream project skills stay home; only generics travel
            if name in by_id:
                first_dir, first_origin = by_id[name]
                first_scope = read_skill_scope(first_dir / SKILL_FILENAME)
                this_scope = read_skill_scope(skill_file)
                local_shadows_upstream = (this_scope, origin) == (
                    "generic",
                    "local",
                ) and first_origin == "upstream"
                upstream_shadows_local = (first_scope, first_origin) == (
                    "generic",
                    "local",
                ) and origin == "upstream"
                if local_shadows_upstream or upstream_shadows_local:
                    local_copy = skill_dir if origin == "local" else first_dir
                    raise SyncError(
                        f"generic skill '{name}': {local_copy} shadows the upstream copy"
                        " — delete the local copy (single home)"
                    )
                raise SyncError(
                    f"duplicate skill name '{name}': {first_dir} ({first_origin})"
                    f" and {skill_dir} ({origin})"
                )
            by_id[name] = (skill_dir, origin)
            order.append(name)
            for md_file in sorted(skill_dir.rglob("*.md")):
                text = md_file.read_text(encoding="utf-8")
                for forbidden in FORBIDDEN_REFS:
                    if forbidden in text:
                        raise SyncError(
                            f"{md_file}: references forbidden path '{forbidden}' "
                            "(canonical must use ai-tools/skills/)"
                        )
    for name in order:
        skill_dir, _origin = by_id[name]
        skill_file = skill_dir / SKILL_FILENAME
        for dep in read_skill_requires(skill_file):
            if not SLUG_RE.match(dep):
                raise SyncError(
                    f"{skill_file}: requires '{dep}' invalid (lowercase letters, digits, dashes)"
                )
            if dep not in by_id:
                message = f"{skill_file}: requires unknown skill '{dep}'"
                if strict:
                    raise SyncError(message)
                print(f"skills-sync WARNING: {message} (upstream unavailable)", file=sys.stderr)
    dirnames = sorted(skill_dir.name for skill_dir, _origin in by_id.values())
    return dirnames, by_id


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


def resolve_library(local_dir, upstream_dir):
    """Map skill id -> (source dir, origin tag) for sync/check.

    Project skills always resolve locally; generic skills resolve
    upstream when available. Returns (mapping, strict): strict is False
    only in the standalone fallback (upstream requested but missing),
    where unknown `requires:` ids warn instead of failing.
    """
    if upstream_dir is None:
        _names, by_id = _collect_merged([(local_dir, "local")], strict=True)
        return {name: (skill_dir, "") for name, (skill_dir, _o) in by_id.items()}, True
    upstream_path = Path(upstream_dir)
    if not upstream_path.is_dir():
        print(
            f"skills-sync WARNING: upstream missing: {upstream_path} — syncing local skills only",
            file=sys.stderr,
        )
        _names, by_id = _collect_merged([(local_dir, "local")], strict=False)
        return {name: (skill_dir, "") for name, (skill_dir, _o) in by_id.items()}, False
    _names, by_id = _collect_merged(
        [(upstream_path, "upstream"), (local_dir, "local")], strict=True
    )
    resolved = {
        name: (skill_dir, "upstream" if origin == "upstream" else "")
        for name, (skill_dir, origin) in by_id.items()
    }
    return resolved, True


def sync_merged(resolved, generated_dir, root):
    """Wipe and rebuild the generated tree from a resolved library."""
    if generated_dir.exists():
        rmtree(generated_dir)
    generated_dir.mkdir(parents=True)
    for name in sorted(resolved):
        skill_dir, origin = resolved[name]
        out_name = skill_dir.name
        for source in sorted(iter_files(skill_dir)):
            if origin:
                rel = os.path.relpath(source, root)
                rel_source = f"{rel} ({origin})"
            else:
                rel_source = source.relative_to(root).as_posix()
            dest = generated_dir / out_name / source.relative_to(skill_dir)
            emit_file(source, dest, rel_source)
    return sorted(skill_dir.name for skill_dir, _o in resolved.values())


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


def collect_projects(canonical_dir, extra_dirs=()):
    """Configured project names across the library (for the pick-from-list
    fallback). Lenient: reads raw frontmatter, skips unparseable files."""
    names = set()
    for search_dir in (canonical_dir, *extra_dirs):
        if not search_dir.is_dir():
            continue
        for skill_dir in sorted(search_dir.iterdir()):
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


def collect_technologies(canonical_dir, extra_dirs=()):
    """Technology slugs declared across the library (for stack-filtered
    views and the future per-tech export). Lenient like collect_projects."""
    names = set()
    for search_dir in (canonical_dir, *extra_dirs):
        if not search_dir.is_dir():
            continue
        for skill_dir in sorted(search_dir.iterdir()):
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
    resolved, _strict = resolve_library(canonical_dir, None)
    root = canonical_dir.parent.parent
    return check_merged(resolved, generated_dir, root)


def check_merged(resolved, generated_dir, root):
    if not generated_dir.is_dir():
        # Fresh checkout: generated tree is gitignored, so canonical validation
        # (already done by resolve_library) is the read-only check available.
        return []
    tmp_base = os.environ.get("TMPDIR", "/tmp")  # noqa: S108 - TMPDIR-overridable fallback
    scratch = Path(tmp_base) / "opencode-skills-check"
    if scratch.exists():
        rmtree(scratch)
    scratch.mkdir(parents=True)
    try:
        sync_merged(resolved, scratch / "skills", root)
        if dir_hash(scratch / "skills") != dir_hash(generated_dir):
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
            return []  # fresh checkout: nothing generated yet to compare against
        if dest.read_text(encoding="utf-8") != CONTEXT_HEADER_TEMPLATE + text:
            return ["generated bootstrap differs from canonical (run sync)"]
    except OSError as exc:
        return [f"agent context check failed: {exc}"]
    return []


def default_upstream(root):
    """Repo-local upstream pointer (`ai-tools/upstream.txt`, if present).

    Lets bare `make sync` / boot scripts work without flags: the file holds
    the upstream skills dir relative to the repo root (one line, `#`
    comments and blanks ignored). Explicit `--upstream` always wins.
    """
    pointer = root / UPSTREAM_FILE
    if not pointer.is_file():
        return None
    for line in pointer.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            return line
    return None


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
    parser.add_argument(
        "--upstream",
        default=None,
        help="upstream skills dir (another repo's ai-tools/skills): generic skills "
        "resolve from there, project skills stay local",
    )
    args = parser.parse_args(argv)

    root = find_repo_root(args.root)
    canonical = root / CANONICAL_SUBDIR
    generated = root / GENERATED_SUBDIR
    upstream_arg = args.upstream or default_upstream(root)
    upstream = Path(upstream_arg) if upstream_arg else None
    if upstream is not None and not upstream.is_absolute():
        upstream = root / upstream
    extra = [upstream] if upstream and upstream.is_dir() else []

    if args.list_projects:
        for name in collect_projects(canonical, extra):
            print(name)
        return 0
    if args.list_technologies:
        for name in collect_technologies(canonical, extra):
            print(name)
        return 0

    try:
        if args.check:
            resolved, _strict = resolve_library(canonical, upstream)
            diffs = check_merged(resolved, generated, root)
            diffs += check_agent_context(root)
            if diffs:
                for line in diffs:
                    print(f"skills-check FAILED: {line}", file=sys.stderr)
                return 1
            print("skills-check OK: generated tree + bootstrap match canonical")
            return 0
        if upstream is None:
            names = sync_tree(canonical, generated)
        else:
            resolved, _strict = resolve_library(canonical, upstream)
            names = sync_merged(resolved, generated, root)
        print(f"synced {len(names)} skills -> {generated}")
        dest = sync_agent_context(root)
        print(f"synced bootstrap -> {dest}")
        return 0
    except SyncError as exc:
        print(f"skills-sync FAILED: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
