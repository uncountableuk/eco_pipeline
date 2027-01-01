"""Unified CLI for running workflows, managing config, and describing topology."""

from __future__ import annotations

import argparse
import importlib
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from eco_pipeline.config import ConfigError, resolve_config_value
from eco_pipeline.dashboard.registry import (
    DashboardApp,
    call_factory,
    select_pipeline_id,
)
from eco_pipeline.pipeline import Pipeline
from eco_pipeline.rawstore import SystemClock
from eco_pipeline.workflow import WorkflowError


def _load_app_factory(spec: str) -> Any:
    if ":" not in spec:
        raise ValueError(f"--app must be pkg.mod:factory, got {spec!r}")
    module_name, attr_path = spec.split(":", 1)
    module = importlib.import_module(module_name)
    target: Any = module
    for attr in attr_path.split("."):
        target = getattr(target, attr)
    return target


def _build_pipeline(
    app: str,
    data_root: str | Path,
    dev_mode: bool,
    pipeline_id: str | None = None,
) -> Any:
    """Build the selected Pipeline from an app factory (shared CLI/test helper)."""
    factory = _load_app_factory(app)
    result = call_factory(factory, data_root, dev_mode)
    if isinstance(result, DashboardApp):
        dashboard_app = result.bind_cli_context(data_root, dev_mode)
        selected = select_pipeline_id(dashboard_app, pipeline_id)
        return dashboard_app.resolve_pipeline(selected, dev_mode=dev_mode, data_root=data_root)
    if isinstance(result, Pipeline):
        if pipeline_id not in (None, "default"):
            raise ValueError(
                "legacy single-Pipeline --app has no pipeline registry;"
                f" unknown --pipeline {pipeline_id!r}"
            )
        return result
    return result


def _parse_set_values(raw_groups: Sequence[Sequence[str]] | None) -> dict[str, str]:
    overrides: dict[str, str] = {}
    for group in raw_groups or ():
        for item in group:
            if "=" not in item:
                raise ConfigError(f"--set expects [step.]key=value, got {item!r}")
            key, value = item.split("=", 1)
            if not key:
                raise ConfigError(f"--set expects [step.]key=value, got {item!r}")
            overrides[key] = value
    return overrides


def _format_value(value: Any) -> str:
    if isinstance(value, tuple):
        return ",".join(str(item) for item in value)
    if isinstance(value, bool):
        return "true" if value else "false"
    if value is None:
        return "None"
    return str(value)


def _config_show_table(pipeline: Any, workflow: str | None) -> str:
    steps = pipeline._scope_steps(workflow)
    stored = pipeline._store().raw_values()
    clock = pipeline._clock or SystemClock()
    lines = [
        "| Step | Key | Type | Code default | Saved local value | Effective value |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    seen_pairs: set[tuple[str, str]] = set()
    for step in steps:
        for key, field_spec in step.config.items():
            pair = (step.name, key)
            seen_pairs.add(pair)
            default_text = _format_value(field_spec.default)
            saved_text = _format_value(stored[pair]) if pair in stored else "-"
            effective = resolve_config_value(field_spec, field_spec.default, clock=clock)
            if pair in stored:
                effective = resolve_config_value(field_spec, stored[pair], clock=clock)
            display_key = f"{key} *" if field_spec.required else key
            lines.append(
                f"| {step.name} | {display_key} | {field_spec.type} | {default_text} |"
                f" {saved_text} | {_format_value(effective)} |"
            )
    for (step_name, key), raw_value in sorted(stored.items()):
        if (step_name, key) in seen_pairs:
            continue
        lines.append(f"| {step_name} | {key} | - | - | {_format_value(raw_value)} | (stale) |")
    return "\n".join(lines)


def _add_mode_flags(parser: argparse.ArgumentParser, *, dest: str, default: bool | None) -> None:
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--dev", dest=dest, action="store_true", default=default)
    group.add_argument("--prod", dest=dest, action="store_false", default=default)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="eco_pipeline.cli")
    parser.add_argument("--app", required=True, help="application factory pkg.mod:factory")
    parser.add_argument(
        "--pipeline",
        default=None,
        help="registered pipeline id (required for multi-pipeline DashboardApp factories)",
    )
    parser.add_argument("--data-root", default=".", help="pipeline data root")
    _add_mode_flags(parser, dest="dev_mode", default=False)
    subparsers = parser.add_subparsers(dest="command", required=True)

    run_parser = subparsers.add_parser("run", help="execute a workflow")
    run_parser.add_argument("workflow")
    run_parser.add_argument(
        "--set",
        dest="sets",
        action="append",
        nargs="+",
        default=[],
        metavar="[STEP.]KEY=VALUE",
    )
    run_parser.add_argument("--no-cache", action="store_true")
    run_parser.add_argument("--ephemeral-outputs", action="store_true")
    run_parser.add_argument("--strict-quarantine", action="store_true")
    run_parser.add_argument("--summary-out")
    _add_mode_flags(run_parser, dest="sub_mode", default=None)

    config_parser = subparsers.add_parser("config", help="inspect or change config")
    config_sub = config_parser.add_subparsers(dest="config_command", required=True)
    show_parser = config_sub.add_parser("show", help="show config schema and values")
    show_parser.add_argument("--workflow")
    _add_mode_flags(show_parser, dest="sub_mode", default=None)
    set_parser = config_sub.add_parser("set", help="persist config values")
    set_parser.add_argument("assignments", nargs="+", metavar="[STEP.]KEY=VALUE")
    _add_mode_flags(set_parser, dest="sub_mode", default=None)
    reset_parser = config_sub.add_parser("reset", help="clear persisted config values")
    reset_parser.add_argument("keys", nargs="*", metavar="[STEP.]KEY")
    reset_parser.add_argument("--all", action="store_true")
    _add_mode_flags(reset_parser, dest="sub_mode", default=None)

    describe_parser = subparsers.add_parser("describe", help="describe topology")
    describe_parser.add_argument("workflow", nargs="?")
    _add_mode_flags(describe_parser, dest="sub_mode", default=None)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    dev_mode = args.dev_mode
    sub_mode = getattr(args, "sub_mode", None)
    if sub_mode is not None:
        dev_mode = bool(sub_mode)
    try:
        pipeline = _build_pipeline(args.app, args.data_root, dev_mode, args.pipeline)
        if not isinstance(pipeline, Pipeline):
            raise TypeError(
                f"--app factory must return Pipeline or DashboardApp, got {type(pipeline).__name__}"
            )
        if args.command == "run":
            overrides = _parse_set_values(args.sets)
            pipeline.run_workflow(
                args.workflow,
                overrides=overrides,
                no_cache=args.no_cache,
                ephemeral_outputs=args.ephemeral_outputs,
                strict_quarantine=args.strict_quarantine,
                summary_out=args.summary_out,
            )
            return 0
        if args.command == "config":
            if args.config_command == "show":
                print(_config_show_table(pipeline, args.workflow))
                return 0
            if args.config_command == "set":
                overrides = _parse_set_values([args.assignments])
                pipeline.set_config(overrides)
                return 0
            if args.config_command == "reset":
                if not args.all and not args.keys:
                    raise ConfigError("config reset needs keys or --all")
                pipeline.reset_config(*args.keys, all=args.all)
                return 0
            return 1
        if args.command == "describe":
            if args.workflow:
                print(pipeline.workflow(args.workflow).describe(dev_mode=dev_mode))
            else:
                print(pipeline.describe(dev_mode=dev_mode))
            return 0
    except (ConfigError, WorkflowError, ValueError, RuntimeError, TypeError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 1


if __name__ == "__main__":
    sys.exit(main())


__all__ = ["build_parser", "main"]
