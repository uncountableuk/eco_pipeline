"""CLI entrypoint: ``python3 -m eco_pipeline.dashboard --app pkg.mod:factory``."""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence

from eco_pipeline.cli import _load_app_factory
from eco_pipeline.dashboard.registry import load_dashboard_app
from eco_pipeline.dashboard.server import make_server


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="eco_pipeline.dashboard")
    parser.add_argument("--app", required=True, help="application factory pkg.mod:factory")
    parser.add_argument("--data-root", default=".", help="pipeline data root")
    parser.add_argument("--host", default="127.0.0.1", help="bind host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8050, help="bind port (default: 8050)")
    parser.add_argument(
        "--default-mode",
        choices=("dev", "prod"),
        default="dev",
        help="default mode for pipelines before a per-pipeline cookie is set",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    dev_mode = args.default_mode == "dev"
    try:
        factory = _load_app_factory(args.app)
        app = load_dashboard_app(factory, args.data_root, dev_mode)
        server = make_server(
            app,
            args.host,
            args.port,
            app_spec=args.app,
        )
    except (
        ImportError,
        AttributeError,
        ValueError,
        TypeError,
        RuntimeError,
        OSError,
    ) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    raw_host, port = server.server_address[0], server.server_address[1]
    host = raw_host.decode() if isinstance(raw_host, bytes) else str(raw_host)
    print(f"eco_pipeline dashboard listening on http://{host}:{port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())


__all__ = ["build_parser", "main"]
