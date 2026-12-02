"""Command-line entry point: `dolphinscheduler-mcp` (stdio by default)."""

from __future__ import annotations

import argparse
import logging
import sys

from . import __version__
from .config import Settings, normalize_api_url


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="dolphinscheduler-mcp",
        description="MCP server for Apache DolphinScheduler 3.4.x. "
        "Connection settings come from environment variables (DS_API_URL, DS_TOKEN, ...).",
    )
    parser.add_argument(
        "--transport",
        choices=["stdio", "streamable-http", "sse"],
        default="stdio",
        help="stdio (default, for Claude Code / Codex launching the process) or streamable-http (remote).",
    )
    parser.add_argument("--host", default="127.0.0.1", help="Bind address for HTTP transports.")
    parser.add_argument("--port", type=int, default=8000, help="Port for HTTP transports.")
    parser.add_argument("--api-url", help="Overrides DS_API_URL.")
    parser.add_argument("--read-only", action="store_true", help="Only register read tools (same as DS_READ_ONLY=true).")
    parser.add_argument("--log-level", default="WARNING", help="Logging level (logs go to stderr).")
    parser.add_argument("--check", action="store_true", help="Verify the connection and credentials, then exit.")
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)
    # stdout is the MCP channel for stdio; all logging must go to stderr.
    logging.basicConfig(stream=sys.stderr, level=args.log_level.upper(), format="%(levelname)s %(name)s: %(message)s")

    try:
        settings = Settings.from_env().with_overrides(
            api_url=normalize_api_url(args.api_url) if args.api_url else None,
            read_only=True if args.read_only else None,
        )
    except ValueError as exc:
        print(f"dolphinscheduler-mcp: configuration error: {exc}", file=sys.stderr)
        sys.exit(2)

    if args.check:
        sys.exit(_check(settings))

    from .server import create_server

    server = create_server(settings)
    logging.getLogger(__name__).info(
        "Starting DolphinScheduler MCP server (%s) for %s, auth: %s, read_only=%s",
        args.transport, settings.api_url, settings.describe_auth(), settings.read_only,
    )
    if args.transport == "stdio":
        server.run("stdio")
    else:
        _run_http(server, args.transport, args.host, args.port)


def _run_http(server, transport: str, host: str, port: int) -> None:
    from .compat import MCP_SDK_MAJOR

    if MCP_SDK_MAJOR >= 2:
        server.run(transport, host=host, port=port)
    else:  # mcp 1.x keeps host/port in settings
        server.settings.host = host
        server.settings.port = port
        server.run(transport)


def _check(settings: Settings) -> int:
    import asyncio

    from .client import DolphinSchedulerClient, DolphinSchedulerError

    async def run() -> int:
        client = DolphinSchedulerClient(settings)
        try:
            user = await client.get("users/get-user-info") or {}
            projects = await client.get("projects/list") or []
        except DolphinSchedulerError as exc:
            print(f"FAILED: {exc}", file=sys.stderr)
            return 1
        finally:
            await client.aclose()
        print(f"OK: connected to {settings.api_url}")
        print(f"    user: {user.get('userName')} ({user.get('userType')}), auth: {settings.describe_auth()}")
        print(f"    projects visible: {len(projects)}")
        print(f"    read-only mode: {settings.read_only}")
        return 0

    return asyncio.run(run())


if __name__ == "__main__":
    main()
