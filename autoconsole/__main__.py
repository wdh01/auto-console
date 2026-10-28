from __future__ import annotations

import argparse
import asyncio
import contextlib
import signal
import sys
from pathlib import Path

from .config import AgentConfig, ServerConfig


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="autoconsole",
        description="GUI control plane for Prefect: deploy flows, run workers, sync code folders.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    serve = sub.add_parser("serve", help="run the control server + web GUI")
    serve.add_argument("--host", default=None, help="bind address (default 0.0.0.0)")
    serve.add_argument("--port", type=int, default=None, help="bind port (default 8787)")
    serve.add_argument("--token", default=None, help="shared token (generated if omitted)")
    serve.add_argument("--data-dir", default=None, help="where artifacts and token are stored")
    serve.add_argument("--log-level", default="info")
    serve.add_argument("--open", action="store_true", help="print the GUI url on start")

    agent = sub.add_parser("agent", help="run the worker-machine agent")
    agent.add_argument("--server", default=None, help="control server url")
    agent.add_argument("--token", default=None, help="shared token")
    agent.add_argument("--name", default=None, help="display name for this machine")
    agent.add_argument("--work-dir", default=None, help="root folder for synced projects")
    agent.add_argument("--pip-index-url", default=None, help="default pip index for install_deps")
    agent.add_argument("--prefect-api-url", default=None, help="PREFECT_API_URL for this machine")
    agent.add_argument("--prefect-api-key", default=None, help="PREFECT_API_KEY for this machine")
    agent.add_argument("--prefect-profile", default=None, help="PREFECT_PROFILE for this machine")
    agent.add_argument("--work-pool", default=None, help="default work pool name")
    agent.add_argument("--worker-type", default=None, choices=["process", "docker", "kubernetes"])
    agent.add_argument("--worker-limit", type=int, default=None)
    agent.add_argument(
        "--screen",
        dest="screen_enabled",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="allow the console to watch this machine's screen (default on)",
    )
    return parser


def _apply(value: object, target: object, attr: str) -> None:
    if value is not None:
        setattr(target, attr, value)


def run_server(args: argparse.Namespace) -> int:
    import uvicorn

    from .server.app import create_app

    config = ServerConfig().resolve()
    _apply(args.host, config, "host")
    _apply(args.port, config, "port")
    _apply(args.token, config, "token")
    _apply(args.data_dir, config, "data_dir")
    config.data_dir = Path(config.data_dir).expanduser().resolve()
    config.ensure_dirs()
    token = config.load_or_create_token()
    app = create_app(config)

    display_host = "127.0.0.1" if config.host in ("0.0.0.0", "::") else config.host
    print("")
    print("  AutoConsole control server")
    print(f"  GUI      : http://{display_host}:{config.port}/")
    print(f"  API docs : http://{display_host}:{config.port}/api/docs")
    print(f"  Token    : {token}")
    print(f"  Data dir : {config.data_dir}")
    print("")
    print("  On each worker machine:")
    print("    1. copy this whole folder (including runtime\\)")
    print("    2. put the server url and token into agent.conf")
    print(f"       server = http://<this-host>:{config.port}")
    print(f"       token  = {token}")
    print("    3. double click start_agent.bat")
    print("")
    uvicorn.run(app, host=config.host, port=config.port, log_level=args.log_level)
    return 0


def run_agent(args: argparse.Namespace) -> int:
    from .agent.connection import AgentClient

    config = AgentConfig().resolve()
    _apply(args.server, config, "server_url")
    _apply(args.token, config, "token")
    _apply(args.name, config, "name")
    _apply(args.work_dir, config, "work_dir")
    _apply(args.pip_index_url, config, "pip_index_url")
    _apply(args.prefect_api_url, config, "prefect_api_url")
    _apply(args.prefect_api_key, config, "prefect_api_key")
    _apply(args.prefect_profile, config, "prefect_profile")
    _apply(args.work_pool, config, "default_work_pool")
    _apply(args.worker_type, config, "default_worker_type")
    _apply(args.worker_limit, config, "default_worker_limit")
    _apply(args.screen_enabled, config, "screen_enabled")
    config.work_dir = Path(config.work_dir).expanduser().resolve()
    config.ensure_dirs()

    missing = [name for name, value in (("server", config.server_url), ("token", config.token)) if not value]
    if missing:
        print(f"error: missing required option(s): {', '.join(missing)}", file=sys.stderr)
        print(
            "hint: fill in 'server' and 'token' in agent.conf next to the launcher, "
            "or pass --server/--token on the command line.",
            file=sys.stderr,
        )
        return 2

    client = AgentClient(config)

    async def runner() -> None:
        loop = asyncio.get_running_loop()
        main_task = asyncio.current_task()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError, RuntimeError):
                loop.add_signal_handler(sig, lambda: main_task and main_task.cancel())
        try:
            await client.run()
        except asyncio.CancelledError:
            print("\n[autoconsole] shutting down", flush=True)

    print(f"[autoconsole] agent '{config.name}' -> {config.server_url}")
    print(f"[autoconsole] work dir {config.work_dir}")
    print(f"[autoconsole] prefect api {config.prefect_api_url or '(prefect default)'}")
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(runner())
    return 0


def _use_utf8_console() -> None:
    """Keep Prefect's UTF-8/emoji output readable in the default Windows console."""
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if callable(reconfigure):
            with contextlib.suppress(Exception):
                reconfigure(encoding="utf-8", errors="replace")


def main(argv: list[str] | None = None) -> int:
    _use_utf8_console()
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "serve":
        return run_server(args)
    if args.command == "agent":
        return run_agent(args)
    parser.print_help()
    return 2


if __name__ == "__main__":
    raise SystemExit(main())