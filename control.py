#!/usr/bin/env python3
"""Watch the local Codex request gate and manage its panel controls."""

import argparse
import asyncio
import json
import os
from pathlib import Path
import stat
import sys

import aiohttp

from cfs_display import print_status, terminal_text
from cfs_watch import interactive_terminal, refresh_interval, watch_status


async def command(runtime_dir: Path, action: str, *, sessions: list[str] | None = None,
                  payload: dict | None = None) -> dict:
    if action not in {"status", "pause", "resume", "resume-session-panel"}:
        raise ValueError("Unknown gateway operation")
    if action == "resume" and not sessions:
        raise ValueError("Select a session to resume.")
    info = runtime_dir.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError("Select a private runtime directory.")
    info = (runtime_dir / "control.sock").lstat()
    if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.getuid():
        raise ValueError("Check the control socket owner and file type.")
    connector = aiohttp.UnixConnector(path=str(runtime_dir / "control.sock"))
    async with aiohttp.ClientSession(
        connector=connector, timeout=aiohttp.ClientTimeout(total=5), trust_env=False
    ) as client:
        method = "GET" if action == "status" else "POST"
        if sessions is not None:
            payload = {"sessions": sessions}
        route = "resume-sessions" if action == "resume" and sessions is not None else action
        async with client.request(method, f"http://localhost/{route}", json=payload,
                                  allow_redirects=False) as response:
            if route == "resume-session-panel" and response.status == 409:
                return {"conflict": True}
            if response.status in (400, 409):
                error = await response.json()
                if isinstance(error, dict) and isinstance(error.get("error"), str):
                    raise ValueError(error["error"])
                raise ValueError("Invalid control request")
            response.raise_for_status()
            if response.status != 200:
                raise RuntimeError("Unexpected control response")
            result = await response.json()
            if not isinstance(result, dict) or result.get("service") != "cfs":
                raise RuntimeError("Unexpected control service identity")
            return result


def main(argv=None):
    parser = argparse.ArgumentParser(prog="cfs", description=__doc__, allow_abbrev=False)
    parser.add_argument("--runtime-dir", type=Path, default=Path.home() / ".local/state/cfs")
    parser.add_argument("--json", action="store_true", help="print machine-readable status")
    detail = parser.add_mutually_exclusive_group()
    detail.add_argument("--brief", action="store_true", help="show counts without session IDs")
    detail.add_argument("--full", action="store_true", help="expand all groups and show buffer usage")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--watch", "-w", nargs="?", const=1.0, type=refresh_interval,
                      metavar="SECONDS", help="refresh in an interactive terminal")
    mode.add_argument("--once", action="store_true", help="print one snapshot")
    mode.add_argument("--pause", action="store_true", help="halt new generation requests")
    mode.add_argument("--allow", nargs="+", metavar="UUID", help="replace the set of permitted sessions")
    args = parser.parse_args(argv)
    runtime_dir = args.runtime_dir.expanduser()
    if args.watch and (args.json or not interactive_terminal()):
        parser.error("--watch requires an interactive terminal and text output")
    if args.json and args.full:
        parser.error("--json already includes all fields")
    if args.watch or (interactive_terminal() and not (args.once or args.json or args.pause or args.allow)):
        async def fetch_status():
            return await command(runtime_dir, "status")

        async def pause():
            return await command(runtime_dir, "pause")

        async def resume_panel(session_id, gateway_instance, resume_generation):
            return await command(runtime_dir, "resume-session-panel", payload={
                "session_id": session_id, "gateway_instance": gateway_instance,
                "resume_generation": resume_generation,
            })

        try:
            return asyncio.run(watch_status(fetch_status, interval=args.watch or 1.0,
                                            full=args.full, show_sessions=not args.brief,
                                            resume_panel=resume_panel, pause=pause))
        except KeyboardInterrupt:
            return 0
    try:
        action = "resume" if args.allow else "pause" if args.pause else "status"
        result = asyncio.run(command(runtime_dir, action, sessions=args.allow))
    except ValueError as exc:
        print(terminal_text(exc, one_line=True), file=sys.stderr)
        return 2
    except (OSError, aiohttp.ClientError, asyncio.TimeoutError, RuntimeError):
        print("Check that the gateway is running in the specified directory.", file=sys.stderr)
        return 1
    if args.json:
        if args.brief:
            result = {key: result[key] for key in ("active", "waiting", "current_limit", "admission_mode")}
        print(json.dumps(result, indent=2))
    else:
        print_status(result, full=args.full, show_sessions=not args.brief)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
