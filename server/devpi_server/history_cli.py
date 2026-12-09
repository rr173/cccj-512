"""``devpi-history-compact`` command line interface.

Thin authenticated client for the server-side history compaction control
API (``/+history-compaction``).  The server process owns the compaction
engine, the live old-transaction protection and the disk reclamation; this
CLI only triggers a job and reports its status.

Examples
--------

Trigger compaction at serial ``S`` and wait for completion::

    devpi-history-compact start --url http://127.0.0.1:3141 \
        --user root --password "$ROOT_PW" --serial 12160 --wait

Query the current compaction state and the earliest serial readable by new
transactions::

    devpi-history-compact status --url http://127.0.0.1:3141 \
        --user root --password "$ROOT_PW"
"""

from __future__ import annotations

from typing import Any
import argparse
import base64
import getpass
import json
import os
import requests
import sys
import time


DEFAULT_URL = "http://127.0.0.1:3141"


class CliError(Exception):
    pass


def _env(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


def _auth_header(user: str, secret: str) -> tuple[str, str]:
    token = base64.b64encode(f"{user}:{secret}".encode("utf-8")).decode("ascii")
    return "Authorization", f"Basic {token}"


class HistoryCompactClient:
    def __init__(self, args: argparse.Namespace) -> None:
        self.url = (args.url or DEFAULT_URL).rstrip("/")
        self.user = args.user or _env("DEVPI_HISTORY_USER", "root")
        secret = (
            args.password
            or _env("DEVPI_HISTORY_PASSWORD")
            or args.token
            or _env("DEVPI_HISTORY_TOKEN")
        )
        if not secret:
            secret = getpass.getpass(f"Password/token for {self.user}@{self.url}: ")
        self.session = requests.Session()
        self.session.headers.update(dict([_auth_header(self.user, secret)]))
        self.session.headers["Accept"] = "application/json"
        self.timeout = (10.0, 60.0)

    def _request(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        try:
            response = self.session.request(
                method, f"{self.url}{path}", timeout=self.timeout, **kwargs
            )
        except requests.RequestException as exc:
            raise CliError(f"cannot reach {self.url}{path}: {exc}") from exc
        try:
            payload = response.json()
        except ValueError:
            payload = {}
        if response.status_code >= 400:
            message = payload.get("message") if isinstance(payload, dict) else None
            raise CliError(
                f"{method} {path} failed with HTTP {response.status_code}: "
                f"{message or response.text[:500]}"
            )
        if isinstance(payload, dict) and "result" in payload:
            return payload["result"]
        return payload if isinstance(payload, dict) else {"raw": payload}

    def status(self) -> dict[str, Any]:
        return self._request("GET", "/+history-compaction")

    def start(self, serial: int) -> dict[str, Any]:
        return self._request("POST", "/+history-compaction", json={"serial": serial})

    def wait(self, timeout: float, poll: float) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        last: dict[str, Any] = {}
        while time.monotonic() < deadline:
            last = self.status()
            phase = last.get("phase") or last.get("status")
            if phase == "completed":
                return last
            if phase == "failed":
                raise CliError(
                    f"history compaction failed: {last.get('error') or last.get('last_error')}"
                )
            time.sleep(poll)
        raise CliError(f"timed out after {timeout:.0f}s waiting for compaction")


def _print_json(value: Any) -> None:
    json.dump(value, sys.stdout, indent=2, sort_keys=True)
    sys.stdout.write("\n")


def _add_common_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--url",
        default=_env("DEVPI_HISTORY_URL", DEFAULT_URL),
        help="base URL of the devpi instance (default: %(default)s)",
    )
    parser.add_argument(
        "--user",
        default=_env("DEVPI_HISTORY_USER", "root"),
        help="administrator user (default: root or $DEVPI_HISTORY_USER)",
    )
    parser.add_argument(
        "--password",
        default=_env("DEVPI_HISTORY_PASSWORD"),
        help="password (or $DEVPI_HISTORY_PASSWORD)",
    )
    parser.add_argument(
        "--token",
        default=_env("DEVPI_HISTORY_TOKEN"),
        help="devpi login token (or $DEVPI_HISTORY_TOKEN)",
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="devpi-history-compact",
        description="Compact old KeyFS commit history on a running devpi server.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_start = sub.add_parser("start", help="start a history compaction")
    _add_common_options(p_start)
    p_start.add_argument(
        "--serial",
        "-S",
        required=True,
        type=int,
        help="existing committed serial S to compact up to",
    )
    p_start.add_argument(
        "--wait", action="store_true", help="block until the compaction completed"
    )
    p_start.add_argument("--timeout", type=float, default=600.0)
    p_start.add_argument("--poll", type=float, default=0.2)

    p_status = sub.add_parser("status", help="show compaction status")
    _add_common_options(p_status)
    p_status.add_argument("--watch", action="store_true")
    p_status.add_argument("--interval", type=float, default=1.0)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        client = HistoryCompactClient(args)
        if args.command == "status":
            if not args.watch:
                _print_json(client.status())
                return 0
            while True:
                status = client.status()
                _print_json(status)
                if status.get("phase") in ("completed", "failed"):
                    return 1 if status.get("phase") == "failed" else 0
                time.sleep(args.interval)
        job = client.start(args.serial)
        if args.wait:
            job = client.wait(args.timeout, args.poll)
        _print_json(job)
        if job.get("phase") == "failed":
            return 1
        return 0
    except CliError as exc:
        print(f"devpi-history-compact: error: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("\ninterrupted", file=sys.stderr)
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
