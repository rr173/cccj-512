"""``devpi-migrate`` command line interface for online index migration.

The CLI talks to the migration control API exposed by the *source*
devpi-server (``/+migrations``).  It never touches the source data directory
directly; the server process owns the migration worker and the hot routing
table.

Examples
--------

Start an online migration and wait until the source storage is removable::

    devpi-migrate start \\
        --source-url http://source:3141 \\
        --source-user root --source-password "$ROOT_PW" \\
        --source ops/base \\
        --target-url http://target:3142 \\
        --target-user ops --target-password "$TARGET_PW" \\
        --wait

Query status::

    devpi-migrate status --source-url http://source:3141 \
        --source-user root --source-password "$ROOT_PW" --id mig-xxxx

Trigger the cutover for a migration started with ``--no-auto-cutover``::

    devpi-migrate cutover ... --id mig-xxxx

Remove the source index's file storage after the job reports it removable::

    devpi-migrate remove-storage ... --id mig-xxxx
"""
from __future__ import annotations

from typing import Any
import argparse
import getpass
import json
import os
import requests
import sys
import time


DEFAULT_SOURCE_URL = "http://127.0.0.1:3141"


class CliError(Exception):
    pass


def _env(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


def _auth_header(user: str, secret: str) -> tuple[str, str]:
    import base64

    token = base64.b64encode(f"{user}:{secret}".encode()).decode("ascii")
    return "Authorization", f"Basic {token}"


class MigrationClient:
    def __init__(self, args: argparse.Namespace) -> None:
        self.source_url = (args.source_url or DEFAULT_SOURCE_URL).rstrip("/")
        self.source_user = args.source_user or _env("DEVPI_MIGRATE_SOURCE_USER", "root")
        secret = (
            args.source_password
            or _env("DEVPI_MIGRATE_SOURCE_PASSWORD")
            or args.source_token
            or _env("DEVPI_MIGRATE_SOURCE_TOKEN")
        )
        if not secret:
            secret = getpass.getpass(
                f"Password/token for source {self.source_user}@{self.source_url}: "
            )
        self.secret = secret
        self.session = requests.Session()
        self.session.headers.update(dict([_auth_header(self.source_user, secret)]))
        self.session.headers["Accept"] = "application/json"
        self.timeout = (10.0, 60.0)

    def _request(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        url = f"{self.source_url}{path}"
        try:
            response = self.session.request(
                method, url, timeout=self.timeout, **kwargs
            )
        except requests.RequestException as exc:
            raise CliError(f"cannot reach source {url}: {exc}") from exc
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
        return payload.get("result", payload) if isinstance(payload, dict) else payload

    def start(self, params: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/+migrations", json=params)

    def list(self) -> list[dict[str, Any]]:
        return self._request("GET", "/+migrations")

    def status(self, job_id: str) -> dict[str, Any]:
        return self._request("GET", f"/+migrations/{job_id}")

    def action(self, job_id: str, name: str) -> dict[str, Any]:
        return self._request("POST", f"/+migrations/{job_id}/{name}")

    def wait(self, job_id: str, timeout: float, poll: float) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        last: dict[str, Any] = {}
        while time.monotonic() < deadline:
            last = self.status(job_id)
            phase = last.get("phase")
            if phase == "ready" and last.get("source_storage_removable"):
                return last
            if phase in ("failed", "cancelled"):
                raise CliError(
                    f"migration {job_id} ended with phase {phase}: "
                    f"{last.get('last_error')}"
                )
            time.sleep(poll)
        raise CliError(f"timed out after {timeout:.0f}s waiting for {job_id}")


def _print_json(value: Any) -> None:
    json.dump(value, sys.stdout, indent=2, sort_keys=True)
    sys.stdout.write("\n")


def _add_source_auth_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--source-url",
        default=_env("DEVPI_MIGRATE_SOURCE_URL", DEFAULT_SOURCE_URL),
        help="base URL of the source devpi instance (default: %(default)s)",
    )
    parser.add_argument(
        "--source-user",
        default=_env("DEVPI_MIGRATE_SOURCE_USER", "root"),
        help="user with index_modify/root rights on the source index "
             "(default: root or $DEVPI_MIGRATE_SOURCE_USER)",
    )
    parser.add_argument(
        "--source-password",
        default=_env("DEVPI_MIGRATE_SOURCE_PASSWORD"),
        help="password for the source user (or $DEVPI_MIGRATE_SOURCE_PASSWORD)",
    )
    parser.add_argument(
        "--source-token",
        default=_env("DEVPI_MIGRATE_SOURCE_TOKEN"),
        help="devpi login token for the source user "
             "(or $DEVPI_MIGRATE_SOURCE_TOKEN)",
    )
    parser.add_argument("--id", help="migration id")


def _add_target_options(parser: argparse.ArgumentParser, *, required: bool) -> None:
    parser.add_argument(
        "--target-url",
        required=required,
        default=_env("DEVPI_MIGRATE_TARGET_URL"),
        help="base URL of the receiving devpi instance",
    )
    parser.add_argument(
        "--target-user",
        default=_env("DEVPI_MIGRATE_TARGET_USER"),
        help="account on the target with index create/upload rights "
             "(defaults to the source index user)",
    )
    parser.add_argument(
        "--target-password",
        default=_env("DEVPI_MIGRATE_TARGET_PASSWORD"),
        help="password for the target account "
             "(or $DEVPI_MIGRATE_TARGET_PASSWORD)",
    )
    parser.add_argument(
        "--target-token",
        default=_env("DEVPI_MIGRATE_TARGET_TOKEN"),
        help="devpi login token for the target account "
             "(or $DEVPI_MIGRATE_TARGET_TOKEN)",
    )
    parser.add_argument(
        "--landing-user",
        default=_env("DEVPI_MIGRATE_LANDING_USER"),
        help="target user that owns the landing index (default: --target-user)",
    )
    parser.add_argument(
        "--landing-index",
        default=_env("DEVPI_MIGRATE_LANDING_INDEX"),
        help="dedicated landing index name on the target; an auto-generated "
             "unique name is used when omitted so an existing target index "
             "with the same source name is never touched",
    )
    # compatibility alias
    parser.add_argument(
        "--target-index",
        dest="target_index_alias",
        default=None,
        help=argparse.SUPPRESS,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="devpi-migrate",
        description="Online migration of a single private devpi index to "
                    "another devpi instance.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_start = sub.add_parser("start", help="start an online index migration")
    _add_source_auth_options(p_start)
    _add_target_options(p_start, required=True)
    p_start.add_argument(
        "--source",
        required=True,
        help="source index as 'user/index' (the private base index to move)",
    )
    p_start.add_argument(
        "--no-auto-cutover",
        action="store_true",
        help="keep synchronizing until 'devpi-migrate cutover' is called",
    )
    p_start.add_argument(
        "--sync-interval", type=float, default=0.2,
        help="reconciliation interval in seconds (default: 0.2)",
    )
    p_start.add_argument("--wait", action="store_true",
                         help="block until the source storage is removable")
    p_start.add_argument("--timeout", type=float, default=600.0,
                         help="max seconds to wait with --wait (default: 600)")
    p_start.add_argument("--poll", type=float, default=0.2,
                         help="status poll interval in seconds")

    p_status = sub.add_parser("status", help="query migration status")
    _add_source_auth_options(p_status)
    p_status.add_argument("--watch", action="store_true",
                          help="continuously print status until terminal")
    p_status.add_argument("--interval", type=float, default=1.0)

    p_wait = sub.add_parser("wait", help="wait until source storage is removable")
    _add_source_auth_options(p_wait)
    p_wait.add_argument("--timeout", type=float, default=600.0)
    p_wait.add_argument("--poll", type=float, default=0.2)

    p_cut = sub.add_parser("cutover", help="trigger the cutover/fence switch")
    _add_source_auth_options(p_cut)

    p_cancel = sub.add_parser("cancel", help="cancel a non-active migration")
    _add_source_auth_options(p_cancel)

    p_rm = sub.add_parser(
        "remove-storage",
        help="remove the source index file storage after the job is ready",
    )
    _add_source_auth_options(p_rm)

    p_list = sub.add_parser("list", help="list migrations on the source")
    _add_source_auth_options(p_list)
    return parser


def _resolve_id(args: argparse.Namespace, client: MigrationClient) -> str:
    if args.id:
        return args.id
    jobs = client.list()
    active = [
        j for j in jobs
        if j.get("phase") not in ("ready", "failed", "cancelled")
    ]
    if len(active) == 1:
        return active[0]["id"]
    if not jobs:
        raise CliError("no migrations found and --id was not given")
    raise CliError(
        "--id is required; known migrations: "
        + ", ".join(f"{j['id']}({j.get('phase')})" for j in jobs)
    )


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        client = MigrationClient(args)
        if args.command == "start":
            params: dict[str, Any] = {
                "source": args.source,
                "target_url": args.target_url,
                "auto_cutover": not args.no_auto_cutover,
                "sync_interval": args.sync_interval,
            }
            if args.target_user:
                params["target_user"] = args.target_user
            if args.target_password:
                params["target_password"] = args.target_password
            if args.target_token:
                params["target_token"] = args.target_token
            landing = args.landing_index or args.target_index_alias
            if args.landing_user:
                params["landing_user"] = args.landing_user
            if landing:
                params["landing_index"] = landing
            job = client.start(params)
            if args.wait:
                job = client.wait(job["id"], args.timeout, args.poll)
            _print_json(job)
            if job.get("phase") == "failed":
                return 1
            return 0

        if args.command == "list":
            _print_json(client.list())
            return 0

        if args.command == "status":
            job_id = _resolve_id(args, client)
            if not args.watch:
                _print_json(client.status(job_id))
                return 0
            while True:
                job = client.status(job_id)
                _print_json(job)
                if job.get("phase") in ("ready", "failed", "cancelled"):
                    return 1 if job.get("phase") == "failed" else 0
                time.sleep(args.interval)

        job_id = _resolve_id(args, client)
        if args.command == "wait":
            job = client.wait(job_id, args.timeout, args.poll)
            _print_json(job)
            return 0
        if args.command == "cutover":
            _print_json(client.action(job_id, "cutover"))
            return 0
        if args.command == "cancel":
            _print_json(client.action(job_id, "cancel"))
            return 0
        if args.command == "remove-storage":
            _print_json(client.action(job_id, "remove-source-storage"))
            return 0

        parser.error(f"unknown command {args.command}")  # pragma: no cover
        return 2
    except CliError as exc:
        print(f"devpi-migrate: error: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("\ninterrupted", file=sys.stderr)
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
