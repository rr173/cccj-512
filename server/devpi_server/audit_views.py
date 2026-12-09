"""HTTP control plane for the resumable release-file change ledger.

All endpoints live under the reserved ``/+audit`` prefix so they never
collide with ``/{user}/{index}`` routes (user/index names cannot contain a
leading ``+`` segment).  The ledger is an administrator facility: every
endpoint requires the ``root`` user and none of them ever serves
release-file bytes, only metadata summaries.

Typical flow for an index named ``root/dev``::

    # 1. open the ledger; the response carries the starting position
    POST /+audit/root/dev/open

    # 2. read the next page of committed changes (at most N commits)
    GET  /+audit/root/dev/changes?position=P&limit=N

    # 3. after processing a page, confirm its last position
    POST /+audit/root/dev/confirm  {"position": Q}

Reading the same position again returns the same immutable entries.  A read
at an already pruned (confirmed) position fails explicitly with HTTP 410
instead of silently skipping the gap.
"""

from __future__ import annotations

from .audit_ledger import AuditLedgerError
from .audit_ledger import AuditPositionExpired
from .audit_ledger import AuditPositionInvalid
from .views import apireturn
from pyramid.view import view_config
from typing import Any
from typing import TYPE_CHECKING
import json


if TYPE_CHECKING:
    from pyramid.request import Request


def includeme(config: Any) -> None:
    config.add_route("audit_root", "/+audit")
    config.add_route("audit_index", "/+audit/{user}/{index}")
    config.add_route("audit_index_open", "/+audit/{user}/{index}/open")
    config.add_route("audit_index_changes", "/+audit/{user}/{index}/changes")
    config.add_route("audit_index_confirm", "/+audit/{user}/{index}/confirm")
    config.scan("devpi_server.audit_views")


def _manager(request: Request) -> Any:
    return request.registry["xom"].audit_ledger_manager


def _require_root(request: Request) -> None:
    if request.authenticated_userid != "root":
        if not request.authenticated_userid:
            apireturn(401, message="authentication required")
        apireturn(403, message="the audit change ledger requires the root user")


def _index_name(request: Request) -> str:
    return f"{request.matchdict['user']}/{request.matchdict['index']}"


def _parse_int(params: dict, *names: str) -> int | None:
    for name in names:
        if name in params and params[name] is not None and params[name] != "":
            try:
                return int(params[name])
            except (TypeError, ValueError):
                apireturn(
                    400, message=f"invalid integer for {name!r}: {params[name]!r}"
                )
    return None


def _body_params(request: Request) -> dict:
    try:
        body = request.json_body
    except (ValueError, json.JSONDecodeError):
        body = None
    params: dict = {}
    if isinstance(body, dict):
        params.update(body)
    for key, value in request.params.items():
        params.setdefault(key, value)
    return params


@view_config(route_name="audit_root", request_method="GET", accept="application/json")
def audit_root_status(request: Request) -> None:
    _require_root(request)
    apireturn(
        200,
        type="audit:info",
        result={
            "usage": {
                "open": "POST /+audit/{user}/{index}/open",
                "changes": (
                    "GET /+audit/{user}/{index}/changes"
                    "?position=P&limit=N"
                ),
                "confirm": (
                    "POST /+audit/{user}/{index}/confirm "
                    '{"position": Q}'
                ),
                "status": "GET /+audit/{user}/{index}",
            }
        },
    )


@view_config(
    route_name="audit_index", request_method="GET", accept="application/json"
)
def audit_status(request: Request) -> None:
    _require_root(request)
    idx = _index_name(request)
    try:
        result = _manager(request).status(idx)
    except AuditPositionInvalid as exc:
        apireturn(404, message=str(exc))
    except AuditLedgerError as exc:
        apireturn(400, message=str(exc))
    apireturn(200, type="audit:status", result=result)


@view_config(
    route_name="audit_index_open",
    request_method="POST",
    accept="application/json",
)
def audit_open(request: Request) -> None:
    _require_root(request)
    idx = _index_name(request)
    try:
        result = _manager(request).open(idx)
    except AuditPositionInvalid as exc:
        apireturn(404, message=str(exc))
    except AuditLedgerError as exc:
        apireturn(400, message=str(exc))
    apireturn(200, type="audit:open", result=result)


@view_config(
    route_name="audit_index_changes",
    request_method="GET",
    accept="application/json",
)
def audit_changes(request: Request) -> None:
    _require_root(request)
    idx = _index_name(request)
    params = _body_params(request)
    position = _parse_int(params, "position", "pos", "after")
    if position is None:
        apireturn(
            400,
            message="provide the integer 'position' to read changes after",
        )
    limit = _parse_int(params, "limit", "page_size", "max_commits")
    try:
        result = _manager(request).read(idx, position, limit=limit)
    except AuditPositionExpired as exc:
        apireturn(
            410,
            message=str(exc),
            result={
                "index": exc.index,
                "requested_position": exc.position,
                "retained_from": exc.retained_from,
            },
            type="audit:position-expired",
        )
    except AuditPositionInvalid as exc:
        apireturn(400, message=str(exc))
    except AuditLedgerError as exc:
        apireturn(400, message=str(exc))
    apireturn(200, type="audit:changes", result=result)


@view_config(
    route_name="audit_index_confirm",
    request_method="POST",
    accept="application/json",
)
def audit_confirm(request: Request) -> None:
    _require_root(request)
    idx = _index_name(request)
    params = _body_params(request)
    position = _parse_int(params, "position", "pos", "serial")
    if position is None:
        apireturn(
            400,
            message="provide the integer 'position' being confirmed",
        )
    try:
        result = _manager(request).confirm_position(idx, position)
    except AuditPositionExpired as exc:
        apireturn(410, message=str(exc))
    except AuditPositionInvalid as exc:
        apireturn(400, message=str(exc))
    except AuditLedgerError as exc:
        apireturn(400, message=str(exc))
    apireturn(200, type="audit:confirm", result=result)
