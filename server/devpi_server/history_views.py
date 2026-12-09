"""HTTP control plane for online KeyFS history compaction.

All endpoints live under the reserved ``/+history-compaction`` prefix (with
``/+history`` as a short alias) so they never collide with
``/{user}/{index}`` routes: user/index names cannot contain a leading ``+``
segment.

The control plane is served by the standalone primary devpi instance that
owns the default SQLite storage.  Every endpoint requires the ``root``
administrator (history pruning is a server-global maintenance operation).

Start a compaction at an existing committed serial ``S``::

    POST /+history-compaction
    {"serial": 12160}

The response is a job record with ``phase`` (``running``/``completed``/
``failed``), ``target_serial`` and the confirmed ``lower_serial`` /
``min_read_serial``.  Poll the collection or item URL until ``completed``.
"""

from __future__ import annotations

from .history_compaction import HistoryCompactionBusy
from .history_compaction import HistoryCompactionError
from .views import apireturn
from pyramid.view import view_config
from typing import TYPE_CHECKING
import json


if TYPE_CHECKING:
    from pyramid.request import Request


def includeme(config) -> None:
    config.add_route("history_compaction", "/+history-compaction")
    config.add_route("history_compaction_alias", "/+history")
    config.add_route("history_compaction_item", "/+history-compaction/{job_id}")
    config.scan("devpi_server.history_views")


def _manager(request: Request):
    return request.registry["xom"].history_compaction_manager


def _require_root(request: Request) -> None:
    if request.authenticated_userid != "root":
        if not request.authenticated_userid:
            apireturn(401, message="authentication required")
        apireturn(403, message="history compaction control requires the root user")


def _extract_serial(request: Request) -> int:
    params: dict[str, object] = {}
    try:
        body = request.json_body
    except (ValueError, json.JSONDecodeError):
        body = None
    if isinstance(body, dict):
        params.update(body)
    # form-encoded / query parameters are accepted as well
    for key in (
        "serial",
        "at_serial",
        "target_serial",
        "history_serial",
        "cutoff",
        "S",
    ):
        if key in request.params:
            params.setdefault(key, request.params.get(key))
    raw = None
    for key in (
        "serial",
        "at_serial",
        "target_serial",
        "history_serial",
        "cutoff",
        "S",
    ):
        if key in params and params[key] is not None:
            raw = params[key]
            break
    if raw is None or raw == "":
        apireturn(
            400,
            message="provide the target commit serial S as 'serial' "
            "(JSON body or form/query parameter)",
        )
    try:
        return int(raw)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        apireturn(400, message=f"invalid history compaction serial {raw!r}")
    raise AssertionError("apireturn should have raised")  # pragma: no cover


@view_config(
    route_name="history_compaction",
    request_method="GET",
    accept="application/json",
)
@view_config(
    route_name="history_compaction_alias",
    request_method="GET",
    accept="application/json",
)
def history_compaction_status(request: Request) -> None:
    _require_root(request)
    status = _manager(request).status()
    apireturn(200, type="history-compaction:status", result=status)


@view_config(
    route_name="history_compaction",
    request_method="POST",
    accept="application/json",
)
@view_config(
    route_name="history_compaction_alias",
    request_method="POST",
    accept="application/json",
)
def history_compaction_start(request: Request) -> None:
    _require_root(request)
    serial = _extract_serial(request)
    try:
        job = _manager(request).create_job({"serial": serial})
    except HistoryCompactionBusy as exc:
        apireturn(
            409,
            message=str(exc),
            result=_manager(request).status(),
            type="history-compaction:status",
        )
    except HistoryCompactionError as exc:
        apireturn(400, message=str(exc))
    apireturn(
        202, message="history compaction started", type="history-compaction", result=job
    )


@view_config(
    route_name="history_compaction_item",
    request_method="GET",
    accept="application/json",
)
def history_compaction_item(request: Request) -> None:
    _require_root(request)
    job_id = request.matchdict["job_id"]
    job = _manager(request).get_job(job_id)
    if job is None:
        apireturn(404, message=f"unknown history compaction job {job_id}")
    apireturn(200, type="history-compaction", result=job)
