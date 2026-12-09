"""HTTP control plane for online index migration.

All endpoints live under the reserved ``/+migrations`` prefix so they never
collide with ``/{user}/{index}`` index routes (user/index names cannot
contain a leading ``+``).

The control plane is served by the *source* devpi instance; the migration
worker and the hot routing table live in that same process.  The companion
``devpi-migrate`` CLI is a thin authenticated client for these endpoints.

Every endpoint requires administrative rights: ``root`` or a principal with
``index_modify`` on the source index (typically the index owner).  Responses
never include the stored target credentials.
"""
from __future__ import annotations

from .migration import MigrationError
from .views import apireturn
from pyramid.view import view_config
from typing import TYPE_CHECKING
import json


if TYPE_CHECKING:
    from pyramid.request import Request


def includeme(config) -> None:
    config.add_route("migration_collection", "/+migrations")
    config.add_route("migration_item", "/+migrations/{migration_id}")
    config.add_route(
        "migration_cutover",
        "/+migrations/{migration_id}/cutover",
    )
    config.add_route(
        "migration_cancel",
        "/+migrations/{migration_id}/cancel",
    )
    config.add_route(
        "migration_remove_storage",
        "/+migrations/{migration_id}/remove-source-storage",
    )
    config.scan("devpi_server.migration_views")


def _manager(request: Request):
    return request.registry["xom"].migration_manager


def _public(job: dict) -> dict:
    """Return a job representation safe to send to API clients."""
    return {k: v for k, v in job.items() if k != "target_auth"}


def _deny(request: Request, message: str) -> None:
    if not request.authenticated_userid:
        apireturn(401, message="authentication required")
    apireturn(403, message=message)


def _require_root(request: Request) -> None:
    if request.authenticated_userid != "root":
        _deny(request, "migration control requires the root user")


def _require_admin(request: Request, source_user: str, source_index: str):
    """Require root or index-modify permission on the source index."""
    xom = request.registry["xom"]
    stage = xom.model.getstage(source_user, source_index)
    if stage is None:
        apireturn(404, message=f"source index {source_user}/{source_index} not found")
    assert stage is not None
    userid = request.authenticated_userid
    if userid == "root":
        return stage
    try:
        allowed = request.has_permission("index_modify", context=stage)
    except Exception:  # noqa: BLE001
        allowed = False
    if not allowed:
        _deny(
            request,
            f"user {userid!r} lacks index_modify on {source_user}/{source_index}",
        )
    return stage


@view_config(route_name="migration_collection", request_method="GET", accept="application/json")
def migration_list(request: Request) -> None:
    _require_root(request)
    jobs = [_public(j) for j in _manager(request).list_jobs()]
    apireturn(200, type="migration:list", result=jobs)


@view_config(route_name="migration_collection", request_method="POST", accept="application/json")
def migration_start(request: Request) -> None:
    try:
        params = request.json_body
    except (ValueError, json.JSONDecodeError) as exc:
        apireturn(400, message=f"bad JSON body: {exc}")
    if not isinstance(params, dict):
        apireturn(400, message="request body must be a JSON object")

    source = str(params.get("source") or "").strip("/")
    source_user = params.get("source_user")
    source_index = params.get("source_index")
    if not source_user or not source_index:
        if "/" in source:
            source_user, source_index = source.split("/", 1)
        else:
            apireturn(
                400,
                message="provide 'source' as 'user/index' or source_user/source_index",
            )
    _require_admin(request, str(source_user), str(source_index))

    # record the source URL the operator used to reach this instance, for
    # status reporting convenience
    params.setdefault("source_url", request.application_url)
    try:
        job = _manager(request).create_job(params)
    except MigrationError as exc:
        apireturn(400, message=str(exc))
    apireturn(201, type="migration", result=_public(job))


def _get_job_or_404(request: Request):
    job_id = request.matchdict["migration_id"]
    job = _manager(request).get_job(job_id)
    if job is None:
        apireturn(404, message=f"unknown migration {job_id}")
    return job


@view_config(route_name="migration_item", request_method="GET", accept="application/json")
def migration_status(request: Request) -> None:
    job = _get_job_or_404(request)
    assert job is not None
    _require_admin(request, job["source_user"], job["source_index"])
    apireturn(200, type="migration", result=_public(job))


@view_config(route_name="migration_cutover", request_method="POST", accept="application/json")
def migration_cutover(request: Request) -> None:
    job = _get_job_or_404(request)
    assert job is not None
    _require_admin(request, job["source_user"], job["source_index"])
    try:
        job = _manager(request).request_cutover(job["id"])
    except MigrationError as exc:
        apireturn(409, message=str(exc))
    apireturn(200, type="migration", result=_public(job))


@view_config(route_name="migration_cancel", request_method="POST", accept="application/json")
def migration_cancel(request: Request) -> None:
    job = _get_job_or_404(request)
    assert job is not None
    _require_admin(request, job["source_user"], job["source_index"])
    try:
        job = _manager(request).cancel_job(job["id"])
    except MigrationError as exc:
        apireturn(409, message=str(exc))
    apireturn(200, type="migration", result=_public(job))


@view_config(
    route_name="migration_remove_storage",
    request_method="POST",
    accept="application/json",
)
def migration_remove_storage(request: Request) -> None:
    job = _get_job_or_404(request)
    assert job is not None
    _require_admin(request, job["source_user"], job["source_index"])
    try:
        job = _manager(request).remove_source_storage(job["id"])
    except MigrationError as exc:
        apireturn(409, message=str(exc))
    apireturn(200, type="migration:storage-removed", result=_public(job))
