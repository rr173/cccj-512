"""WSGI middleware that routes migrated index traffic to the target.

The middleware sits in front of the whole Pyramid application so that once a
migration route is active, every request for the original source
``user/index`` surface (Simple pages, ``+f`` downloads, uploads, deletes,
...) is streamed to the dedicated landing index on the receiving devpi
instance with the path prefix rewritten.

Route state is consulted per request from :class:`MigrationRegistry`, which
makes the routing switch hot without restarting the server.  During the
cutover fence mutating requests wait for the final reconciliation and are
then proxied; requests that arrived before the fence are counted so the
worker can drain in-flight local writes.
"""
from __future__ import annotations

from .log import threadlog
from typing import TYPE_CHECKING
from urllib.parse import urlparse
from webob import Request as WebObRequest
import contextlib
import httpx
import json


if TYPE_CHECKING:
    from .main import XOM
    from .migration import MigrationRegistry
    from typing import Any


HOP_BY_HOP = frozenset({
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
})

FENCE_WAIT_TIMEOUT = 300.0
PROXY_CHUNK_SIZE = 65536


def parse_index_path(path_info: str) -> tuple[str, str, str] | None:
    """Return ``(user, index, rest)`` for an index-scoped path.

    ``rest`` starts with ``/`` (or is empty for the index root).  System
    routes use a ``+`` prefixed first segment and never match a validated
    devpi user/index name, but the registry lookup is the real guard.
    """
    path = path_info
    path = path.removeprefix("/")
    parts = path.split("/", 2)
    if len(parts) < 2 or not parts[0] or not parts[1]:
        return None
    user, index = parts[0], parts[1]
    if len(parts) == 3:
        # preserve the remainder exactly, including a trailing slash
        rest = "/" + parts[2]
    else:
        rest = ""
    return user, index, rest


def permission_for(method: str, rest: str) -> str:
    method = method.upper()
    segments = [p for p in (rest or "").split("/") if p]
    if method in ("GET", "HEAD", "OPTIONS"):
        return "pkg_read"
    if segments and segments[0] in ("+simple", "+api"):
        return "pkg_read"
    if segments and segments[0] in ("+f", "+e"):
        if method == "DELETE":
            return "del_entry"
        if method == "POST":
            return "toxresult_upload"
        return "pkg_read"
    if rest in ("", "/"):
        if method == "PUT":
            return "index_create"
        if method == "PATCH":
            return "index_modify"
        if method == "DELETE":
            return "index_delete"
        return "upload"
    if method == "DELETE":
        if len(segments) >= 2:
            return "del_verdata"
        return "del_project"
    if method == "PATCH":
        return "index_modify"
    if method == "PUT":
        return "index_create"
    return "upload"


class MigrationProxyMiddleware:
    def __init__(self, app: Any, xom: XOM, pyramid_registry: Any) -> None:
        self.app = app
        self.xom = xom
        # NB: deliberately not named ``registry``: test helpers unwrap WSGI
        # apps via ``app.app`` until they find the Pyramid registry attribute.
        self.migration_registry: MigrationRegistry = xom.migration_registry
        self.pyramid_registry = pyramid_registry
        self.client = httpx.Client(
            timeout=httpx.Timeout(connect=10.0, read=300.0, write=300.0, pool=30.0),
            follow_redirects=False,
        )

    # -- WSGI entry --------------------------------------------------------

    def __call__(self, environ: dict[str, Any], start_response: Any) -> Any:
        path_info = environ.get("PATH_INFO", "")
        script_name = environ.get("SCRIPT_NAME", "")
        if script_name and path_info.startswith(script_name):
            path_info = path_info[len(script_name):] or "/"
        parsed = parse_index_path(path_info)
        if parsed is None:
            return self.app(environ, start_response)
        user, index, rest = parsed
        method = environ.get("REQUEST_METHOD", "GET").upper()

        decision, state = self.migration_registry.dispatch_decision(user, index, method)
        while decision == "wait" and state is not None:
            state.cutover_done.wait(timeout=FENCE_WAIT_TIMEOUT)
            decision, state = self.migration_registry.dispatch_decision(user, index, method)

        if decision == "proxy" and state is not None:
            return self._proxy(environ, start_response, state.record, rest, path_info)

        # local Pyramid handling (pre-cutover, fence-safe reads, or no route)
        if state is not None:
            try:
                return self.app(environ, start_response)
            finally:
                self.migration_registry.finish_local(state, method)
        return self.app(environ, start_response)

    # -- authorization against the source instance ------------------------

    def _authorize(self, environ: dict[str, Any], user: str, index: str, permission: str) -> tuple[bool, bool]:
        """Return ``(allowed, has_identity)`` using devpi's security policy.

        The middleware runs outside the Pyramid transaction tween, so the
        model/ACL lookups need their own short read transaction.
        """
        from pyramid.interfaces import ISecurityPolicy
        from pyramid.request import Request as PyramidRequest

        try:
            with self.xom.keyfs.read_transaction():
                policy = self.pyramid_registry.queryUtility(ISecurityPolicy)
                request = PyramidRequest(environ)
                request.registry = self.pyramid_registry
                stage = self.xom.model.getstage(user, index)
                if stage is None or policy is None:
                    return False, False
                identity = policy.identity(request)
                allowed = bool(policy.permits(request, stage, permission))
                return allowed, identity is not None
        except Exception:  # noqa: BLE001
            threadlog.exception("migration proxy authorization check failed")
            # fail closed; the operator can inspect the server log
            return False, False

    def _deny(self, start_response: Any, permission: str, has_identity: bool) -> list[bytes]:
        if not has_identity and permission not in ("pkg_read",):
            headers = [
                ("Content-Type", "application/json"),
                ("WWW-Authenticate", 'Basic realm="pypi"'),
            ]
            body = json.dumps({
                "message": "authentication required for migrated index "
                           f"operation {permission}",
            }).encode()
            start_response("401 Unauthorized", headers + [("Content-Length", str(len(body)))])
            return [body]
        body = json.dumps({
            "message": f"permission denied for {permission} on migrated index",
        }).encode()
        start_response(
            "403 Forbidden",
            [("Content-Type", "application/json"), ("Content-Length", str(len(body)))],
        )
        return [body]

    def _error(self, start_response: Any, status: int, message: str) -> list[bytes]:
        from http import HTTPStatus

        try:
            reason = HTTPStatus(status).phrase
        except ValueError:
            reason = "Error"
        body = json.dumps({"message": message}).encode()
        start_response(
            f"{status} {reason}",
            [("Content-Type", "application/json"), ("Content-Length", str(len(body)))],
        )
        return [body]

    # -- proxying ----------------------------------------------------------

    def _proxy(
        self,
        environ: dict[str, Any],
        start_response: Any,
        record: dict[str, Any],
        rest: str,
        original_path: str,
    ) -> Any:
        user = record["user"]
        index = record["index"]
        method = environ.get("REQUEST_METHOD", "GET").upper()
        permission = permission_for(method, rest)
        allowed, has_identity = self._authorize(environ, user, index, permission)
        if not allowed:
            return self._deny(start_response, permission, has_identity)

        target_base = str(record["target_url"]).rstrip("/")
        target_user = record["target_user"]
        target_index = record["target_index"]
        query = environ.get("QUERY_STRING", "")
        url = f"{target_base}/{target_user}/{target_index}{rest}"
        if query:
            url = f"{url}?{query}"

        wreq = WebObRequest(environ)
        headers = {k: v for k, v in wreq.headers.items()
                   if k.lower() not in HOP_BY_HOP and k.lower() != "host"}
        parsed_target = urlparse(target_base)
        headers["Host"] = parsed_target.netloc
        # upstream credentials: the migration service account on target
        auth = record.get("target_auth") or {}
        secret = auth.get("password") or auth.get("token") or ""
        if secret:
            from .migration import basic_auth_header

            headers["Authorization"] = basic_auth_header(target_user, secret)
        elif auth.get("authorization"):
            headers["Authorization"] = auth["authorization"]
        # make sure the upstream never sees a stale devpi proxy marker
        headers.pop("x-devpi-replica-uuid", None)

        has_body = environ.get("CONTENT_LENGTH") is not None or environ.get(
            "HTTP_TRANSFER_ENCODING"
        )
        body_iter = None
        if has_body and method not in ("GET", "HEAD"):
            wsgi_input = environ["wsgi.input"]

            def body_iter() -> Any:  # type: ignore[misc]
                while True:
                    chunk = wsgi_input.read(PROXY_CHUNK_SIZE)
                    if not chunk:
                        return
                    yield chunk

        try:
            stream_cm = self.client.stream(
                method,
                url,
                headers=headers,
                content=body_iter() if body_iter is not None else None,
            )
            response = stream_cm.__enter__()
        except (httpx.HTTPError, OSError) as exc:
            threadlog.error("migration proxy upstream error for %s %s: %s", method, url, exc)
            return self._error(
                start_response, 502, f"migration target unavailable: {exc}"
            )

        # rewrite redirects that point at the landing coordinates back to
        # the original source entry as seen by the client
        client_scheme = environ.get("wsgi.url_scheme", "http")
        client_host = environ.get("HTTP_HOST", "")
        client_base = f"{client_scheme}://{client_host}" if client_host else ""
        source_prefix = f"/{user}/{index}"
        landing_prefix = f"/{target_user}/{target_index}"

        out_headers: list[tuple[str, str]] = []
        for key, value in response.headers.items():
            if key.lower() in HOP_BY_HOP:
                continue
            if key.lower() == "location":
                value = self._rewrite_location(
                    value, target_base, landing_prefix, client_base, source_prefix
                )
            out_headers.append((key, value))
        out_headers.append(("X-Devpi-Migration", "routed"))

        status_line = f"{response.status_code} {response.reason_phrase or ''}".strip()
        start_response(status_line, out_headers)

        def generate() -> Any:
            try:
                for chunk in response.iter_raw(PROXY_CHUNK_SIZE):
                    if chunk:
                        yield chunk
            except Exception:  # noqa: BLE001
                threadlog.exception(
                    "migration proxy stream error for %s %s", method, url
                )
            finally:
                with contextlib.suppress(Exception):
                    stream_cm.__exit__(None, None, None)

        return generate()

    @staticmethod
    def _rewrite_location(
        location: str,
        target_base: str,
        landing_prefix: str,
        client_base: str,
        source_prefix: str,
    ) -> str:
        if not location:
            return location
        try:
            parsed = urlparse(location)
        except ValueError:
            return location
        path = parsed.path or ""
        replaced = False
        if location.startswith(target_base + landing_prefix):
            location = client_base + source_prefix + location[
                len(target_base) + len(landing_prefix):
            ] if client_base else source_prefix + location[
                len(target_base) + len(landing_prefix):
            ]
            replaced = True
        elif path.startswith(landing_prefix + "/") or path == landing_prefix:
            new_path = source_prefix + path[len(landing_prefix):]
            if client_base:
                location = client_base + new_path + (
                    f"?{parsed.query}" if parsed.query else ""
                )
            else:
                location = new_path + (f"?{parsed.query}" if parsed.query else "")
            replaced = True
        if replaced and parsed.fragment:
            location += f"#{parsed.fragment}"
        return location

    def close(self) -> None:
        self.client.close()
