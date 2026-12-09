"""Online migration of a single private index to another devpi instance.

This module implements the control plane and state machine for moving one
still-published private index ("source index") from this devpi instance to a
second, already operating devpi instance ("receiving instance"/"target").

The migration is online:

* while the job runs, the source index keeps being served and written to
  from the local storage;
* a background worker continuously reconciles the source catalog with a
  dedicated *landing index* on the target (the landing index has distinct
  coordinates so it can coexist with an unrelated target index that happens
  to share the same user/index/name/filename space);
* at cutover a short write fence makes the switch linearizable: new
  mutations to the source entry wait for the final reconciliation, then the
  routing table is flipped atomically and the waiting requests are proxied
  to the target landing index;
* after the route is active, every HTTP request for the original source
  ``user/index`` surface is transparently proxied to the target landing
  index and the source index is presented through a :class:`RoutedStage` so
  that direct inheritance (e.g. a team index) sees the current target
  state;
* once the target is verified, the job reports that the source index's own
  file storage may be removed.

The routing table and job records are persisted in the local keyfs so the
state survives a process restart; the in-memory route registry is consulted
per request which makes route reload hot (no restart required).
"""
from __future__ import annotations

from .log import threadlog
from .model import Rel
from .readonly import get_mutable_deepcopy
from pathlib import Path
from typing import TYPE_CHECKING
import base64
import contextlib
import requests
import shutil
import threading
import time
import uuid


if TYPE_CHECKING:
    from .main import XOM
    from typing import Any


# ---------------------------------------------------------------------------
# phases / status
# ---------------------------------------------------------------------------

PHASE_PENDING = "pending"
PHASE_COPYING = "copying"
PHASE_SYNCING = "syncing"
PHASE_FENCING = "fencing"
PHASE_ACTIVE = "active"
PHASE_READY = "ready"
PHASE_FAILED = "failed"
PHASE_CANCELLED = "cancelled"

# phases in which the original source storage is still the serving store
LOCAL_PHASES = frozenset({
    PHASE_PENDING, PHASE_COPYING, PHASE_SYNCING, PHASE_FAILED, PHASE_CANCELLED,
})
# phases in which requests for the source index are proxied to the target
PROXY_PHASES = frozenset({PHASE_ACTIVE, PHASE_READY})
TERMINAL_PHASES = frozenset({PHASE_READY, PHASE_FAILED, PHASE_CANCELLED})

DEFAULT_SYNC_INTERVAL = 0.2
DEFAULT_CUTVER_WAIT_TIMEOUT = 120.0
DRAIN_POLL_INTERVAL = 0.02
DRAIN_TIMEOUT = 30.0


class MigrationError(Exception):
    """Base class for migration problems."""


class MigrationTargetError(MigrationError):
    """Communication or protocol error with the receiving instance."""


class MigrationConflict(MigrationError):
    """The target cannot accept the landing index as requested."""


def new_migration_id() -> str:
    return "mig-" + uuid.uuid4().hex[:12]


def route_key(user: str, index: str) -> str:
    return f"{user}/{index}"


def is_mutating_method(method: str) -> bool:
    return method.upper() in ("PUT", "POST", "PATCH", "DELETE", "PUSH")


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def basic_auth_header(username: str, secret: str) -> str:
    token = base64.b64encode(f"{username}:{secret}".encode("utf-8")).decode("ascii")
    return f"Basic {token}"


# ---------------------------------------------------------------------------
# target HTTP client (used by the migration worker)
# ---------------------------------------------------------------------------

class TargetClient:
    """Minimal devpi HTTP client used to replay an index catalog on target."""

    def __init__(self, record: dict[str, Any], *, session: requests.Session | None = None) -> None:
        self.record = record
        self.base = str(record["target_url"]).rstrip("/")
        self.target_user = record["target_user"]
        self.target_index = record["target_index"]
        auth = record.get("target_auth") or {}
        secret = auth.get("password") or auth.get("token") or ""
        self._auth_header = (
            basic_auth_header(self.target_user, secret) if secret else None
        )
        self.session = session or requests.Session()
        self.session.headers.update({"User-Agent": "devpi-migration/1"})

    # -- low level ---------------------------------------------------------

    def headers(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        headers = {"Accept": "application/json"}
        if self._auth_header:
            headers["Authorization"] = self._auth_header
        if extra:
            headers.update(extra)
        return headers

    def request(self, method: str, path: str, **kwargs: Any) -> requests.Response:
        url = self.base + path
        kwargs.setdefault("timeout", (10.0, 180.0))
        headers = kwargs.pop("headers", None)
        try:
            response = self.session.request(
                method, url, headers=self.headers(headers), **kwargs
            )
        except requests.RequestException as exc:
            raise MigrationTargetError(
                f"target request {method} {path} failed: {exc}"
            ) from exc
        return response

    def check(self, response: requests.Response, expected: tuple[int, ...] = (200, 201, 204)) -> requests.Response:
        if response.status_code not in expected:
            body = response.text[:2000]
            raise MigrationTargetError(
                f"target returned {response.status_code} for "
                f"{response.request.method if response.request else '?'} "
                f"{response.url}: {body}"
            )
        return response

    # -- landing index -----------------------------------------------------

    def ensure_landing(self, job_id: str, source_name: str) -> str:
        """Create the dedicated landing index or verify an existing one.

        Returns ``created`` or ``exists``.  An existing index without our
        migration marker is never reused: it may be the target's own
        repository that happens to share the name.
        """
        path = f"/{self.target_user}/{self.target_index}"
        config = {
            "type": "stage",
            "volatile": True,
            "acl_upload": [self.target_user],
            "custom_data": {
                "devpi_migration": {
                    "job_id": job_id,
                    "source": source_name,
                    "created_at": _now(),
                }
            },
        }
        response = self.request("PUT", path, json=config)
        if response.status_code in (200, 201):
            self.check(response)
            threadlog.info(
                "migration %s: created landing index %s%s on %s",
                job_id, self.target_user, self.target_index, self.base,
            )
            return "created"
        if response.status_code == 409:
            current = self.request("GET", path)
            self.check(current)
            try:
                cfg = current.json().get("result", {})
            except ValueError as exc:
                raise MigrationTargetError(
                    f"target index {path} exists but returned invalid JSON"
                ) from exc
            marker = (cfg.get("custom_data") or {}).get("devpi_migration")
            if not marker or marker.get("job_id") != job_id:
                raise MigrationConflict(
                    f"target index {self.target_user}/{self.target_index} already "
                    "exists and is not managed by this migration; choose a "
                    "different landing index name to protect the existing "
                    "target repository"
                )
            threadlog.info(
                "migration %s: reusing existing landing index %s%s",
                job_id, self.target_user, self.target_index,
            )
            return "exists"
        self.check(response)  # raises MigrationTargetError with body
        return "unknown"  # pragma: no cover

    # -- metadata / files --------------------------------------------------

    def register_version(self, metadata: dict[str, Any]) -> None:
        fields: list[tuple[str, str]] = [(":action", "submit")]
        for key in _metadata_form_keys(metadata):
            value = metadata.get(key)
            if value is None:
                value = ""
            if isinstance(value, (list, tuple, set)):
                for item in value:
                    if item is not None and item != "":
                        fields.append((key, str(item)))
            else:
                fields.append((key, str(value)))
        response = self.request("POST", f"/{self.target_user}/{self.target_index}/", data=fields)
        # devpi returns an empty 200 response for a successful submit
        self.check(response, expected=(200, 201, 204))

    def upload_release_file(
        self,
        project: str,
        version: str,
        basename: str,
        fileobj: Any,
    ) -> None:
        data = [
            (":action", "file_upload"),
            ("name", project),
            ("version", version),
        ]
        files = {"content": (basename, fileobj, "application/octet-stream")}
        response = self.request(
            "POST",
            f"/{self.target_user}/{self.target_index}/",
            data=data,
            files=files,
        )
        if response.status_code == 409:
            # volatile landing replaces same-named files; a 409 here means a
            # non-volatile landing or a genuine conflict we cannot resolve.
            raise MigrationConflict(
                f"target rejected upload of {basename}: {response.text[:1000]}"
            )
        self.check(response)

    def delete_file(self, target_relpath: str) -> bool:
        """Delete a file entry by its full target relpath.

        ``target_relpath`` looks like ``tu/ti/+f/a/b/filename``.
        Returns True if deleted, False if already gone (404/410).
        """
        path = "/" + target_relpath
        response = self.request("DELETE", path)
        if response.status_code in (200, 204):
            return True
        if response.status_code in (404, 410):
            return False
        self.check(response)
        return False  # pragma: no cover

    def project_names(self) -> list[str]:
        response = self.request(
            "GET",
            f"/{self.target_user}/{self.target_index}/+simple/",
            headers={"Accept": "application/vnd.pypi.simple.v1+json, application/json"},
        )
        self.check(response)
        try:
            data = response.json()
        except ValueError as exc:
            raise MigrationTargetError("target simple index returned invalid JSON") from exc
        return [item["name"] for item in data.get("projects", [])]

    def project_version_data(self, project: str) -> dict[str, Any]:
        response = self.request(
            "GET",
            f"/{self.target_user}/{self.target_index}/{project}",
            headers={"Accept": "application/json"},
        )
        if response.status_code == 404:
            return {}
        self.check(response)
        try:
            return response.json().get("result", {})
        except ValueError as exc:
            raise MigrationTargetError(f"target project {project} returned invalid JSON") from exc

    def close(self) -> None:
        self.session.close()


def _metadata_form_keys(metadata: dict[str, Any]) -> list[str]:
    # Imported lazily to avoid an import cycle at module import time.
    from .model import PrivateStage

    keys: list[str] = []
    for key in PrivateStage.metadata_keys:
        if key in metadata:
            keys.append(key)
    # always send name/version even if absent from the key list ordering
    for required in ("name", "version"):
        if required not in keys and metadata.get(required) is not None:
            keys.insert(0 if required == "name" else 1, required)
    return keys


# ---------------------------------------------------------------------------
# in-memory routing registry (hot reload)
# ---------------------------------------------------------------------------

class RouteState:
    """Runtime state for one migrated source index route."""

    def __init__(self, record: dict[str, Any]) -> None:
        self.record: dict[str, Any] = dict(record)
        self.lock = threading.RLock()
        self.cutover_done = threading.Event()
        if record.get("phase") in PROXY_PHASES:
            self.cutover_done.set()
        self.mutating_inflight = 0
        self.all_inflight = 0
        self.reader: Any = None

    @property
    def key(self) -> str:
        return route_key(self.record["user"], self.record["index"])

    def set_phase(self, phase: str) -> None:
        with self.lock:
            self.record["phase"] = phase
            if phase == PHASE_FENCING:
                self.cutover_done.clear()
            else:
                # leaving the fence (active or aborted back to syncing)
                # releases requests waiting on the cutover
                self.cutover_done.set()

    def enter_local(self, mutating: bool) -> None:
        with self.lock:
            self.all_inflight += 1
            if mutating:
                self.mutating_inflight += 1

    def exit_local(self, mutating: bool) -> None:
        with self.lock:
            self.all_inflight = max(0, self.all_inflight - 1)
            if mutating:
                self.mutating_inflight = max(0, self.mutating_inflight - 1)

    def mutating_drained(self) -> bool:
        with self.lock:
            return self.mutating_inflight == 0


class MigrationRegistry:
    """Per-XOM registry of migration routes and the remote catalog cache."""

    def __init__(self, xom: XOM) -> None:
        self.xom = xom
        self._lock = threading.RLock()
        self._routes: dict[str, RouteState] = {}
        self._readers: dict[str, Any] = {}
        self._load_persisted_routes()

    def _load_persisted_routes(self) -> None:
        keyfs = self.xom.keyfs
        routes_key = keyfs.MIGRATIONROUTE
        try:
            with keyfs.read_transaction(allow_reuse=True) as tx:
                items = list(tx.iter_relpaths_at((routes_key,), tx.at_serial))
        except Exception:  # noqa: BLE001
            threadlog.exception("migration: failed to load persisted routes")
            return
        for item in items:
            # changelog values are returned as deeply readonly views
            value = get_mutable_deepcopy(item.value)
            if not isinstance(value, dict):
                continue
            try:
                state = RouteState(value)
            except KeyError:
                continue
            self._routes[state.key] = state
            threadlog.info(
                "migration: restored route %s -> %s/%s phase=%s",
                state.key,
                value.get("target_user"),
                value.get("target_index"),
                value.get("phase"),
            )

    # -- route access ------------------------------------------------------

    def get_state(self, user: str, index: str) -> RouteState | None:
        return self._routes.get(route_key(user, index))

    def get_active_route(self, user: str, index: str) -> dict[str, Any] | None:
        """Return the persisted route record if the route serves via proxy."""
        state = self.get_state(user, index)
        if state is None:
            return None
        phase = state.record.get("phase")
        if phase in PROXY_PHASES:
            return dict(state.record)
        return None

    def all_routes(self) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(s.record) for s in self._routes.values()]

    def upsert_state(self, record: dict[str, Any]) -> RouteState:
        key = route_key(record["user"], record["index"])
        with self._lock:
            state = self._routes.get(key)
            if state is None:
                state = RouteState(record)
                self._routes[key] = state
            else:
                state.record.update(record)
                if record.get("phase") in PROXY_PHASES:
                    state.cutover_done.set()
            return state

    def persist_route(self, record: dict[str, Any]) -> None:
        key = self.xom.keyfs.MIGRATIONROUTE(
            user=record["user"], index=record["index"]
        )
        with self.xom.keyfs.write_transaction():
            key.set(dict(record))

    def activate(self, record: dict[str, Any]) -> RouteState:
        state = self.upsert_state(record)
        self.persist_route(record)
        state.set_phase(record["phase"])
        # drop any cached remote catalog so the first team render is fresh
        self.invalidate(record["user"], record["index"])
        return state

    def set_phase(self, user: str, index: str, phase: str, *, persist: bool = False) -> RouteState:
        state = self._routes[route_key(user, index)]
        state.set_phase(phase)
        if persist:
            record = dict(state.record)
            record["phase"] = phase
            self.persist_route(record)
        return state

    def abort_fence(self, user: str, index: str) -> None:
        """Release fenced waiters and return the route to local serving."""
        state = self._routes.get(route_key(user, index))
        if state is None:
            return
        state.set_phase(PHASE_SYNCING)
        record = dict(state.record)
        record["phase"] = PHASE_SYNCING
        with self.xom.keyfs.write_transaction():
            self.xom.keyfs.MIGRATIONROUTE(user=user, index=index).set(record)

    def wait_mutating_drained(self, state: RouteState, timeout: float = DRAIN_TIMEOUT) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if state.mutating_drained():
                return True
            time.sleep(DRAIN_POLL_INTERVAL)
        return state.mutating_drained()

    # -- WSGI middleware decision -----------------------------------------

    def dispatch_decision(
        self, user: str, index: str, method: str
    ) -> tuple[str, RouteState | None]:
        """Decide how a request for a migrated index is handled.

        Returns one of:

        * ``("local", state)``  - pass through the local Pyramid app;
        * ``("proxy", state)``  - proxy to the target landing index;
        * ``("wait", state)``   - cutover fence active for a mutation; the
          caller must wait on ``state.cutover_done`` and call again.
        """
        state = self.get_state(user, index)
        if state is None:
            return "local", None
        with state.lock:
            phase = state.record.get("phase")
            mutating = is_mutating_method(method)
            if phase in PROXY_PHASES:
                return "proxy", state
            if phase == PHASE_FENCING:
                if mutating:
                    return "wait", state
                state.enter_local(False)
                return "local", state
            state.enter_local(mutating)
            return "local", state

    def finish_local(self, state: RouteState, method: str) -> None:
        state.exit_local(is_mutating_method(method))

    # -- remote catalog reader cache --------------------------------------

    def reader_for(self, record: dict[str, Any]) -> Any:
        key = route_key(record["user"], record["index"])
        reader = self._readers.get(key)
        if reader is None or reader.target_key != (
            record["target_url"], record["target_user"], record["target_index"]
        ):
            from .migration_stage import RemoteCatalogReader

            reader = RemoteCatalogReader(self.xom, record)
            self._readers[key] = reader
            state = self._routes.get(key)
            if state is not None:
                state.reader = reader
        return reader

    def invalidate(self, user: str, index: str) -> None:
        reader = self._readers.pop(route_key(user, index), None)
        if reader is not None:
            reader.invalidate()


# ---------------------------------------------------------------------------
# job records
# ---------------------------------------------------------------------------

class MigrationManager:
    """Owns migration job records and their worker threads."""

    def __init__(self, xom: XOM) -> None:
        self.xom = xom
        self.registry = xom.migration_registry
        self._threads: dict[str, threading.Thread] = {}
        self._threads_lock = threading.Lock()
        self._cutover_events: dict[str, threading.Event] = {}
        self._cancel_events: dict[str, threading.Event] = {}
        # seam for tests: replace with a factory(record) -> client-like
        self.client_factory = TargetClient

    # -- persistence -------------------------------------------------------

    def _job_key(self, job_id: str) -> Any:
        return self.xom.keyfs.MIGRATIONJOB(migration_id=job_id)

    def _current_tx(self) -> Any:
        return getattr(self.xom.keyfs._threadlocal, "tx", None)

    def save_job(self, job: dict[str, Any]) -> None:
        if self._current_tx() is not None:
            # reuse the ambient request/worker transaction
            self._job_key(job["id"]).set(job)
        else:
            with self.xom.keyfs.write_transaction():
                self._job_key(job["id"]).set(job)

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        key = self._job_key(job_id)
        tx = self._current_tx()
        if tx is not None:
            if not key.exists():
                return None
            value = key.get()
        else:
            with self.xom.keyfs.read_transaction():
                if not key.exists():
                    return None
                value = key.get()
        return get_mutable_deepcopy(dict(value))

    def list_jobs(self) -> list[dict[str, Any]]:
        keyfs = self.xom.keyfs
        jobs_key = keyfs.MIGRATIONJOB
        result: list[dict[str, Any]] = []
        with keyfs.read_transaction(allow_reuse=True) as tx:
            for item in tx.iter_relpaths_at((jobs_key,), tx.at_serial):
                value = get_mutable_deepcopy(item.value)
                if isinstance(value, dict):
                    result.append(value)
        result.sort(key=lambda j: j.get("created_at", ""))
        return result

    # -- lifecycle ---------------------------------------------------------

    def start(self) -> None:
        """Resume any jobs left non-terminal by a previous process."""
        for job in self.list_jobs():
            if job.get("phase") not in TERMINAL_PHASES:
                self._spawn(job["id"])
        # routes in proxy phases are already in the registry via load

    def create_job(self, params: dict[str, Any]) -> dict[str, Any]:
        job = self.build_job(params)
        self.save_job(job)
        self.registry.upsert_state(self._route_record(job, PHASE_SYNCING))
        self._spawn(job["id"], initial_job=job)
        return job

    def build_job(self, params: dict[str, Any]) -> dict[str, Any]:
        source = str(params.get("source") or "").strip("/")
        source_user = params.get("source_user")
        source_index = params.get("source_index")
        if not source_user or not source_index:
            if "/" in source:
                source_user, source_index = source.split("/", 1)
            elif source:
                source_user, source_index = source, None
        if not source_user or not source_index:
            raise MigrationError(
                "specify the source index as 'user/index' via 'source' or "
                "source_user/source_index"
            )
        source_user = str(source_user)
        source_index = str(source_index)
        if "/" in source_index or not source_index:
            raise MigrationError("invalid source index name")

        target_url = str(params.get("target_url") or "").rstrip("/")
        if not target_url or not target_url.startswith(("http://", "https://")):
            raise MigrationError("target_url must be an http(s) URL")

        # validate the source index exists and is a private stage
        stage = self.xom.model.getstage(source_user, source_index)
        if stage is None:
            raise MigrationError(
                f"source index {source_user}/{source_index} does not exist"
            )
        if stage.ixconfig.get("type") != "stage":
            raise MigrationError(
                f"source index {source_user}/{source_index} has type "
                f"{stage.ixconfig.get('type')!r}; only private 'stage' indexes "
                "can be migrated"
            )

        target_user = str(
            params.get("target_user") or params.get("target_username") or source_user
        )
        target_auth = self._build_target_auth(params, target_user)

        job_id = new_migration_id()
        landing_user = str(params.get("landing_user") or target_user)
        landing_index = str(
            params.get("landing_index")
            or params.get("target_index")
            or f"{source_index}-mig-{job_id.split('-')[-1][:8]}"
        )
        if "/" in landing_index or not landing_index:
            raise MigrationError("invalid landing index name")

        source_storage_path = str(
            Path(self.xom.config.server_path) / "+files" / source_user / source_index
        )
        now = _now()
        job: dict[str, Any] = {
            "id": job_id,
            "created_at": now,
            "updated_at": now,
            "phase": PHASE_PENDING,
            "source_url": str(params.get("source_url") or ""),
            "source_user": source_user,
            "source_index": source_index,
            "source_name": f"{source_user}/{source_index}",
            "target_url": target_url,
            "target_user": target_user,
            "target_index": landing_index,
            "landing_user": landing_user,
            # NOTE: target_auth contains operator-supplied credentials needed
            # to ingest and to proxy; it lives in the local server data dir.
            "target_auth": target_auth,
            "auto_cutover": bool(params.get("auto_cutover", True)),
            "sync_interval": float(params.get("sync_interval", DEFAULT_SYNC_INTERVAL)),
            "counts": {
                "projects": 0,
                "versions": 0,
                "files_current": 0,
                "files_synced": 0,
                "files_deleted": 0,
                "upload_attempts": 0,
            },
            "manifest": {},
            "registered_versions": [],
            "source_serial": None,
            "cutover_at": None,
            "ready_at": None,
            "last_reconcile_at": None,
            "last_error": None,
            "errors": [],
            "verification": None,
            "source_storage_path": source_storage_path,
            "source_storage_removable": False,
            "source_storage_removed": False,
            "source_storage_removed_at": None,
            "source_storage_bytes": 0,
        }
        return job

    @staticmethod
    def _build_target_auth(params: dict[str, Any], target_user: str) -> dict[str, str]:
        password = params.get("target_password") or params.get("target_pass")
        token = params.get("target_token") or params.get("target_auth_token")
        auth_header = params.get("target_authorization")
        auth: dict[str, str] = {}
        if password:
            auth["password"] = str(password)
        if token:
            auth["token"] = str(token)
        if auth_header:
            auth["authorization"] = str(auth_header)
        if not auth and not params.get("allow_anonymous_target"):
            raise MigrationError(
                "target credentials required: provide target_password or "
                "target_token for an account with index creation/upload "
                "permissions on the receiving instance"
            )
        return auth

    def _route_record(self, job: dict[str, Any], phase: str) -> dict[str, Any]:
        return {
            "migration_id": job["id"],
            "phase": phase,
            "user": job["source_user"],
            "index": job["source_index"],
            "target_url": job["target_url"],
            "target_user": job["landing_user"],
            "target_index": job["target_index"],
            "target_auth": job.get("target_auth", {}),
        }

    def _spawn(self, job_id: str, *, initial_job: dict[str, Any] | None = None) -> None:
        with self._threads_lock:
            thread = self._threads.get(job_id)
            if thread is not None and thread.is_alive():
                return
            thread = threading.Thread(
                target=self._run_job_thread,
                args=(job_id, initial_job),
                name=f"devpi-migration-{job_id}",
                daemon=True,
            )
            self._threads[job_id] = thread
        thread.start()

    def _run_job_thread(
        self, job_id: str, initial_job: dict[str, Any] | None = None
    ) -> None:
        job = initial_job
        if job is None:
            # a resumed worker may start before the record is visible; retry
            for _ in range(50):
                job = self.get_job(job_id)
                if job is not None:
                    break
                time.sleep(0.1)
        if job is None:
            threadlog.error("migration %s: job record missing", job_id)
            return
        worker = MigrationJob(self, job)
        worker.run()

    # -- control actions ---------------------------------------------------

    def request_cutover(self, job_id: str) -> dict[str, Any]:
        job = self.get_job(job_id)
        if job is None:
            raise MigrationError(f"unknown migration {job_id}")
        if job["phase"] in TERMINAL_PHASES:
            if job["phase"] == PHASE_READY:
                return job
            raise MigrationError(
                f"migration {job_id} is in terminal phase {job['phase']}"
            )
        state = self.registry.get_state(job["source_user"], job["source_index"])
        if state is None:
            self.registry.upsert_state(self._route_record(job, PHASE_SYNCING))
        else:
            state.record["cutover_requested"] = True
        # persist the request so a worker restart also picks it up
        job["cutover_requested"] = True
        job["updated_at"] = _now()
        self.save_job(job)
        # wake/resume the worker
        with self._threads_lock:
            thread = self._threads.get(job_id)
            alive = thread is not None and thread.is_alive()
        if not alive:
            self._spawn(job_id)
        else:
            event = self._cutover_events.get(job_id)
            if event is not None:
                event.set()
        return self.get_job(job_id) or job

    def cancel_job(self, job_id: str) -> dict[str, Any]:
        job = self.get_job(job_id)
        if job is None:
            raise MigrationError(f"unknown migration {job_id}")
        if job["phase"] in PROXY_PHASES or job["phase"] == PHASE_READY:
            raise MigrationError(
                "cannot cancel a migration whose route is already active"
            )
        job["phase"] = PHASE_CANCELLED
        job["updated_at"] = _now()
        self.save_job(job)
        event = self._cancel_events.get(job_id)
        if event is not None:
            event.set()
        return job

    def remove_source_storage(self, job_id: str) -> dict[str, Any]:
        job = self.get_job(job_id)
        if job is None:
            raise MigrationError(f"unknown migration {job_id}")
        if not job.get("source_storage_removable"):
            raise MigrationError(
                "source storage is not yet reported removable; wait for the "
                "migration to reach phase 'ready'"
            )
        path = Path(job["source_storage_path"])
        if not path.exists():
            job["source_storage_removed"] = True
            job["source_storage_removed_at"] = _now()
            job["source_storage_bytes"] = 0
            self.save_job(job)
            return job
        # safety: only remove the per-index +files subtree
        expected = (
            Path(self.xom.config.server_path)
            / "+files"
            / job["source_user"]
            / job["source_index"]
        ).resolve()
        if path.resolve() != expected:
            raise MigrationError(f"refusing to remove unexpected path {path}")
        total = 0
        for child in path.rglob("*"):
            if child.is_file():
                with contextlib.suppress(OSError):
                    total += child.stat().st_size
        shutil.rmtree(path)
        job["source_storage_removed"] = True
        job["source_storage_removed_at"] = _now()
        job["source_storage_bytes"] = total
        job["updated_at"] = _now()
        self.save_job(job)
        threadlog.info(
            "migration %s: removed source index storage %s (%s bytes)",
            job_id, path, total,
        )
        return job

    def wait_for_removable(
        self, job_id: str, timeout: float = 600.0, poll: float = 0.2
    ) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            job = self.get_job(job_id)
            if job is None:
                raise MigrationError(f"unknown migration {job_id}")
            if job["phase"] == PHASE_READY and job.get("source_storage_removable"):
                return job
            if job["phase"] == PHASE_FAILED:
                raise MigrationError(
                    f"migration {job_id} failed: {job.get('last_error')}"
                )
            if job["phase"] == PHASE_CANCELLED:
                raise MigrationError(f"migration {job_id} was cancelled")
            time.sleep(poll)
        raise MigrationError(f"timed out waiting for migration {job_id}")


# ---------------------------------------------------------------------------
# worker
# ---------------------------------------------------------------------------

class MigrationJob:
    """One migration execution, running in a background thread."""

    def __init__(self, manager: MigrationManager, job: dict[str, Any]) -> None:
        self.manager = manager
        self.xom = manager.xom
        self.registry = manager.registry
        self.job = job
        self.job_id = job["id"]
        self.cutover_event = threading.Event()
        self.cancel_event = threading.Event()
        self.manager._cutover_events[self.job_id] = self.cutover_event
        self.manager._cancel_events[self.job_id] = self.cancel_event
        self.client: TargetClient | None = None

    # -- record helpers ----------------------------------------------------

    def update(self, **changes: Any) -> dict[str, Any]:
        self.job.update(changes)
        self.job["updated_at"] = _now()
        self.manager.save_job(self.job)
        return self.job

    def add_error(self, message: str) -> None:
        entry = {"at": _now(), "message": message}
        errors = list(self.job.get("errors", []))[-20:]
        errors.append(entry)
        self.job["errors"] = errors
        self.job["last_error"] = message
        self.manager.save_job(self.job)
        threadlog.error("migration %s: %s", self.job_id, message)

    # -- main loop ---------------------------------------------------------

    def run(self) -> None:
        try:
            self._run()
        except Exception as exc:  # noqa: BLE001
            threadlog.exception("migration %s worker crashed", self.job_id)
            self._fail(f"worker crashed: {exc}")

    def _run(self) -> None:
        job = self.job
        if job["phase"] == PHASE_READY:
            # already completed in a previous process; ensure route is live
            self.registry.activate(self.manager._route_record(job, PHASE_READY))
            return
        if job["phase"] == PHASE_CANCELLED:
            return

        self.client = self.manager.client_factory(job)
        try:
            self.update(phase=PHASE_COPYING)
            source_name = job["source_name"]
            self.client.ensure_landing(self.job_id, source_name)
            self.registry.upsert_state(
                self.manager._route_record(job, PHASE_SYNCING)
            )

            interval = float(job.get("sync_interval", DEFAULT_SYNC_INTERVAL))
            auto = bool(job.get("auto_cutover", True))

            # First reconciliation performs the bulk copy while the source
            # keeps serving and writing normally (no fence yet).
            self._reconcile()

            while not self.cancel_event.is_set():
                if (
                    self.cutover_event.is_set()
                    or self.job.get("cutover_requested")
                    or auto
                ):
                    self._cutover()
                    return
                if self.cancel_event.wait(interval):
                    self._cancelled()
                    return
                self._reconcile()
        except MigrationConflict as exc:
            self._fail(str(exc), fence_abort=True)
        except Exception as exc:  # noqa: BLE001
            self._fail(f"{type(exc).__name__}: {exc}", fence_abort=True)
        finally:
            if self.client is not None:
                with contextlib.suppress(Exception):
                    self.client.close()

    def _cancelled(self) -> None:
        self.update(phase=PHASE_CANCELLED)
        state = self.registry.get_state(self.job["source_user"], self.job["source_index"])
        if state is not None and state.record.get("phase") == PHASE_FENCING:
            self.registry.abort_fence(
                self.job["source_user"], self.job["source_index"]
            )

    def _fail(self, message: str, *, fence_abort: bool = False) -> None:
        self.add_error(message)
        self.update(phase=PHASE_FAILED)
        if fence_abort:
            state = self.registry.get_state(
                self.job["source_user"], self.job["source_index"]
            )
            if state is not None and state.record.get("phase") == PHASE_FENCING:
                self.registry.abort_fence(
                    self.job["source_user"], self.job["source_index"]
                )
            elif state is not None:
                # make sure waiters from any partial fence are released
                state.set_phase(PHASE_SYNCING)

    # -- catalog reconciliation -------------------------------------------

    def _source_catalog(self) -> dict[str, dict[str, Any]]:
        """Return current release files of the source index.

        Opens a read transaction so the enumeration sees one snapshot.
        Physical file paths are computed from the on-disk layout so the
        (possibly long) HTTP replay does not keep a keyfs transaction open.
        """
        result: dict[str, dict[str, Any]] = {}
        server_path = Path(self.xom.config.server_path)
        counts_projects = 0
        versions_total = 0
        serial: int | None = None
        with self.xom.keyfs.read_transaction() as tx:
            serial = tx.at_serial
            model = tx.get_model(self.xom)
            stage = model.getstage(
                self.job["source_user"], self.job["source_index"]
            )
            if stage is None:
                raise MigrationError("source index disappeared during migration")
            projects = list(stage.list_projects_perstage())
            counts_projects = len(projects)
            for project in sorted(projects, key=str):
                versions = list(stage.list_versions_perstage(project))
                versions_total += len(versions)
                for version in sorted(versions, key=str):
                    verdata = stage.get_versiondata_perstage(project, version)
                    linkstore = stage.get_linkstore_perstage(project, version)
                    for link in linkstore.get_links(rel=Rel.ReleaseFile):
                        bare = link.relpath  # user/index/+f/a/b/name
                        hashes = dict(link.hashes)
                        result[bare] = {
                            "project": str(project),
                            "version": str(version),
                            "basename": link.basename,
                            "relpath": bare,
                            "hash_spec": link._hash_spec,
                            "hashes": hashes,
                            "sha256": hashes.get("sha256"),
                            "path": str(server_path / "+files" / bare),
                            "metadata": verdata,
                        }
        self.update(
            counts={
                **self.job["counts"],
                "projects": counts_projects,
                "versions": versions_total,
                "files_current": len(result),
            },
            source_serial=serial,
        )
        return result

    def _target_remainder(self, source_relpath: str) -> str:
        prefix = f"{self.job['source_user']}/{self.job['source_index']}/"
        if not source_relpath.startswith(prefix):
            raise MigrationError(f"unexpected source relpath {source_relpath!r}")
        return source_relpath[len(prefix):]

    def _target_relpath(self, source_relpath: str) -> str:
        return (
            f"{self.job['landing_user']}/{self.job['target_index']}/"
            f"{self._target_remainder(source_relpath)}"
        )

    def _ensure_version_registered(self, info: dict[str, Any]) -> None:
        key = f"{info['project']}@{info['version']}"
        registered = set(self.job.get("registered_versions", []))
        if key in registered:
            return
        assert self.client is not None
        self.client.register_version(info["metadata"])
        registered.add(key)
        self.job["registered_versions"] = sorted(registered)
        self.manager.save_job(self.job)

    def _reconcile(self, *, strict: bool = False) -> dict[str, int]:
        """Replay the current source catalog onto the landing index.

        In normal sync rounds individual failures are recorded and retried
        on the next round.  In ``strict`` mode (the fenced final round) any
        failure propagates so the cutover is retried instead of leaving the
        target catalog behind.
        """
        assert self.client is not None
        catalog = self._source_catalog()
        manifest: dict[str, dict[str, Any]] = dict(self.job.get("manifest", {}))
        uploaded = deleted = 0
        errors: list[str] = []

        # upserts
        for source_relpath, info in catalog.items():
            expected_sha = info.get("sha256")
            existing = manifest.get(source_relpath)
            if existing is not None and existing.get("sha256") == expected_sha:
                continue
            try:
                self._ensure_version_registered(info)
                try:
                    fh = open(info["path"], "rb")  # noqa: SIM115 - closed below
                except FileNotFoundError:
                    # the snapshot file was withdrawn/replaced concurrently;
                    # the next reconciliation round uses the fresh catalog
                    msg = f"source file vanished before replay: {source_relpath}"
                    self.add_error(msg)
                    if strict:
                        raise MigrationError(msg)
                    continue
                try:
                    self.client.upload_release_file(
                        info["project"], info["version"], info["basename"], fh
                    )
                finally:
                    fh.close()
            except MigrationError as exc:
                if strict:
                    raise
                errors.append(str(exc))
                self.add_error(str(exc))
                continue
            target_rel = self._target_relpath(source_relpath)
            manifest[source_relpath] = {
                "project": info["project"],
                "version": info["version"],
                "basename": info["basename"],
                "sha256": expected_sha,
                "target_relpath": target_rel,
            }
            uploaded += 1
            counts = dict(self.job["counts"])
            counts["files_synced"] = counts.get("files_synced", 0) + 1
            counts["upload_attempts"] = counts.get("upload_attempts", 0) + 1
            self.update(manifest=manifest, counts=counts)

        # deletions: manifest entries no longer present in the source catalog
        for source_relpath, meta in list(manifest.items()):
            if source_relpath in catalog:
                continue
            target_rel = meta.get("target_relpath") or self._target_relpath(source_relpath)
            try:
                self.client.delete_file(target_rel)
            except MigrationTargetError as exc:
                # keep the manifest entry so the deletion is retried
                msg = f"delete {target_rel} failed: {exc}"
                self.add_error(msg)
                if strict:
                    raise
                errors.append(msg)
                continue
            manifest.pop(source_relpath, None)
            deleted += 1
            counts = dict(self.job["counts"])
            counts["files_deleted"] = counts.get("files_deleted", 0) + 1
            self.update(manifest=manifest, counts=counts)

        self.update(last_reconcile_at=_now(), manifest=manifest)
        if uploaded or deleted:
            threadlog.info(
                "migration %s reconcile: uploaded=%s deleted=%s current=%s",
                self.job_id, uploaded, deleted, len(catalog),
            )
        return {"uploaded": uploaded, "deleted": deleted, "current": len(catalog),
                           "errors": errors}

    # -- cutover -----------------------------------------------------------

    CUTOVER_MAX_ATTEMPTS = 12

    def _cutover(self) -> None:
        """Fence writes, final reconcile, flip routing, report removable."""
        user = self.job["source_user"]
        index = self.job["source_index"]
        state = self.registry.get_state(user, index)
        if state is None:
            state = self.registry.upsert_state(
                self.manager._route_record(self.job, PHASE_FENCING)
            )

        # 1) enter the fence: new mutations block in the proxy middleware
        self.registry.set_phase(user, index, PHASE_FENCING, persist=True)
        self.update(phase=PHASE_FENCING)
        threadlog.info("migration %s: cutover fence engaged", self.job_id)

        last_exc: Exception | None = None
        for attempt in range(1, self.CUTOVER_MAX_ATTEMPTS + 1):
            if self.cancel_event.is_set():
                self._cancelled()
                return
            try:
                # 2) wait for mutations that were already inside the local app
                drained = self.registry.wait_mutating_drained(state)
                if not drained:
                    threadlog.warning(
                        "migration %s: local mutating requests did not drain "
                        "within %.0fs", self.job_id, DRAIN_TIMEOUT
                    )

                # 3) final strict reconciliation against the quiet source
                self._reconcile(strict=True)

                # 4) verify the landing catalog matches the source projects
                verification = self._verify_target()
                self.update(verification=verification)
                if not verification.get("ok"):
                    raise MigrationError(
                        "target catalog verification failed: "
                        f"missing {verification.get('missing_projects')}"
                    )

                # 5) flip the route to active: blocked mutations are released
                route_record = self.manager._route_record(self.job, PHASE_ACTIVE)
                self.registry.activate(route_record)

                # 6) report source storage removable
                self.update(
                    phase=PHASE_READY,
                    cutover_at=_now(),
                    ready_at=_now(),
                    source_storage_removable=True,
                )
                threadlog.info(
                    "migration %s: cutover complete (attempt %s); source "
                    "storage %s is removable",
                    self.job_id, attempt, self.job.get("source_storage_path"),
                )
                return
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                self.add_error(
                    f"cutover attempt {attempt}/{self.CUTOVER_MAX_ATTEMPTS} "
                    f"failed: {type(exc).__name__}: {exc}"
                )
                if attempt < self.CUTOVER_MAX_ATTEMPTS:
                    time.sleep(min(0.1 * (2 ** (attempt - 1)), 2.0))

        # exhausted: release the fence and fail the job
        message = f"cutover failed after {self.CUTOVER_MAX_ATTEMPTS} attempts: {last_exc}"
        self._fail(message, fence_abort=True)

    def _verify_target(self) -> dict[str, Any]:
        assert self.client is not None
        try:
            target_projects = set(self.client.project_names())
        except Exception as exc:  # noqa: BLE001
            return {"ok": False, "error": str(exc)}
        source_projects: set[str] = set()
        with self.xom.keyfs.read_transaction() as tx:
            model = tx.get_model(self.xom)
            stage = model.getstage(
                self.job["source_user"], self.job["source_index"]
            )
            if stage is not None:
                source_projects = {
                    str(normalize_name_safe(n)) for n in stage.list_projects_perstage()
                }
        missing = sorted(source_projects - target_projects)
        result = {
            "ok": not missing,
            "source_projects": len(source_projects),
            "target_projects": len(target_projects),
            "missing_projects": missing[:50],
            "checked_at": _now(),
        }
        if missing:
            threadlog.warning(
                "migration %s: target missing projects %s", self.job_id, missing[:10]
            )
        return result


def normalize_name_safe(name: str) -> str:
    from .normalized import normalize_name

    return str(normalize_name(name))


# ---------------------------------------------------------------------------
# convenience API
# ---------------------------------------------------------------------------

def get_manager(xom: XOM) -> MigrationManager:
    return xom.migration_manager


def start_migration(xom: XOM, params: dict[str, Any]) -> dict[str, Any]:
    return xom.migration_manager.create_job(params)


def get_migration(xom: XOM, migration_id: str) -> dict[str, Any] | None:
    return xom.migration_manager.get_job(migration_id)


def list_migrations(xom: XOM) -> list[dict[str, Any]]:
    return xom.migration_manager.list_jobs()


def wait_for_removable(
    xom: XOM, migration_id: str, timeout: float = 600.0
) -> dict[str, Any]:
    return xom.migration_manager.wait_for_removable(migration_id, timeout=timeout)
