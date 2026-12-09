"""Remote-backed stage for an index whose storage has been migrated.

After cutover the source index ``user/index`` still exists in the local
configuration (so the team index's ``bases`` reference and all local ACLs
keep working), but its data now lives in the landing index on the target
devpi instance.  :class:`RoutedStage` presents the target catalog through the
normal :class:`devpi_server.model.PrivateStage` read API, rewriting target
entry paths back to the original source ``user/index`` prefix.  The HTTP
proxy middleware handles the actual file/Simple traffic for direct clients;
this stage is what makes server-side inheritance merges (the team index
Simple pages and JSON APIs) reflect the current target state, including
writes and deletes performed after cutover.
"""
from __future__ import annotations

from .model import PrivateStage
from .model import Rel
from .normalized import normalize_name
from typing import TYPE_CHECKING
from urllib.parse import urlparse
import requests
import threading
import time


if TYPE_CHECKING:
    from .main import XOM
    from typing import Any


class RemoteCatalogError(Exception):
    pass


class RemoteCatalogReader:
    """Cached read-only access to the target landing index catalog."""

    TTL = 0.5

    def __init__(self, xom: XOM, route: dict[str, Any]) -> None:
        self.xom = xom
        self.route = route
        self.target_url = str(route["target_url"]).rstrip("/")
        self.target_user = route["target_user"]
        self.target_index = route["target_index"]
        self.target_key = (
            self.target_url, self.target_user, self.target_index,
        )
        auth = route.get("target_auth") or {}
        secret = auth.get("password") or auth.get("token") or ""
        self._authorization = None
        if secret:
            from .migration import basic_auth_header

            self._authorization = basic_auth_header(self.target_user, secret)
        self._session = requests.Session()
        self._session.headers.update({"User-Agent": "devpi-migration-route/1"})
        self._lock = threading.Lock()
        self._project_names_cache: tuple[float, list[str]] | None = None
        self._project_cache: dict[str, tuple[float, dict[str, Any]]] = {}

    def invalidate(self) -> None:
        with self._lock:
            self._project_names_cache = None
            self._project_cache.clear()

    def _get_json(self, path: str, accept: str = "application/json") -> Any:
        headers = {"Accept": accept}
        if self._authorization:
            headers["Authorization"] = self._authorization
        url = f"{self.target_url}{path}"
        try:
            response = self._session.get(
                url, headers=headers, timeout=(10.0, 60.0)
            )
        except requests.RequestException as exc:
            raise RemoteCatalogError(
                f"cannot reach migrated target {url}: {exc}"
            ) from exc
        if response.status_code == 404:
            return None
        if response.status_code != 200:
            raise RemoteCatalogError(
                f"target {url} returned {response.status_code}: "
                f"{response.text[:500]}"
            )
        try:
            return response.json()
        except ValueError as exc:
            raise RemoteCatalogError(f"target {url} returned invalid JSON") from exc

    def project_names(self) -> list[str]:
        now = time.monotonic()
        with self._lock:
            cached = self._project_names_cache
            if cached is not None and now - cached[0] < self.TTL:
                return list(cached[1])
        data = self._get_json(
            f"/{self.target_user}/{self.target_index}/+simple/",
            accept="application/vnd.pypi.simple.v1+json, application/json",
        )
        names = [item["name"] for item in (data or {}).get("projects", [])]
        with self._lock:
            self._project_names_cache = (time.monotonic(), names)
        return list(names)

    def project_versions(self, project: str) -> dict[str, dict[str, Any]]:
        """Return ``{version: view_versiondata}`` from the target JSON API."""
        now = time.monotonic()
        with self._lock:
            cached = self._project_cache.get(project)
            if cached is not None and now - cached[0] < self.TTL:
                return cached[1]
        data = self._get_json(
            f"/{self.target_user}/{self.target_index}/{normalize_name(project)}",
        )
        if data is None:
            result: dict[str, dict[str, Any]] = {}
        else:
            result = data.get("result", {}) or {}
        with self._lock:
            self._project_cache[project] = (time.monotonic(), result)
        return result

    def close(self) -> None:
        self._session.close()


def _entrypath_from_href(href: str) -> str:
    """Extract a bare ``user/index/+f/...`` relpath from a link href."""
    parsed = urlparse(href)
    path = parsed.path or href
    path = path.removeprefix("/")
    return path


class RoutedStage(PrivateStage):
    """A private index whose authoritative data lives on the target."""

    def __init__(
        self,
        xom: XOM,
        username: str,
        index: str,
        ixconfig: Any,
        customizer_cls: type,
        route: dict[str, Any],
    ) -> None:
        super().__init__(
            xom,
            username=username,
            index=index,
            ixconfig=ixconfig,
            customizer_cls=customizer_cls,
        )
        self._migration_route = route
        self._reader: RemoteCatalogReader = xom.migration_registry.reader_for(route)
        self._target_prefix = (
            f"{route['target_user']}/{route['target_index']}/"
        )
        self._source_prefix = f"{self.username}/{self.index}/"

    # -- path rewriting ----------------------------------------------------

    def _rewrite_entrypath(self, target_entrypath: str) -> str:
        bare = target_entrypath.split("#", 1)[0]
        if bare.startswith(self._target_prefix):
            return self._source_prefix + bare[len(self._target_prefix):]
        # href-derived paths should always carry the landing prefix; be
        # defensive and return as-is otherwise.
        return bare

    def _reconstruct_versiondata(
        self, project: str, version: str, view_data: dict[str, Any]
    ) -> dict[str, Any]:
        """Convert target ``project_get`` JSON back to internal verdata."""
        metadata: dict[str, Any] = {
            key: value
            for key, value in view_data.items()
            if not key.startswith("+")
        }
        elinks: list[dict[str, Any]] = []
        for link in view_data.get("+links", []) or []:
            href = link.get("href") or ""
            entrypath = _entrypath_from_href(href) if href else link.get("entrypath", "")
            if not entrypath:
                continue
            source_entrypath = self._rewrite_entrypath(entrypath)
            linkdict: dict[str, Any] = {
                "rel": link.get("rel", str(Rel.ReleaseFile)),
                "entrypath": source_entrypath,
                "hash_spec": link.get("hash_spec", ""),
                "hashes": dict(link.get("hashes") or {}),
                "_log": list(link.get("log") or []),
            }
            if link.get("for_href") or link.get("for_entrypath"):
                for_href = link.get("for_href")
                for_path = (
                    _entrypath_from_href(for_href)
                    if for_href
                    else link.get("for_entrypath", "")
                )
                if for_path:
                    linkdict["for_entrypath"] = self._rewrite_entrypath(for_path)
            elinks.append(linkdict)
        metadata["+elinks"] = elinks
        return metadata

    def _project_view(self, project: str) -> dict[str, dict[str, Any]]:
        try:
            return self._reader.project_versions(project)
        except RemoteCatalogError as exc:
            raise self.UpstreamError(str(exc)) from exc

    # -- per-stage read API ------------------------------------------------

    def list_projects_perstage(self) -> set[str]:
        try:
            return {normalize_name(name) for name in self._reader.project_names()}
        except RemoteCatalogError as exc:
            raise self.UpstreamError(str(exc)) from exc

    def has_project_perstage(self, project: str) -> bool:
        return normalize_name(project) in self.list_projects_perstage()

    def list_versions_perstage(self, project: str) -> set[str]:
        return set(self._project_view(project).keys())

    def get_versiondata_perstage(self, project: str, version: str, readonly: bool = True) -> dict[str, Any]:
        view = self._project_view(project)
        view_data = view.get(version)
        if not view_data:
            return {}
        reconstructed = self._reconstruct_versiondata(project, version, view_data)
        if not readonly:
            from .readonly import get_mutable_deepcopy

            return get_mutable_deepcopy(reconstructed)
        return reconstructed

    def get_simplelinks_perstage(self, project: str) -> Any:
        from .model import ELink
        from .model import SimpleLinks
        from .model import join_links_data
        from .model import make_key_and_href

        links: list[tuple[str, str]] = []
        requires_python: list[str | None] = []
        view = self._project_view(project)
        for version in sorted(view.keys()):
            verdata = self._reconstruct_versiondata(
                project, version, view[version]
            )
            for linkdict in verdata.get("+elinks", []):
                if linkdict.get("rel") != str(Rel.ReleaseFile):
                    continue
                elink = ELink(self.filestore, linkdict, normalize_name(project), version)
                key, href = make_key_and_href(elink)
                links.append((key, href))
                requires_python.append(verdata.get("requires_python"))
        yanked: list[None] = [None] * len(links)
        return SimpleLinks(
            join_links_data(links, requires_python, yanked),
            core_metadata=True,
        )

    # Routed stages never store data locally; write paths must not be used
    # through the model (HTTP traffic is proxied before reaching views).
    def add_project_name(self, project: str | Any) -> None:  # pragma: no cover
        raise self.ReadonlyIndex(
            f"index {self.name} is migrated and served by the target instance"
        )
