"""Tests for the online index migration feature.

The end-to-end behavior (two real devpi instances, concurrent clients and
the operator CLI) is exercised by the scenario harness used during
development; these tests cover the control-plane state machine, the routing
decision logic and the path rewriting of the routed stage with fast fakes.
"""
from __future__ import annotations

from devpi_server.filestore import get_hashes
from devpi_server.migration import MigrationJob
from devpi_server.migration import MigrationRegistry
from devpi_server.migration import PHASE_ACTIVE
from devpi_server.migration import PHASE_FENCING
from devpi_server.migration import PHASE_READY
from devpi_server.migration import PHASE_SYNCING
from devpi_server.migration import RouteState
from devpi_server.migration_proxy import parse_index_path
from devpi_server.migration_proxy import permission_for
from devpi_server.migration_stage import RoutedStage
import pytest


pytestmark = pytest.mark.notransaction


# ---------------------------------------------------------------------------
# pure routing helpers
# ---------------------------------------------------------------------------

def test_parse_index_path():
    assert parse_index_path("/ops/base/+f/aa/bb/pkg-1.0.whl") == (
        "ops", "base", "/+f/aa/bb/pkg-1.0.whl")
    assert parse_index_path("/ops/base/") == ("ops", "base", "/")
    assert parse_index_path("/ops/base") == ("ops", "base", "")
    # system routes use a '+' prefix and are not index paths
    assert parse_index_path("/+status") is None
    assert parse_index_path("/+migrations/x") == ("+migrations", "x", "")
    assert parse_index_path("/") is None


def test_permission_for_mapping():
    assert permission_for("GET", "/+simple/pkg/") == "pkg_read"
    assert permission_for("HEAD", "/+f/aa/bb/f.whl") == "pkg_read"
    assert permission_for("GET", "/+f/aa/bb/f.whl") == "pkg_read"
    assert permission_for("POST", "/") == "upload"
    assert permission_for("POST", "") == "upload"
    assert permission_for("PUT", "/") == "index_create"
    assert permission_for("PATCH", "/") == "index_modify"
    assert permission_for("DELETE", "/") == "index_delete"
    assert permission_for("DELETE", "/+f/aa/bb/f.whl") == "del_entry"
    assert permission_for("POST", "/+f/aa/bb/toxresult") == "toxresult_upload"
    assert permission_for("DELETE", "/proj/1.0") == "del_verdata"
    assert permission_for("DELETE", "/proj") == "del_project"
    assert permission_for("POST", "/+simple/pkg/refresh") == "pkg_read"


def test_registry_fence_decision_and_event():
    reg = MigrationRegistry.__new__(MigrationRegistry)
    state = RouteState({
        "user": "ops", "index": "base", "phase": PHASE_SYNCING,
        "target_url": "http://target", "target_user": "ops",
        "target_index": "landing",
    })
    reg._routes = {"ops/base": state}

    decision, got_state = reg.dispatch_decision("ops", "base", "POST")
    assert decision == "local" and got_state is state
    assert state.mutating_inflight == 1
    reg.finish_local(state, "POST")
    assert state.mutating_inflight == 0

    state.set_phase(PHASE_FENCING)
    assert not state.cutover_done.is_set()
    decision, _ = reg.dispatch_decision("ops", "base", "POST")
    assert decision == "wait"
    # safe reads still go local during the fence
    decision, _ = reg.dispatch_decision("ops", "base", "GET")
    assert decision == "local"
    reg.finish_local(state, "GET")

    state.set_phase(PHASE_ACTIVE)
    assert state.cutover_done.is_set()
    decision, _ = reg.dispatch_decision("ops", "base", "POST")
    assert decision == "proxy"
    decision, _ = reg.dispatch_decision("ops", "base", "GET")
    assert decision == "proxy"

    assert reg.get_active_route("ops", "base")["target_index"] == "landing"
    assert reg.get_active_route("nobody", "missing") is None


# ---------------------------------------------------------------------------
# fake target and full state machine
# ---------------------------------------------------------------------------

class FakeTarget:
    """In-memory stand-in for the receiving devpi instance."""

    def __init__(self, record):
        self.record = record
        self.landing_created = False
        self.uploads = []
        self.deletes = []
        self.registered = []

    def ensure_landing(self, job_id, source_name):
        self.landing_created = True
        return "created"

    def register_version(self, metadata):
        self.registered.append(metadata)

    def upload_release_file(self, project, version, basename, fileobj):
        data = fileobj.read()
        self.uploads.append((project, version, basename, data))

    def delete_file(self, target_relpath):
        self.deletes.append(target_relpath)
        return True

    def project_names(self):
        return ["migpkg"]

    def project_version_data(self, project):
        return {}

    def close(self):
        pass


def _seed_source_index(xom):
    content = b"HELLO-MIGRATION-CONTENT"
    with xom.keyfs.write_transaction():
        user = xom.model.create_user("ops", password="opspw")
        stage = user.create_stage("base", type="stage", volatile=True)
        stage.set_versiondata({"name": "migpkg", "version": "1.0.0"})
        stage.store_releasefile(
            "migpkg", "1.0.0", "migpkg-1.0.0-py3-none-any.whl",
            content, hashes=get_hashes(content),
        )
        physical = (
            xom.config.server_path / "+files" / "ops" / "base"
            / "+f"
        )
    return content, physical


def test_manager_runs_migration_to_ready_and_reports_removable(xom):
    content, files_root = _seed_source_index(xom)
    assert files_root.exists()

    manager = xom.migration_manager
    fake = FakeTarget({})
    manager.client_factory = lambda record: fake

    params = {
        "source": "ops/base",
        "target_url": "http://target.example",
        "target_user": "ops",
        "target_password": "secret",
        "landing_user": "ops",
        "landing_index": "landing",
        "auto_cutover": True,
        "sync_interval": 0.01,
    }
    # build the job record inside a transaction (the HTTP layer provides
    # one in production), persist and commit it, then run the worker
    # synchronously in this thread (deterministic, no thread races)
    with xom.keyfs.write_transaction():
        job = manager.build_job(params)
        manager.save_job(job)
    worker = MigrationJob(manager, job)
    worker.run()

    final = manager.get_job(job["id"])
    assert final["phase"] == PHASE_READY, final.get("last_error")
    assert final["source_storage_removable"] is True
    assert fake.landing_created is True
    assert len(fake.uploads) == 1
    project, version, basename, data = fake.uploads[0]
    assert (project, version, basename) == (
        "migpkg", "1.0.0", "migpkg-1.0.0-py3-none-any.whl")
    assert data == content
    # the route is live in the registry
    route = manager.registry.get_active_route("ops", "base")
    assert route is not None
    assert route["target_index"] == "landing"
    assert route["phase"] == PHASE_ACTIVE

    # removing source storage only deletes the per-index +files subtree
    updated = manager.remove_source_storage(job["id"])
    assert updated["source_storage_removed"] is True
    assert not (xom.config.server_path / "+files" / "ops" / "base").exists()
    # the team index storage (sibling) is untouched
    assert (xom.config.server_path / "+files" / "ops").exists()


def test_cutover_conflict_with_existing_target_index(xom):
    _seed_source_index(xom)
    manager = xom.migration_manager

    class ConflictTarget(FakeTarget):
        def ensure_landing(self, job_id, source_name):
            from devpi_server.migration import MigrationConflict

            raise MigrationConflict("target index already exists")

    manager.client_factory = ConflictTarget
    params = {
        "source_user": "ops",
        "source_index": "base",
        "target_url": "http://target.example",
        "target_user": "ops",
        "target_password": "secret",
        "landing_index": "occupied",
        "auto_cutover": False,
    }
    with xom.keyfs.write_transaction():
        job = manager.build_job(params)
        manager.save_job(job)
    worker = MigrationJob(manager, job)
    # _run catches the landing conflict and marks the job failed
    worker.run()
    final = manager.get_job(job["id"])
    assert final["phase"] == "failed"
    assert "already exists" in (final.get("last_error") or "")


# ---------------------------------------------------------------------------
# routed stage path rewriting
# ---------------------------------------------------------------------------

class FakeCatalogReader:
    target_key = ("http://target.example", "ops", "landing")

    def project_names(self):
        return ["migpkg"]

    def project_versions(self, project):
        return {
            "1.0.0": {
                "name": "migpkg",
                "version": "1.0.0",
                "requires_python": None,
                "+links": [{
                    "rel": "releasefile",
                    "href": (
                        "http://target.example/ops/landing/+f/aa/"
                        "bb/migpkg-1.0.0-py3-none-any.whl"
                    ),
                    "hash_spec": "sha256=abcd",
                    "hashes": {"sha256": "abcd"},
                    "log": [],
                }],
            }
        }

    def invalidate(self):
        pass

    def close(self):
        pass


def test_routed_stage_rewrites_target_paths_to_source(xom):
    route = {
        "migration_id": "mig-test",
        "phase": PHASE_ACTIVE,
        "user": "ops",
        "index": "base",
        "target_url": "http://target.example",
        "target_user": "ops",
        "target_index": "landing",
        "target_auth": {},
    }
    customizer_cls = type(
        "C", (), {"__init__": lambda self, stage: None, "readonly": False})
    stage = RoutedStage(
        xom, "ops", "base", {"type": "stage"}, customizer_cls, route)
    stage._reader = FakeCatalogReader()

    links = stage.get_simplelinks_perstage("migpkg")
    assert len(links) == 1
    link = list(links)[0]
    assert link.key == "migpkg-1.0.0-py3-none-any.whl"
    # links presented to clients keep the ORIGINAL source prefix so the
    # source entry proxy (and team inheritance) resolves them correctly
    assert link.href.startswith(
        "ops/base/+f/aa/bb/migpkg-1.0.0-py3-none-any.whl#sha256=abcd")
    assert "ops/landing" not in link.href

    verdata = stage.get_versiondata_perstage("migpkg", "1.0.0")
    elink = verdata["+elinks"][0]
    assert elink["entrypath"].startswith("ops/base/+f/")
    assert stage.list_projects_perstage() == {"migpkg"}
    assert "1.0.0" in stage.list_versions_perstage("migpkg")
