"""End-to-end HTTP tests for the resumable release-file change ledger.

These tests drive a real devpi WSGI app through the functional test helpers:
actual wheel uploads, removals and same-name re-uploads, then exercise the
root-only ``/+audit`` API including paging, confirmation, the explicit
expired-position error, history compaction past a paused consumer and a full
XOM restart that resumes from the last confirmed position.
"""

from __future__ import annotations

import pytest


# notransaction keeps the autouse auto_transact fixture from holding the main
# thread's KeyFS transaction while the request tween needs to open its own;
# with_notifier starts the change-notification thread like production.
pytestmark = [pytest.mark.notransaction, pytest.mark.with_notifier]

IDX = "root/dev"


def _open(mapp):
    r = mapp.testapp.post_json(f"/+audit/{IDX}/open", expect_errors=True)
    assert r.status_code == 200, r.text
    return r.json["result"]


def _changes(mapp, position, *, limit=None, expect_errors=False):
    from urllib.parse import urlencode

    params = {"position": position}
    if limit is not None:
        params["limit"] = limit
    url = f"/+audit/{IDX}/changes?{urlencode(params)}"
    r = mapp.testapp.get_json(url, expect_errors=True)
    if not expect_errors:
        assert r.status_code == 200, r.text
    return r


def _confirm(mapp, position):
    r = mapp.testapp.post_json(
        f"/+audit/{IDX}/confirm", {"position": position}, expect_errors=True
    )
    assert r.status_code == 200, r.text
    return r.json["result"]


def _filenames(page):
    return {
        (entry["serial"], change["filename"]): change["change"]
        for entry in page["entries"]
        for change in entry["changes"]
    }


def test_audit_requires_root(mapp):
    mapp.login_root()
    mapp.create_index("dev")

    # anonymous is challenged
    mapp.logout()
    r = mapp.testapp.get_json(f"/+audit/{IDX}", expect_errors=True)
    assert r.status_code == 401

    # a regular authenticated user is forbidden
    mapp.create_user("alice", "alice-pw")
    mapp.login("alice", "alice-pw")
    r = mapp.testapp.post_json(
        f"/+audit/{IDX}/open", expect_errors=True
    )
    assert r.status_code == 403


def test_full_upload_replace_remove_lifecycle(mapp):
    mapp.login_root()
    mapp.create_index("dev")
    opened = _open(mapp)
    # opening at the current position never offers pre-open history
    assert opened["position"] == -1

    wheel = "demo-1.0-py3-none-any.whl"
    first = b"first-content" * 100
    mapp.upload_file_pypi(
        wheel, first, name="demo", version="1.0",
        indexname=IDX, waithooks=True,
    )
    # same-name re-upload with different content
    second = b"second-content-different" * 100
    mapp.upload_file_pypi(
        wheel, second, name="demo", version="1.0",
        indexname=IDX, waithooks=True,
    )
    mapp.delete_project("demo", indexname=IDX, waithooks=True)

    page = _changes(mapp, opened["opened_at_serial"], limit=100).json["result"]
    by_file = _filenames(page)
    changes_for_wheel = [
        change
        for serial_fn, change in sorted(by_file.items())
        if serial_fn[1] == wheel
    ]
    # add, then replace, then remove for the same logical release file
    assert "added" in changes_for_wheel
    assert "replaced" in changes_for_wheel
    assert "removed" in changes_for_wheel

    # the replaced record carries both summaries and they differ by hash
    replaced = [
        change
        for entry in page["entries"]
        for change in entry["changes"]
        if change["change"] == "replaced"
    ]
    assert len(replaced) == 1
    assert replaced[0]["before"]["hash_spec"] != replaced[0]["after"]["hash_spec"]
    assert replaced[0]["project"] == "demo"
    assert replaced[0]["version"] == "1.0"
    assert replaced[0]["filename"] == wheel

    # identity tuple is normalized project / version / filename
    assert all(
        change["project"] == "demo"
        for entry in page["entries"]
        for change in entry["changes"]
    )


def test_paging_keeps_commit_together_and_reread_is_stable(mapp):
    mapp.login_root()
    mapp.create_index("dev")
    opened = _open(mapp)
    position = opened["opened_at_serial"]

    # three separate upload commits
    for i in range(3):
        mapp.upload_file_pypi(
            f"pkg-{i}.0-py3-none-any.whl",
            f"content-{i}".encode() * 50,
            name="pkg",
            version=f"{i}.0",
            indexname=IDX,
            waithooks=True,
        )

    first = _changes(mapp, position, limit=2).json["result"]
    assert first["returned_commit_count"] == 2
    # each commit is one page entry holding all of its files together
    assert all(isinstance(entry["changes"], list) for entry in first["entries"])

    # re-reading the same position returns identical delivered data
    again = _changes(mapp, position, limit=2).json["result"]
    assert again["entries"] == first["entries"]

    rest = _changes(
        mapp, first["next_position"], limit=2
    ).json["result"]
    assert rest["returned_commit_count"] == 1


def test_confirm_prunes_and_expired_position_is_explicit(mapp):
    mapp.login_root()
    mapp.create_index("dev")
    opened = _open(mapp)
    position = opened["opened_at_serial"]

    mapp.upload_file_pypi(
        "a-1.0-py3-none-any.whl", b"a" * 100, name="a", version="1.0",
        indexname=IDX, waithooks=True,
    )
    mapp.upload_file_pypi(
        "b-1.0-py3-none-any.whl", b"b" * 100, name="b", version="1.0",
        indexname=IDX, waithooks=True,
    )
    page = _changes(mapp, position, limit=100).json["result"]
    serials = [entry["serial"] for entry in page["entries"]]
    first_commit = serials[0]

    cursor = _confirm(mapp, first_commit)
    assert cursor["confirmed_serial"] == first_commit

    # confirmation cannot move backwards
    r = mapp.testapp.post_json(
        f"/+audit/{IDX}/confirm",
        {"position": first_commit - 1},
        expect_errors=True,
    )
    assert r.status_code == 400

    # reading at the pruned position is an explicit 410, never a skipped gap
    r = _changes(mapp, position, limit=100, expect_errors=True)
    assert r.status_code == 410
    assert r.json["type"] == "audit:position-expired"
    assert r.json["result"]["retained_from"] == first_commit

    # unconfirmed changes after the confirmed point remain available
    rest = _changes(mapp, first_commit, limit=100).json["result"]
    assert [entry["serial"] for entry in rest["entries"]] == serials[1:]


def test_paused_consumer_catches_up_after_compaction(mapp):
    mapp.login_root()
    mapp.create_index("dev")
    opened = _open(mapp)
    position = opened["opened_at_serial"]

    # upload then remove inside one interval: the index ends with no files,
    # but the audit ledger must keep both events
    ghost = "ghost-1.0-py3-none-any.whl"
    mapp.upload_file_pypi(
        ghost, b"ghost-bytes" * 50, name="ghost", version="1.0",
        indexname=IDX, waithooks=True,
    )
    upload_serial = mapp.xom.keyfs.get_current_serial()
    mapp.delete_project("ghost", indexname=IDX, waithooks=True)
    remove_serial = mapp.xom.keyfs.get_current_serial()

    # the ordinary index now shows nothing
    r = mapp.testapp.get_json(f"/{IDX}")
    assert ghost not in r.json["result"]["projects"]

    # compact KeyFS history beyond the consumer's (paused) position
    target = mapp.xom.keyfs.get_current_serial()
    r = mapp.testapp.post_json(
        "/+history-compaction", {"serial": target}, expect_errors=True
    )
    assert r.status_code == 202, r.text
    final = _poll_compaction(mapp)
    assert final["phase"] == "completed"
    assert final["lower_serial"] >= remove_serial

    # the ledger still reconstructs the invisible add+remove from its own DB
    page = _changes(mapp, position, limit=100).json["result"]
    flat = _filenames(page)
    assert flat[(upload_serial, ghost)] == "added"
    assert flat[(remove_serial, ghost)] == "removed"


def test_restart_resumes_from_last_confirmed_position(
    makexom, maketestapp, secretfile
):
    from test_devpi_server.plugin import Mapp
    from urllib.parse import urlencode

    # build the first XOM with the same secret the restarted one will use so
    # credentials remain valid across the restart
    xom = makexom(("--secretfile", secretfile))
    app = maketestapp(xom)
    mapp = Mapp(app)
    mapp.xom = xom
    mapp.login_root()
    mapp.create_index("dev")
    opened = _open(mapp)
    position = opened["opened_at_serial"]

    for i in range(4):
        mapp.upload_file_pypi(
            f"rs-{i}.0-py3-none-any.whl",
            f"rs-{i}".encode() * 40,
            name="rs",
            version=f"{i}.0",
            indexname=IDX,
            waithooks=True,
        )
    page = _changes(mapp, position, limit=100).json["result"]
    serials = [entry["serial"] for entry in page["entries"]]
    # confirm the first two commits, leave the rest unconfirmed
    _confirm(mapp, serials[1])

    serverdir = mapp.xom.config.server_path
    storage_opts = _storage_args(mapp)
    mapp.xom.thread_pool.kill()

    xom2 = makexom(
        (
            "--serverdir", str(serverdir),
            "--secretfile", secretfile,
            *storage_opts,
        )
    )
    app2 = maketestapp(xom2)
    # the shared secret keeps the issued credentials valid across restart
    app2.set_auth("root", mapp.auth[1])

    # status after restart remembers the confirmed position
    r = app2.get_json(f"/+audit/{IDX}")
    assert r.json["result"]["confirmed_serial"] == serials[1]

    # the ledger resumes exactly after the confirmed position and still has
    # every unconfirmed change
    url = (
        f"/+audit/{IDX}/changes?"
        + urlencode({"position": serials[1], "limit": 100})
    )
    r = app2.get_json(url)
    got = [entry["serial"] for entry in r.json["result"]["entries"]]
    assert got == serials[2:]

    # publishing and re-reading still work after recovery
    mapp2 = Mapp(app2)
    mapp2.xom = xom2
    mapp2.auth = ("root", app2.auth[1])
    mapp2.use(IDX)
    mapp2.set_versiondata(dict(name="after", version="9.0"), waithooks=True)
    mapp2.upload_file_pypi(
        "after-9.0-py3-none-any.whl",
        b"after-restart" * 20,
        name="after",
        version="9.0",
        indexname=IDX,
        waithooks=True,
    )
    new_head = xom2.keyfs.get_current_serial()
    tail_url = (
        f"/+audit/{IDX}/changes?"
        + urlencode({"position": serials[-1], "limit": 100})
    )
    r2 = app2.get_json(tail_url)
    assert r2.json["result"]["entries"][0]["serial"] == new_head


def test_compaction_blocked_until_ledger_durable(mapp):
    from devpi_server.audit_ledger import AuditLedgerError

    mapp.login_root()
    mapp.create_index("dev")
    _open(mapp)
    mapp.upload_file_pypi(
        "gate-1.0-py3-none-any.whl", b"g" * 100, name="gate", version="1.0",
        indexname=IDX, waithooks=True,
    )
    target = mapp.xom.keyfs.get_current_serial()
    manager = mapp.xom.audit_ledger_manager

    # force the durability gate to fail: compaction must abort and KeyFS
    # history must stay fully readable (lower bound unchanged)
    def boom(_serial):
        raise AuditLedgerError("ledger unavailable")

    mapp.xom.keyfs.add_pre_compaction_hook(boom)
    r = mapp.testapp.post_json(
        "/+history-compaction", {"serial": target}, expect_errors=True
    )
    # the job is accepted but fails in the background worker
    assert r.status_code == 202
    final = _poll_compaction(mapp)
    assert final["phase"] == "failed"
    assert mapp.xom.keyfs.history_lower_serial == -1

    # remove the failing hook; the registered ledger gate now succeeds and the
    # same compaction goes through because the ledger has caught up
    mapp.xom.keyfs._pre_compaction_hooks.remove(boom)
    manager.reconcile()
    r = mapp.testapp.post_json(
        "/+history-compaction", {"serial": target}, expect_errors=True
    )
    assert r.status_code == 202
    final = _poll_compaction(mapp)
    assert final["phase"] == "completed", final
    assert final["lower_serial"] == target


def _poll_compaction(mapp, timeout=30.0, poll=0.05):
    import time

    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        r = mapp.testapp.get_json("/+history-compaction", expect_errors=True)
        assert r.status_code == 200
        last = r.json["result"]
        if last["phase"] in ("completed", "failed"):
            return last
        time.sleep(poll)
    raise AssertionError(f"compaction did not finish: {last}")


def _storage_args(mapp):
    # reuse the same storage backend selection for the restarted XOM
    xom = mapp.xom
    name = xom.config.storage_info["name"]
    return () if name == "sqlite" else (f"--storage={name}",)
