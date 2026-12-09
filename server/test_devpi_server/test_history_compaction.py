"""Tests for online KeyFS history compaction.

Covers the administrator control plane (KeyFS API and HTTP endpoints),
the semantics required by the task:

* compaction at an existing serial S keeps reads at S and later serials,
  including values written before S and never changed;
* new transactions below S fail with a clear HistoryUnavailable;
* transactions opened before compaction keep their pinned view (including
  keys read for the first time after the switch and deleted keys);
* serial numbers never change and the lower bound never moves backwards;
* compaction reclaims disk space and survives reopening;
* the HTTP control plane is root-only and keeps upload/Simple/download/
  delete semantics working.
"""

from __future__ import annotations

from devpi_server.history_compaction import HistoryCompactionError
from devpi_server.keyfs import HistoryUnavailable
from devpi_server.keyfs import KeyFS
from devpi_server.keyfs import Transaction
from devpi_server.mythread import ThreadPool
from pathlib import Path
import os
import pytest
import random
import threading
import time


pytestmark = pytest.mark.notransaction


# ---------------------------------------------------------------------------
# fixtures: a bare KeyFS (the plugin's ``keyfs`` fixture is XOM-backed and
# already contains the initialized root user; module-local fixtures keep
# serial arithmetic exact, mirroring test_keyfs.py)
# ---------------------------------------------------------------------------


@pytest.fixture
def pool():
    pool = ThreadPool()
    try:
        yield pool
    finally:
        pool.kill()


@pytest.fixture
def keyfs(gen_path, pool, storage, storage_io_file_factory):
    kfs = KeyFS(gen_path(), storage, io_file_factory=storage_io_file_factory)
    pool.register(kfs.notifier)
    return kfs


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def _disk_blocks(path: Path) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            p = Path(root) / name
            try:
                total += p.stat().st_blocks * 512
            except FileNotFoundError:
                pass
    return total


def _reopen(keyfs, storage, storage_io_file_factory) -> KeyFS:
    return KeyFS(keyfs.base_path, storage, io_file_factory=storage_io_file_factory)


def _poll_http_status(mapp, timeout: float = 30.0, poll: float = 0.05):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        r = mapp.testapp.get_json("/+history-compaction", expect_errors=True)
        assert r.status_code == 200, r.text
        last = r.json["result"]
        if last["phase"] in ("completed", "failed"):
            return last
        time.sleep(poll)
    raise AssertionError(f"compaction did not finish: {last}")


def _start_http_compaction(mapp, serial: int) -> dict:
    r = mapp.testapp.post_json(
        "/+history-compaction", {"serial": serial}, expect_errors=True
    )
    assert r.status_code == 202, r.text
    return r.json["result"]


# ---------------------------------------------------------------------------
# KeyFS level semantics
# ---------------------------------------------------------------------------


def test_compact_snapshot_preserves_unchanged_values_and_deletions(keyfs):
    main = keyfs.add_key("HC_MAIN", "hc/main", dict)
    static = keyfs.add_key("HC_STATIC", "hc/static", str)
    deleted = keyfs.add_key("HC_DELETED", "hc/deleted", dict)

    # serial 0: all three keys get values
    with keyfs.write_transaction():
        main.set({"step": 0})
        static.set("unchanged-before-S")
        deleted.set({"keep": True})
    # serial 1
    with keyfs.write_transaction():
        main.set({"step": 1})
    # serial 2: the deleted key is removed
    with keyfs.write_transaction():
        main.set({"step": 2})
        deleted.delete()
    # serial 3
    with keyfs.write_transaction():
        main.set({"step": 3})
    # serial 4 (current)
    with keyfs.write_transaction():
        main.set({"step": 4})

    assert keyfs.get_current_serial() == 4
    S = 2
    status = keyfs.compact_history(S)
    assert status["phase"] == "completed"
    assert status["target_serial"] == S
    assert status["lower_serial"] == S
    assert status["min_read_serial"] == S
    assert keyfs.history_lower_serial == S
    # commit serials are untouched
    assert keyfs.get_current_serial() == 4

    # reads at S see the state of serial 2
    with keyfs.read_transaction(at_serial=S) as tx:
        assert tx.get(main) == {"step": 2}
        # value written at serial 0 and never changed survives the prefix
        assert tx.get(static) == "unchanged-before-S"
        # deletion at serial 2 is represented in the S view
        assert not tx.exists(deleted)
        assert tx.get(deleted) == {}

    # reads at later serials follow the tail
    with keyfs.read_transaction(at_serial=4) as tx:
        assert tx.get(main) == {"step": 4}
        assert tx.get(static) == "unchanged-before-S"
        assert not tx.exists(deleted)

    # a new transaction below S is rejected with a clear error
    with pytest.raises(HistoryUnavailable) as excinfo:
        with keyfs.read_transaction(at_serial=S - 1):
            pass
    assert excinfo.value.serial == S - 1
    assert excinfo.value.lower_serial == S
    assert "no longer available" in str(excinfo.value)

    # status query reports completion and the new earliest serial
    current_status = keyfs.history_compaction_status()
    assert current_status["phase"] == "completed"
    assert current_status["completed"] is True
    assert current_status["lower_serial"] == S
    assert current_status["min_read_serial"] == S


def test_old_transaction_keeps_view_for_lazy_reads_and_deletions(keyfs):
    a = keyfs.add_key("OLD_A", "old/a", bytes)
    b = keyfs.add_key("OLD_B", "old/b", bytes)
    d = keyfs.add_key("OLD_D", "old/d", dict)

    with keyfs.write_transaction():  # serial 0
        a.set(b"A0" + b"x" * 100)
        b.set(b"B0" + b"y" * 100)
        d.set({"alive": True})
    with keyfs.write_transaction():  # serial 1
        a.set(b"A1" + b"x" * 100)
        d.delete()
    with keyfs.write_transaction():  # serial 2
        b.set(b"B2" + b"y" * 100)

    # long-lived read transaction pinned at serial 1; read only A upfront
    old_tx = Transaction(keyfs, at_serial=1)
    assert old_tx.get(a) == b"A1" + b"x" * 100

    status = keyfs.compact_history(2)
    assert status["phase"] == "completed"
    # the old transaction must still serve its pinned view for keys it has
    # never read before (first read in this transaction after compaction)
    assert old_tx.get(b) == b"B0" + b"y" * 100
    assert not old_tx.exists(d)
    assert old_tx.get(d) == {}
    assert old_tx.get(a) == b"A1" + b"x" * 100
    # the bundle backing the view exists and is counted as auxiliary data
    view_files = list((keyfs.base_path / "history" / "views").glob("*.hcview"))
    assert view_files, "expected a view bundle for the protected reader"

    # a fresh transaction at S=2 sees the newest state
    with keyfs.read_transaction(at_serial=2) as tx:
        assert tx.get(a) == b"A1" + b"x" * 100
        assert tx.get(b) == b"B2" + b"y" * 100
        assert not tx.exists(d)

    old_tx.rollback()


def test_multiple_old_readers_and_concurrent_writers(keyfs):
    keys = [keyfs.add_key(f"CC{j}", f"cc/key-{j}", bytes) for j in range(8)]
    for i in range(64):
        with keyfs.write_transaction():
            keys[i % 8].set(f"warm-{i:06d}".encode() * 8)

    # several old read transactions at distinct serials stay open
    old = []
    expectations = {}
    for T, kj in [(10, 0), (27, 3), (48, 6)]:
        tx = Transaction(keyfs, at_serial=T)
        tx.get(keys[kj])  # touch one key
        old.append((T, tx))
        with keyfs.read_transaction(at_serial=T) as rt:
            expectations[T] = [bytes(rt.get(k)) for k in keys]

    errors: list[BaseException] = []
    serials: list[int] = []
    slog = threading.Lock()

    def writer(caller: int, count: int) -> None:
        try:
            for i in range(count):
                tx = Transaction(keyfs, write=True)
                tx.set(keys[(caller * 3 + i) % 8], f"c{caller}-{i:05d}".encode() * 16)
                serial = tx.commit()
                with slog:
                    serials.append(serial)
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [
        threading.Thread(target=writer, args=(0, 60)),
        threading.Thread(target=writer, args=(1, 60)),
    ]
    for t in threads:
        t.start()
    time.sleep(0.1)
    S = keyfs.get_current_serial() - 32
    status = keyfs.compact_history(S)
    assert status["phase"] == "completed", status
    for t in threads:
        t.join(timeout=60)
        assert not t.is_alive()

    assert not errors, errors
    assert len(serials) == 120
    assert sorted(serials) == list(range(64, 184))
    assert keyfs.get_current_serial() == 183

    for T, tx in old:
        for j, k in enumerate(keys):
            assert bytes(tx.get(k)) == expectations[T][j], (T, j)
        tx.rollback()

    with pytest.raises(HistoryUnavailable):
        with keyfs.read_transaction(at_serial=S - 1):
            pass


def test_compaction_persists_across_reopen_and_moves_forward_only(
    keyfs, storage, storage_io_file_factory
):
    k = keyfs.add_key("PERSIST", "persist/key", dict)
    for i in range(6):
        with keyfs.write_transaction():
            k.set({"i": i})
    keyfs.compact_history(3)

    keyfs2 = _reopen(keyfs, storage, storage_io_file_factory)
    assert keyfs2.history_lower_serial == 3
    with keyfs2.read_transaction(at_serial=3) as tx:
        assert tx.get(k) == {"i": 3}
    with pytest.raises(HistoryUnavailable):
        with keyfs2.read_transaction(at_serial=2):
            pass

    k2 = keyfs2.add_key("PERSIST", "persist/key", dict)
    with keyfs2.write_transaction():
        k2.set({"i": 6})
    assert keyfs2.get_current_serial() == 6
    with keyfs2.read_transaction() as tx:
        assert tx.get(k2) == {"i": 6}

    status = keyfs2.compact_history(6)
    assert status["phase"] == "completed"
    assert keyfs2.history_lower_serial == 6

    # the confirmed lower bound can never be rolled back
    with pytest.raises(HistoryCompactionError):
        keyfs2.compact_history(3)


def test_compaction_validates_target_serial(keyfs):
    key = keyfs.add_key("VALID", "valid/key", int)
    with pytest.raises(HistoryCompactionError):
        keyfs.compact_history(0)  # no commits yet
    with keyfs.write_transaction():
        key.set(1)
    with pytest.raises(HistoryCompactionError):
        keyfs.compact_history(-1)
    with pytest.raises(HistoryCompactionError):
        keyfs.compact_history(42)
    status = keyfs.compact_history(0)
    assert status["phase"] == "completed"
    assert keyfs.history_lower_serial == 0
    # re-running at the same confirmed bound is an idempotent no-op rewrite
    status2 = keyfs.compact_history(0)
    assert status2["phase"] == "completed"
    assert keyfs.history_lower_serial == 0


def test_space_is_reclaimed_against_uncompacted_control(
    gen_path, storage, storage_io_file_factory
):
    """Moderate copy of the acceptance load: the compacted directory must
    use far fewer disk blocks than an identical uncompacted twin."""
    keys_n = 32
    commits = 1024
    value_size = 4096
    rng = random.Random(20261209)  # noqa: S311 - deterministic test data
    values = [rng.randbytes(value_size) for _ in range(commits)]

    compact_path = gen_path("compact-load")
    control_path = gen_path("control-load")
    kc = KeyFS(compact_path, storage, io_file_factory=storage_io_file_factory)
    ku = KeyFS(control_path, storage, io_file_factory=storage_io_file_factory)
    ck = [kc.add_key(f"SB{j:02d}", f"sb/key-{j:02d}", bytes) for j in range(keys_n)]
    uk = [ku.add_key(f"SB{j:02d}", f"sb/key-{j:02d}", bytes) for j in range(keys_n)]

    old_txs = []
    expected = {}
    stages = {128, 512}
    for i, value in enumerate(values):
        with kc.write_transaction():
            ck[i % keys_n].set(value)
        if i in stages:
            tx = Transaction(kc, at_serial=i)
            tx.get(ck[i % keys_n])
            old_txs.append((i, tx))
            with kc.read_transaction(at_serial=i) as rt:
                expected[i] = [bytes(rt.get(k)) for k in ck]
    for i, value in enumerate(values):
        with ku.write_transaction():
            uk[i % keys_n].set(value)

    S = commits - 128
    status = kc.compact_history(S)
    assert status["phase"] == "completed", status

    for serial, tx in old_txs:
        for j, k in enumerate(ck):
            assert bytes(tx.get(k)) == expected[serial][j]
        tx.rollback()

    compact_blocks = _disk_blocks(compact_path)
    control_blocks = _disk_blocks(control_path)
    assert compact_blocks < control_blocks / 3, (compact_blocks, control_blocks)


# ---------------------------------------------------------------------------
# HTTP control plane + end-to-end server semantics
# ---------------------------------------------------------------------------


def test_http_compaction_control_plane_requires_root(mapp):
    mapp.login_root()
    mapp.create_index("dev")
    # create some history so a serial exists
    mapp.upload_file_pypi(
        "ctl-1.0-py3-none-any.whl",
        b"ctl-content" * 50,
        name="ctl",
        version="1.0",
        indexname="root/dev",
    )
    serial = mapp.xom.keyfs.get_current_serial()

    job = _start_http_compaction(mapp, serial)
    assert job["phase"] == "running"
    assert job["target_serial"] == serial
    final = _poll_http_status(mapp)
    assert final["phase"] == "completed", final
    assert final["lower_serial"] == serial
    assert final["min_read_serial"] == serial

    r = mapp.testapp.get_json("/+history-compaction")
    assert r.status_code == 200
    assert r.json["result"]["lower_serial"] == serial

    r = mapp.testapp.get_json(f"/+history-compaction/{final['id']}")
    assert r.status_code == 200
    assert r.json["result"]["id"] == final["id"]

    # validation errors
    r = mapp.testapp.post_json(
        "/+history-compaction", {"serial": 999999}, expect_errors=True
    )
    assert r.status_code == 400
    r = mapp.testapp.post_json(
        "/+history-compaction", {"serial": "nope"}, expect_errors=True
    )
    assert r.status_code == 400
    r = mapp.testapp.post_json("/+history-compaction", {}, expect_errors=True)
    assert r.status_code == 400

    # anonymous access is rejected
    mapp.logout()
    r = mapp.testapp.get_json("/+history-compaction", expect_errors=True)
    assert r.status_code == 401
    r = mapp.testapp.post_json(
        "/+history-compaction", {"serial": serial}, expect_errors=True
    )
    assert r.status_code == 401

    # a non-root authenticated user is forbidden
    mapp.create_user("alice", "alice-pw")
    mapp.login("alice", "alice-pw")
    r = mapp.testapp.get_json("/+history-compaction", expect_errors=True)
    assert r.status_code == 403
    r = mapp.testapp.post_json(
        "/+history-compaction", {"serial": serial}, expect_errors=True
    )
    assert r.status_code == 403


@pytest.mark.with_notifier
def test_http_compaction_preserves_upload_simple_download_delete(mapp):
    mapp.login_root()
    mapp.create_index("dev")
    content = bytes((i * 7 + 1) % 256 for i in range(20000))
    mapp.upload_file_pypi(
        "demo-1.0.0-py3-none-any.whl",
        content,
        name="demo",
        version="1.0",
        indexname="root/dev",
        waithooks=True,
    )
    serial = mapp.xom.keyfs.get_current_serial()

    job = _start_http_compaction(mapp, serial)
    assert job["phase"] == "running"
    final = _poll_http_status(mapp)
    assert final["phase"] == "completed", final
    assert final["lower_serial"] == serial

    # Simple index still lists the release
    r = mapp.get_simple("demo")
    assert r.status_code == 200
    assert "demo-1.0.0" in r.text

    # the uploaded file is still downloadable with the original bytes
    paths = mapp.get_release_paths("demo")
    v1_paths = [p for p in paths if "demo-1.0.0" in p]
    assert v1_paths, paths
    download_url = v1_paths[0]
    r = mapp.testapp.get(download_url, expect_errors=True)
    assert r.status_code == 200, r.status_code
    assert r.body == content

    # ordinary uploads after compaction keep working (new version)
    content2 = b"second-version-bytes" * 500
    mapp.upload_file_pypi(
        "demo-2.0.0-py3-none-any.whl",
        content2,
        name="demo",
        version="2.0",
        indexname="root/dev",
        waithooks=True,
    )
    r = mapp.get_simple("demo")
    assert r.status_code == 200
    assert "demo-2.0.0" in r.text
    paths = mapp.get_release_paths("demo")
    v2_paths = [p for p in paths if "demo-2.0.0" in p]
    assert v2_paths, paths
    r = mapp.testapp.get(v2_paths[0], expect_errors=True)
    assert r.status_code == 200
    assert r.body == content2

    # deletion keeps its semantics after compaction
    mapp.delete_project("demo", indexname="root/dev", waithooks=True)
    r = mapp.testapp.get(download_url, expect_errors=True)
    assert r.status_code in (404, 410), r.status_code
    r = mapp.testapp.get("/root/dev/+simple/demo/", expect_errors=True)
    assert r.status_code in (404, 410)
    # the notification thread kept advancing: event serial caught up
    notifier = mapp.xom.keyfs.notifier
    assert notifier.read_event_serial() >= mapp.xom.keyfs.get_current_serial() - 1
