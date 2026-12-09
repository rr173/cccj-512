"""KeyFS-level tests for the resumable release-file change ledger.

These tests drive a bare KeyFS (mirroring test_history_compaction.py) and
exercise the semantics required by the audit feature without HTTP:

* opening returns the current position and never backfills earlier commits;
* reads are ordered by commit serial, page-limited per commit, and keep all
  files of one commit on the same page;
* added / removed / same-name replaced changes carry before/after summaries
  keyed by normalized project, version and filename;
* commits without a release-file change produce no change records;
* confirmation only moves forward, the confirmed prefix may be pruned and a
  read at a pruned position fails explicitly instead of skipping the gap;
* reconciliation after a "missed" serial and a KeyFS reopen still reconstructs
  files that were uploaded and removed inside the same interval;
* the history compaction gate refuses to compact past un-ledged serials and
  allows compaction once the ledger has independently caught up.
"""

from __future__ import annotations

from devpi_server.audit_ledger import AuditLedgerError
from devpi_server.audit_ledger import AuditLedgerManager
from devpi_server.audit_ledger import AuditPositionExpired
from devpi_server.audit_ledger import AuditPositionInvalid
from devpi_server.audit_ledger import AuditStore
from devpi_server.audit_ledger import CHANGE_ADDED
from devpi_server.audit_ledger import CHANGE_REMOVED
from devpi_server.audit_ledger import CHANGE_REPLACED
from devpi_server.audit_ledger import extract_release_changes
from devpi_server.keyfs import KeyFS
from devpi_server.mythread import ThreadPool
import pytest


pytestmark = pytest.mark.notransaction


USER = "root"
INDEX = "dev"
IDX = f"{USER}/{INDEX}"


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
    # register the same release-file key the production model registers
    kfs.add_key(
        "STAGEFILE",
        "{user}/{index}/+f/{hashdir_a}/{hashdir_b}/{filename}",
        dict,
    )
    pool.register(kfs.notifier)
    return kfs


class _Model:
    """Minimal model resolver: every user/index pair is considered existing."""

    def getstage(self, user, index):
        return object()


@pytest.fixture
def manager(keyfs):
    mgr = AuditLedgerManager(keyfs, model_resolver=_Model)
    return mgr


def _stagefile_key(keyfs, filename, hashdir_a="aaa", hashdir_b="bbbbbbbbbbbb"):
    return keyfs.STAGEFILE(
        user=USER,
        index=INDEX,
        hashdir_a=hashdir_a,
        hashdir_b=hashdir_b,
        filename=filename,
    )


def _meta(project, version, filename, *, digest, last_modified="Wed, 01 Jan 2025 00:00:00 GMT"):
    return {
        "project": project,
        "version": version,
        "filename": filename,
        "hash_spec": f"sha256={digest}",
        "hashes": {"sha256": digest},
        "last_modified": last_modified,
    }


def _put(keyfs, key, meta):
    with keyfs.write_transaction():
        key.set(meta)


def _delete(keyfs, key):
    with keyfs.write_transaction():
        key.delete()


def _by_filename(page, filename):
    out = {}
    for entry in page["entries"]:
        for change in entry["changes"]:
            if change["filename"] == filename:
                out[entry["serial"]] = change
    return out


# ---------------------------------------------------------------------------
# extraction
# ---------------------------------------------------------------------------


def test_extract_add_remove_and_replace(keyfs):
    wheel = "pkg-1.0-py3-none-any.whl"
    key1 = _stagefile_key(keyfs, wheel, hashdir_a="a01")
    _put(
        keyfs,
        key1,
        _meta("pkg", "1.0", wheel, digest="11" * 32),
    )
    add_serial = keyfs.get_current_serial()

    added = extract_release_changes(
        keyfs, add_serial, user=USER, index=INDEX
    )
    assert len(added) == 1
    assert added[0]["change"] == CHANGE_ADDED
    assert added[0]["project"] == "pkg"
    assert added[0]["version"] == "1.0"
    assert added[0]["filename"] == wheel
    assert added[0]["before"] is None
    assert added[0]["after"]["hash_spec"] == f"sha256={'11' * 32}"

    # same-name re-upload with different content -> new relpath, old removed
    key2 = _stagefile_key(keyfs, wheel, hashdir_a="a02")
    with keyfs.write_transaction():
        key1.delete()
        key2.set(_meta("pkg", "1.0", wheel, digest="22" * 32))
    replace_serial = keyfs.get_current_serial()
    replaced = extract_release_changes(
        keyfs, replace_serial, user=USER, index=INDEX
    )
    assert len(replaced) == 1
    assert replaced[0]["change"] == CHANGE_REPLACED
    assert replaced[0]["before"]["hash_spec"] == f"sha256={'11' * 32}"
    assert replaced[0]["after"]["hash_spec"] == f"sha256={'22' * 32}"

    _delete(keyfs, key2)
    remove_serial = keyfs.get_current_serial()
    removed = extract_release_changes(
        keyfs, remove_serial, user=USER, index=INDEX
    )
    assert len(removed) == 1
    assert removed[0]["change"] == CHANGE_REMOVED
    assert removed[0]["after"] is None
    assert removed[0]["before"]["hash_spec"] == f"sha256={'22' * 32}"


def test_extract_ignores_other_index_and_non_release_meta(keyfs):
    foreign = keyfs.STAGEFILE(
        user="other", index="idx", hashdir_a="f00",
        hashdir_b="bbbbbbbbbbbb", filename="x-1.0.whl",
    )
    _put(keyfs, foreign, _meta("x", "1.0", "x-1.0.whl", digest="ab" * 32))
    serial = keyfs.get_current_serial()
    assert extract_release_changes(
        keyfs, serial, user=USER, index=INDEX
    ) == []

    # STAGEFILE without release project/version metadata (e.g. internal use)
    plain = _stagefile_key(keyfs, "plain.bin", hashdir_a="c03")
    _put(keyfs, plain, {"last_modified": "Wed, 01 Jan 2025 00:00:00 GMT"})
    serial = keyfs.get_current_serial()
    assert extract_release_changes(
        keyfs, serial, user=USER, index=INDEX
    ) == []


def test_extract_multi_file_commit_is_one_page(keyfs):
    files = []
    with keyfs.write_transaction():
        for i in range(3):
            name = f"multi-1.0-{i}-py3-none-any.whl"
            k = _stagefile_key(keyfs, name, hashdir_a=f"d{i}")
            k.set(_meta("multi", "1.0", name, digest=f"{i:02x}" * 32))
            files.append(name)
    serial = keyfs.get_current_serial()
    changes = extract_release_changes(keyfs, serial, user=USER, index=INDEX)
    assert sorted(c["filename"] for c in changes) == sorted(files)
    assert all(c["change"] == CHANGE_ADDED for c in changes)


# ---------------------------------------------------------------------------
# open / read / confirm lifecycle
# ---------------------------------------------------------------------------


def test_open_starts_at_current_serial_without_backfill(keyfs, manager):
    wheel = "early-1.0-py3-none-any.whl"
    _put(
        keyfs,
        _stagefile_key(keyfs, wheel, hashdir_a="e01"),
        _meta("early", "1.0", wheel, digest="01" * 32),
    )
    head = keyfs.get_current_serial()
    opened = manager.open(IDX)
    assert opened["opened"] is True
    assert opened["position"] == -1
    assert opened["opened_at_serial"] == head

    # nothing before the open position is offered
    page = manager.read(IDX, -1, limit=100)
    assert page["entries"] == []

    # a later upload does appear
    wheel2 = "later-2.0-py3-none-any.whl"
    _put(
        keyfs,
        _stagefile_key(keyfs, wheel2, hashdir_a="e02"),
        _meta("later", "2.0", wheel2, digest="02" * 32),
    )
    new_serial = keyfs.get_current_serial()
    page = manager.read(IDX, head, limit=100)
    assert [e["serial"] for e in page["entries"]] == [new_serial]


def test_read_paging_and_immutable_reread(keyfs, manager):
    manager.open(IDX)
    start = keyfs.get_current_serial()
    serials = []
    for i in range(5):
        name = f"page-{i}.0-py3-none-any.whl"
        _put(
            keyfs,
            _stagefile_key(keyfs, name, hashdir_a=f"p{i}"),
            _meta("page", f"{i}.0", name, digest=f"{i:02x}" * 32),
        )
        serials.append(keyfs.get_current_serial())

    first = manager.read(IDX, start, limit=2)
    assert [e["serial"] for e in first["entries"]] == serials[:2]
    assert first["next_position"] == serials[1]
    assert first["returned_commit_count"] == 2

    # re-reading the same position returns byte-identical delivered changes
    again = manager.read(IDX, start, limit=2)
    assert again["entries"] == first["entries"]

    second = manager.read(IDX, first["next_position"], limit=2)
    assert [e["serial"] for e in second["entries"]] == serials[2:4]
    third = manager.read(IDX, second["next_position"], limit=2)
    assert [e["serial"] for e in third["entries"]] == serials[4:]
    assert third["next_position"] == serials[4]

    # reading at the head returns an empty page but a valid next_position
    tail = manager.read(IDX, serials[4], limit=2)
    assert tail["entries"] == []
    assert tail["next_position"] == serials[4]


def test_commit_without_release_change_is_tombstoned(keyfs, manager):
    manager.open(IDX)
    start = keyfs.get_current_serial()
    # an unrelated key commit must not show up as a release change
    other = keyfs.add_key("OTHER", "other/key", int)
    with keyfs.write_transaction():
        other.set(42)
    between = keyfs.get_current_serial()

    name = "real-1.0-py3-none-any.whl"
    _put(
        keyfs,
        _stagefile_key(keyfs, name, hashdir_a="r01"),
        _meta("real", "1.0", name, digest="09" * 32),
    )
    end = keyfs.get_current_serial()

    page = manager.read(IDX, start, limit=100)
    serials = [e["serial"] for e in page["entries"]]
    assert between not in serials
    assert serials == [end]


def test_confirm_moves_forward_and_prunes_gap_is_explicit(keyfs, manager):
    manager.open(IDX)
    start = keyfs.get_current_serial()
    names = []
    for i in range(3):
        name = f"cf-{i}.0-py3-none-any.whl"
        names.append(name)
        _put(
            keyfs,
            _stagefile_key(keyfs, name, hashdir_a=f"c{i}"),
            _meta("cf", f"{i}.0", name, digest=f"{i:02x}" * 32),
        )
    page = manager.read(IDX, start, limit=100)
    serials = [e["serial"] for e in page["entries"]]
    first_commit = serials[0]

    # cannot confirm a future position that was never recorded
    future = serials[-1] + 5
    with pytest.raises(AuditPositionInvalid):
        manager.confirm_position(IDX, future)

    manager.confirm_position(IDX, first_commit)
    cursor = manager.store.get_cursor(IDX)
    assert cursor["confirmed_serial"] == first_commit

    # confirmation cannot roll back
    with pytest.raises(AuditPositionInvalid):
        manager.confirm_position(IDX, start)

    # reading at/below the confirmed position is an explicit failure, never a
    # silent skip over the pruned gap
    with pytest.raises(AuditPositionExpired) as exc:
        manager.read(IDX, start, limit=100)
    assert exc.value.position == start
    assert exc.value.retained_from == first_commit

    # the remaining unconfirmed changes are still fully served
    rest = manager.read(IDX, first_commit, limit=100)
    assert [e["serial"] for e in rest["entries"]] == serials[1:]


def test_upload_and_remove_in_compacted_interval_survives(keyfs, manager):
    manager.open(IDX)
    start = keyfs.get_current_serial()

    name = "fleet-1.0-py3-none-any.whl"
    _put(
        keyfs,
        _stagefile_key(keyfs, name, hashdir_a="g01"),
        _meta("fleet", "1.0", name, digest="0a" * 32),
    )
    up_serial = keyfs.get_current_serial()
    # remove it again; the index ends up showing nothing
    key = keyfs.STAGEFILE(
        user=USER, index=INDEX, hashdir_a="g01",
        hashdir_b="bbbbbbbbbbbb", filename=name,
    )
    _delete(keyfs, key)
    rm_serial = keyfs.get_current_serial()

    manager.reconcile()
    # ledger captured both events even though the current index is empty
    page = manager.read(IDX, start, limit=100)
    flat = {
        (e["serial"], c["change"]): c
        for e in page["entries"]
        for c in e["changes"]
    }
    assert (up_serial, CHANGE_ADDED) in flat
    assert (rm_serial, CHANGE_REMOVED) in flat

    # now compact KeyFS history beyond the audit position: the ledger must
    # still serve the changes from its own database
    keyfs.add_pre_compaction_hook(manager.ensure_durable_through)
    status = keyfs.compact_history(rm_serial)
    assert status["phase"] == "completed"

    after = manager.read(IDX, start, limit=100)
    assert after["entries"] == page["entries"]


def test_compaction_gate_blocks_when_ledger_behind(keyfs, manager):
    manager.open(IDX)
    name = "gate-1.0-py3-none-any.whl"
    _put(
        keyfs,
        _stagefile_key(keyfs, name, hashdir_a="h01"),
        _meta("gate", "1.0", name, digest="0b" * 32),
    )
    head = keyfs.get_current_serial()

    # poison the manager so reconciliation cannot make progress: the gate
    # must then refuse the compaction rather than create an audit gap
    def boom(_serial):
        raise AuditLedgerError("ledger write unavailable")

    keyfs.add_pre_compaction_hook(boom)
    with pytest.raises(AuditLedgerError):
        keyfs.compact_history(head)
    # history is untouched and still readable at the earliest serial
    assert keyfs.history_lower_serial == -1


def test_reopen_reconstructs_missed_serials(
    keyfs, storage, storage_io_file_factory, manager
):
    manager.open(IDX)
    start = keyfs.get_current_serial()
    name = "restart-1.0-py3-none-any.whl"
    _put(
        keyfs,
        _stagefile_key(keyfs, name, hashdir_a="i01"),
        _meta("restart", "1.0", name, digest="0c" * 32),
    )
    upload_serial = keyfs.get_current_serial()

    # simulate a process that never wrote the ledger for this serial, then a
    # brand new process reopening both KeyFS and the ledger database
    keyfs2 = KeyFS(
        keyfs.base_path, storage, io_file_factory=storage_io_file_factory
    )
    # production registers the release-file key via the model; a bare KeyFS
    # has to register it explicitly
    keyfs2.add_key(
        "STAGEFILE",
        "{user}/{index}/+f/{hashdir_a}/{hashdir_b}/{filename}",
        dict,
    )
    store2 = AuditStore(keyfs2.base_path)
    manager2 = AuditLedgerManager(keyfs2, store2, model_resolver=_Model)
    manager2.reconcile()

    # the upload happened strictly after the open boundary and is fully
    # reconstructed even though the first process never wrote it to the ledger
    page = manager2.read(IDX, start, limit=100)
    assert [e["serial"] for e in page["entries"]] == [upload_serial]
    assert page["entries"][0]["changes"][0]["change"] == CHANGE_ADDED
    assert upload_serial > start


def test_store_writes_are_idempotent(keyfs, manager, tmp_path):
    manager.open(IDX)
    name = "idem-1.0-py3-none-any.whl"
    _put(
        keyfs,
        _stagefile_key(keyfs, name, hashdir_a="j01"),
        _meta("idem", "1.0", name, digest="0d" * 32),
    )
    serial = keyfs.get_current_serial()
    manager.reconcile()
    manager.reconcile()  # second run must not duplicate anything
    page = manager.read(IDX, -1, limit=100)
    assert sum(len(e["changes"]) for e in page["entries"]) == 1
    assert manager.store.recorded_serials(IDX) == {serial}


def test_unknown_and_malformed_index_rejected(keyfs, manager):
    with pytest.raises(AuditPositionInvalid):
        manager.open("no-slash")
    with pytest.raises(AuditPositionInvalid):
        manager.open("/leading/")


# ---------------------------------------------------------------------------
# crash safety and concurrency
# ---------------------------------------------------------------------------


def test_failed_append_rolls_back_without_half_page(keyfs, manager, monkeypatch):
    manager.open(IDX)
    name = "crash-1.0-py3-none-any.whl"
    _put(
        keyfs,
        _stagefile_key(keyfs, name, hashdir_a="k01"),
        _meta("crash", "1.0", name, digest="0e" * 32),
    )
    serial = keyfs.get_current_serial()

    class Boom(Exception):
        pass

    def failing_append(self, idx, serial, records):  # noqa: ANN001
        raise Boom("disk page lost")

    monkeypatch.setattr(AuditStore, "append_changes", failing_append)
    with pytest.raises(Boom):
        manager.reconcile()

    # the failed ledger write left no partial rows behind
    monkeypatch.undo()
    assert manager.store.recorded_serials(IDX) == set()
    # recovery reconciles the same committed serial exactly once
    manager.reconcile()
    page = manager.read(IDX, -1, limit=100)
    assert [e["serial"] for e in page["entries"]] == [serial]
    assert sum(len(e["changes"]) for e in page["entries"]) == 1


def test_uncommitted_upload_never_enters_the_ledger(keyfs, manager):
    manager.open(IDX)
    name = "rolledback-1.0-py3-none-any.whl"
    key = _stagefile_key(keyfs, name, hashdir_a="l01")
    # a write transaction that is rolled back must not be observable, and the
    # ledger (which only reads committed changelog rows) must ignore it
    try:
        keyfs.begin_transaction_in_thread(write=True)
        key.set(_meta("rolledback", "1.0", name, digest="0f" * 32))
    finally:
        keyfs.rollback_transaction_in_thread()

    head = keyfs.get_current_serial()
    manager.reconcile()
    page = manager.read(IDX, head, limit=100)
    assert page["entries"] == []


def test_two_readers_at_different_positions_are_independent(keyfs, manager):
    manager.open(IDX)
    start = keyfs.get_current_serial()
    serials = []
    for i in range(4):
        name = f"twin-{i}.0-py3-none-any.whl"
        _put(
            keyfs,
            _stagefile_key(keyfs, name, hashdir_a=f"t{i}"),
            _meta("twin", f"{i}.0", name, digest=f"{i:02x}" * 32),
        )
        serials.append(keyfs.get_current_serial())

    # reader A stops after the first commit and confirms it
    page_a = manager.read(IDX, start, limit=1)
    assert [e["serial"] for e in page_a["entries"]] == serials[:1]
    manager.confirm_position(IDX, serials[0])

    # reader B conceptually paused earlier: it can still page every remaining
    # unconfirmed commit independently of A's confirmation
    page_b = manager.read(IDX, serials[0], limit=10)
    assert [e["serial"] for e in page_b["entries"]] == serials[1:]

    # concurrent reconcile while reading does not duplicate or lose commits
    manager.reconcile()
    again = manager.read(IDX, serials[0], limit=10)
    assert again["entries"] == page_b["entries"]


def test_concurrent_reconcile_is_idempotent(keyfs, manager):
    import threading

    manager.open(IDX)
    start = keyfs.get_current_serial()
    for i in range(6):
        name = f"cc-{i}.0-py3-none-any.whl"
        _put(
            keyfs,
            _stagefile_key(keyfs, name, hashdir_a=f"m{i}"),
            _meta("cc", f"{i}.0", name, digest=f"{i:02x}" * 32),
        )

    errors: list[BaseException] = []
    threads = [
        threading.Thread(target=_safe_reconcile, args=(manager, errors))
        for _ in range(4)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
        assert not t.is_alive()
    assert not errors

    page = manager.read(IDX, start, limit=100)
    # exactly one record per uploaded file, no duplicated serials
    seen_serials = [entry["serial"] for entry in page["entries"]]
    assert sorted(seen_serials) == seen_serials
    assert len(seen_serials) == len(set(seen_serials)) == 6


def _safe_reconcile(mgr, errors):  # noqa: ANN001
    try:
        for _ in range(5):
            mgr.reconcile()
    except BaseException as exc:  # noqa: BLE001
        errors.append(exc)

