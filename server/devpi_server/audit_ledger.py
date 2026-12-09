"""Durable, resumable change ledger for release files of one private index.

The KeyFS changelog is the source of truth while it is retained, but online
history compaction (see :mod:`devpi_server.history_compaction`) removes the
changelog prefix once the operator is confident nobody needs old read
transactions anymore.  An audit consumer that only polls occasionally can
fall behind that lower bound: after compaction the commits describing a
wheel that was uploaded and removed again inside the compacted interval are
no longer reconstructable from KeyFS at all.

This module keeps a *separate*, append-only SQLite ledger that is immune to
KeyFS history compaction:

* :func:`extract_release_changes` derives the net release-file change of one
  committed KeyFS serial for one index directly from that serial's
  changelog entry and the values the changed relpaths had before/after it;
* :class:`AuditStore` persists one ledger row per (index, serial, file),
  tombstones for serials without a release-file change, plus the audit
  consumer's confirmed position, in its own database file
  (``.audit_ledger.sqlite`` next to the KeyFS database);
* :class:`AuditLedgerManager` drives the store, reconciles serials that were
  committed while no ledger write happened (process restart, a failed write)
  and refuses to let history compaction pass a serial the ledger has not
  durably recorded yet.

The ledger only stores metadata summaries (project, version, filename,
hashes, modification time).  It never stores release-file content and offers
no download path, so old release files stay inaccessible through it even
when their add/remove history is retained for audit.

Every write happens in one short SQLite transaction, so a crash can leave at
most a fully rolled back ledger transaction; there is no visible half-written
page.  Rows are keyed by ``(index, serial, project, version, filename)`` and
writes are idempotent, so reconciling the same serial twice never
double-records a commit.
"""

from __future__ import annotations

from .filestore import Digests
from .fileutil import dumps
from .fileutil import loads
from .history_compaction import _now_utc
from .normalized import normalize_name
from collections.abc import Mapping
from pathlib import Path
from typing import Any
from typing import TYPE_CHECKING
from typing import cast
import contextlib
import sqlite3
import threading


if TYPE_CHECKING:
    from .keyfs import KeyFS
    from .keyfs_types import PTypedKey
    from collections.abc import Callable
    from collections.abc import Iterator
    from collections.abc import Sequence


#: storage-side name of the KeyFS key holding release file entries
STAGEFILE_KEYNAME = "STAGEFILE"

#: filename of the ledger database inside the KeyFS server directory
AUDIT_DB_FILENAME = ".audit_ledger.sqlite"

#: position returned when the ledger was opened but nothing has been recorded
#: yet; serials start at 0, so -1 means "before every commit"
INITIAL_POSITION = -1

CHANGE_ADDED = "added"
CHANGE_REMOVED = "removed"
CHANGE_REPLACED = "replaced"


class AuditLedgerError(Exception):
    """Base class for audit ledger problems."""


class AuditPositionExpired(AuditLedgerError):
    """A read was requested at a position whose entries were already pruned.

    The ledger must never silently skip a gap: callers receive this explicit
    error instead of records that start past the position they asked for.
    """

    def __init__(self, position: int, retained_from: int, index: str) -> None:
        self.position = position
        self.retained_from = retained_from
        self.index = index
        super().__init__(
            f"audit position {position} for index {index!r} is no longer "
            f"available: entries were pruned after confirmation up to "
            f"{retained_from}; resume from position {retained_from}"
        )


class AuditPositionInvalid(AuditLedgerError):
    """A position was malformed or pointed into the future."""


def _connect(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path), timeout=60, isolation_level=None)
    conn.execute("PRAGMA busy_timeout = 60000")
    # WAL gives readers a consistent view while another thread appends;
    # NORMAL synchronous is durable enough with the explicit commit and
    # keeps the audit write off the hot upload path.
    with contextlib.suppress(sqlite3.DatabaseError):
        conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    return conn


def _stagefile_params(keyfs: KeyFS, relpath: str) -> dict[str, str] | None:
    """Return the path parameters of a STAGEFILE relpath, or ``None``."""
    key = keyfs.get_key(STAGEFILE_KEYNAME)
    if key is None:
        return None
    params = cast("PTypedKey[Any]", key).extract_params(relpath)
    return params or None


def _is_present(value: Any) -> bool:
    """Whether a STAGEFILE value denotes an existing file (not a deletion)."""
    return bool(value) and not (
        isinstance(value, Mapping) and not value.get("last_modified")
    )


def _file_summary(
    value: Mapping[str, Any], filename: str
) -> dict[str, Any]:
    """Build the audit summary stored for one release file state."""
    hashes = Digests()
    raw_hashes = value.get("hashes")
    if raw_hashes:
        hashes.update(raw_hashes)
    hash_spec = value.get("hash_spec")
    if hash_spec:
        with contextlib.suppress(Exception):
            hashes.add_spec(hash_spec)
    project = value.get("project")
    return {
        "project": str(normalize_name(project)) if project is not None else None,
        "version": value.get("version"),
        "filename": filename,
        "hash_spec": hashes.best_available_spec,
        "hashes": dict(hashes),
        "last_modified": value.get("last_modified"),
    }


def extract_release_changes(
    keyfs: KeyFS,
    serial: int,
    *,
    user: str,
    index: str,
) -> list[dict[str, Any]]:
    """Derive the net release-file changes of one committed serial.

    The function only reads committed KeyFS state, so it works for any serial
    that is still readable (the manager guarantees it is called before history
    compaction can remove the needed rows).  It returns one record per release
    file whose state changed in ``serial`` for ``user/index``:

    * ``added``    - the file did not exist at ``serial - 1`` and exists now;
    * ``removed``  - the file existed at ``serial - 1`` and is gone now;
    * ``replaced`` - a file with the same (project, version, filename) existed
      before and now points at different content (same-name re-upload); both
      the old and the new summary are included.

    Commits that do not change a release file of this index return an empty
    list.  Release files are the STAGEFILE entries carrying release
    project/version metadata; tox results and doc zips use the same key type
    but are never registered as a release entry and are therefore ignored.
    """
    index_name = index
    with keyfs.get_connection() as conn:
        changes = conn.get_changes(serial)
        stagefile_relpaths = sorted(
            relpath
            for relpath, (keyname, _back, _val) in changes.items()
            if keyname == STAGEFILE_KEYNAME
        )
        resolved: list[tuple[str, Any, Any]] = []
        for relpath in stagefile_relpaths:
            params = _stagefile_params(keyfs, relpath)
            if params is None:
                continue
            if params.get("user") != user or params.get("index") != index_name:
                continue
            (_keyname, _back, new_val) = changes[relpath]
            # Resolve the value as of the previous serial.  A relpath that
            # never existed raises KeyError; a deletion leaves new_val None.
            try:
                (_pk, _pb, old_val) = conn.get_relpath_at(relpath, serial - 1)
            except KeyError:
                old_val = None
            resolved.append((relpath, old_val, new_val))

    def release_value(value: Any, filename: str) -> dict[str, Any] | None:
        if not _is_present(value) or not isinstance(value, Mapping):
            return None
        if not value.get("project") or not value.get("version"):
            return None
        return _file_summary(value, filename)

    # Index current states by the release identity tuple so a same-name
    # re-upload (old relpath deleted, new relpath added in one commit) is
    # reported as a single "replaced" record.
    old_by_identity: dict[tuple[Any, Any, Any], dict[str, Any]] = {}
    new_by_identity: dict[tuple[Any, Any, Any], dict[str, Any]] = {}
    for relpath, old_val, new_val in resolved:
        filename = relpath.rsplit("/", 1)[-1]
        old_summary = release_value(old_val, filename)
        if old_summary is not None:
            old_by_identity[
                (
                    old_summary["project"],
                    old_summary["version"],
                    old_summary["filename"],
                )
            ] = old_summary
        new_summary = release_value(new_val, filename)
        if new_summary is not None:
            new_by_identity[
                (
                    new_summary["project"],
                    new_summary["version"],
                    new_summary["filename"],
                )
            ] = new_summary

    records: list[dict[str, Any]] = []
    identities = sorted(set(old_by_identity) | set(new_by_identity))
    for project, version, filename in identities:
        old_summary = old_by_identity.get((project, version, filename))
        new_summary = new_by_identity.get((project, version, filename))
        if old_summary is None and new_summary is not None:
            records.append(
                {
                    "change": CHANGE_ADDED,
                    "project": project,
                    "version": version,
                    "filename": filename,
                    "before": None,
                    "after": new_summary,
                }
            )
        elif old_summary is not None and new_summary is None:
            records.append(
                {
                    "change": CHANGE_REMOVED,
                    "project": project,
                    "version": version,
                    "filename": filename,
                    "before": old_summary,
                    "after": None,
                }
            )
        elif old_summary is not None and new_summary is not None:
            if old_summary.get("hash_spec") == new_summary.get("hash_spec"):
                # Same identity and identical content: no net release change
                # (e.g. a metadata-only rewrite keeping the same file content).
                continue
            records.append(
                {
                    "change": CHANGE_REPLACED,
                    "project": project,
                    "version": version,
                    "filename": filename,
                    "before": old_summary,
                    "after": new_summary,
                }
            )
    return records


class AuditStore:
    """SQLite-backed durable ledger for all indexes of one KeyFS server."""

    def __init__(self, server_path: Path | str) -> None:
        self.server_path = Path(server_path)
        self.db_path = self.server_path / AUDIT_DB_FILENAME
        self._lock = threading.RLock()
        self._ensure_schema()

    def _connect(self) -> sqlite3.Connection:
        return _connect(self.db_path)

    def _ensure_schema(self) -> None:
        with self._lock, self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS audit_entry (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    idx TEXT NOT NULL,
                    serial INTEGER NOT NULL,
                    change TEXT NOT NULL,
                    project TEXT NOT NULL,
                    version TEXT NOT NULL,
                    filename TEXT NOT NULL,
                    data BLOB NOT NULL,
                    UNIQUE(idx, serial, project, version, filename)
                );
                CREATE INDEX IF NOT EXISTS audit_entry_read_idx
                    ON audit_entry (idx, serial, id);
                CREATE TABLE IF NOT EXISTS audit_serial (
                    idx TEXT NOT NULL,
                    serial INTEGER NOT NULL,
                    UNIQUE(idx, serial)
                );
                CREATE INDEX IF NOT EXISTS audit_serial_read_idx
                    ON audit_serial (idx, serial);
                CREATE TABLE IF NOT EXISTS audit_cursor (
                    idx TEXT PRIMARY KEY,
                    -- highest serial the consumer has confirmed, -1 if none
                    confirmed_serial INTEGER NOT NULL,
                    -- first serial observed for this index; rows below it
                    -- were never offered (the index was opened later)
                    opened_at_serial INTEGER NOT NULL,
                    updated_at TEXT NOT NULL
                );
                """
            )

    # ------------------------------------------------------------------
    # write path
    # ------------------------------------------------------------------

    @contextlib.contextmanager
    def _immediate(self) -> Iterator[sqlite3.Cursor]:
        with self._lock, self._connect() as conn:
            cur = conn.cursor()
            try:
                cur.execute("BEGIN IMMEDIATE")
                yield cur
                conn.execute("COMMIT")
            except BaseException:
                with contextlib.suppress(Exception):
                    conn.execute("ROLLBACK")
                raise
            finally:
                cur.close()

    def append_changes(
        self, idx: str, serial: int, records: Sequence[dict[str, Any]]
    ) -> bool:
        """Idempotently persist one serial's records.

        Returns ``True`` when the serial was newly recorded, ``False`` when it
        was already present.  A serial with no release-file change is recorded
        as a tombstone so the ledger can distinguish "recorded, but empty"
        from "never reconciled".
        """
        with self._immediate() as cur:
            existing = cur.execute(
                "SELECT 1 FROM audit_entry WHERE idx = ? AND serial = ? LIMIT 1",
                (idx, serial),
            ).fetchone()
            if existing is None:
                existing = cur.execute(
                    "SELECT 1 FROM audit_serial WHERE idx = ? AND serial = ? LIMIT 1",
                    (idx, serial),
                ).fetchone()
            if existing is not None:
                return False
            if not records:
                cur.execute(
                    "INSERT OR IGNORE INTO audit_serial (idx, serial) "
                    "VALUES (?, ?)",
                    (idx, serial),
                )
                return True
            rows = [
                (
                    idx,
                    serial,
                    record["change"],
                    record["project"],
                    record["version"],
                    record["filename"],
                    sqlite3.Binary(dumps(record)),
                )
                for record in records
            ]
            cur.executemany(
                """
                INSERT OR IGNORE INTO audit_entry
                    (idx, serial, change, project, version, filename, data)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
        return True

    def recorded_serials(self, idx: str) -> set[int]:
        with self._lock, self._connect() as conn:
            entry_serials = {
                row[0]
                for row in conn.execute(
                    "SELECT DISTINCT serial FROM audit_entry WHERE idx = ?",
                    (idx,),
                )
            }
            empty_serials = {
                row[0]
                for row in conn.execute(
                    "SELECT serial FROM audit_serial WHERE idx = ?", (idx,)
                )
            }
        return entry_serials | empty_serials

    def max_recorded_serial(self, idx: str) -> int | None:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT MAX(serial) FROM ("
                "SELECT serial FROM audit_entry WHERE idx = ? "
                "UNION ALL SELECT serial FROM audit_serial WHERE idx = ?)",
                (idx, idx),
            ).fetchone()
        return None if row is None or row[0] is None else int(row[0])

    # ------------------------------------------------------------------
    # cursor / confirmation
    # ------------------------------------------------------------------

    def open_index(self, idx: str, current_serial: int) -> dict[str, Any]:
        """Return the starting position, creating the cursor on first open.

        An index that was never opened starts at the current KeyFS serial:
        operations committed before the ledger was opened are not backfilled.
        Reopening an index returns its stored confirmed position.
        """
        with self._immediate() as cur:
            row = cur.execute(
                "SELECT confirmed_serial, opened_at_serial "
                "FROM audit_cursor WHERE idx = ?",
                (idx,),
            ).fetchone()
            if row is not None:
                return {
                    "index": idx,
                    "position": int(row[0]),
                    "opened_at_serial": int(row[1]),
                    "opened": False,
                }
            start = int(current_serial)
            cur.execute(
                "INSERT INTO audit_cursor "
                "(idx, confirmed_serial, opened_at_serial, updated_at) "
                "VALUES (?, ?, ?, ?)",
                (idx, INITIAL_POSITION, start, _now_utc()),
            )
        return {
            "index": idx,
            "position": INITIAL_POSITION,
            "opened_at_serial": start,
            "opened": True,
        }

    def get_cursor(self, idx: str) -> dict[str, Any] | None:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT confirmed_serial, opened_at_serial "
                "FROM audit_cursor WHERE idx = ?",
                (idx,),
            ).fetchone()
        if row is None:
            return None
        return {
            "index": idx,
            "confirmed_serial": int(row[0]),
            "opened_at_serial": int(row[1]),
        }

    def confirm(self, idx: str, position: int) -> dict[str, Any]:
        """Advance the confirmed position; it can never move backwards."""
        cursor = self.get_cursor(idx)
        if cursor is None:
            raise AuditPositionInvalid(
                f"index {idx!r} has no audit ledger; open it before confirming"
            )
        if position < cursor["confirmed_serial"]:
            raise AuditPositionInvalid(
                f"cannot roll confirmation back from "
                f"{cursor['confirmed_serial']} to {position}"
            )
        with self._immediate() as cur:
            cur.execute(
                "UPDATE audit_cursor SET confirmed_serial = ?, updated_at = ? "
                "WHERE idx = ?",
                (int(position), _now_utc(), idx),
            )
            # Prune only the confirmed prefix.  Entries strictly above the
            # confirmed serial are always retained, even across compaction.
            cur.execute(
                "DELETE FROM audit_entry WHERE idx = ? AND serial <= ?",
                (idx, int(position)),
            )
            cur.execute(
                "DELETE FROM audit_serial WHERE idx = ? AND serial <= ?",
                (idx, int(position)),
            )
        result = self.get_cursor(idx)
        assert result is not None
        return result

    def retained_from(self, idx: str) -> int:
        """Smallest serial that still has ledger data available."""
        cursor = self.get_cursor(idx)
        if cursor is None:
            raise AuditPositionInvalid(
                f"index {idx!r} has no audit ledger; open it first"
            )
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT MIN(serial) FROM ("
                "SELECT serial FROM audit_entry WHERE idx = ? "
                "UNION ALL SELECT serial FROM audit_serial WHERE idx = ?)",
                (idx, idx),
            ).fetchone()
        if row is None or row[0] is None:
            # nothing unconfirmed retained: the next readable position is the
            # confirmed one itself
            return cursor["confirmed_serial"]
        return int(row[0])

    # ------------------------------------------------------------------
    # read path
    # ------------------------------------------------------------------

    def read_changes(
        self,
        idx: str,
        position: int,
        *,
        limit: int | None = None,
    ) -> dict[str, Any]:
        """Return one page of changes at serials strictly after ``position``.

        All records of one serial are returned together.  Re-reading the same
        position yields identical data because rows are immutable until
        confirmation prunes them.
        """
        cursor = self.get_cursor(idx)
        if cursor is None:
            raise AuditPositionInvalid(
                f"index {idx!r} has no audit ledger; open it first"
            )
        if position < cursor["confirmed_serial"]:
            raise AuditPositionExpired(
                position, cursor["confirmed_serial"], idx
            )
        if limit is not None and limit < 1:
            raise AuditPositionInvalid("limit must be a positive integer")
        # Never offer serials at or below the open boundary, even if rows for
        # them exist from an earlier open/close cycle.  Only serials carrying
        # at least one release-file change are returned: empty tombstones are
        # internal bookkeeping, not ledger entries, so commits that did not
        # touch release files never appear on a page.
        lower = max(int(position), int(cursor["opened_at_serial"]))
        with self._lock, self._connect() as conn:
            serial_rows = conn.execute(
                "SELECT DISTINCT serial FROM audit_entry "
                "WHERE idx = ? AND serial > ? ORDER BY serial",
                (idx, lower),
            ).fetchall()
        serials = [row[0] for row in serial_rows]
        if limit is not None:
            serials = serials[:limit]
        entries: list[dict[str, Any]] = []
        with self._lock, self._connect() as conn:
            for serial in serials:
                rows = conn.execute(
                    "SELECT data FROM audit_entry "
                    "WHERE idx = ? AND serial = ? ORDER BY id",
                    (idx, serial),
                ).fetchall()
                changes = [loads(bytes(row[0])) for row in rows]
                entries.append({"serial": int(serial), "changes": changes})
        next_position = serials[-1] if serials else position
        return {
            "index": idx,
            "position": position,
            "entries": entries,
            "next_position": int(next_position),
            "returned_commit_count": len(entries),
            "returned_change_count": sum(len(e["changes"]) for e in entries),
            "confirmed_serial": cursor["confirmed_serial"],
        }


class AuditLedgerManager:
    """XOM-level driver: reconciliation, reads and the compaction gate."""

    def __init__(
        self,
        keyfs: KeyFS,
        store: AuditStore | None = None,
        *,
        model_resolver: Callable[[], Any] | None = None,
    ) -> None:
        self.keyfs = keyfs
        self.store = store or AuditStore(keyfs.base_path)
        self._model_resolver = model_resolver
        self._reconcile_lock = threading.RLock()

    def set_model_resolver(self, resolver: Callable[[], Any]) -> None:
        self._model_resolver = resolver

    @property
    def model(self) -> Any:
        if self._model_resolver is None:
            raise AuditLedgerError(
                "audit ledger has no model resolver; register one via "
                "set_model_resolver"
            )
        return self._model_resolver()

    # ------------------------------------------------------------------
    # indexing / reconciliation
    # ------------------------------------------------------------------

    def _indexes_from_changes(self, serial: int) -> list[tuple[str, str]]:
        """All (user, index) pairs whose STAGEFILE keys changed in serial."""
        stagefile = cast(
            "PTypedKey[Any] | None", self.keyfs.get_key(STAGEFILE_KEYNAME)
        )
        if stagefile is None:
            return []
        with self.keyfs.get_connection() as conn:
            changes = conn.get_changes(serial)
        pairs = set()
        for relpath, (keyname, _b, _v) in changes.items():
            if keyname != STAGEFILE_KEYNAME:
                continue
            params = stagefile.extract_params(relpath)
            if params:
                pairs.add((params["user"], params["index"]))
        return sorted(pairs)

    def _record_serial_for_index(self, idx: str, serial: int) -> int:
        """Record one serial for one already opened index; idempotent."""
        user, index = idx.split("/", 1)
        records = extract_release_changes(
            self.keyfs, serial, user=user, index=index
        )
        self.store.append_changes(idx, serial, records)
        return len(records)

    def record_serial(self, serial: int) -> dict[str, int]:
        """Reconcile one serial into every *opened* index ledger.

        Indexes that were never opened through :meth:`open` get no cursor and
        no rows: opening later starts at the then-current serial and never
        backfills.  Re-recording an already stored serial is a no-op.
        """
        affected = {f"{u}/{i}" for u, i in self._indexes_from_changes(serial)}
        written: dict[str, int] = {}
        with self.store._connect() as conn:
            opened = {row[0] for row in conn.execute("SELECT idx FROM audit_cursor")}
        for idx in sorted(affected & opened):
            written[idx] = self._record_serial_for_index(idx, serial)
        return written

    def reconcile(self) -> dict[str, int]:
        """Fill every serial gap between each cursor and the current head.

        This is the single recovery entry point: it runs at startup, before a
        read and before every history compaction.  Because writes are
        idempotent it is safe to run repeatedly and concurrently with uploads.
        """
        with self._reconcile_lock:
            current = self.keyfs.get_current_serial()
            if current < 0:
                return {}
            with self.store._connect() as conn:
                cursor_rows = conn.execute(
                    "SELECT idx, opened_at_serial FROM audit_cursor"
                ).fetchall()
            total: dict[str, int] = {}
            for idx, opened_at in cursor_rows:
                recorded = self.store.recorded_serials(idx)
                # Only serials strictly after the open boundary are eligible:
                # commits visible at open time are never backfilled.  An open
                # on an empty server stores boundary -1, so the first eligible
                # serial is 0.
                first_eligible = int(opened_at) + 1
                for serial in range(first_eligible, current + 1):
                    if serial in recorded:
                        continue
                    changed = self._record_serial_for_index(idx, serial)
                    total[idx] = total.get(idx, 0) + changed
            return total

    # ------------------------------------------------------------------
    # compaction gate
    # ------------------------------------------------------------------

    def ensure_durable_through(self, serial: int) -> None:
        """Guarantee every readable serial up to ``serial`` is in the ledger.

        Called by the history compaction engine inside its run lock.  A
        compaction may only remove KeyFS history once the ledger independently
        holds the still-unconfirmed changes, otherwise an audit gap could
        never be filled anymore.
        """
        self.reconcile()
        head = self.keyfs.get_current_serial()
        expected_head = min(int(serial), head)
        with self.store._connect() as conn:
            rows = conn.execute(
                "SELECT idx, opened_at_serial FROM audit_cursor"
            ).fetchall()
        for idx, opened_at in rows:
            # An index opened after the compaction target owns no history
            # below its opening serial; nothing has to be durable for it.
            if int(opened_at) > expected_head:
                continue
            max_recorded = self.store.max_recorded_serial(idx)
            if max_recorded is None or max_recorded < expected_head:
                raise AuditLedgerError(
                    f"audit ledger for {idx!r} is missing serials up to "
                    f"{expected_head} (last recorded {max_recorded}); "
                    "refusing history compaction to avoid an audit gap"
                )

    # ------------------------------------------------------------------
    # public API used by the HTTP views
    # ------------------------------------------------------------------

    def _require_index(self, idx: str) -> None:
        if "/" not in idx or idx.startswith("/") or idx.endswith("/"):
            raise AuditPositionInvalid(
                f"index must be given as 'user/index', got {idx!r}"
            )
        user, index = idx.split("/", 1)
        # The HTTP tween always opens an ambient KeyFS transaction for the
        # request, so getstage() can run directly here.  Opening a second read
        # transaction on the same thread is explicitly forbidden by KeyFS.
        stage = self.model.getstage(user, index)
        if stage is None:
            raise AuditPositionInvalid(f"unknown index {idx!r}")

    def open(self, idx: str) -> dict[str, Any]:
        self._require_index(idx)
        return self.store.open_index(idx, self.keyfs.get_current_serial())

    def read(
        self, idx: str, position: int, *, limit: int | None
    ) -> dict[str, Any]:
        self._require_index(idx)
        # Opportunistically fill gaps so a restart cannot strand a reader.
        self.reconcile()
        return self.store.read_changes(idx, position, limit=limit)

    def confirm_position(self, idx: str, position: int) -> dict[str, Any]:
        self._require_index(idx)
        self.reconcile()
        cursor = self.store.get_cursor(idx)
        assert cursor is not None
        max_recorded = self.store.max_recorded_serial(idx)
        head = (
            max_recorded
            if max_recorded is not None
            else cursor["confirmed_serial"]
        )
        if position > head:
            raise AuditPositionInvalid(
                f"cannot confirm position {position}: the ledger for "
                f"{idx!r} only carries changes through serial {head}"
            )
        return self.store.confirm(idx, position)

    def status(self, idx: str) -> dict[str, Any]:
        self._require_index(idx)
        self.reconcile()
        cursor = self.store.get_cursor(idx)
        if cursor is None:
            return {
                "index": idx,
                "opened": False,
                "position": None,
                "confirmed_serial": None,
                "retained_from": None,
                "current_serial": self.keyfs.get_current_serial(),
            }
        return {
            "index": idx,
            "opened": True,
            "position": cursor["confirmed_serial"],
            "confirmed_serial": cursor["confirmed_serial"],
            "opened_at_serial": cursor["opened_at_serial"],
            "retained_from": self.store.retained_from(idx),
            "current_serial": self.keyfs.get_current_serial(),
        }
