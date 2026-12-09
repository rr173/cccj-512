"""Online history compaction for the SQLite KeyFS storage.

The default devpi storage (``devpi_server.keyfs_sqlite_fs``) keeps one
``changelog`` row per commit serial and every row contains the full value
written by that commit.  Repeated overwrites of the same metadata keys therefore
grow the ``.sqlite`` file without any increase in project or file counts.

This module implements an online, crash-safe history compaction:

* an administrator names an existing committed serial ``S``;
* the engine materializes the complete logical state at ``S`` as a single
  snapshot changelog row, removes all changelog rows below ``S`` and repoints
  the chain links of the surviving tail;
* the new history lower bound ``S`` is committed **atomically** with the
  rewrite in one SQLite transaction, so a crash can never leave a half-applied
  lower-bound change;
* the database file is then rebuilt with ``VACUUM`` so deleted pages are
  actually returned to the filesystem;
* read transactions that were already open below ``S`` keep their exact pinned
  view: before the switch their full state at the pinned serial is written to a
  small private view bundle under ``history/views/`` and the transaction is
  routed to that bundle until it closes.  New read transactions at serials
  below the confirmed lower bound raise
  :class:`~devpi_server.keyfs.HistoryUnavailable`.

Commit serials are never renumbered and the confirmed lower bound only moves
forward.  Only the default standalone SQLite storage with local private
indexes is supported; historical read transactions intentionally do not serve
release-file bytes (those live in ``+files`` and are unrelated to the
metadata changelog).
"""

from __future__ import annotations

from .fileutil import dumps
from .fileutil import loads
from .keyfs import HistoryUnavailable
from .keyfs_types import RelpathInfo
from .log import threadlog
from .mythread import has_active_thread
from .readonly import ensure_deeply_readonly
from .readonly import get_mutable_deepcopy
from pathlib import Path
from typing import Any
from typing import TYPE_CHECKING
import contextlib
import json
import os
import sqlite3
import threading
import time
import uuid


if TYPE_CHECKING:
    from .keyfs import KeyFS
    from .keyfs import Transaction


__all__ = [
    "HistoryCompactionBusy",
    "HistoryCompactionEngine",
    "HistoryCompactionError",
    "HistoryCompactionManager",
    "HistoryUnavailable",
    "HistoryView",
    "compact_history",
    "get_status",
]


PHASE_IDLE = "idle"
PHASE_RUNNING = "running"
PHASE_COMPLETED = "completed"
PHASE_FAILED = "failed"

TERMINAL_PHASES = frozenset({PHASE_COMPLETED, PHASE_FAILED})

HISTORY_DIRNAME = "history"
VIEWS_DIRNAME = "views"
JOB_META_KEY = "compaction_job"
LOWER_META_KEY = "lower_serial"
VIEW_FORMAT = "devpi-history-view/1"

#: how long to wait for the background change-notification thread to process
#: serials up to the cutoff before the prefix rows may be removed
NOTIFIER_DRAIN_TIMEOUT = 120.0

#: how long to wait for the SQLite write lock / VACUUM
WRITE_LOCK_TIMEOUT = 120


class HistoryCompactionError(Exception):
    """Base class for history compaction problems."""


class HistoryCompactionBusy(HistoryCompactionError):
    """A compaction is already running."""


def _now_utc() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(str(path), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        # some filesystems do not support directory fsync; durability of the
        # file itself plus the atomic rename is sufficient for our purposes
        pass
    finally:
        os.close(fd)


def disk_blocks(path: Path) -> int:
    """Return allocated disk blocks (``st_blocks * 512``) for a file or tree."""
    if path.is_file():
        try:
            return path.stat().st_blocks * 512
        except FileNotFoundError:
            return 0
    total = 0
    if not path.exists():
        return 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            p = Path(root) / name
            try:
                total += p.stat().st_blocks * 512
            except FileNotFoundError:
                pass
    return total


class HistoryView:
    """Immutable pinned view of the complete key space at one old serial.

    The backing bundle file contains the resolved state for every relpath
    that existed at the pinned serial.  Values are kept as deeply read-only
    views so the transaction layer's caching/assertion invariants hold.
    """

    def __init__(
        self,
        serial: int,
        path: Path,
        entries: dict[str, tuple[str, int, Any]],
        *,
        refcount: int = 1,
    ) -> None:
        self.serial = serial
        self.path = Path(path)
        self._entries = entries
        self.refcount = refcount
        self._lock = threading.Lock()

    @classmethod
    def from_bundle(cls, path: Path) -> HistoryView:
        data = loads(path.read_bytes())
        fmt, serial, raw_entries = data
        if fmt != VIEW_FORMAT:
            raise HistoryCompactionError(
                f"unsupported history view format {fmt!r} in {path}"
            )
        entries: dict[str, tuple[str, int, Any]] = {}
        for relpath, tup in raw_entries.items():
            keyname, change_serial, value = tup
            if value is not None:
                value = ensure_deeply_readonly(value)
            entries[relpath] = (keyname, int(change_serial), value)
        return cls(int(serial), path, entries)

    def get_relpath_at(self, relpath: str) -> tuple[int, Any]:
        with self._lock:
            entry = self._entries.get(relpath)
        if entry is None:
            raise KeyError(relpath)
        _keyname, change_serial, value = entry
        return change_serial, value

    def has_relpath(self, relpath: str) -> bool:
        return relpath in self._entries

    def db_read_typedkey(self, relpath: str) -> tuple[str, int]:
        keyname, change_serial, _value = self._entries[relpath]
        return keyname, change_serial

    def iter_relpaths_at(self, typedkeys: Any) -> Any:
        keynames = frozenset(k.name for k in typedkeys)
        for relpath, (keyname, serial, value) in self._entries.items():
            if keyname in keynames:
                yield RelpathInfo(
                    relpath=relpath,
                    keyname=keyname,
                    serial=serial,
                    back_serial=-1,
                    value=value,
                )

    def dispose(self) -> None:
        with contextlib.suppress(OSError):
            if self.path.exists():
                self.path.unlink()


class HistoryCompactionEngine:
    """Runs and tracks history compaction for one :class:`KeyFS`."""

    def __init__(self, keyfs: KeyFS) -> None:
        self.keyfs = keyfs
        self.storage = keyfs._storage
        self.history_dir = keyfs.base_path / HISTORY_DIRNAME
        self.views_dir = self.history_dir / VIEWS_DIRNAME
        self._run_lock = threading.Lock()
        self._state_lock = threading.RLock()
        self._job: dict[str, Any] | None = None
        #: serial -> live HistoryView for protected pre-compaction readers
        self._views_by_serial: dict[int, HistoryView] = {}
        self._bg_thread: threading.Thread | None = None
        self._bg_job: dict[str, Any] | None = None
        self.history_dir.mkdir(parents=True, exist_ok=True)
        self.views_dir.mkdir(parents=True, exist_ok=True)

    # ------------------------------------------------------------------
    # status / persistence
    # ------------------------------------------------------------------

    def _current_serial(self) -> int:
        with self.storage.get_connection(closing=True, write=False) as conn:
            return conn.db_read_last_changelog_serial()

    def _load_persisted_job(self) -> dict[str, Any] | None:
        try:
            raw = self.storage.history_meta_get(JOB_META_KEY)
        except sqlite3.Error:
            return None
        if not raw:
            return None
        try:
            job = json.loads(raw)
        except (ValueError, TypeError):
            return None
        return job if isinstance(job, dict) else None

    def _save_job(self, job: dict[str, Any]) -> None:
        self.storage.history_meta_set(
            JOB_META_KEY, json.dumps(job, sort_keys=True, default=str)
        )

    def _idle_status(self, lower: int, current: int) -> dict[str, Any]:
        min_read = lower if lower >= 0 else (0 if current >= 0 else -1)
        return {
            "id": None,
            "phase": PHASE_IDLE,
            "status": PHASE_IDLE,
            "state": PHASE_IDLE,
            "completed": False,
            "running": False,
            "failed": False,
            "target_serial": None,
            "requested_serial": None,
            "at_serial": None,
            "serial": None,
            "lower_serial": lower,
            "history_lower_serial": lower,
            "min_read_serial": min_read,
            "earliest_read_serial": min_read,
            "earliest_serial": min_read,
            "current_serial": current,
            "started_at": None,
            "finished_at": None,
            "updated_at": _now_utc(),
            "stats": {},
            "last_error": None,
            "error": None,
            "serverdir": str(self.keyfs.base_path),
        }

    def _public_status(self, job: dict[str, Any] | None) -> dict[str, Any]:
        lower = self.keyfs.history_lower_serial
        try:
            current = self._current_serial()
        except Exception:  # noqa: BLE001
            current = None
        if job is None:
            return self._idle_status(lower, current if current is not None else -1)
        S = job.get("target_serial")
        phase = job.get("phase", PHASE_RUNNING)
        # A rewrite whose lower bound is durable but whose terminal job
        # record was never written (process killed in the small window) is
        # reported as completed once the bound matches the target.
        if phase == PHASE_RUNNING and isinstance(S, int) and lower >= S:
            phase = PHASE_COMPLETED
        min_read = lower if lower >= 0 else (0 if (current or -1) >= 0 else -1)
        result = dict(job)
        result.setdefault("id", job.get("job_id"))
        result["phase"] = phase
        result["status"] = phase
        result["state"] = phase
        result["completed"] = phase == PHASE_COMPLETED
        result["running"] = phase == PHASE_RUNNING
        result["failed"] = phase == PHASE_FAILED
        result["target_serial"] = S
        result["requested_serial"] = S
        result["at_serial"] = S
        result["serial"] = S
        result["lower_serial"] = lower
        result["history_lower_serial"] = lower
        result["min_read_serial"] = min_read
        result["earliest_read_serial"] = min_read
        result["earliest_serial"] = min_read
        result["current_serial"] = current
        result["error"] = job.get("error")
        result["last_error"] = job.get("error")
        result["serverdir"] = str(self.keyfs.base_path)
        return result

    def status(self) -> dict[str, Any]:
        with self._state_lock:
            job = self._job
            if job is None:
                job = self._load_persisted_job()
            return self._public_status(job)

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        status = self.status()
        if job_id and status.get("id") != job_id and status.get("job_id") != job_id:
            return None
        return status

    def wait(self, timeout: float = 600.0, poll: float = 0.05) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        while True:
            status = self.status()
            if status["phase"] in TERMINAL_PHASES:
                return status
            if time.monotonic() >= deadline:
                raise HistoryCompactionError(
                    f"timed out waiting for history compaction after {timeout}s"
                )
            time.sleep(poll)

    # ------------------------------------------------------------------
    # background execution (used by the XOM HTTP manager)
    # ------------------------------------------------------------------

    def start_background(self, target_serial: int) -> dict[str, Any]:
        if self._bg_thread is not None and self._bg_thread.is_alive():
            raise HistoryCompactionBusy("a history compaction is already running")
        S = int(target_serial)
        # Validate on the caller thread (read-only checks) so HTTP callers
        # get a synchronous 400 for a bad serial.  No write connection is
        # opened here: an HTTP request may already hold the tween's write
        # transaction, and a second ``BEGIN IMMEDIATE`` on the same database
        # would deadlock against it.  All persistence and the rewrite run in
        # the worker thread, which has no ambient transaction.
        self._validate(S)
        job = self._new_job(S)
        with self._state_lock:
            self._job = job
            self._bg_job = job

        def _worker() -> None:
            try:
                self.run(S, job=job)
            except Exception:  # noqa: BLE001
                threadlog.exception(
                    "history compaction background job %s failed", job["id"]
                )

        thread = threading.Thread(
            target=_worker, name="devpi-history-compaction", daemon=True
        )
        self._bg_thread = thread
        thread.start()
        return self._public_status(job)

    # ------------------------------------------------------------------
    # view bundles for pre-compaction readers
    # ------------------------------------------------------------------

    def _view_path(self, serial: int) -> Path:
        return self.views_dir / f"view-{serial}.hcview"

    def _write_view_bundle(
        self, serial: int, entries: dict[str, tuple[str, int, Any]]
    ) -> HistoryView:
        path = self._view_path(serial)
        tmp = self.views_dir / (
            f".view-{serial}.hcview.tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}"
        )
        payload = dumps((VIEW_FORMAT, serial, entries))
        with open(tmp, "wb") as f:
            f.write(payload)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        _fsync_dir(self.views_dir)
        return HistoryView(serial, path, entries, refcount=1)

    def release_view(self, view: HistoryView) -> None:
        with self._state_lock:
            view.refcount -= 1
            if view.refcount <= 0:
                self._views_by_serial.pop(view.serial, None)
                view.dispose()

    def cleanup_orphan_views(self) -> None:
        """Remove bundle files left by a process that exited mid-compaction.

        In a fresh process there are no live transactions referencing the
        bundles, so all view files are orphaned.
        """
        if not self.views_dir.exists():
            return
        for p in self.views_dir.iterdir():
            try:
                if p.is_file():
                    p.unlink()
            except OSError:
                threadlog.warning("could not remove orphan history view %s", p)

    def recover(self) -> dict[str, Any] | None:
        """Recover state after a process restart.

        A rewrite whose lower bound is durable is finished (VACUUM and
        terminal job record).  A job whose rewrite did not commit is left
        for a new compaction run; orphan view bundles are removed.
        """
        self.cleanup_orphan_views()
        job = self._load_persisted_job()
        if not job or job.get("phase") not in (PHASE_RUNNING, "committing"):
            with self._state_lock:
                if self._job is None:
                    self._job = job
            return self.status() if job else None
        S = job.get("target_serial")
        lower = self.keyfs.history_lower_serial
        if isinstance(S, int) and lower >= S:
            # The atomic rewrite + lower-bound commit landed; only VACUUM and
            # the terminal record may be missing.
            threadlog.info(
                "history compaction %s: rewrite committed at serial %s; "
                "finishing space reclamation",
                job.get("job_id"),
                S,
            )
            try:
                self.storage.vacuum()
            except Exception:  # noqa: BLE001
                threadlog.exception("recovery VACUUM after compaction failed")
            job["phase"] = PHASE_COMPLETED
            job["finished_at"] = _now_utc()
            job.setdefault("stats", {})["recovered"] = True
            with self._state_lock:
                self._job = job
            self._save_job(job)
            return self._public_status(job)
        # The rewrite transaction did not commit; SQLite rolled it back and
        # the original history is intact.  Resume the job in the background.
        threadlog.info(
            "history compaction %s: interrupted before commit; restarting",
            job.get("job_id"),
        )
        with self._state_lock:
            self._job = None
        try:
            self.start_background(int(S))
        except HistoryCompactionBusy:
            pass
        return self.status()

    # ------------------------------------------------------------------
    # state resolution
    # ------------------------------------------------------------------

    def _resolve_state_at(
        self, conn: Any, serial: int
    ) -> dict[str, tuple[str, int, Any]]:
        """Resolve every kv relpath to its effective state at ``serial``.

        Returns ``relpath -> (keyname, change_serial, value)`` where
        ``value`` is ``None`` for a deletion and absent relpaths (whose
        first change is after ``serial``) are omitted.  Values are returned
        as deeply read-only views, exactly as the normal read path does.
        """
        result: dict[str, tuple[str, int, Any]] = {}
        rows = conn.fetchall("SELECT key, keyname FROM kv")
        for relpath, keyname in rows:
            try:
                last_serial, _back, val = conn.get_relpath_at(relpath, serial)
            except KeyError:
                continue
            result[relpath] = (keyname or "", int(last_serial), val)
        return result

    def _build_snapshot_changes(self, S: int) -> dict[str, tuple[str, int, Any]]:
        with self.storage.get_connection(closing=True, write=False) as conn:
            state = self._resolve_state_at(conn, S)
        changes: dict[str, tuple[str, int, Any]] = {}
        for relpath, (keyname, _change_serial, val) in state.items():
            if val is None:
                plain = None
            else:
                plain = get_mutable_deepcopy(val)
            # The synthetic base row at S acts as the root of every chain:
            # its back pointer is -1 and its value is the full state at S.
            changes[relpath] = (keyname, -1, plain)
        return changes

    def _build_view_entries(self, T: int) -> dict[str, tuple[str, int, Any]]:
        with self.storage.get_connection(closing=True, write=False) as conn:
            state = self._resolve_state_at(conn, T)
        entries: dict[str, tuple[str, int, Any]] = {}
        for relpath, (keyname, change_serial, val) in state.items():
            if val is None:
                ro_value: Any = None
            else:
                ro_value = ensure_deeply_readonly(get_mutable_deepcopy(val))
            entries[relpath] = (keyname, int(change_serial), ro_value)
        return entries

    def _wait_notifier_drained(self, S: int) -> None:
        notifier = getattr(self.keyfs, "notifier", None)
        if notifier is None or not has_active_thread(notifier):
            # Direct KeyFS usage (e.g. the maintenance benchmark) without a
            # running notification thread: nothing drains the changelog.
            return
        deadline = time.monotonic() + NOTIFIER_DRAIN_TIMEOUT
        while time.monotonic() < deadline:
            try:
                event_serial = notifier.read_event_serial()
            except Exception:  # noqa: BLE001
                event_serial = -1
            if event_serial >= S:
                return
            time.sleep(0.05)
        raise HistoryCompactionError(
            f"background change notifications have not processed serial {S} "
            f"within {NOTIFIER_DRAIN_TIMEOUT:.0f}s; refusing to remove the "
            "history rows they still need"
        )

    # ------------------------------------------------------------------
    # job lifecycle
    # ------------------------------------------------------------------

    def _new_job(self, S: int) -> dict[str, Any]:
        job_id = "hc-" + uuid.uuid4().hex[:12]
        now = _now_utc()
        return {
            "id": job_id,
            "job_id": job_id,
            "phase": PHASE_RUNNING,
            "target_serial": S,
            "created_at": now,
            "started_at": now,
            "updated_at": now,
            "finished_at": None,
            "error": None,
            "stats": {},
        }

    def _validate(self, S: int) -> int:
        if isinstance(S, bool) or not isinstance(S, int):
            raise HistoryCompactionError(f"target serial must be an integer, got {S!r}")
        if self.keyfs._readonly:
            raise HistoryCompactionError(
                "history compaction is not supported on a read-only/replica KeyFS"
            )
        if not hasattr(self.storage, "sqlpath") or not hasattr(
            self.storage, "get_connection"
        ):
            raise HistoryCompactionError(
                "history compaction is only supported on the SQLite storage backends"
            )
        current = self._current_serial()
        if current < 0:
            raise HistoryCompactionError(
                "cannot compact history: this storage has no committed serials"
            )
        if S < 0:
            raise HistoryCompactionError(
                f"target serial {S} is not a committed serial; serials start at 0"
            )
        if current < S:
            raise HistoryCompactionError(
                f"target serial {S} does not exist yet; current serial is {current}"
            )
        lower = self.keyfs.history_lower_serial
        if lower >= 0 and lower > S:
            raise HistoryCompactionError(
                f"history lower bound is already {lower}; compaction cannot "
                f"roll it back to serial {S}"
            )
        return current

    def run(
        self,
        target_serial: int,
        *,
        job: dict[str, Any] | None = None,
        timeout: float | None = None,  # noqa: ARG002 - reserved for callers
    ) -> dict[str, Any]:
        S = int(target_serial)
        if not self._run_lock.acquire(blocking=True, timeout=WRITE_LOCK_TIMEOUT):
            raise HistoryCompactionBusy("another history compaction is running")
        try:
            return self._run_locked(S, job=job)
        finally:
            self._run_lock.release()

    def _run_locked(self, S: int, *, job: dict[str, Any] | None) -> dict[str, Any]:
        current = self._validate(S)
        if job is None:
            job = self._new_job(S)
        with self._state_lock:
            self._job = job
        self._save_job(job)

        db_path = Path(self.storage.sqlpath.strpath)
        size_before = disk_blocks(db_path)
        views_before = disk_blocks(self.views_dir)
        started = time.monotonic()
        stats: dict[str, Any] = {
            "target_serial": S,
            "current_serial_at_start": current,
            "db_blocks_before": size_before,
            "views_blocks_before": views_before,
        }
        try:
            # 1) Let the notification thread replay everything up to S so the
            #    prefix rows we are about to remove are no longer needed.
            self._wait_notifier_drained(S)

            # 1b) External durability gates (e.g. the audit change ledger) must
            #     have independently persisted every serial up to S before we
            #     are allowed to remove the only KeyFS copy of that history.
            #     A raising hook aborts the compaction; nothing has changed yet.
            self.keyfs.run_pre_compaction_hooks(S)

            # 2) Protect every read transaction that is already open below S.
            protected: list[tuple[Transaction, int]] = []
            for tx in list(self.keyfs._history_readers):
                try:
                    if getattr(tx, "closed", False):
                        continue
                    T = tx.at_serial
                except Exception:  # noqa: BLE001, S112
                    # a transaction object may be mid-restart/close; skip it
                    continue
                if T is not None and isinstance(T, int) and T < S:
                    protected.append((tx, T))
            by_serial: dict[int, list[Transaction]] = {}
            for tx, T in protected:
                by_serial.setdefault(T, []).append(tx)

            protected_readers = len(protected)
            bundle_bytes = 0
            for T, txs in by_serial.items():
                view = self._views_by_serial.get(T)
                if view is None:
                    entries = self._build_view_entries(T)
                    view = self._write_view_bundle(T, entries)
                    self._views_by_serial[T] = view
                    bundle_bytes += disk_blocks(view.path)
                view.refcount = max(view.refcount, len(txs))
                for tx in txs:
                    # Attach before the switch so a lazy read after the
                    # rewrite is served from the pinned bundle.  The bundle
                    # content equals the transaction's own logical view.
                    tx.history_view = view
            stats["protected_readers"] = protected_readers
            stats["protected_serials"] = sorted(by_serial)
            stats["view_bundle_blocks"] = bundle_bytes

            # 3) Build the full snapshot state at S.
            snapshot_changes = self._build_snapshot_changes(S)
            stats["snapshot_keys"] = len(snapshot_changes)

            # 4) Atomic rewrite + lower-bound commit.
            rewrite_stats = self._rewrite_history(S, snapshot_changes, job)
            stats.update(rewrite_stats)

            # 5) Publish the new bound and drop deserialization caches that
            #    may still hold pre-compaction rows.
            with self.storage._history_lock:
                self.storage._history_lower_serial = S
            self.storage.clear_caches()

            # 6) Rebuild the database so deleted pages are returned to disk.
            vacuum_error = None
            try:
                self.storage.vacuum()
            except Exception as exc:  # noqa: BLE001
                vacuum_error = f"{type(exc).__name__}: {exc}"
                threadlog.exception("history compaction VACUUM failed")
            size_after = disk_blocks(db_path)
            views_after = disk_blocks(self.views_dir)
            stats["db_blocks_after"] = size_after
            stats["views_blocks_after"] = views_after
            stats["total_blocks_after"] = size_after + views_after
            stats["vacuum_error"] = vacuum_error
            stats["duration_seconds"] = round(time.monotonic() - started, 3)

            job["phase"] = PHASE_COMPLETED
            job["finished_at"] = _now_utc()
            job["updated_at"] = job["finished_at"]
            job["error"] = None
            job["stats"] = stats
            with self._state_lock:
                self._job = job
            self._save_job(job)
            threadlog.info(
                "history compaction at serial %s completed: removed %s "
                "changelog rows, snapshot %s keys, protected %s readers, "
                "db %s -> %s blocks",
                S,
                rewrite_stats.get("removed_changelog_rows"),
                len(snapshot_changes),
                protected_readers,
                size_before,
                size_after,
            )
            return self._public_status(job)
        except Exception as exc:
            job["phase"] = PHASE_FAILED
            job["finished_at"] = _now_utc()
            job["updated_at"] = job["finished_at"]
            job["error"] = f"{type(exc).__name__}: {exc}"
            job["stats"] = stats
            with self._state_lock:
                self._job = job
            try:
                self._save_job(job)
            except Exception:  # noqa: BLE001
                threadlog.exception("failed to persist failed compaction job")
            threadlog.error(
                "history compaction at serial %s failed: %s", S, job["error"]
            )
            raise

    def _rewrite_history(
        self,
        S: int,
        snapshot_changes: dict[str, tuple[str, int, Any]],
        job: dict[str, Any],  # noqa: ARG002
    ) -> dict[str, int]:
        """Perform the in-transaction history rewrite.

        The caller must not hold another KeyFS transaction on this thread;
        the storage connection itself acquires the SQLite write lock.
        """
        conn = self.storage.get_connection(
            closing=False, write=True, timeout=WRITE_LOCK_TIMEOUT
        )
        try:
            cur = conn._sqlconn.cursor()
            total_rows = cur.execute("SELECT COUNT(*) FROM changelog").fetchone()[0]
            prefix_rows = cur.execute(
                "SELECT COUNT(*) FROM changelog WHERE serial < ?", (S,)
            ).fetchone()[0]

            # Repoint boundary chain links in surviving tail rows from a
            # removed prefix serial to the synthetic snapshot row at S.
            patched_tail_rows = 0
            tail_rows = cur.execute(
                "SELECT serial, data FROM changelog WHERE serial > ? ORDER BY serial",
                (S,),
            ).fetchall()
            for serial, data in tail_rows:
                changes, rel_renames = loads(bytes(data))
                changed = False
                for relpath, tup in list(changes.items()):
                    keyname, back_serial, _value = tup
                    if isinstance(back_serial, int) and back_serial <= S:
                        changes[relpath] = (keyname, S, tup[2])
                        changed = True
                if changed:
                    cur.execute(
                        "UPDATE changelog SET data = ? WHERE serial = ?",
                        (sqlite3.Binary(dumps((changes, rel_renames))), serial),
                    )
                    patched_tail_rows += 1

            # Remove the compacted prefix (serials strictly below S).
            cur.execute("DELETE FROM changelog WHERE serial < ?", (S,))
            removed_rows = cur.rowcount
            if removed_rows < 0:
                removed_rows = prefix_rows

            # Replace the real commit-S row with the full state snapshot at S.
            snapshot_blob = dumps((snapshot_changes, []))
            cur.execute(
                "UPDATE changelog SET data = ? WHERE serial = ?",
                (sqlite3.Binary(snapshot_blob), S),
            )
            if cur.rowcount != 1:
                raise HistoryCompactionError(  # noqa: TRY301
                    f"expected changelog row at serial {S} to exist "
                    f"(updated {cur.rowcount} rows)"
                )

            # Keys whose latest kv pointer still lives in the removed prefix
            # are repointed to the snapshot row at S.  Keys with tail changes
            # keep their pointer at the latest tail serial.
            cur.execute("UPDATE kv SET serial = ? WHERE serial <= ?", (S, S))
            repointed_kv = cur.rowcount

            # The confirmed lower bound is committed in the SAME transaction
            # as the rewrite: either both become durable or neither does.
            cur.execute(
                """
                INSERT INTO history_meta (key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value
                """,
                (LOWER_META_KEY, str(S)),
            )
            cur.close()
            conn.commit()
            return {
                "total_changelog_rows": int(total_rows),
                "prefix_changelog_rows": int(prefix_rows),
                "removed_changelog_rows": int(removed_rows),
                "patched_tail_rows": int(patched_tail_rows),
                "repointed_kv_rows": int(repointed_kv),
            }
        except BaseException:
            with contextlib.suppress(Exception):
                conn.rollback()
            raise
        finally:
            conn.close()


class HistoryCompactionManager:
    """XOM-level control plane: owns the engine and the background worker."""

    def __init__(self, xom: Any) -> None:
        self.xom = xom
        self.keyfs = xom.keyfs
        self.engine = self.keyfs.get_history_engine()

    def start(self) -> None:
        """Resume/recover after process start (called from app creation)."""
        try:
            self.engine.recover()
        except Exception:  # noqa: BLE001
            threadlog.exception("history compaction recovery failed")

    def create_job(self, params: dict[str, Any]) -> dict[str, Any]:
        S = self._parse_serial(params)
        if self.engine._bg_thread is not None and self.engine._bg_thread.is_alive():
            raise HistoryCompactionBusy("a history compaction is already running")
        return self.engine.start_background(S)

    @staticmethod
    def _parse_serial(params: dict[str, Any]) -> int:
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
                try:
                    return int(raw)
                except (TypeError, ValueError) as exc:
                    raise HistoryCompactionError(
                        f"invalid history compaction serial {raw!r}"
                    ) from exc
        raise HistoryCompactionError(
            "provide the target commit serial as 'serial' (or 'at_serial')"
        )

    def status(self) -> dict[str, Any]:
        return self.engine.status()

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        return self.engine.get_job(job_id)

    def wait(self, timeout: float = 600.0, poll: float = 0.05) -> dict[str, Any]:
        return self.engine.wait(timeout=timeout, poll=poll)


def compact_history(keyfs: KeyFS, serial: int, **kwargs: Any) -> dict[str, Any]:
    """Module-level convenience wrapper around ``KeyFS.compact_history``."""
    return keyfs.compact_history(serial, **kwargs)


def get_status(keyfs: KeyFS) -> dict[str, Any]:
    return keyfs.history_compaction_status()
