"""Compatibility alias for :mod:`devpi_server.history_compaction`.

The implementation lives in :mod:`devpi_server.history_compaction`; this
module re-exports its public API so callers can use either import path.
"""

from __future__ import annotations

from .history_compaction import HistoryCompactionBusy
from .history_compaction import HistoryCompactionEngine
from .history_compaction import HistoryCompactionError
from .history_compaction import HistoryCompactionManager
from .history_compaction import HistoryUnavailable
from .history_compaction import HistoryView
from .history_compaction import compact_history
from .history_compaction import get_status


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
