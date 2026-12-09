Added online history compaction for the default SQLite KeyFS storage.

An administrator can specify an existing committed serial ``S`` on a
running standalone instance (``POST /+history-compaction`` with
``{"serial": S}``, or the ``devpi-history-compact`` CLI) to reclaim the
disk space occupied by superseded metadata history.  Compaction rewrites
the prefix into a durable snapshot at ``S`` and atomically advances the
history lower bound; new read transactions at ``S`` or later keep
working while attempts to open earlier serials fail with a clear
``HistoryUnavailable`` error.  Read transactions already open before
compaction retain their exact pinned view through private view bundles
until they close.  The rewrite, lower-bound update and ``VACUUM`` are
crash-safe and the confirmed bound survives process restart; commits and
normal upload/Simple/download/delete traffic keep working throughout.
