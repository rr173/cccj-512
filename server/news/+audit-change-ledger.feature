Added a resumable release-file change ledger for a specified local
private index, exposed to the ``root`` administrator under the reserved
``/+audit/{user}/{index}`` HTTP prefix.

Opening the ledger (``POST .../open``) returns the starting position and
never backfills operations committed before the open.  Subsequent
``GET .../changes?position=P&limit=N`` returns, in commit order and at most
``N`` commits per page, the net release-file change of each commit:
``added``, ``removed`` and same-name ``replaced`` entries, each carrying the
commit serial and the before/after file summaries distinguished by
normalized project name, version and filename.  All files changed by one
commit stay on the same page; commits that do not change a release file do
not appear, and re-reading a position returns identical delivered data.

``POST .../confirm`` advances the confirmed position, which can never move
backwards; already confirmed ranges may be pruned and a read at a pruned
position fails explicitly with HTTP 410 instead of skipping the gap.  The
ledger is stored in its own durable SQLite database (``.audit_ledger.sqlite``)
that is independent of KeyFS history, so an audit consumer that pauses
confirmations still receives every unconfirmed change even after KeyFS
history is compacted past its position - including a wheel that was uploaded
and removed again inside the compacted interval and is no longer visible in
the index.  History compaction is gated until the ledger has durably recorded
every serial that may be pruned.  The ledger stores metadata summaries only
and never offers downloads of old release files.  All ledger writes are
short atomic transactions with idempotent reconciliation, so a crash on a
half-written page rolls back cleanly and a restart resumes exactly from the
last confirmed position while uploads and removals keep working.
