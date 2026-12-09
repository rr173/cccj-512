Added an atomic batch upload entry point for private indexes.  A CI system
can now POST a single ZIP containing all wheels of one project version to
``/<user>/<index>/+batch/<project>/<version>``.  The complete set of wheels
becomes visible on the simple index in one transaction, or the version is
left untouched when the batch is invalid or conflicts with an already stored
release.  The outer ZIP supports stored and deflate entries, is streamed to
disk, and every wheel is fully validated (PEP 427 filename, core metadata
identity, ZIP structure and CRC) before anything is published, keeping the
memory overhead of large builds constant.
