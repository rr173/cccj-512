Added an online migration facility for moving a single private base index
from one devpi instance to another still-running instance.  Operators use
the new ``devpi-migrate`` command (or the ``/+migrations`` HTTP API on the
source server) to specify the source ``user/index`` and the receiving
instance, start the migration, poll its status, and learn when the source
index's own file storage can be removed.  The migration continuously
reconciles the live catalog, performs a fenced cutover with hot route
reload, transparently proxies the original index entry to a dedicated
landing index on the target, and keeps direct inheritance (for example a
team index) serving the current migrated content.  The target's pre-existing
indexes with overlapping names and different content are never touched.
