"""Same memory contract check but with a Deflate-compressed outer ZIP."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# point the generic runner at the deflate archive by monkey-patching the join
import run_memory_bench as bench

_orig_open = open


def patched_open(path, *a, **k):
    if isinstance(path, str) and path.endswith("batch.zip"):
        return _orig_open(os.path.join(os.path.dirname(path),
                                       "batch-deflate.zip"), *a, **k)
    return _orig_open(path, *a, **k)


bench.open = patched_open
sys.argv = ["run_memory_bench.py"] + sys.argv[1:]
sys.exit(bench.main())
