"""Creates the small Delta table used by the README quickstart.

Regenerate (from the repo root, after deleting examples/logs_delta):
    pip install deltalake pyarrow
    python examples/make_sample.py examples/logs_delta
"""
import sys

import pyarrow as pa
from deltalake import write_deltalake

LEVELS = ["INFO", "WARN", "ERROR"]
SERVICES = ["auth", "billing", "search"]

for batch in range(3):  # three commits, so there is history to query with --version
    ids = list(range(batch * 100, batch * 100 + 100))
    write_deltalake(sys.argv[1], pa.table({
        "id": pa.array(ids, pa.int64()),
        "level": pa.array([LEVELS[i % 3] if i % 10 else "ERROR" for i in ids]),
        "service": pa.array([SERVICES[i % 7 % 3] for i in ids]),
        "amount": pa.array([(i * 37) % 500 for i in ids], pa.int64()),
    }), mode="append", partition_by=["level"])
