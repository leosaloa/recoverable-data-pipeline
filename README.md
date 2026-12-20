# Recoverable Data Pipeline

An order import exits after committing valid orders but before archiving the input.
How can the next process finish without inserting the orders twice?

## Reproduce the failure

Use a fresh checkout on Linux with CPython 3.12.16 (pinned in .python-version).
Only the standard library is required. The tested runtime bundled SQLite 3.55.0.
All orders are fictional. Run from the project root in Bash.

```bash
python3 pipeline.py --load samples/orders.csv --fail-after-write || test $? = 75
python3 pipeline.py --resume orders
python3 pipeline.py --load samples/orders.csv
python3 pipeline.py --load samples/correction.csv
```

The first process deliberately exits with code 75. Each output line gives the
batch, latest event, total orders, distinct order IDs and historical rejects.
Observed from an empty database with zero orders and zero rejects:

```text
orders INJECTED_FAILURE 3 3 1
orders ARCHIVED 3 3 1
orders REPLAY 3 3 1
correction ARCHIVED 4 4 1
```

Record 3 (header counted) contains A02 with -5 cents. The original rejection
survives when the correction batch supplies 500 cents for A02. Inspect both
versions and the ordered event log with:

```bash
python3 - <<'PY'
import sqlite3
db = sqlite3.connect("run/pipeline.db")
for query in [
    "SELECT batch,state,digest FROM manifest",
    "SELECT * FROM events ORDER BY seq",
    "SELECT * FROM rejects",
    "SELECT * FROM orders ORDER BY order_id",
]:
    print(db.execute(query).fetchall())
PY
```

## Recovery contract

1. A nonblocking file lock admits one cooperating writer per run directory.
   The filename stem identifies a batch. SHA-256 binds it to exact input bytes.
   Changed bytes under the same name or identical bytes under a new name fail.
2. SQLite commits the input snapshot, WRITTEN manifest, orders, rejects and
   first event together. Structural CSV errors roll back the batch. Missing
   IDs, duplicate IDs and invalid amounts become row-level rejects.
   The first valid record for each case-sensitive ID wins.
3. Resume reads the committed snapshot without reopening the source. It stages
   a copy beside the destination and renames it to run/archive/orders.csv for
   the orders batch. The source stays intact. A matching archive left by an
   interruption is accepted. A conflicting archive stops recovery.
4. A second SQLite commit marks ARCHIVED. Replaying the same input checks
   the archive and logs REPLAY without changing business rows. A missing
   archive can be rebuilt. Use a fresh directory to repeat the failure demo.

This is local process recovery. SQLite and the filesystem do not share a
distributed transaction. The demo assumes trusted input paths, small batches
that fit in memory and a local filesystem. It does not guarantee durability
across power loss or coordinate multiple hosts.

## Tests

`python3 -m unittest -v` runs four tests in temporary directories with real CLI
subprocesses. They cover restart, replay, correction, archive conflicts and
the rename window, rollback, immutable batch names and lock contention.
