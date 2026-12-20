"""Recover immutable order batches with a local SQLite manifest."""
import argparse
import csv
import fcntl
import hashlib
import io
from pathlib import Path
import sqlite3
import sys

SCHEMA = """
CREATE TABLE IF NOT EXISTS manifest(
    batch TEXT PRIMARY KEY, digest TEXT UNIQUE, snapshot BLOB,
    state TEXT CHECK(state IN ('WRITTEN','ARCHIVED')));
CREATE TABLE IF NOT EXISTS orders(
    order_id TEXT PRIMARY KEY, cents INTEGER, batch TEXT, record_no INTEGER);
CREATE TABLE IF NOT EXISTS rejects(
    batch TEXT, record_no INTEGER, order_id TEXT, raw_cents TEXT, reason TEXT,
    PRIMARY KEY(batch, record_no));
CREATE TABLE IF NOT EXISTS events(
    seq INTEGER PRIMARY KEY, batch TEXT, action TEXT);
"""


def event(db, batch, action):
    db.execute("INSERT INTO events(batch,action) VALUES (?,?)", (batch, action))


def ingest(db, path):
    batch = path.stem
    data = path.read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    previous = db.execute("SELECT digest FROM manifest WHERE batch=?", (batch,)).fetchone()
    if previous:
        if previous[0] != digest:
            raise ValueError("Batch name already used for different bytes")
        return batch
    if db.execute("SELECT 1 FROM manifest WHERE digest=?", (digest,)).fetchone():
        raise ValueError("Identical bytes already registered under another name")

    rows = csv.reader(io.StringIO(data.decode("utf-8"), newline=""), strict=True)
    if next(rows, None) != ["order_id", "cents"]:
        raise ValueError("Expected order_id,cents")
    with db:
        db.execute("INSERT INTO manifest VALUES (?,?,?,'WRITTEN')", (batch, digest, data))
        for number, (key, raw) in enumerate(rows, 2):
            if not key.strip():
                reason = "missing order ID"
            elif not (raw.isascii() and raw.isdigit() and len(raw) <= 9 and int(raw)):
                reason = "expected positive cents (1-9 digits)"
            elif db.execute("SELECT 1 FROM orders WHERE order_id=?", (key,)).fetchone():
                reason = "duplicate order ID"
            else:
                db.execute("INSERT INTO orders VALUES (?,?,?,?)", (key, int(raw), batch, number))
                continue
            db.execute("INSERT INTO rejects VALUES (?,?,?,?,?)", (batch, number, key, raw, reason))
        event(db, batch, "WRITTEN")
    return batch


def process(db, root, args):
    db.executescript(SCHEMA)
    batch = ingest(db, args.load) if args.load else args.resume
    row = db.execute("SELECT state,snapshot FROM manifest WHERE batch=?", (batch,)).fetchone()
    if not row:
        raise ValueError("Unknown batch")
    state, data = row
    archive = root / "archive" / (batch + ".csv")
    archive.parent.mkdir(exist_ok=True)
    if state == "WRITTEN" and args.fail_after_write:
        with db:
            event(db, batch, "INJECTED_FAILURE")
        return 75

    # A previous process may have renamed the file before updating SQLite.
    if archive.exists():
        if archive.read_bytes() != data:
            raise ValueError("Archive differs from committed snapshot")
    else:
        temp = archive.with_suffix(".tmp")
        temp.write_bytes(data)
        temp.replace(archive)
    with db:
        db.execute("UPDATE manifest SET state='ARCHIVED' WHERE batch=?", (batch,))
        event(db, batch, "ARCHIVED" if state == "WRITTEN" else "REPLAY")
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--load", type=Path)
    group.add_argument("--resume")
    parser.add_argument("--fail-after-write", action="store_true")
    args = parser.parse_args()
    root = Path("run")
    root.mkdir(exist_ok=True)
    with (root / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        db = sqlite3.connect(root / "pipeline.db")
        try:
            code = process(db, root, args)
            print(*db.execute("SELECT batch,action FROM events ORDER BY seq DESC LIMIT 1").fetchone(),
                  *db.execute("SELECT count(*),count(DISTINCT order_id),"
                              "(SELECT count(*) FROM rejects) FROM orders").fetchone())
            return code
        finally:
            db.close()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, csv.Error, OSError, sqlite3.Error) as error:
        sys.exit(str(error))
