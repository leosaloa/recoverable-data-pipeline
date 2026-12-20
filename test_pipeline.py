import fcntl
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent
SOURCE = ROOT / "samples/orders.csv"


class Recovery(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.archive = self.root / "run/archive/orders.csv"

    def cli(self, *args, code=0):
        result = subprocess.run([sys.executable, ROOT / "pipeline.py", *args],
                                cwd=self.root, capture_output=True, text=True)
        self.assertEqual(result.returncode, code, result.stderr)

    def query(self, sql):
        db = sqlite3.connect(self.root / "run/pipeline.db")
        try:
            return db.execute(sql).fetchall()
        finally:
            db.close()

    def test_recovery(self):
        self.cli("--load", SOURCE, "--fail-after-write", code=75)
        self.assertFalse(self.archive.exists())
        self.assertEqual(self.query("SELECT state FROM manifest"), [("WRITTEN",)])
        self.assertEqual(self.query("SELECT * FROM rejects"),
                         [("orders", 3, "A02", "-5", "expected positive cents (1-9 digits)")])
        sql = "SELECT order_id,cents FROM orders ORDER BY order_id"
        before = self.query(sql)
        self.assertEqual(before, [("A01", 1200), ("A03", 450), ("A04", 800)])
        self.cli("--resume", "orders")
        self.assertEqual(self.query(sql), before)
        self.assertEqual(self.query("SELECT state FROM manifest"), [("ARCHIVED",)])
        self.assertEqual(self.archive.read_bytes(), SOURCE.read_bytes())
        self.cli("--load", SOURCE)
        self.assertEqual(self.query(sql), before)
        self.cli("--load", ROOT / "samples/correction.csv")
        self.assertEqual(self.query("SELECT count(*),count(DISTINCT order_id) FROM orders"), [(4, 4)])
        self.assertEqual(self.query("SELECT batch,cents FROM orders WHERE order_id='A02'"),
                         [("correction", 500)])
        self.assertEqual(self.query("SELECT count(*) FROM rejects"), [(1,)])
        self.assertEqual([r[0] for r in self.query("SELECT action FROM events ORDER BY seq")],
                         ["WRITTEN", "INJECTED_FAILURE", "ARCHIVED", "REPLAY", "WRITTEN", "ARCHIVED"])

    def test_rename_window_and_conflict(self):
        self.cli("--load", SOURCE, "--fail-after-write", code=75)
        self.archive.write_bytes(b"unexpected")
        self.cli("--resume", "orders", code=1)
        self.assertEqual(self.archive.read_bytes(), b"unexpected")
        self.archive.write_bytes(SOURCE.read_bytes())
        self.cli("--resume", "orders")
        self.assertEqual(self.query("SELECT state FROM manifest"), [("ARCHIVED",)])

    def test_rollback_and_identity(self):
        path = self.root / SOURCE.name
        path.write_bytes(SOURCE.read_bytes() + b"broken,row,extra\n")
        self.cli("--load", path, code=1)
        self.assertEqual(self.query("SELECT * FROM orders"), [])
        self.cli("--load", SOURCE)
        self.cli("--load", path, code=1)
        self.assertEqual(self.query("SELECT count(*) FROM manifest"), [(1,)])

    def test_lock(self):
        (self.root / "run").mkdir()
        with (self.root / "run/lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            self.cli("--load", SOURCE, code=1)
            self.assertFalse((self.root / "run/pipeline.db").exists())
