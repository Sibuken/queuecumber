"""Run with python3 test_durable_recovery.py. Python 3.11+, standard library.

Executable model of one cloud activity and a durable handoff. A child exits
abruptly at a named point. Three independent SQLite files simulate an external
service, a shared transactional journal and a disposable worker spool.
The lease uses an explicit logical clock. No broker, network or Kubernetes
cluster is involved. These tests exercise transaction boundaries only.
"""

import multiprocessing
import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

EFFECT_ID = "run-42/snapshot/0"
CRASH_EXIT = 71


def run_sql(path, sql, args=()):
    with closing(sqlite3.connect(path)) as db, db:
        return db.execute(sql, args).fetchall()


def claim(root, now):
    """Simulate a competing consumer claiming the same logical step."""
    rows = run_sql(
        root / "journal.db",
        """UPDATE step SET epoch=epoch+1, expires=?
           WHERE state='open' AND expires<=? RETURNING epoch""",
        (now + 30, now),
    )
    return rows[0][0] if rows else None


def complete(root, epoch, result, now, crash_at=None):
    """Accept an exact retry, reject stale writes, commit event and outbox."""
    with closing(sqlite3.connect(root / "journal.db")) as db, db:
        changed = db.execute(
            """UPDATE step SET state='done', result=?
               WHERE state='open' AND epoch=? AND expires>?""",
            (result, epoch, now),
        ).rowcount
        if not changed:
            saved = db.execute("SELECT state, epoch, result FROM step").fetchone()
            return "duplicate" if saved == ("done", epoch, result) else "stale"

        db.execute("INSERT INTO history VALUES (?,?)", (EFFECT_ID, result))
        if crash_at == "mid_commit":
            os._exit(CRASH_EXIT)
        db.execute("INSERT INTO outbox VALUES (?)", ("run-42/resume/1",))
    return "committed"


def create_snapshot(root, effect_id):
    """Mock provider supporting idempotency if and only if a key is supplied."""
    path = root / "provider.db"
    with closing(sqlite3.connect(path)) as db, db:
        cursor = db.execute(
            "INSERT INTO snapshots(key) VALUES (?) ON CONFLICT(key) DO NOTHING",
            (effect_id,),
        )
        if cursor.rowcount:
            return cursor.lastrowid
        return db.execute(
            "SELECT id FROM snapshots WHERE key=?", (effect_id,)
        ).fetchone()[0]


def worker_a(root, crash_at, use_key):
    epoch = claim(root, now=0)
    if crash_at == "after_claim":
        os._exit(CRASH_EXIT)
    result = create_snapshot(root, EFFECT_ID if use_key else None)
    if crash_at == "after_effect":
        os._exit(CRASH_EXIT)
    run_sql(root / "spool.db", "INSERT INTO pending VALUES (?,?)", (epoch, result))
    if crash_at == "after_spool":
        os._exit(CRASH_EXIT)
    complete(root, epoch, result, now=2, crash_at=crash_at)
    if crash_at == "after_commit":
        os._exit(CRASH_EXIT)


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.journal = self.root / "journal.db"
        self.spool = self.root / "spool.db"
        with closing(sqlite3.connect(self.journal)) as db:
            db.executescript("""
                CREATE TABLE step(state TEXT, epoch INTEGER, expires INTEGER, result INTEGER);
                INSERT INTO step VALUES ('open', 0, 0, NULL);
                CREATE TABLE history(effect_id TEXT PRIMARY KEY, result INTEGER);
                CREATE TABLE outbox(command_id TEXT PRIMARY KEY);
            """)
        run_sql(self.spool, "CREATE TABLE pending(epoch INTEGER, result INTEGER)")
        run_sql(self.root / "provider.db",
                "CREATE TABLE snapshots(id INTEGER PRIMARY KEY, key TEXT UNIQUE)")

    def crash(self, point, use_key=True):
        ctx = multiprocessing.get_context("spawn")
        process = ctx.Process(target=worker_a, args=(self.root, point, use_key))
        process.start()
        process.join(timeout=10)
        if process.is_alive():
            process.kill()
            process.join()
            self.fail("worker did not exit")
        self.assertEqual(process.exitcode, CRASH_EXIT)
        process.close()

    def replay_spool(self, now):
        [(epoch, result)] = run_sql(self.spool, "SELECT epoch,result FROM pending")
        return complete(self.root, epoch, result, now)

    def snapshot_count(self):
        return run_sql(self.root / "provider.db", "SELECT count(*) FROM snapshots")[0][0]

    def assert_committed_once(self, result):
        self.assertEqual(run_sql(self.journal, "SELECT state,result FROM step"),
                         [("done", result)])
        self.assertEqual(run_sql(self.journal, "SELECT * FROM history"),
                         [(EFFECT_ID, result)])
        self.assertEqual(run_sql(self.journal, "SELECT * FROM outbox"),
                         [("run-42/resume/1",)])

    def test_expired_claim_is_recoverable_without_local_files(self):
        self.crash("after_claim")
        self.spool.unlink()
        self.assertIsNone(claim(self.root, now=29))
        self.assertEqual(claim(self.root, now=30), 2)
        self.assertEqual(self.snapshot_count(), 0)

    def test_spool_survives_process_death_within_lease(self):
        self.crash("after_spool", use_key=False)
        self.assertEqual(self.replay_spool(now=8), "committed")
        self.assertEqual(self.snapshot_count(), 1)
        self.assert_committed_once(1)

    def test_death_between_event_and_outbox_rolls_back_both(self):
        self.crash("mid_commit")
        self.assertEqual(run_sql(self.journal, "SELECT state FROM step"), [("open",)])
        self.assertEqual(run_sql(self.journal, "SELECT * FROM history"), [])
        self.assertEqual(run_sql(self.journal, "SELECT * FROM outbox"), [])
        self.assertEqual(self.replay_spool(now=9), "committed")
        self.assert_committed_once(1)

    def test_lost_commit_response_and_message_redelivery(self):
        self.crash("after_commit")
        self.assertEqual(self.replay_spool(now=60), "duplicate")
        self.assertIsNone(claim(self.root, now=61))
        self.assert_committed_once(1)

    def test_stale_spool_cannot_replace_newer_attempt(self):
        self.crash("after_spool")
        self.assertEqual(self.replay_spool(now=30), "stale")
        epoch = claim(self.root, now=31)
        self.assertEqual(self.replay_spool(now=32), "stale")
        result = create_snapshot(self.root, EFFECT_ID)
        self.assertEqual(complete(self.root, epoch, result, now=33), "committed")
        self.assertEqual(self.replay_spool(now=34), "stale")
        self.assert_committed_once(1)

    def test_loss_of_local_disk_with_provider_idempotency(self):
        self.crash("after_spool")
        self.spool.unlink()
        epoch = claim(self.root, now=31)
        result = create_snapshot(self.root, EFFECT_ID)
        self.assertEqual(complete(self.root, epoch, result, now=32), "committed")
        self.assertEqual(self.snapshot_count(), 1)
        self.assert_committed_once(1)

    def test_counterexample_blind_retry_duplicates_external_effect(self):
        # Deliberately unsafe policy. The journal alone cannot prevent this.
        self.crash("after_effect", use_key=False)
        self.assertEqual(run_sql(self.spool, "SELECT * FROM pending"), [])
        epoch = claim(self.root, now=31)
        result = create_snapshot(self.root, None)
        self.assertEqual(complete(self.root, epoch, result, now=32), "committed")
        self.assertEqual(self.snapshot_count(), 2)
        self.assert_committed_once(2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
