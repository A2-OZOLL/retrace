from __future__ import annotations

import io
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

from retrace import QueueFull, Store, Task, Worker, Workflow
from retrace.cli import main


async def identity(ctx):
    return ctx.input


class QueueTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.path = Path(self.directory.name, "queue.db")
        self.a = Workflow("alpha", (Task("identity", identity),))
        self.b = Workflow("beta", (Task("identity", identity),))

    def tearDown(self):
        self.directory.cleanup()

    def test_round_robin_is_durable_across_store_connections(self):
        with Store(self.path) as first, Store(self.path) as second:
            for number in range(3):
                first.create(self.a, number)
            for number in range(2):
                first.create(self.b, number)
            names = []
            for store in (first, second, first, second, first):
                workflow, lease = store.claim_next_any((self.a, self.b), 120)
                names.append(workflow.name)
                self.assertEqual(store.run(lease.run_id)["status"], "running")
            self.assertEqual(names, ["alpha", "beta", "alpha", "beta", "alpha"])

    def test_queue_stats_reads_schema_v1_database(self):
        # A v1 file has no ready_at column or queue_policies table; the
        # read-only queue view must still report its pending runs as ready.
        legacy = Path(self.directory.name, "legacy.db")
        db = sqlite3.connect(legacy)
        db.executescript(
            """
            CREATE TABLE runs (
                id TEXT PRIMARY KEY, name TEXT NOT NULL, version TEXT NOT NULL,
                fingerprint TEXT NOT NULL, manifest TEXT NOT NULL, input TEXT NOT NULL,
                status TEXT NOT NULL, created_at REAL NOT NULL, updated_at REAL NOT NULL,
                owner TEXT, epoch INTEGER NOT NULL DEFAULT 0,
                lease_until REAL NOT NULL DEFAULT 0
            );
            INSERT INTO runs VALUES
                ('r1','alpha','1','fp','{}','null','pending',100,100,NULL,0,0),
                ('r2','alpha','1','fp','{}','null','succeeded',90,95,NULL,0,0);
            PRAGMA user_version=1;
            """
        )
        db.commit()
        db.close()
        with Store(legacy, readonly=True) as store:
            stats = store.queue_stats()
        self.assertEqual(len(stats), 1)
        self.assertEqual(stats[0]["ready"], 1)
        self.assertEqual(stats[0]["delayed"], 0)
        self.assertIsNone(stats[0]["max_active"])

    def test_active_limit_and_backpressure_are_shared_between_processes(self):
        with Store(self.path) as first, Store(self.path) as second:
            first.configure_queue(self.a, max_active=1, max_queued=2)
            one = first.create(self.a, 1, key="one")
            two = second.create(self.a, 2)
            self.assertEqual(first.create(self.a, 1, key="one"), one)
            with self.assertRaises(QueueFull):
                second.create(self.a, 3)
            lease = first.claim_next(self.a, 120)
            self.assertEqual(lease.run_id, one)
            self.assertIsNone(second.claim_next(self.a, 120))
            three = second.create(self.a, 3)
            self.assertNotEqual(three, two)
            stats = second.queue_stats()[0]
            self.assertEqual((stats["ready"], stats["active"], stats["max_active"]), (2, 1, 1))
            self.assertIsNotNone(stats["oldest_ready_age_seconds"])

    def test_queue_metrics_distinguish_delayed_and_waiting(self):
        with Store(self.path) as store:
            store.create(self.a, 1, ready_at=9_999_999_999)
            stats = store.queue_stats()[0]
            self.assertEqual((stats["ready"], stats["delayed"], stats["active"]), (0, 1, 0))
            self.assertIsNone(stats["oldest_ready_age_seconds"])

    def test_invalid_policy(self):
        with Store(self.path) as store:
            for value in (0, -1, True, 1.5):
                with self.assertRaises(ValueError):
                    store.configure_queue(self.a, max_active=value, max_queued=None)
            with self.assertRaisesRegex(ValueError, "at least one workflow"):
                store.claim_next_any((), 15)
            with self.assertRaisesRegex(ValueError, "unique"):
                store.claim_next_any((self.a, self.a), 15)

    def test_queue_snapshot_reads_pre_migration_database(self):
        with Store(self.path) as store:
            store.create(self.a, 1)
            store.db.execute("DROP TABLE queue_policies")
            store.db.execute("DROP TABLE scheduler_clock")
            store.db.execute("PRAGMA user_version=3")
        with Store(self.path, readonly=True) as reader:
            self.assertEqual(reader.queue_stats()[0]["ready"], 1)

    def test_cli_policy_update_preserves_other_limit(self):
        spec = "examples.pipeline:workflow"
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                main(
                    [
                        "--db",
                        str(self.path),
                        "queue",
                        "--configure",
                        spec,
                        "--max-active",
                        "2",
                        "--max-queued",
                        "3",
                    ]
                ),
                0,
            )
            self.assertEqual(
                main(["--db", str(self.path), "queue", "--configure", spec, "--max-active", "1"]), 0
            )
        with Store(self.path, readonly=True) as store:
            snapshot = store.queue_stats()[0]
        self.assertEqual((snapshot["max_active"], snapshot["max_queued"]), (1, 3))

    def test_cli_can_clear_queue_limits(self):
        spec = "examples.pipeline:workflow"
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            self.assertEqual(
                main(
                    [
                        "--db", str(self.path), "queue", "--configure", spec,
                        "--max-active", "2", "--max-queued", "3",
                    ]
                ),
                0,
            )
            self.assertEqual(
                main(
                    [
                        "--db", str(self.path), "queue", "--configure", spec,
                        "--clear-max-active",
                    ]
                ),
                0,
            )
            with Store(self.path, readonly=True) as store:
                snapshot = store.queue_stats()[0]
            self.assertEqual((snapshot["max_active"], snapshot["max_queued"]), (None, 3))
            # Setting and clearing the same limit is ambiguous.
            self.assertEqual(
                main(
                    [
                        "--db", str(self.path), "queue", "--configure", spec,
                        "--max-queued", "5", "--clear-max-queued",
                    ]
                ),
                2,
            )
            self.assertEqual(
                main(["--db", str(self.path), "queue", "--clear-max-queued"]), 2
            )
            self.assertEqual(
                main(
                    [
                        "--db", str(self.path), "queue", "--configure", spec,
                        "--clear-max-queued",
                    ]
                ),
                0,
            )
        with Store(self.path, readonly=True) as store:
            snapshot = store.queue_stats()[0]
        self.assertEqual((snapshot["max_active"], snapshot["max_queued"]), (None, None))

    def test_cli_rejects_incomplete_policy_command(self):
        with Store(self.path):
            pass
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            self.assertEqual(main(["--db", str(self.path), "queue", "--max-active", "1"]), 2)
            self.assertEqual(
                main(
                    ["--db", str(self.path), "queue", "--configure", "examples.pipeline:workflow"]
                ),
                2,
            )


class MultiWorkflowWorkerTests(unittest.IsolatedAsyncioTestCase):
    async def test_shared_worker_processes_both_definitions(self):
        a = Workflow("alpha", (Task("identity", identity),))
        b = Workflow("beta", (Task("identity", identity),))
        with Store(":memory:") as store:
            ids = {store.create(a, "a"), store.create(b, "b")}
            results = await Worker(store, (a, b), max_runs=2).serve(once=True)
            self.assertEqual({result.run_id for result in results}, ids)
            self.assertTrue(all(result.status == "succeeded" for result in results))

    def test_claim_and_finish_arguments_are_validated(self):
        a = Workflow("alpha", (Task("identity", identity),))
        with Store(":memory:") as store:
            run_id = store.create(a)
            for ttl in (0, -1, True, "5", float("nan"), float("inf")):
                with self.assertRaises(ValueError):
                    store.claim(run_id, a, ttl)
                with self.assertRaises(ValueError):
                    store.claim_next_any((a,), ttl)
            self.assertEqual(store.run(run_id)["status"], "pending")
            with self.assertRaises(ValueError):
                store.claim_next_any((a,), 5, exclude=run_id)
            claimed = store.claim_next_any((item for item in [a]), 60)
            self.assertIsNotNone(claimed)
            _, lease = claimed
            with self.assertRaises(ValueError):
                store.heartbeat(lease, float("nan"))
            store.start_task(lease, "identity")
            for kwargs in (
                {"error": "x", "retry_at": float("nan")},
                {"error": "x", "retry_at": -1},
                {"error": 42},
                {"error": "x", "output": 1},
                {"output": 1, "retry_at": 123},
            ):
                with self.assertRaises(ValueError):
                    store.finish_task(lease, "identity", **kwargs)
            store.finish_task(lease, "identity", output=1)

    async def test_invalid_workflow_sets(self):
        a = Workflow("alpha", (Task("identity", identity),))
        with Store(":memory:") as store:
            with self.assertRaisesRegex(ValueError, "at least one Workflow"):
                Worker(store, ())
            with self.assertRaisesRegex(ValueError, "unique"):
                Worker(store, (a, a))


if __name__ == "__main__":
    unittest.main()
