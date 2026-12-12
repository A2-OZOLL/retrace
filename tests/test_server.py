from __future__ import annotations

import asyncio
import http.client
import json
import tempfile
import threading
import time
import unittest
from pathlib import Path

from retrace import Engine, Store, Task, Workflow
from retrace.server import make_server


async def value(ctx):
    return {"value": "<script>alert(1)</script>"}


class ServerTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.path = Path(self.directory.name, "runs.db")
        with Store(self.path) as store:
            result = asyncio.run(Engine(store).run(Workflow("test", (Task("step", value),))))
            self.run_id = result.run_id
        self.server = make_server(self.path, 0)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()
        self.directory.cleanup()

    def request(self, path, method="GET", headers=None):
        connection = http.client.HTTPConnection(
            "127.0.0.1", self.server.server_address[1], timeout=5
        )
        connection.request(method, path, headers=headers or {})
        response = connection.getresponse()
        status, headers, body = response.status, dict(response.getheaders()), response.read()
        connection.close()
        return status, headers, body

    def test_assets_and_security_headers(self):
        for path in ("/", "/style.css", "/app.js", "/mark.svg"):
            status, headers, body = self.request(path)
            self.assertEqual(status, 200)
            self.assertTrue(body)
            self.assertEqual(headers["X-Content-Type-Options"], "nosniff")
            self.assertIn("frame-ancestors 'none'", headers["Content-Security-Policy"])

    def test_queue_snapshot_includes_limits_and_recovery(self):
        workflow = Workflow("queue-test", (Task("step", value),))
        with Store(self.path) as store:
            store.configure_queue(workflow, max_active=2, max_queued=10)
            for status in ("pending", "paused", "waiting", "running"):
                run_id = store.create(workflow, {})
                store.db.execute(
                    "UPDATE runs SET status=?, lease_until=0 WHERE id=?", (status, run_id)
                )
            delayed = store.create(workflow, {}, ready_at=time.time() + 3600)
            before = store.queue_stats()
        status, headers, body = self.request("/api/queue")
        self.assertEqual(status, 200)
        self.assertEqual(headers["Cache-Control"], "no-store")
        queues = json.loads(body)["queues"]
        item = next(row for row in queues if row["name"] == "queue-test")
        for field in ("ready", "delayed", "paused", "waiting", "recoverable"):
            self.assertEqual(item[field], 1)
        self.assertEqual(item["active"], 0)
        self.assertEqual(item["max_active"], 2)
        self.assertEqual(item["max_queued"], 10)
        self.assertGreaterEqual(item["oldest_ready_age_seconds"], 0)
        with Store(self.path, readonly=True) as store:
            self.assertEqual(store.run(delayed)["status"], "pending")
            self.assertEqual(len(store.queue_stats()), len(before))
        for headers in ({"Host": "evil.example"}, {"Origin": "https://evil.example"}):
            self.assertEqual(self.request("/api/queue", headers=headers)[0], 403)

    def test_prometheus_endpoint_format_and_security(self):
        status, headers, body = self.request("/metrics")
        self.assertEqual(status, 200)
        self.assertEqual(headers["Content-Type"], "text/plain; version=0.0.4; charset=utf-8")
        self.assertEqual(headers["Cache-Control"], "no-store")
        self.assertIn(b"retrace_queue_definitions 1\n", body)
        self.assertIn(b'state="ready"} 0\n', body)
        self.assertNotIn(self.run_id.encode(), body)
        self.assertNotIn(b"<script>", body)
        for headers in ({"Host": "evil.example"}, {"Origin": "https://evil.example"}):
            self.assertEqual(self.request("/metrics", headers=headers)[0], 403)

    def test_queue_policy_without_runs_is_visible(self):
        workflow = Workflow("unused", (Task("step", value),))
        with Store(self.path) as store:
            store.configure_queue(workflow, max_active=1, max_queued=None)
        _, _, body = self.request("/api/queue")
        item = next(row for row in json.loads(body)["queues"] if row["name"] == "unused")
        self.assertEqual(item["ready"], 0)
        self.assertEqual(item["max_active"], 1)
        self.assertIsNone(item["max_queued"])
        self.assertIsNone(item["oldest_ready_age_seconds"])

    def test_workflow_health_route_and_lookback_validation(self):
        status, _, body = self.request("/api/health?hours=24")
        self.assertEqual(status, 200)
        health = json.loads(body)
        self.assertEqual(health["sampled_runs"], 1)
        self.assertEqual(health["workflows"][0]["failure_rate"], 0)
        self.assertNotIn("<script>", body.decode())
        for hours in ("0", "-1", "nan", "inf", "", "bad"):
            self.assertEqual(self.request("/api/health?hours=" + hours)[0], 400)

    def test_snapshot_and_event_cursor(self):
        status, _, body = self.request("/api/runs")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["runs"][0]["id"], self.run_id)
        status, _, body = self.request("/api/runs/" + self.run_id)
        self.assertEqual(status, 200)
        data = json.loads(body)
        self.assertNotIn("owner", data["run"])
        self.assertNotIn("submission_key_hash", data["run"])
        self.assertEqual(data["tasks"]["step"]["output"]["value"], "<script>alert(1)</script>")
        status, _, body = self.request(f"/api/runs/{self.run_id}/events")
        page = json.loads(body)
        self.assertEqual(len(page["events"]), 5)
        _, _, body = self.request(f"/api/runs/{self.run_id}/events?after={page['cursor']}")
        self.assertEqual(json.loads(body)["events"], [])

    def test_rejects_cross_origin_and_dns_rebinding(self):
        for headers in ({"Host": "evil.example"}, {"Origin": "https://evil.example"}):
            status, _, _ = self.request("/api/runs", headers=headers)
            self.assertEqual(status, 403)

    def test_run_search_filters_pagination_and_errors(self):
        with Store(self.path) as store:
            pending = store.create(Workflow("other", (Task("step", value),)), {})
        status, _, body = self.request("/api/runs?status=succeeded&workflow=test&limit=1")
        self.assertEqual(status, 200)
        self.assertEqual([r["id"] for r in json.loads(body)["runs"]], [self.run_id])
        status, _, body = self.request(f"/api/runs?before={pending}&status=succeeded&status=failed")
        self.assertEqual(status, 200)
        self.assertEqual([r["id"] for r in json.loads(body)["runs"]], [self.run_id])
        self.assertEqual(json.loads(self.request("/api/runs?status=waiting")[2])["runs"], [])
        for query in ("status=typo", "limit=nope", "workflow=", "status="):
            self.assertEqual(self.request("/api/runs?" + query)[0], 400)
        self.assertEqual(self.request("/api/runs?before=missing")[0], 404)

    def test_no_mutations_traversal_or_unknown_routes(self):
        for path, expected in (
            ("/api/runs/missing", 404),
            ("/../../LICENSE", 404),
            ("/api/runs/" + self.run_id + "/nope", 404),
            (f"/api/runs/{self.run_id}/events?after=nope", 400),
        ):
            self.assertEqual(self.request(path)[0], expected)
        status, headers, body = self.request("/api/runs", method="POST")
        self.assertEqual(status, 405)
        self.assertEqual(headers["Allow"], "GET, HEAD")
        self.assertEqual(json.loads(body), {"error": "read-only inspector"})
        for method in ("PUT", "PATCH", "DELETE"):
            self.assertEqual(self.request("/api/runs", method=method)[0], 405)
        status, headers, body = self.request("/", method="HEAD")
        self.assertEqual(status, 200)
        self.assertEqual(body, b"")
        self.assertGreater(int(headers["Content-Length"]), 0)

    def test_invalid_port_is_rejected_before_binding(self):
        for port in (-1, 65536, True, "7760"):
            with self.assertRaises(ValueError):
                make_server(self.path, port)

    def test_missing_database_does_not_create_one(self):
        path = Path(self.directory.name, "missing.db")
        with self.assertRaises(FileNotFoundError):
            make_server(path)
        self.assertFalse(path.exists())

    def test_trace_export_preserves_attempts_without_private_output(self):
        status, headers, body = self.request(f"/api/runs/{self.run_id}/trace")
        self.assertEqual(status, 200)
        self.assertIn("application/json", headers["Content-Type"])
        trace = json.loads(body)
        self.assertEqual(trace["retrace"]["run_id"], self.run_id)
        self.assertEqual(len([e for e in trace["traceEvents"] if e["ph"] == "X"]), 1)
        self.assertNotIn("<script>", body.decode())
        self.assertEqual(self.request("/api/runs/missing/trace")[0], 404)

    def test_report_route_always_omits_payloads_and_respects_host_checks(self):
        status, _, body = self.request(f"/api/runs/{self.run_id}/report?include_payloads=true")
        self.assertEqual(status, 200)
        report = json.loads(body)
        self.assertFalse(report["includes_payloads"])
        self.assertNotIn("<script>", body.decode())
        self.assertNotIn("output", report["tasks"]["step"])
        self.assertEqual(report["run"]["id"], self.run_id)
        self.assertEqual(self.request("/api/runs/missing/report")[0], 404)
        self.assertEqual(
            self.request(
                f"/api/runs/{self.run_id}/report", headers={"Origin": "https://evil.example"}
            )[0],
            403,
        )
        self.assertEqual(
            self.request(
                f"/api/runs/{self.run_id}/trace", headers={"Origin": "https://evil.example"}
            )[0],
            403,
        )
