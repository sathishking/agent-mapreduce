"""Exercise the dashboard over a real local HTTP connection, without any model calls."""

from contextlib import closing
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from threading import Thread
import unittest
from unittest.mock import patch

from agent_mapreduce import dashboard


ROOT = Path(__file__).resolve().parents[1]


def event(seq, kind="shard_queued", **fields):
    row = {"seq": seq, "kind": kind, "at": "2026-12-17T15:03:23.308Z"}
    if kind == "shard_queued":
        row.update(shard=seq, count=2)
    return json.dumps({**row, **fields}).encode() + b"\n"


class DashboardTests(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        self.runs = self.root / "runs"
        assets = self.root / "assets"
        assets.mkdir()
        for _, (name, _) in dashboard.STATIC.items():
            (assets / name).write_text(f"test fixture {name}", encoding="utf-8")
        config = patch.object(dashboard, "WEB_ROOT", assets)
        config.start()
        self.addCleanup(config.stop)
        try:
            self.server = dashboard.make_server(self.runs, 0)
        except PermissionError:
            self.skipTest("this environment disallows loopback sockets")
        self.assertEqual(self.server.server_address[0], "127.0.0.1")
        self.port = self.server.server_address[1]
        self.thread = Thread(target=self.server.serve_forever, daemon=True,
                             kwargs={"poll_interval": 0.01})
        self.thread.start()
        self.addCleanup(self.discard_server)

    def discard_server(self):
        self.server.shutdown()
        self.thread.join(timeout=5)
        self.server.server_close()

    def request(self, path, *, headers=None, method="GET"):
        with closing(HTTPConnection("127.0.0.1", self.port, timeout=4)) as client:
            client.request(method, path, headers=headers or {})
            response = client.getresponse()
            return response.status, response.headers, response.read()

    def data(self, path, expected=200):
        code, headers, body = self.request(path)
        self.assertEqual(code, expected, body)
        self.assertEqual(headers["Cache-Control"], "no-store")
        self.assertNotIn("Access-Control-Allow-Origin", headers)
        self.assertEqual(headers["Cross-Origin-Resource-Policy"], "same-origin")
        return json.loads(body)

    def run_log(self, name, data):
        path = self.runs / name / "events.jsonl"
        path.parent.mkdir(parents=True)
        path.write_bytes(data)
        return path

    def test_packaged_assets_only(self):
        for path, (name, mime) in dashboard.STATIC.items():
            with self.subTest(path=path):
                status, headers, data = self.request(path + "?demo=1")
                self.assertEqual(status, 200)
                self.assertEqual(headers["Content-Type"], mime)
                self.assertIn("frame-ancestors 'none'", headers["Content-Security-Policy"])
                self.assertEqual(data, f"test fixture {name}".encode())
        status, _, body = self.request("/style.css", method="HEAD")
        self.assertEqual((status, body), (200, b""))
        for path in ("/static/unknown", "/_web/index.html", "/runs", "/../index.html",
                     "/%69ndex.html", "/README.md"):
            self.assertEqual(self.request(path)[0], 404)
        self.assertEqual(self.request("/api/runs", method="POST")[0], 405)

    def test_local_host_and_origin(self):
        self.assertEqual(self.request("/api/runs", headers={"Host": f"localhost:{self.port}"})[0], 200)
        for headers in (
            {"Host": "unrelated.example"},
            {"Host": f"localhost:{1 if self.port != 1 else 2}"},
            {"Origin": "https://unrelated.example"},
            {"Sec-Fetch-Site": "cross-site"},
            {"Sec-Fetch-Site": "same-site"},
        ):
            self.assertEqual(self.request("/api/runs", headers=headers)[0], 403)
        origin = f"http://127.0.0.1:{self.port}"
        self.assertEqual(self.request("/api/runs", headers={"Origin": origin})[0], 200)

    def test_lists_only_immediate_directories_with_events(self):
        self.assertEqual(self.data("/api/runs"), [])
        real = self.run_log("safe-1.0_test", event(1))
        self.run_log("nested/other", event(1))
        self.run_log(".hidden", event(1))
        (self.runs / "summary.txt").touch()
        (self.runs / "alias").symlink_to(real.parent, target_is_directory=True)
        redirect = self.runs / "linked-log"
        redirect.mkdir()
        (redirect / "events.jsonl").symlink_to(real)
        hard = self.runs / "hard-link"
        hard.mkdir()
        private = self.root / "private.log"
        private.write_bytes(event(1))
        os.link(private, hard / "events.jsonl")
        pipe = self.runs / "pipe"
        pipe.mkdir()
        os.mkfifo(pipe / "events.jsonl")
        self.assertEqual(self.data("/api/runs"), [{"id": real.parent.name, "name": real.parent.name}])
        for name in ("alias", "linked-log", "hard-link", "pipe", "nested", "unknown"):
            self.data(f"/api/events?run={name}&after=0", 404)
        # The runs root itself may not be a symlink.
        renamed = self.runs.rename(self.root / "renamed")
        self.runs.symlink_to(renamed, target_is_directory=True)
        self.assertEqual(self.data("/api/runs"), [])
        self.data("/api/events?run=safe-1.0_test&after=0", 404)

    def test_data_allowlist_newline_and_cursor(self):
        path = self.run_log("valid", b"".join([
            event(1, "run_started", model="user-secret", backend="codex", total=3, selected=3,
                  workers=1, shards=3, resume=False),
            b"not-json\n",
            event(3, prompt="secret task", report="secret report", reason="secret evidence"),
            event(4, count=True),  # bool is not an integer for the event schema.
            event(5, "unexpected"),
            event(6).rstrip(b"\n"),
        ]))
        (path.parent / "report.json").write_text("secret report", encoding="utf-8")
        (path.parent / "results.jsonl").write_text("secret evidence", encoding="utf-8")
        rows = self.data("/api/events?after=0&run=valid")
        self.assertEqual([row["seq"] for row in rows], [3])
        self.assertEqual(rows[0].keys(), {"seq", "kind", "at", "shard", "count"})
        self.assertEqual(self.data("/api/events?run=valid&after=3"), [])
        with path.open("ab") as stream:
            stream.write(b"\n")
        self.assertEqual([r["seq"] for r in self.data("/api/events?run=valid&after=3")], [6])
        for suffix in ("report.json", "results.jsonl", "events.jsonl"):
            self.assertEqual(self.request(f"/runs/valid/{suffix}")[0], 404)

    def test_invalid_queries_and_byte_limits(self):
        for query in ("", "run=&after=0", "run=valid", "run=../valid&after=0",
                      "run=a%2Fb&after=0", "run=valid&after=-1", "run=valid&after=1e3",
                      "run=valid&after=0&after=0", "run=valid&x=0", "run=valid&after=9999999999999999"):
            with self.subTest(query=query):
                self.data(f"/api/events?{query}", 400)
        path = self.run_log("valid", event(1))
        with path.open("r+b") as stream:
            stream.truncate(dashboard.MAX_EVENTS_BYTES + 1)
        self.data("/api/events?run=valid&after=0", 413)

    def test_batches_are_bounded_and_contiguous(self):
        end = dashboard.MAX_EVENTS + 3
        self.run_log("valid", b"".join(event(i) for i in range(1, end + 1)))
        first = self.data("/api/events?run=valid&after=0")
        second = self.data(f"/api/events?run=valid&after={first[-1]['seq']}")
        self.assertEqual(len(first), dashboard.MAX_EVENTS)
        self.assertEqual([row["seq"] for row in first + second], list(range(1, end + 1)))

    def test_offline_cli_events_are_visible_after_resume(self):
        args = [
            sys.executable, "-B", "-m", "agent_mapreduce", "run", "examples/docs.jsonl",
            "--keyword", "team", "--out", str(self.runs / "docs-demo"),
            "--limit", "2", "--shard-size", "1",
        ]
        for suffix in ([], ["--resume"]):
            subprocess.run(args + suffix, cwd=ROOT, check=True, capture_output=True, timeout=10)
        rows = self.data("/api/events?run=docs-demo&after=0")
        self.assertEqual([row["seq"] for row in rows], list(range(1, len(rows) + 1)))
        self.assertEqual([r["resume"] for r in rows if r["kind"] == "run_started"], [False, True])
        finished = [r for r in rows if r["kind"] == "run_finished"]
        self.assertEqual([(r["complete"], r["processed"]) for r in finished], [(True, 2), (True, 2)])
        self.assertEqual(len([r for r in rows if r["kind"] == "shard_reused"]), 2)
