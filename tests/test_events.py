"""Offline checks for live, content-free progress and resumable ordering."""

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest
from unittest.mock import patch

from agent_mapreduce.cli import main
from agent_mapreduce.codex_backend import CodexBackend
from agent_mapreduce.core import KeywordBackend


class EventTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.source = Path(tmp.name) / "sensitive.jsonl"
        self.out = Path(tmp.name) / "private-run"
        self.log = self.out / "events.jsonl"
        self.source.write_text("".join(
            json.dumps({"id": f"private-id-{n}", "text": "private-content"}) + "\n"
            for n in range(6)
        ), encoding="utf-8")
        self.args = ["run", str(self.source), "--out", str(self.out), "--workers", "2",
                     "--shard-size", "1", "--retries", "1"]
        self.keyword = ["--keyword", "private-content"]

    def invoke(self, opts, expected):
        output = StringIO()
        with redirect_stdout(output), redirect_stderr(output):
            code = main(self.args + opts)
        self.assertEqual(code, expected, output.getvalue())
        raw = self.log.read_text(encoding="utf-8")
        self.assertNotIn("private", raw)
        self.assertNotIn(self.source.name, raw)
        events = [json.loads(line) for line in raw.splitlines()]
        self.assertEqual([e["seq"] for e in events], list(range(1, len(events) + 1)))
        self.assertTrue(all(e["at"].endswith("Z") for e in events))
        return events

    def test_progress_visible_during_parallel_map_and_ordered_on_resume(self):
        barrier = Barrier(2, timeout=5)
        original = KeywordBackend.map

        def pair(backend, items, task):
            # Both threads must have started, and events must be visible before
            # either result is returned to the coordinator.
            barrier.wait()
            visible = self.log.read_text(encoding="utf-8")
            if visible.count('"shard_started"') < 2:
                raise RuntimeError("starts not flushed")
            return original(backend, items, task)

        with patch.object(KeywordBackend, "map", pair):
            first = self.invoke(self.keyword, 0)
        self.assertEqual(first[0]["kind"], "run_started")
        self.assertEqual(first[-1]["processed"], 6)
        self.assertTrue(first[-1]["complete"])
        active = 0
        for event in first:
            if event["kind"] == "shard_started":
                active += 1
            elif event["kind"] == "shard_done":
                active -= 1
            self.assertIn(active, (0, 1, 2))
        self.assertEqual(active, 0)

        # Only an interrupted, uncommitted tail may be discarded.
        with self.log.open("ab") as stream:
            stream.write(b'{"at":')
        both = self.invoke(self.keyword + ["--resume"], 0)
        self.assertEqual(both[:len(first)], first)
        second = both[len(first):]
        self.assertTrue(second[0]["resume"])
        self.assertEqual(sum(e["kind"] == "shard_reused" for e in second), 6)
        self.assertFalse(any(e["kind"] == "shard_started" for e in second))

    def test_failed_attempts_have_no_payloads_or_provider_errors(self):
        with patch.object(CodexBackend, "map", side_effect=RuntimeError("private-error")):
            events = self.invoke(["--backend", "codex", "--task", "private-question",
                                  "--model", "private-model", "--limit", "1"], 1)
        self.assertEqual(events[0]["model"], "custom")
        self.assertEqual([(e["kind"], e.get("attempt")) for e in events[1:-1]], [
            ("shard_queued", None), ("shard_started", 1), ("shard_retry", 1),
            ("shard_started", 2), ("shard_failed", 2),
        ])
        self.assertFalse(events[-1]["complete"])
        self.assertEqual(events[-1]["processed"], 0)

    def test_interrupt_is_not_a_completed_run(self):
        with patch.object(KeywordBackend, "map", side_effect=KeyboardInterrupt):
            events = self.invoke(self.keyword + ["--limit", "1"], 130)
        self.assertEqual(events[-1]["kind"], "run_finished")
        self.assertFalse(events[-1]["complete"])
        resumed = self.invoke(self.keyword + ["--limit", "1", "--resume"], 0)
        self.assertTrue(resumed[-1]["complete"])
