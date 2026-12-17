"""Exercise the public CLI offline, including failed and resumed runs."""

import io
import json
import subprocess
import sys
import tempfile
import unittest
from collections import Counter
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from agent_mapreduce.cli import main
from agent_mapreduce.core import KeywordBackend


ROOT = Path(__file__).resolve().parents[1]
LAUNCHES = ROOT / "examples" / "launches.jsonl"
DOCS = ROOT / "examples" / "docs.jsonl"


def rows(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


class SmokeTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.work = Path(tmp.name)
        self.out = self.work / "run"
        self.docs = ["run", str(DOCS), "--out", str(self.out), "--backend", "keyword",
                     "--keyword", "team space", "--shard-size", "5", "--workers", "2"]

    def cli(self, args, expected=0):
        result = subprocess.run(
            [sys.executable, "-B", "-m", "agent_mapreduce", *args], cwd=ROOT,
            capture_output=True, encoding="utf-8", timeout=20,
        )
        self.assertEqual(result.returncode, expected, result.stdout + result.stderr)

    def injected_cli(self, args, expected):
        # Same CLI parser and runner, but allow deterministic mapper faults.
        log = io.StringIO()
        with redirect_stdout(log), redirect_stderr(log):
            status = main(args)
        self.assertEqual(status, expected, log.getvalue())

    def report(self):
        return json.loads((self.out / "report.json").read_text(encoding="utf-8"))

    def test_launches_preserve_ids_and_group_only_repeated_descriptions(self):
        self.cli(["run", str(LAUNCHES), "--out", str(self.out), "--backend", "keyword",
                  "--keyword", "meeting notes", "--shard-size", "3", "--workers", "2"])
        report = self.report()
        self.assertTrue(report["complete"])
        self.assertEqual(report["counts"], {"match": 6, "no_match": 12, "uncertain": 0})
        self.assertEqual(report["shards"], 6)
        self.assertEqual(report["coverage"], 1)
        self.assertEqual(report["missing_ids"], [])
        self.assertGreater((self.out / "report.md").stat().st_size, 0)
        expected_ids = [r["id"] for r in rows(LAUNCHES)]
        manifest = json.loads((self.out / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual([i for shard in manifest["shards"] for i in shard["ids"]], expected_ids)
        results = rows(self.out / "results.jsonl")
        self.assertEqual([r["id"] for r in results], expected_ids)
        hits = [r for r in results if r["verdict"] == "match"]
        self.assertEqual([r["id"] for r in hits],
                         ["jan-01", "feb-02", "mar-03", "apr-02", "may-01", "jun-02"])
        self.assertEqual(hits[2]["evidence"], "MEETING NOTES")
        groups = [g["ids"] for g in report["groups"] if g["verdict"] == "match"]
        self.assertEqual(len(groups), 5)
        self.assertIn(["jan-01", "apr-02"], groups)

    def test_docs_cover_short_last_shard_and_historical_mention(self):
        self.cli(self.docs)
        self.assertEqual(self.report()["shards"], 3)
        self.assertEqual(self.report()["counts"], {"match": 5, "no_match": 7, "uncertain": 0})
        hits = [r["id"] for r in rows(self.out / "results.jsonl") if r["verdict"] == "match"]
        self.assertEqual(hits, ["members", "switch", "archive", "history", "share"])

    def test_select_then_offset_then_limit(self):
        self.cli(self.docs + ["--select", "TEAM SPACE", "--offset", "1", "--limit", "3"])
        report = self.report()
        self.assertEqual((report["total"], report["selected"], report["processed"]), (12, 3, 3))
        self.assertEqual([r["id"] for r in rows(self.out / "results.jsonl")],
                         ["switch", "archive", "history"])

    def test_empty_selection_does_not_claim_full_coverage(self):
        self.cli(self.docs + ["--select", "not-present-anywhere"])
        report = self.report()
        self.assertEqual(report["selected"], 0)
        self.assertIsNone(report["coverage"])
        self.assertEqual(rows(self.out / "results.jsonl"), [])

    def test_shard_byte_limit_counts_utf8_not_characters(self):
        source = self.work / "wide.jsonl"
        # Two records would fit in 32K characters, but not in 32 KiB.
        source.write_text("".join(json.dumps({"id": key, "text": "→" * 6000},
                                            ensure_ascii=False) + "\n" for key in "ab"),
                          encoding="utf-8")
        self.cli(["run", str(source), *self.docs[2:]])
        self.assertEqual(self.report()["shards"], 2)
        self.assertEqual(self.report()["processed"], 2)

    def test_invalid_inputs_are_rejected_before_mapping(self):
        invalid = self.work / "invalid.jsonl"
        for data in ("", "not JSON", '{"text":"missing ID"}', '{"id":"a","text":123}',
                     '{"id":"a","text":"one","text":"two"}',
                     '{"id":"a","text":"one"}\n{"id":"a","text":"two"}',
                     json.dumps({"id": "oversize", "text": "→" * 12000}, ensure_ascii=False)):
            with self.subTest(prefix=data[:35]):
                invalid.write_text(data, encoding="utf-8")
                # A later duplicate ID is invalid even outside this window.
                self.cli(["run", str(invalid), *self.docs[2:], "--limit", "1"], expected=2)
                self.assertFalse((self.out / "results.jsonl").exists())

    def test_resume_refuses_changed_data_or_keyword(self):
        source = self.work / "copy.jsonl"
        source.write_bytes(DOCS.read_bytes())
        args = ["run", str(source), "--out", str(self.out), "--limit", "1", "--keyword"]
        self.cli(args + ["team space"])
        original = (self.out / "results.jsonl").read_bytes()
        self.cli(args + ["team space"], expected=2)
        self.cli(args + ["workspace", "--resume"], expected=2)
        # Only rows outside the requested window change.
        source.write_bytes(DOCS.read_bytes().replace(b"team space", b"workspace"))
        self.cli(args + ["team space", "--resume"], expected=2)
        self.assertEqual((self.out / "results.jsonl").read_bytes(), original)

    def test_retry_partial_report_and_resume_only_missing_shard(self):
        real_map = KeywordBackend.map
        calls = Counter()

        def flaky(backend, items, task):
            first = items[0]["id"]
            calls[first] += 1
            if first == "archive" or (first == "start" and calls[first] == 1):
                raise RuntimeError("simulated worker interruption")
            return real_map(backend, items, task)

        args = self.docs + ["--retries", "1"]
        with patch.object(KeywordBackend, "map", flaky):
            self.injected_cli(args, expected=1)
        self.assertEqual(calls, {"start": 2, "archive": 2, "share": 1})
        report = self.report()
        self.assertFalse(report["complete"])
        self.assertEqual(report["processed"], 7)
        self.assertEqual(report["missing_ids"], ["archive", "export", "import", "history", "search"])
        self.assertEqual(report["counts"], {"match": 3, "no_match": 4, "uncertain": 0})
        self.assertEqual(report["failed_shards"][0]["attempts"], 2)
        with patch.object(KeywordBackend, "map", autospec=True, side_effect=real_map) as worker:
            self.injected_cli(args + ["--resume"], expected=0)
            worker.assert_called_once()
            self.assertEqual(worker.call_args.args[1][0]["id"], "archive")
        self.assertTrue(self.report()["complete"])
        self.assertEqual(self.report()["failed_shards"], [])
        self.assertEqual([r["id"] for r in rows(self.out / "results.jsonl")],
                         [r["id"] for r in rows(DOCS)])

    def test_resume_rebuilds_a_damaged_checkpoint(self):
        self.cli(self.docs)
        expected = rows(self.out / "results.jsonl")
        (self.out / "checkpoints" / "000002.json").write_text("{", encoding="utf-8")
        with patch.object(KeywordBackend, "map", autospec=True, side_effect=KeywordBackend.map) as worker:
            self.injected_cli(self.docs + ["--resume"], expected=0)
            worker.assert_called_once()
        self.assertEqual(rows(self.out / "results.jsonl"), expected)

    def test_quote_from_another_record_invalidates_the_whole_shard(self):
        wrong = {"id": "start", "verdict": "match", "reason": "Wrong source", "evidence": "team space"}
        right = {"id": "members", "verdict": "match", "reason": "Mention", "evidence": "team space"}
        with patch.object(KeywordBackend, "map", return_value=[right, wrong]):
            self.injected_cli(self.docs + ["--limit", "2", "--retries", "0"], expected=1)
        self.assertEqual(self.report()["missing_ids"], ["start", "members"])
        self.assertEqual(self.report()["processed"], 0)

    def test_mapper_may_not_repeat_one_id_to_hide_a_missing_result(self):
        row = {"id": "start", "verdict": "no_match", "reason": "No reference", "evidence": ""}
        with patch.object(KeywordBackend, "map", return_value=[row, row]):
            self.injected_cli(self.docs + ["--limit", "2", "--retries", "0"], expected=1)
        self.assertEqual(self.report()["missing_ids"], ["start", "members"])
        self.assertEqual(self.report()["processed"], 0)

    def test_uncertain_is_not_a_negative_or_a_failure(self):
        unsure = {"id": "start", "verdict": "uncertain", "reason": "Needs review", "evidence": ""}
        hit = {"id": "members", "verdict": "match", "reason": "Mention", "evidence": "team space"}
        with patch.object(KeywordBackend, "map", return_value=[hit, unsure]):
            self.injected_cli(self.docs + ["--limit", "2"], expected=0)
        self.assertEqual(rows(self.out / "results.jsonl"), [unsure, hit])
        self.assertEqual(self.report()["counts"], {"match": 1, "no_match": 0, "uncertain": 1})
        self.assertTrue(self.report()["complete"])
