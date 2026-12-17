"""Exercise capped runs and fail-closed reporting without recursive subprocesses."""

from contextlib import redirect_stderr, redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from benchmarks import quality_loop


class QualityLoopTests(unittest.TestCase):
    def invoke(self, argv):
        log = io.StringIO()
        with redirect_stdout(log):
            code = quality_loop.main(argv)
        return code, json.loads(log.getvalue())

    def test_rejects_iteration_and_delay_out_of_range(self):
        for argv in (["--iterations", "0"], ["--iterations", "6"], ["--delay", "nan"],
                     ["--delay", "-1"], ["--delay", "61"]):
            with self.subTest(argv=argv), redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as rejected:
                    quality_loop.main(argv)
                self.assertEqual(rejected.exception.code, 2)

    def test_fractional_delay_only_between_passed_iterations(self):
        with patch.object(quality_loop, "iteration", return_value={"status": "passed"}) as check, \
                patch.object(quality_loop.time, "sleep") as sleep:
            code, report = self.invoke(["--iterations", "3", "--delay", "0.125"])
        self.assertEqual(code, 0)
        self.assertEqual(report["status"], "passed")
        self.assertEqual(len(report["iterations"]), 3)
        self.assertEqual(check.call_count, 3)
        self.assertEqual([args.args for args in sleep.call_args_list], [(0.125,), (0.125,)])

    def test_skipped_or_failed_check_halts(self):
        for state in ("blocked", "failed"):
            with self.subTest(state=state), patch.object(
                quality_loop, "iteration", return_value={"status": state}
            ) as check, patch.object(quality_loop.time, "sleep") as sleep:
                code, report = self.invoke(["--iterations", "5", "--delay", "1"])
                self.assertEqual(code, 1)
                self.assertEqual(report["status"], state)
                check.assert_called_once_with(1)
                sleep.assert_not_called()

    def test_inputs_changed_during_iteration_never_certifies_digest(self):
        with patch.object(quality_loop, "project_digest", side_effect=["before", "after"]), \
                patch.object(quality_loop, "check_unit", return_value={"status": "passed"}), \
                patch.object(quality_loop, "check_recovery", return_value={"status": "passed"}), \
                patch.object(quality_loop, "check_comparison", return_value={"status": "passed"}), \
                patch.object(quality_loop, "check_scale", return_value={"status": "passed"}), \
                patch.object(quality_loop, "check_scale_recovery", return_value={"status": "passed"}), \
                patch.object(quality_loop, "check_selection", return_value={"status": "passed"}):
            report = quality_loop.iteration(1)
        self.assertEqual(report["status"], "failed")
        self.assertIsNone(report["tested_sha256"])

    def test_digest_tracks_web_files_but_not_generated_runs(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ("agent_mapreduce/_web", "benchmarks", "examples", "tests", "runs"):
                (root / name).mkdir(parents=True)
            source = root / "agent_mapreduce/_web/index.html"
            source.write_text("offline demo", encoding="utf-8")
            before = quality_loop.project_digest(root)
            (root / "runs/private.json").write_text("not included", encoding="utf-8")
            self.assertEqual(quality_loop.project_digest(root), before)
            source.write_text("updated demo", encoding="utf-8")
            self.assertNotEqual(quality_loop.project_digest(root), before)
