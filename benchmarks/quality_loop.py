"""Run a bounded offline regression check; not model training or a background task."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time


ROOT = Path(__file__).resolve().parents[1]
MAX_ITERATIONS = 5
MAX_DELAY = 60.0
TIMEOUT = 60
EXPECTED_SCORES = {"literal": 6, "single": 12, "parallel": 12}
UNIT_CHECK = """
import io, json, unittest
script_tests = unittest.defaultTestLoader.discover("benchmarks", "test_*.py")
project_tests = unittest.TestLoader().discover("tests")
suite = unittest.TestSuite([script_tests, project_tests])
result = unittest.TextTestRunner(stream=io.StringIO()).run(suite)
print(json.dumps({
    "run": result.testsRun, "failures": len(result.failures),
    "errors": len(result.errors), "skipped": len(result.skipped),
    "unexpected_successes": len(result.unexpectedSuccesses),
}))
"""


class CheckFailure(RuntimeError):
    """A diagnostic assembled only from local fixed text and exit codes."""


def checked(condition, reason):
    if not condition:
        raise CheckFailure(reason)


def project_digest(root=ROOT):
    """Hash the relative paths and bytes of the local, relevant project files."""
    files = [root / name for name in ("setup.cfg", "pyproject.toml", "vercel.json")
             if (root / name).exists()]
    for dirname in ("agent_mapreduce", "tests", "benchmarks", "examples"):
        path = root / dirname
        checked(not path.is_symlink() and path.is_dir(), "missing_or_linked_input_directory")
        for file in path.rglob("*"):
            relative = file.relative_to(root)
            if "__pycache__" in relative.parts or any(part.startswith(".") for part in relative.parts):
                continue
            checked(not file.is_symlink(), "linked_file")
            if file.is_file() and file.suffix not in (".pyc", ".pyo"):
                files.append(file)
    digest = hashlib.sha256()
    for path in sorted(files):
        checked(not path.is_symlink(), "linked_file")
        name = path.relative_to(root).as_posix().encode("utf-8")
        digest.update(len(name).to_bytes(8, "big"))
        digest.update(name)
        digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def json_command(*args):
    env = dict(os.environ)
    # If an unmocked Codex worker is added to an offline test, it must fail before
    # reaching the user's signed-in CLI. Fake worker tests set their own override.
    env["AGENT_MAPREDUCE_CODEX_BIN"] = str(ROOT / "benchmarks")
    run = subprocess.run([sys.executable, "-B", *args], cwd=ROOT, env=env,
                         capture_output=True, text=True, timeout=TIMEOUT)
    checked(run.returncode == 0, f"check_exit_{run.returncode}")
    data = json.loads(run.stdout)
    checked(isinstance(data, dict), "invalid_check_output")
    return data


def check_unit():
    data = json_command("-c", UNIT_CHECK)
    if data["run"] < 1 or any(data[k] for k in ("failures", "errors", "unexpected_successes")):
        return {"status": "failed", **data}
    return {"status": "blocked" if data["skipped"] else "passed", **data}


def check_recovery():
    actual = json_command("benchmarks/recovery.py")
    saved = json.loads((ROOT / "benchmarks" / "recovery.json").read_text(encoding="utf-8"))
    checked(actual == saved, "recovery_snapshot_mismatch")
    counts = {stage: actual[stage]["mapper_calls"] for stage in ("first_pass", "resume", "restart")}
    return {"status": "passed", "processed": actual["resume"]["processed"],
            "shards": actual["shards"], "mapper_calls": counts,
            "results_sha256": actual["results_sha256"]}


def check_comparison():
    actual = json_command("benchmarks/compare.py", "--score", "benchmarks/sample.json")
    saved = json.loads((ROOT / "benchmarks" / "sample.json").read_text(encoding="utf-8"))
    checked(actual == saved and actual["cases"].keys() == EXPECTED_SCORES.keys(),
            "comparison_snapshot_mismatch")
    scores = {name: row["score"] for name, row in actual["cases"].items()}
    for name, score in scores.items():
        checked((score["correct"], score["processed"], score["total"])
                == (EXPECTED_SCORES[name], 12, 12), "comparison_score_changed")
    current = json_command("benchmarks/compare.py")["cases"]["literal"]
    checked(current["predictions"] == actual["cases"]["literal"]["predictions"],
            "literal_disagrees_with_snapshot")
    return {"status": "passed", "model_measurement": "saved_predictions_only",
            "scores": {name: {k: row[k] for k in ("correct", "processed", "total")}
                       for name, row in scores.items()}}


def check_scale():
    actual = json_command("benchmarks/scale.py")
    saved = json.loads((ROOT / "benchmarks" / "scale.json").read_text(encoding="utf-8"))
    for field in ("mode", "rows_per_shard", "worker_counts", "repeats_per_configuration"):
        checked(actual[field] == saved[field], "scale_config_changed")
    checked(len(actual["workloads"]) == len(saved["workloads"]) == 2, "missing_scale_workload")
    rows = []
    for workload, expected in zip(actual["workloads"], saved["workloads"]):
        for field in ("records", "fixture_sha256", "results_sha256", "shards_per_run"):
            checked(workload[field] == expected[field], "scale_snapshot_mismatch")
        checked(workload["all_results_byte_identical"], "scale_output_varies")
        by_worker = {}
        for workers in actual["worker_counts"]:
            metrics = workload["by_worker_count"][str(workers)]
            checked(len(metrics["runs"]) == actual["repeats_per_configuration"], "incomplete_scale_trials")
            for trial in metrics["runs"]:
                checked(trial["processed"] == workload["records"] and trial["coverage"] == 1.0
                        and trial["mapper_calls"] == workload["shards_per_run"]
                        and 1 <= trial["peak_active_mappers"] <= workers, "scale_invariant_failed")
            by_worker[str(workers)] = {k: metrics[k] for k in
                                       ("median_wall_seconds", "median_records_per_second",
                                        "median_of_run_p95_mapper_ms", "peak_active_mappers")}
        rows.append({"records": workload["records"], "results_sha256": workload["results_sha256"],
                     "by_worker_count": by_worker})
    return {"status": "passed", "measurement": "offline_simulated_io_wait", "workloads": rows}


def check_scale_recovery():
    actual = json_command("benchmarks/scale_recovery.py")
    saved = json.loads((ROOT / "benchmarks" / "scale_recovery.json").read_text(encoding="utf-8"))
    for field in ("mode", "records", "shards", "workers", "fixture_sha256"):
        checked(actual[field] == saved[field], "large_recovery_config_changed")
    checked(actual["scenarios"].keys() == saved["scenarios"].keys(), "missing_recovery_scenario")
    scenarios = {}
    for name, current in actual["scenarios"].items():
        expected = saved["scenarios"][name]
        for field in ("failed_shards", "byte_identical_results", "results_sha256",
                      "recovery_calls_saved", "total_calls_after_resume", "total_calls_after_restart"):
            checked(current[field] == expected[field], "large_recovery_snapshot_mismatch")
        checked(current["byte_identical_results"], "large_recovery_output_varies")
        for stage in ("first_pass", "resume", "restart"):
            delta = {k: v for k, v in current[stage].items() if k != "wall_seconds"}
            expected_delta = {k: v for k, v in expected[stage].items() if k != "wall_seconds"}
            checked(delta == expected_delta, "large_recovery_stage_mismatch")
        scenarios[name] = {"first_pass": current["first_pass"]["processed"],
                           "recovered": current["resume"]["processed"],
                           "resume_calls": current["resume"]["mapper_calls"],
                           "restart_calls": current["restart"]["mapper_calls"]}
    return {"status": "passed", "scenarios": scenarios}


def check_selection():
    data = json_command("benchmarks/holdout.py")
    saved = json.loads((ROOT / "benchmarks" / "holdout.json").read_text(encoding="utf-8"))
    checked(data == saved, "selection_snapshot_mismatch")
    fields = ("selected", "processed", "total", "positive_selector_recall",
              "positive_precision", "positive_recall_corpus", "abstentions")
    return {"status": "passed", **{name: {k: data[name][k] for k in fields}
                                  for name in ("literal", "broad")}}


def timestamp():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def guarded(check):
    try:
        return check()
    except subprocess.TimeoutExpired:
        return {"status": "failed", "reason": "timeout"}
    except CheckFailure as exc:
        return {"status": "failed", "reason": str(exc)}
    except (OSError, ValueError, KeyError, TypeError) as exc:
        # Do not copy filenames, tracebacks, fixture content or environment values.
        return {"status": "failed", "reason": type(exc).__name__}


def iteration(index):
    output = {"iteration": index, "checked_at": timestamp(), "tested_sha256": None}
    before = guarded(lambda: {"sha256": project_digest()})
    if "sha256" not in before:
        return {**output, "status": "failed", "input_check": before}
    output["tested_sha256"] = before["sha256"]
    checks = {name: guarded(check) for name, check in (
        ("unit", check_unit), ("recovery", check_recovery), ("comparison", check_comparison),
        ("scale", check_scale), ("scale_recovery", check_scale_recovery),
        ("selection", check_selection))}
    after = guarded(lambda: {"sha256": project_digest()})
    output["checks"] = checks
    if after != before:
        output["tested_sha256"] = None
        output["status"] = "failed"
        output["reason"] = "inputs_changed_or_unreadable_during_run"
    else:
        statuses = {result["status"] for result in checks.values()}
        output["status"] = ("failed" if "failed" in statuses else
                            "blocked" if "blocked" in statuses else "passed")
    return output


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iterations", type=int, choices=range(1, MAX_ITERATIONS + 1), default=1)
    parser.add_argument("--delay", type=float, default=0, metavar="SECONDS",
                        help="seconds between iterations, 0 to 60 (fractions allowed)")
    args = parser.parse_args(argv)
    if not math.isfinite(args.delay) or not 0 <= args.delay <= MAX_DELAY:
        parser.error("--delay must be finite and between 0 and 60 seconds")
    report = {"mode": "offline_regression_verification", "requested_iterations": args.iterations,
              "iterations": []}
    for n in range(1, args.iterations + 1):
        result = iteration(n)
        report["iterations"].append(result)
        report["status"] = result["status"]
        if result["status"] != "passed":
            break
        if n < args.iterations:
            time.sleep(args.delay)
    print(json.dumps(report, indent=2))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
