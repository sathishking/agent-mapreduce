"""Measure checkpoint recovery after multiple mapper failures, entirely offline."""

from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timezone
import hashlib
import io
import json
from pathlib import Path
import sys
import tempfile
from threading import Lock
import time
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from agent_mapreduce.cli import main as cli
from agent_mapreduce.core import KeywordBackend
from benchmarks.scale import DELAY_MS, ROWS_PER_SHARD, fixture, require


RECORDS = 12_000
WORKERS = 8
SHARDS = RECORDS // ROWS_PER_SHARD
ALL_SHARDS = set(range(1, SHARDS + 1))
FAULT_PROFILES = {
    "six_nonadjacent": {3, 22, 41, 60, 79, 98},
    "24_shard_burst": set(range(49, 73)),
}


def measure(source, out, labels, *, faults=(), resume_only=()):
    faults, resume_only = set(faults), set(resume_only)
    calls = []
    lock = Lock()
    real_map = KeywordBackend.map

    def counted_map(backend, items, task):
        number = int(items[0]["id"].rsplit("-", 1)[1])
        shard = (number - 1) // ROWS_PER_SHARD + 1
        with lock:
            calls.append(shard)
        time.sleep(DELAY_MS[(shard - 1) % len(DELAY_MS)] / 1_000)
        if shard in faults:
            raise RuntimeError("injected mapper failure")
        return real_map(backend, items, task)

    expected = [(key, verdict) for i, (key, verdict) in enumerate(labels)
                if (i // ROWS_PER_SHARD) + 1 not in faults]
    missing = [key for i, (key, _) in enumerate(labels) if (i // ROWS_PER_SHARD) + 1 in faults]
    args = ["run", str(source), "--out", str(out), "--backend", "keyword",
            "--keyword", "refund", "--shard-size", str(ROWS_PER_SHARD),
            "--workers", str(WORKERS), "--retries", "0"]
    if resume_only:
        args.append("--resume")
    with patch.object(KeywordBackend, "map", counted_map), redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
        started = time.perf_counter()
        status = cli(args)
        elapsed = time.perf_counter() - started
    report = json.loads((out / "report.json").read_text(encoding="utf-8"))
    require(status == (1 if faults else 0), "unexpected CLI exit")
    require(report["complete"] == (not faults), "wrong completion state")
    require((report["total"], report["selected"], report["processed"], report["shards"],
             report["coverage"], report["missing_ids"])
            == (RECORDS, RECORDS, len(expected), SHARDS, len(expected) / RECORDS, missing),
            "wrong report counts or missing-ID set")
    require(sorted(calls) == sorted(resume_only or ALL_SHARDS), "unexpected mapper calls")
    require({row["index"] for row in report["failed_shards"]} == faults,
            "unexpected failed shards")

    # Check only events from this invocation; resumed logs append to the old run.
    events = [json.loads(row) for row in (out / "events.jsonl").read_bytes().splitlines()]
    started_at = max(i for i, row in enumerate(events) if row["kind"] == "run_started")
    stage_events = events[started_at:]
    reused = [row["shard"] for row in stage_events if row["kind"] == "shard_reused"]
    require(sorted(reused) == (sorted(ALL_SHARDS - resume_only) if resume_only else []),
            "wrong reused shards in event stream")
    finished = stage_events[-1]
    require(finished["kind"] == "run_finished" and
            (finished["complete"], finished["processed"]) == (not faults, len(expected)),
            "completion event disagrees with report")

    raw = (out / "results.jsonl").read_bytes()
    verdicts = [json.loads(row) for row in raw.splitlines()]
    require([(row["id"], row["verdict"]) for row in verdicts] == expected,
            "result IDs, order or verdicts differ")
    stage = {"mapper_calls": len(calls), "reused_shards": len(reused),
             "processed": len(expected), "missing": len(missing), "coverage": report["coverage"],
             "complete": report["complete"], "wall_seconds": round(elapsed, 6), "exit_code": status}
    return stage, raw


def trial(directory):
    source = directory / "tickets.jsonl"
    labels = fixture(source, RECORDS)
    results = {}
    for scenario, failed in FAULT_PROFILES.items():
        root = directory / scenario
        root.mkdir()
        interrupted, fresh = root / "interrupted", root / "fresh"
        first, _ = measure(source, interrupted, labels, faults=failed)
        resume, repaired = measure(source, interrupted, labels, resume_only=failed)
        restart, result = measure(source, fresh, labels)
        require(repaired == result, "resume and restart bytes differ")
        results[scenario] = {
            "failed_shards": sorted(failed), "first_pass": first,
            "resume": resume, "restart": restart,
            "recovery_calls_saved": restart["mapper_calls"] - resume["mapper_calls"],
            "total_calls_after_resume": first["mapper_calls"] + resume["mapper_calls"],
            "total_calls_after_restart": first["mapper_calls"] + restart["mapper_calls"],
            "byte_identical_results": True, "results_sha256": hashlib.sha256(result).hexdigest(),
        }
    require(len({r["results_sha256"] for r in results.values()}) == 1,
            "fault profiles did not recover to the same result")
    return {
        "mode": "offline_injected_fault_recovery",
        "measured_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "records": RECORDS, "shards": SHARDS, "rows_per_shard": ROWS_PER_SHARD,
        "workers": WORKERS, "runner_retries": 0, "injected_sleep_pattern_ms": DELAY_MS,
        "fixture_sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
        "notes": [
            "Keyword mapper and local simulated sleep; deterministic exceptions on the first pass only.",
            "Counts include failed mapper attempts. Resume uses the same work directory; restart uses a fresh directory.",
            "The script verifies the exact missing IDs, all expected labels and ID order, completion events, and byte equality.",
            "One timing per stage in fixed order on this machine, including checkpoint and report writes. Not a speedup, production service, or crash-recovery claim.",
        ],
        "scenarios": results,
    }


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        print(json.dumps(trial(Path(directory)), indent=2))
