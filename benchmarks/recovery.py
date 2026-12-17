"""Offline, deterministic shard recovery experiment. Run from the repository root."""

from contextlib import redirect_stderr, redirect_stdout
import hashlib
import io
import json
from pathlib import Path
import sys
import tempfile
from threading import Lock
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from agent_mapreduce.cli import main as cli
from agent_mapreduce.core import KeywordBackend


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def trial(directory):
    source = directory / "tickets.jsonl"
    rows = [{"id": f"ticket-{i:03}", "text": f"Order {i}: " + (
        "Please refund this order." if i % 3 == 0 else "Please send my receipt."
    )} for i in range(1, 241)]
    source.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
    ids = [row["id"] for row in rows]
    shards = [ids[i:i + 10] for i in range(0, len(ids), 10)]
    lost = shards[12]  # shard 13, IDs 121 to 130 inclusive
    real_map = KeywordBackend.map

    def measure(out, *, fail=False, resume=False):
        calls = []
        lock = Lock()

        def counted_map(backend, items, task):
            batch = [item["id"] for item in items]
            with lock:
                calls.append(batch)
            if fail and batch == lost:
                raise RuntimeError("simulated mapper failure")
            return real_map(backend, items, task)

        args = ["run", str(source), "--out", str(out), "--backend", "keyword",
                "--keyword", "refund", "--shard-size", "10", "--workers", "4",
                "--retries", "0"]
        if resume:
            args.append("--resume")
        log = io.StringIO()
        with patch.object(KeywordBackend, "map", counted_map), redirect_stdout(log), redirect_stderr(log):
            status = cli(args)
        require(status == (1 if fail else 0), log.getvalue())
        report = json.loads((out / "report.json").read_text(encoding="utf-8"))
        require(sorted(calls) == ([lost] if resume else shards), "unexpected mapper calls")
        require(report["missing_ids"] == (lost if fail else []), "unexpected missing IDs")
        require(report["processed"] == (230 if fail else 240), "incorrect processed count")
        require(report["complete"] == (not fail), "incorrect completion status")
        return {"mapper_calls": len(calls), "processed": report["processed"],
                "missing_ids": report["missing_ids"], "exit_code": status}

    interrupted = directory / "interrupted"
    fresh = directory / "fresh"
    first = measure(interrupted, fail=True)
    resumed = measure(interrupted, resume=True)
    restarted = measure(fresh)
    result = (interrupted / "results.jsonl").read_bytes()
    require(result == (fresh / "results.jsonl").read_bytes(), "results differ")
    verdicts = [json.loads(line) for line in result.splitlines()]
    require([row["id"] for row in verdicts] == ids, "unexpected IDs or order")
    for i, row in enumerate(verdicts, 1):
        require(row["verdict"] == ("match" if i % 3 == 0 else "no_match"), "wrong verdict")
    return {
        "records": len(rows), "shards": len(shards), "workers": 4, "runner_retries": 0,
        "first_pass": first, "resume": resumed, "restart": restarted,
        "recovery_calls_saved": restarted["mapper_calls"] - resumed["mapper_calls"],
        "byte_identical_results": True, "results_sha256": hashlib.sha256(result).hexdigest(),
    }


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as work:
        print(json.dumps(trial(Path(work)), indent=2))
