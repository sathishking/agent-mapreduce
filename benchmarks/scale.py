"""Offline scale fixture: deterministic mapper with simulated I/O wait."""

from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timezone
import hashlib
import io
import json
import math
from pathlib import Path
import platform
from statistics import median
import sys
import tempfile
from threading import Lock
import time
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from agent_mapreduce.cli import main as cli
from agent_mapreduce.core import KeywordBackend


SIZES = (2_400, 12_000)
WORKER_COUNTS = (1, 4, 8)
REPEATS = 3
ROWS_PER_SHARD = 100
DELAY_MS = (6, 12, 18, 30, 48)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def fixture(source, n):
    labels = []
    with source.open("w", encoding="utf-8", newline="\n") as stream:
        for number in range(1, n + 1):
            key = f"ticket-{number:05}"
            if number % 3 == 0:
                body = f"Please refund order {number}."
                expected = "match"
            else:
                body = f"Please send a receipt for order {number}."
                expected = "no_match"
            labels.append((key, expected))
            print(json.dumps({"id": key, "text": body}), file=stream)
    return labels


def measure(source, out, labels, workers):
    active = peak = 0
    samples = {}
    lock = Lock()
    real_map = KeywordBackend.map

    def counted_map(backend, items, task):
        nonlocal active, peak
        started = time.perf_counter()
        number = int(items[0]["id"].rsplit("-", 1)[1])
        index = (number - 1) // ROWS_PER_SHARD
        with lock:
            active += 1
            peak = max(peak, active)
        try:
            time.sleep(DELAY_MS[index % len(DELAY_MS)] / 1_000)
            return real_map(backend, items, task)
        finally:
            elapsed = time.perf_counter() - started
            with lock:
                active -= 1
                require(index not in samples, "unexpected repeat mapper attempt")
                samples[index] = elapsed

    args = ["run", str(source), "--out", str(out), "--backend", "keyword",
            "--keyword", "refund", "--shard-size", str(ROWS_PER_SHARD),
            "--workers", str(workers), "--retries", "0"]
    with patch.object(KeywordBackend, "map", counted_map), redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
        started = time.perf_counter()
        status = cli(args)
        elapsed = time.perf_counter() - started

    count = len(labels)
    shards = count // ROWS_PER_SHARD
    report = json.loads((out / "report.json").read_text(encoding="utf-8"))
    require(status == 0 and report["complete"], "fixture run incomplete")
    require((report["total"], report["selected"], report["processed"], report["shards"],
             report["coverage"], report["missing_ids"], report["failed_shards"])
            == (count, count, count, shards, 1, [], []), "incorrect report or coverage")
    require(1 <= peak <= workers and active == 0 and samples.keys() == set(range(shards)),
            "unexpected concurrency or calls")
    raw = (out / "results.jsonl").read_bytes()
    verdicts = [json.loads(line) for line in raw.splitlines()]
    require([(row["id"], row["verdict"]) for row in verdicts] == labels, "incorrect labels or order")
    p95 = sorted(samples.values())[math.ceil(.95 * len(samples)) - 1]
    row = {"wall_seconds": round(elapsed, 6), "records_per_second": round(count / elapsed, 2),
           "coverage": report["coverage"], "processed": report["processed"],
           "mapper_calls": len(samples), "peak_active_mappers": peak,
           "p95_mapper_ms": round(p95 * 1000, 3)}
    return row, raw


def trial(directory, size):
    root = directory / str(size)
    root.mkdir()
    source = root / "tickets.jsonl"
    labels = fixture(source, size)
    expected = None
    results = {str(w): [] for w in WORKER_COUNTS}
    orders = [WORKER_COUNTS[i:] + WORKER_COUNTS[:i] for i in range(REPEATS)]
    for index, order in enumerate(orders, 1):
        for workers in order:
            row, raw = measure(source, root / f"{index}-{workers}", labels, workers)
            if expected is None:
                expected = raw
            require(raw == expected, "configuration changed results bytes")
            results[str(workers)].append(row)

    by_worker_count = {}
    for workers, runs in results.items():
        by_worker_count[workers] = {
            "median_wall_seconds": median(run["wall_seconds"] for run in runs),
            "median_records_per_second": median(run["records_per_second"] for run in runs),
            "median_of_run_p95_mapper_ms": median(run["p95_mapper_ms"] for run in runs),
            "peak_active_mappers": max(run["peak_active_mappers"] for run in runs),
            "processed_per_run": size,
            "coverage_per_run": 1.0,
            "runs": runs,
        }
    return {"records": size, "shards_per_run": size // ROWS_PER_SHARD,
            "fixture_sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
            "all_results_byte_identical": True,
            "results_sha256": hashlib.sha256(expected).hexdigest(),
            "by_worker_count": by_worker_count}


def main():
    with tempfile.TemporaryDirectory() as work:
        data = {
            "mode": "offline_simulated_io_wait",
            "measured_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "environment": {"system": platform.system(), "machine": platform.machine(),
                            "python": platform.python_version()},
            "rows_per_shard": ROWS_PER_SHARD,
            "worker_counts": WORKER_COUNTS,
            "repeats_per_configuration": REPEATS,
            "runner_retries": 0,
            "injected_sleep_pattern_ms": DELAY_MS,
            "notes": [
                "Deterministic keyword mapper with local sleeps; zero network or model calls.",
                "Each of three trials rotates the worker count order. Temporary outputs are fresh.",
                "Wall time includes CLI entry, parsing, validation, writes, and reduction; fixture generation and post-run verification are excluded.",
                "p95 is nearest-rank per run on wall time inside the mapper, excluding coordinator queue and checkpoint time.",
                "All expected IDs/verdicts and byte-identical results are verified for each workload size.",
                "Timings describe simulated wait overlap on this machine, not Codex speed, accuracy, spend, provider ceilings, or production scaling.",
            ],
            "workloads": [trial(Path(work), size) for size in SIZES],
        }
    print(json.dumps(data, indent=2))


if __name__ == "__main__":
    main()
