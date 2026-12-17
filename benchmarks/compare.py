"""Run the public CLI on a fixed fixture, or rescore a saved run offline."""

import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
FIXTURE = "81c6dceb9fe7a7a87523c2cfb93cfb119273413cad1b4d0aa63e0cf6133a7deb"
MODEL = "gpt-6.3-astra"
TASK = (
    "Is the customer asking now for a new refund of a prior payment? "
    "Include requests for money back even without the word refund. "
    "Exclude status or policy questions, cancellations alone, replacements "
    "and declined or completed refunds. Use uncertain if the customer is "
    "explicitly undecided between a refund and another remedy."
)
CASES = {
    "literal": (12, 1, ["--backend", "keyword", "--keyword", "refund"]),
    "single": (12, 1, ["--backend", "codex", "--model", MODEL, "--task", TASK]),
    "parallel": (4, 3, ["--backend", "codex", "--model", MODEL, "--task", TASK]),
}


def measure(source, case):
    size, workers, options = CASES[case]
    out = source.parent / case
    cmd = [sys.executable, "-B", "-m", "agent_mapreduce", "run", str(source),
           "--out", str(out), "--shard-size", str(size), "--workers", str(workers),
           "--retries", "0", "--timeout", "180", *options]
    start = time.perf_counter()
    status = subprocess.run(cmd, cwd=HERE.parent, stdout=subprocess.DEVNULL).returncode
    elapsed = time.perf_counter() - start
    report = json.loads((out / "report.json").read_text(encoding="utf-8"))
    rows = (out / "results.jsonl").read_text(encoding="utf-8").splitlines()
    predictions = {row["id"]: row["verdict"] for row in map(json.loads, rows)}
    if (report["selected"] != 12 or report["shards"] != 12 // size
            or report["processed"] != len(predictions) or len(predictions) != len(rows)
            or report["complete"] != (status == 0)):
        raise ValueError("unexpected CLI report")
    return {"shard_size": size, "workers": workers, "wall_seconds": round(elapsed, 4),
            "run_id": report["run_id"], "predictions": predictions}


def score(predictions, labels):
    if predictions.keys() - labels.keys() or set(predictions.values()) - set(labels.values()):
        raise ValueError("unexpected ID or verdict")
    missing = sorted(labels.keys() - predictions.keys())
    wrong = sorted(k for k, v in predictions.items() if labels[k] != v)
    return {"correct": len(predictions) - len(wrong), "processed": len(predictions),
            "total": len(labels), "wrong_ids": wrong, "missing_ids": missing}


def main():
    parser = argparse.ArgumentParser(description=__doc__ + " Default: local keyword only.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--live", action="store_true",
                      help="send the synthetic tickets to Codex (4 CLI calls; may use quota)")
    mode.add_argument("--score", type=Path, help="rescore a JSON snapshot without calling Codex")
    args = parser.parse_args()
    data = (HERE / "tickets.jsonl").read_bytes()
    labels = json.loads((HERE / "labels.json").read_text(encoding="utf-8"))
    if (hashlib.sha256(data).hexdigest() != FIXTURE
            or list(labels) != [json.loads(line)["id"] for line in data.splitlines()]):
        raise ValueError("expected the original 12-ticket fixture and labels")
    if args.score:
        result = json.loads(args.score.read_text(encoding="utf-8"))
        if result["input_sha256"] != FIXTURE:
            raise ValueError("different benchmark input")
    else:
        result = {"input_sha256": FIXTURE, "cases": {}}
        if args.live:
            result.update(requested_model=MODEL, task=TASK)
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "tickets.jsonl"
            source.write_bytes(data)
            for case in CASES if args.live else ["literal"]:
                run = measure(source, case)
                result["cases"][case] = run
                if len(run["predictions"]) != len(labels):
                    break  # Do not spend more quota after a partial result.
    complete = True
    for run in result["cases"].values():
        run["score"] = score(run["predictions"], labels)
        if run["score"]["missing_ids"]:
            complete = False
    print(json.dumps(result, indent=2))
    return 0 if complete else 1


if __name__ == "__main__":
    sys.exit(main())
