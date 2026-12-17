"""Prepare a frozen sample or score an already completed run; never calls a model."""

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from holdout import FrozenRules, VERDICTS, fixture

SALT = "agent-mapreduce-rename-v1:"
TASK = ("Identify current requests to change a public UI or public help label from an old "
        "term to 'workspace' (case-insensitive). The old label may be any term. "
        "Exclude historical descriptions, explicit denials, unrelated workspace operations "
        "or names, and replacements with a different target. Use uncertain when intent, "
        "approval, scope or the target is not stated or directions are unresolved.")
SHARD_SIZE = 8
WORKERS = 3


def digest(data):
    return hashlib.sha256(data).hexdigest()


def serialize(value):
    return (json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode()


def jsonl(data):
    return [json.loads(row) for row in data.decode("utf-8").splitlines()]


def write_frozen(path, data):
    try:
        with path.open("xb") as file:
            file.write(data)
    except FileExistsError:
        if path.read_bytes() != data:
            raise ValueError(f"{path.name} differs from the frozen sample") from None


def sample():
    rows, labels = fixture()
    ranked = sorted((digest((SALT + row["id"]).encode()), row) for row in rows)
    taken = Counter()
    blinded, reference, mapping = [], {}, {}
    for key, row in ranked:
        source_id = row["id"]
        label = labels[source_id]
        if taken[label] < SHARD_SIZE:
            taken[label] += 1
            new_id = "rename-" + key[:16]
            blinded.append({"id": new_id, "text": row["text"]})
            reference[new_id] = label
            mapping[new_id] = source_id
    assert taken == dict.fromkeys(VERDICTS, SHARD_SIZE)
    assert len(reference) == SHARD_SIZE * WORKERS
    feed = b"".join((json.dumps(row, ensure_ascii=False, separators=(",", ":"))
                     + "\n").encode() for row in blinded)
    metadata = {
        "task": TASK, "salt": SALT, "fixture_sha256": digest(feed),
        "holdout_source_sha256": digest((HERE.parent / "holdout.py").read_bytes()),
        "selector": "", "shard_size": SHARD_SIZE, "workers": WORKERS, "retries": 0,
        "labels": reference, "source_ids": mapping, "order": [row["id"] for row in blinded],
    }
    return blinded, feed, metadata


def measure(labels, predicted):
    if not predicted.keys() <= labels.keys() or set(predicted.values()) - set(VERDICTS):
        raise ValueError("Invalid predictions")
    matrix = {label: dict.fromkeys((*VERDICTS, "missing"), 0) for label in VERDICTS}
    for key, label in labels.items():
        matrix[label][predicted.get(key, "missing")] += 1
    tp = matrix["match"]["match"]
    positives = sum(row["match"] for row in matrix.values())
    true_matches = sum(matrix["match"].values())
    abstentions = sum(row["uncertain"] for row in matrix.values())

    def fraction(num, den):
        return {"numerator": num, "denominator": den, "value": num / den if den else None}

    return {
        "confusion_by_reference_label": matrix,
        "coverage": fraction(len(predicted), len(labels)),
        "positive_precision": fraction(tp, positives),
        "positive_recall": fraction(tp, true_matches),
        "abstention_rate_processed": fraction(abstentions, len(predicted)),
        "three_class_agreement": fraction(sum(matrix[k][k] for k in VERDICTS), len(labels)),
        "predictions": predicted,
    }


def model_predictions(directory, metadata, blinded):
    summary = json.loads((directory / "report.json").read_text())
    manifest = json.loads((directory / "manifest.json").read_text())
    ordered = metadata["order"]
    expected_shards = [
        ordered[start:start + SHARD_SIZE] for start in range(0, len(ordered), SHARD_SIZE)
    ]
    if ([shard["ids"] for shard in manifest["shards"]] != expected_shards
            or manifest["source_sha256"] != metadata["fixture_sha256"]
            or manifest["config"]["task"] != TASK
            or manifest["config"]["backend"] != "codex"
            or manifest["config"]["model"] != "gpt-6.3-astra"):
        raise ValueError("Run does not match the precommitted benchmark")
    upstream = jsonl((directory / "results.jsonl").read_bytes())
    by_id = {row["id"]: row["text"] for row in blinded}
    predictions = {row["id"]: row["verdict"] for row in upstream}
    if len(predictions) != len(upstream) or summary["processed"] != len(upstream):
        raise ValueError("Unexpected output count")
    for row in upstream:
        quote = row["evidence"]
        if row["verdict"] == "match" and (not quote.strip() or quote not in by_id[row["id"]]):
            raise ValueError("Invalid source evidence in run output")
    events = jsonl((directory / "events.jsonl").read_bytes())
    attempts = [row for row in events if row["kind"] == "shard_started"]
    starts = [row for row in events if row["kind"] == "run_started"]
    if (len(starts) != 1 or starts[0]["resume"] or starts[0]["workers"] != WORKERS
            or len(attempts) != len(expected_shards) or any(row["attempt"] != 1 for row in attempts)
            or sorted(row["shard"] for row in attempts) != list(range(1, WORKERS + 1))):
        raise ValueError("Expected exactly three first attempts at concurrency setting three")
    return predictions, {
        "model": "gpt-6.3-astra", "reasoning_requested": "ultra",
        "shard_attempts": len(attempts), "complete": summary["complete"],
        "missing_ids": summary["missing_ids"], "fixture_sha256": metadata["fixture_sha256"],
        "match_evidence": {row["id"]: row["evidence"] for row in upstream if row["verdict"] == "match"},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    args = parser.add_mutually_exclusive_group(required=True)
    args.add_argument("--prepare", action="store_true")
    args.add_argument("--task", action="store_true")
    args.add_argument("--baseline", action="store_true")
    args.add_argument("--score", type=Path, metavar="RUN_DIR")
    args.add_argument("--verify", type=Path, metavar="SAVED_SCORES")
    opts = parser.parse_args()
    blinded, feed, metadata = sample()
    if opts.prepare:
        write_frozen(HERE / "fixture.jsonl", feed)
        write_frozen(HERE / "reference.json", serialize(metadata))
        return
    if opts.task:
        print(TASK)
        return
    if ((HERE / "fixture.jsonl").read_bytes() != feed
            or (HERE / "reference.json").read_bytes() != serialize(metadata)):
        raise ValueError("Frozen input or reference labels changed")
    labels = metadata["labels"]
    baseline_rows = FrozenRules().map(blinded, TASK)
    baseline = measure(labels, {row["id"]: row["verdict"] for row in baseline_rows})
    if opts.baseline:
        sys.stdout.buffer.write(serialize(baseline))
        return
    if opts.score:
        model, details = model_predictions(opts.score, metadata, blinded)
        value = {"run": details, "frozen_rules": baseline, "astra": measure(labels, model)}
        sys.stdout.buffer.write(serialize(value))
        return
    saved = json.loads(opts.verify.read_bytes())
    evidence = saved["run"]["match_evidence"]
    model = saved["astra"]["predictions"]
    by_id = {row["id"]: row["text"] for row in blinded}
    if (saved["run"]["fixture_sha256"] != metadata["fixture_sha256"]
            or saved["astra"] != measure(labels, model)
            or saved["frozen_rules"] != baseline
            or set(evidence) != {key for key, verdict in model.items() if verdict == "match"}
            or any(not quote.strip() or quote not in by_id[key] for key, quote in evidence.items())):
        raise ValueError("Snapshot metrics or evidence changed")
    print("Fixture, reference labels, both scorecards and saved match evidence verified.")


if __name__ == "__main__":
    main()
