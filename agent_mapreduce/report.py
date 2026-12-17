"""Deterministic reduction; no model may silently remove records from coverage."""

import json

from .core import VERDICTS


def summarize(manifest, run_id, shards, rows, failures):
    by_id = {row["id"]: row for row in rows}
    counts = dict.fromkeys(VERDICTS, 0)
    groups = {}
    missing = []
    for shard in shards:
        for item in shard:
            key = item["id"]
            if key not in by_id:
                missing.append(key)
                continue
            row = by_id[key]
            verdict = row["verdict"]
            counts[verdict] += 1
            if verdict == "no_match":
                continue
            # Group repeated source text, *not* repeated quotes. Otherwise every
            # document containing the same keyword would look like one finding.
            signature = (" ".join(item["text"].split()).casefold(), verdict)
            if signature not in groups:
                groups[signature] = {
                    "ids": [],
                    "verdict": verdict,
                    "reason": row["reason"],
                    "evidence": row["evidence"],
                }
            groups[signature]["ids"].append(key)
    selected = manifest["selected"]
    return {
        "run_id": run_id,
        "complete": not failures and not missing and len(rows) == selected,
        "total": manifest["total"],
        "selected": selected,
        "processed": len(rows),
        "coverage": len(rows) / selected if selected else None,
        "shards": len(shards),
        "counts": counts,
        "groups": list(groups.values()),
        "missing_ids": missing,
        "failed_shards": failures,
    }


def _literal(text):
    # Render arbitrary model and dataset text as indented code, not active markup.
    return "\n".join("    " + line for line in text.splitlines())


def markdown(report):
    status = "Complete" if report["complete"] else "INCOMPLETE"
    counts = report["counts"]
    parts = [
        f"# MapReduce report: {status}",
        f"Selected {report['selected']} of {report['total']} records. "
        f"Processed {report['processed']} of {report['selected']} selected "
        f"across {report['shards']} shards.",
        f"Matches: {counts['match']} · No match: {counts['no_match']} · "
        f"Uncertain: {counts['uncertain']}",
    ]
    if not report["complete"]:
        parts += [
            "**Partial results only.** Retry with `--resume` before drawing conclusions.",
            "Missing IDs:",
            _literal(json.dumps(report["missing_ids"], ensure_ascii=False)),
        ]
        for failure in report["failed_shards"]:
            parts.append(f"- Shard {failure['index']} failed after "
                         f"{failure['attempts']} attempt(s): {failure['error']}")
    if not report["selected"]:
        parts.append("No records selected. No mapper was called.")
    parts.append("Coverage measures returned verdicts, not selector recall or factual accuracy.")
    if report["groups"]:
        parts += [
            "## Findings and review queue",
            "Repeated texts with the same verdict are grouped. "
            "Reason and evidence refer to the first ID. See `results.jsonl` for all verdicts.",
        ]
        for group in report["groups"]:
            title = "Match" if group["verdict"] == "match" else "Uncertain"
            parts += [
                f"### {title} · {len(group['ids'])} record(s)",
                _literal(json.dumps(group["ids"], ensure_ascii=False)),
                "Reason:",
                _literal(group["reason"]),
            ]
            if group["evidence"]:
                parts += ["Evidence:", _literal(group["evidence"])]
    parts.append(f"Run: `{report['run_id']}`")
    return "\n\n".join(parts) + "\n"
