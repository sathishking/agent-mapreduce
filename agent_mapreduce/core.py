"""Pure selection, sharding and verdict contracts shared by all backends."""

import hashlib
import json
import re
from pathlib import Path
from typing import Protocol

VERDICTS = ("match", "no_match", "uncertain")
MAX_SHARD_BYTES = 32 * 1024


class Backend(Protocol):
    """Each call receives one independent shard. Calls can be concurrent."""

    def map(self, items: list[dict], task: str) -> list[dict]:
        ...


def compact(obj) -> bytes:
    return json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()


def unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate JSON key")
    return result


def _parse(raw: bytes) -> dict:
    row = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_object)
    if not isinstance(row, dict) or row.keys() != {"id", "text"}:
        raise ValueError("expected exactly id and text")
    if not all(isinstance(s, str) and s.strip() for s in row.values()):
        raise ValueError("id and text must be nonblank strings")
    if row["id"] != row["id"].strip() or not row["id"].isprintable():
        raise ValueError("invalid id")
    # An escaped lone surrogate decodes in Python but cannot be sent as UTF-8.
    for value in row.values():
        value.encode("utf-8")
    return row


def plan(source: Path, config: dict) -> tuple[dict, list[list[dict]]]:
    """Scan and fingerprint the *whole* file, including rows outside the window."""
    digest = hashlib.sha256()
    selector = re.compile(re.escape(config["select"]), re.IGNORECASE)
    offset, limit = config["offset"], config["limit"]
    seen = set()
    shards: list[list[dict]] = []
    hits, size = 0, 0
    if not source.is_file():
        raise ValueError("input must be a regular JSONL file")
    with source.open("rb") as stream:
        for number, raw in enumerate(stream, 1):
            digest.update(raw)
            if not raw.strip():
                continue
            try:
                item = _parse(raw)
            except (ValueError, RecursionError) as exc:
                raise ValueError(f"invalid UTF-8 JSONL record at line {number}: "
                                 "expected exactly id and text as nonblank strings") from exc
            if item["id"] in seen:
                raise ValueError(f"duplicate id at line {number}")
            seen.add(item["id"])
            if not selector.search(item["text"]):
                continue
            hits += 1
            if hits <= offset or (limit is not None and hits > offset + limit):
                continue
            encoded = len(compact(item))
            if encoded + 2 > MAX_SHARD_BYTES:
                raise ValueError(f"record at line {number} exceeds the 32 KiB shard limit")
            if (not shards or len(shards[-1]) == config["shard_size"]
                    or size + encoded + 1 > MAX_SHARD_BYTES):
                shards.append([])
                size = 2  # opening and closing brackets
            size += encoded + bool(shards[-1])  # separator between records
            shards[-1].append(item)
    if not seen:
        raise ValueError("empty input: provide at least one JSONL record")
    manifest = {
        "format": 1,
        "config": config,
        "source_sha256": digest.hexdigest(),
        "total": len(seen),
        "selector_hits": hits,
        "selected": sum(map(len, shards)),
        "shards": [{"index": i, "ids": [item["id"] for item in shard]}
                   for i, shard in enumerate(shards, 1)],
    }
    return manifest, shards


class KeywordBackend:
    """Offline, deterministic reference mapper. Not a semantic classifier."""

    def __init__(self, keyword: str):
        self.pattern = re.compile(re.escape(keyword), re.IGNORECASE)

    def map(self, items: list[dict], task: str) -> list[dict]:
        results = []
        for item in items:
            hit = self.pattern.search(item["text"])
            results.append({
                "id": item["id"],
                "verdict": "match" if hit else "no_match",
                "reason": "Literal keyword present." if hit else "Literal keyword absent.",
                "evidence": hit.group(0) if hit else "",
            })
        return results


class InvalidResponse(ValueError):
    """Only non-sensitive diagnostic messages are safe to put in reports."""


def validate(items: list[dict], results: object) -> list[dict]:
    """Accept the entire shard or none of it; restore original input order."""
    if not isinstance(results, list) or len(results) != len(items):
        raise InvalidResponse("expected exactly one verdict per item")
    sources = {item["id"]: item["text"] for item in items}
    accepted = {}
    for row in results:
        if (not isinstance(row, dict) or row.keys() != {"id", "verdict", "reason", "evidence"}
                or not all(isinstance(s, str) for s in row.values())):
            raise InvalidResponse("invalid verdict schema")
        key, verdict, quote = row["id"], row["verdict"], row["evidence"]
        if key not in sources or key in accepted:
            raise InvalidResponse("unexpected or duplicate id")
        if verdict not in VERDICTS or not row["reason"].strip():
            raise InvalidResponse("invalid verdict or empty reason")
        if verdict == "match" and not quote.strip():
            raise InvalidResponse("missing evidence for match")
        if quote and (not quote.strip() or quote not in sources[key]):
            raise InvalidResponse("evidence is not a verbatim excerpt")
        try:
            row["reason"].encode("utf-8")
        except UnicodeError as exc:
            raise InvalidResponse("reason is not valid UTF-8") from exc
        accepted[key] = dict(row)
    return [accepted[key] for key in sources]
