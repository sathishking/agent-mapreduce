"""Command-line entry point for bounded dataset classification."""

import argparse
from pathlib import Path
import sys

from .codex_backend import CodexBackend, DEFAULT_MODEL
from .core import KeywordBackend
from .runner import run


def _parser():
    parser = argparse.ArgumentParser(
        prog="python3 -m agent_mapreduce",
        description="Classify a finite JSONL dataset with audited coverage.",
    )
    commands = parser.add_subparsers(required=True)
    cmd = commands.add_parser("run", help="select, shard, classify, and reduce",
                              allow_abbrev=False)
    cmd.add_argument("input", type=Path, help='UTF-8 JSONL: {"id": "...", "text": "..."}')
    cmd.add_argument("--out", type=Path, required=True, help="new or empty run directory")
    cmd.add_argument("--resume", action="store_true", help="reuse validated checkpoints in --out")
    cmd.add_argument("--select", default="", metavar="TEXT",
                     help="case-insensitive literal prefilter applied before offset and limit")
    cmd.add_argument("--offset", type=int, default=0, help="skip this many selected records")
    cmd.add_argument("--limit", type=int, help="keep at most this many records after offset")
    cmd.add_argument("--backend", choices=["keyword", "codex"], default="keyword",
                     help="offline keyword (default) or online Codex CLI")
    cmd.add_argument("--keyword", help="keyword backend: case-insensitive literal to match")
    cmd.add_argument("--task", help="codex backend: classification criterion")
    cmd.add_argument("--model", help=f"Codex model (default: {DEFAULT_MODEL})")
    cmd.add_argument("--timeout", type=int, default=180, help="seconds per Codex call (default: 180)")
    cmd.add_argument("--shard-size", type=int, default=5,
                     help="records per shard (default: 5; also capped at 32 KiB)")
    cmd.add_argument("--workers", type=int, default=2, help="parallel workers, 1–32 (default: 2)")
    cmd.add_argument("--retries", type=int, default=2,
                     help="extra attempts per failed shard, 0–10 (default: 2)")
    return parser


def _configure(args):
    if not (1 <= args.workers <= 32 and 0 <= args.retries <= 10):
        raise ValueError("--workers must be 1–32 and --retries 0–10")
    if args.shard_size < 1 or args.timeout < 1:
        raise ValueError("--shard-size and --timeout must be positive")
    if args.offset < 0 or (args.limit is not None and args.limit < 1):
        raise ValueError("--offset must be nonnegative and --limit positive")
    if args.select and not args.select.strip():
        raise ValueError("--select cannot be whitespace")
    if args.backend == "keyword":
        if not args.keyword or not args.keyword.strip():
            raise ValueError("keyword backend requires --keyword TEXT")
        if args.task is not None or args.model is not None:
            raise ValueError("--task and --model require --backend codex")
        backend = KeywordBackend(args.keyword)
        model = None
    else:
        if not args.task or not args.task.strip():
            raise ValueError("codex backend requires --task TEXT")
        if args.keyword is not None:
            raise ValueError("--keyword requires --backend keyword")
        model = args.model if args.model is not None else DEFAULT_MODEL
        if not model.strip():
            raise ValueError("--model cannot be empty")
        backend = CodexBackend(model=model, timeout=args.timeout)
    config = {
        "backend": args.backend, "model": model, "task": args.task or "",
        "keyword": args.keyword, "select": args.select, "offset": args.offset,
        "limit": args.limit, "shard_size": args.shard_size,
    }
    return backend, config


def main(argv=None):
    args = _parser().parse_args(argv)
    try:
        backend, config = _configure(args)
        report = run(args.input, args.out, config, backend, workers=args.workers,
                     retries=args.retries, resume=args.resume)
    except (ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("Interrupted. Use --resume to reuse completed shards.", file=sys.stderr)
        return 130

    status = "Complete" if report["complete"] else "INCOMPLETE"
    counts = report["counts"]
    print(f"{status}: {report['processed']}/{report['selected']} selected "
          f"({report['total']} total, {report['shards']} shards) | "
          f"{counts['match']} match, {counts['no_match']} no_match, "
          f"{counts['uncertain']} uncertain")
    print(f"Report: {args.out / 'report.md'}")
    if report["failed_shards"]:
        problem = report["failed_shards"][0]
        print(f"Shard {problem['index']}: {problem['error']}. "
              "See report.json for all failures; retry with --resume.", file=sys.stderr)
    return 0 if report["complete"] else 1
