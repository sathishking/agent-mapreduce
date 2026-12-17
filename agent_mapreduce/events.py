"""Content-free live progress for one locked run directory."""

from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import stat
from threading import Lock

from .codex_backend import DEFAULT_MODEL
from .core import compact


def _last_sequence(stream):
    """Read only the tail on resume. A newline commits each event."""
    size = stream.seek(0, os.SEEK_END)
    if not size:
        return 0
    offset = max(0, size - 8192)
    stream.seek(offset)
    tail = stream.read()
    if not tail.endswith(b"\n"):
        # A killed process can leave one uncommitted, partial JSON object.
        end = tail.rfind(b"\n") + 1
        if not end and offset:
            raise ValueError("invalid event log tail")
        stream.truncate(offset + end)
        tail = tail[:end]
        if not tail:
            return 0
    try:
        number = json.loads(tail[:-1].rsplit(b"\n", 1)[-1])["seq"]
        if type(number) is not int or number < 1:
            raise ValueError
    except (KeyError, TypeError, ValueError, RecursionError) as exc:
        raise ValueError("invalid event sequence") from exc
    return number


@contextmanager
def event_stream(path: Path, manifest: dict, workers: int, resume: bool):
    """Append counts and timings only; never serialize raw task or item data."""
    flags = os.O_RDWR | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(path, flags, 0o600), "a+b") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("expected a private, regular event log")
        seq = _last_sequence(stream)
        lock = Lock()
        processed = 0

        def write(kind, **fields):
            nonlocal seq
            seq += 1
            now = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
            row = {"seq": seq, "kind": kind, "at": now.replace("+00:00", "Z"), **fields}
            stream.write(compact(row) + b"\n")
            stream.flush()

        def shard_event(kind, shard, count, attempt=None):
            nonlocal processed
            with lock:
                if kind in ("shard_done", "shard_reused"):
                    processed += count
                fields = {"shard": shard, "count": count}
                if attempt is not None:
                    fields["attempt"] = attempt
                write(kind, **fields)

        config = manifest["config"]
        scope = {"total": manifest["total"], "selected": manifest["selected"]}
        model = config["model"]
        # Never project a user-supplied model string onto a public dashboard.
        write("run_started", **scope, workers=workers, backend=config["backend"],
              model=model if model in (None, DEFAULT_MODEL) else "custom",
              shards=len(manifest["shards"]), resume=resume)
        complete = False
        try:
            for shard in manifest["shards"]:
                shard_event("shard_queued", shard["index"], len(shard["ids"]))
            yield shard_event
            complete = processed == scope["selected"]
        finally:
            write("run_finished", **scope, complete=complete, processed=processed)
            os.fsync(stream.fileno())
