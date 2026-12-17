"""Bounded map, durable per-shard commits, and a fail-closed reduce."""

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import tempfile

from .core import Backend, InvalidResponse, compact, plan, validate
from .events import event_stream
from .report import markdown, summarize


def _document(value):
    return (json.dumps(value, indent=2, sort_keys=True, ensure_ascii=False) + "\n").encode()


def _write(path: Path, data: bytes):
    """Replace a single file only after its full contents have reached disk."""
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
            stream.close()
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


@contextmanager
def _workspace(out: Path, manifest: dict, resume: bool):
    if not resume:
        out.mkdir(parents=True, exist_ok=True, mode=0o700)
    if out.is_symlink() or not out.is_dir():
        raise ValueError("expected a local output directory")
    # Lock the directory itself. The kernel releases this lock on a crash.
    fd = os.open(out, os.O_RDONLY)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("another process is using this output directory") from exc
        path = out / "manifest.json"
        expected = _document(manifest)
        if resume:
            if path.is_symlink() or not path.is_file() or path.read_bytes() != expected:
                raise ValueError("manifest mismatch: use the original input and settings or a new --out")
        elif any(out.iterdir()):
            raise ValueError("output directory is not empty; choose a new --out or use --resume")
        else:
            _write(path, expected)
        checkpoints = out / "checkpoints"
        if checkpoints.is_symlink():
            raise ValueError("checkpoints must be a local directory")
        checkpoints.mkdir(mode=0o700, exist_ok=True)
        yield checkpoints
    finally:
        os.close(fd)


def _checkpoint(run_id, index, rows):
    body = {"run_id": run_id, "index": index, "results": rows}
    return _document({**body, "sha256": hashlib.sha256(compact(body)).hexdigest()})


def _read(path, run_id, index, shard):
    if path.is_symlink() or not path.is_file():
        return None
    raw = path.read_bytes()
    try:
        rows = validate(shard, json.loads(raw)["results"])
    except (ValueError, RecursionError, KeyError, TypeError):
        return None
    # Reconstruct rather than trusting stored run IDs, order, or checksums.
    if raw == _checkpoint(run_id, index, rows):
        return rows
    return None


def _process(index, shard, *, backend: Backend, task, retries, run_id, checkpoints, emit):
    path = checkpoints / f"{index:06d}.json"
    cached = _read(path, run_id, index, shard)
    if cached is not None:
        emit("shard_reused", index, len(shard))
        return cached, None
    for attempt in range(1, retries + 2):
        emit("shard_started", index, len(shard), attempt)
        try:
            response = backend.map([dict(item) for item in shard], task)
            rows = validate(shard, response)
        except InvalidResponse as exc:
            error = str(exc)
        except Exception as exc:
            # Exceptions from providers may contain prompts or credentials.
            error = type(exc).__name__
        else:
            _write(path, _checkpoint(run_id, index, rows))
            emit("shard_done", index, len(shard), attempt)
            return rows, None
        if attempt <= retries:
            emit("shard_retry", index, len(shard), attempt)
    emit("shard_failed", index, len(shard), retries + 1)
    return [], {"index": index, "attempts": retries + 1, "error": error}


def _map(shards, workers, **options):
    """Keep at most workers futures outstanding, regardless of input size."""
    queue = iter(enumerate(shards, 1))
    pending = {}
    completed = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        while True:
            while len(pending) < workers:
                entry = next(queue, None)
                if entry is None:
                    break
                future = pool.submit(_process, *entry, **options)
                pending[future] = entry[0]
            if not pending:
                break
            done, _ = wait(pending, return_when=FIRST_COMPLETED)
            for future in done:
                completed[pending.pop(future)] = future.result()
    rows, failures = [], []
    for index in sorted(completed):
        batch, failure = completed[index]
        rows.extend(batch)
        if failure:
            failures.append(failure)
    return rows, failures


def run(source: Path, out: Path, config: dict, backend: Backend, *,
        workers: int, retries: int, resume: bool) -> dict:
    manifest, shards = plan(source, config)
    run_id = hashlib.sha256(compact(manifest)).hexdigest()
    with _workspace(out, manifest, resume) as checkpoints:
        # report.json is the commit marker. A crashed resume must not leave a
        # stale successful report alongside a partially regenerated result.
        _write(out / "report.json", _document({"complete": False, "run_id": run_id}))
        _write(out / "report.md", b"# INCOMPLETE: run in progress or interrupted\n")
        _write(out / "results.jsonl", b"")
        with event_stream(out / "events.jsonl", manifest, workers, resume) as emit:
            rows, failures = _map(shards, workers, emit=emit, backend=backend, task=config["task"],
                                  retries=retries, run_id=run_id, checkpoints=checkpoints)
            report = summarize(manifest, run_id, shards, rows, failures)
            _write(out / "results.jsonl", b"".join(compact(row) + b"\n" for row in rows))
            _write(out / "report.md", markdown(report).encode())
            _write(out / "report.json", _document(report))
            return report
