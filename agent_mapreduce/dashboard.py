"""Read-only loopback viewer. The filesystem API exposes progress events only."""

import argparse
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import islice
import json
import os
from pathlib import Path
import re
import stat
import sys
from threading import BoundedSemaphore
from urllib.parse import parse_qsl

from .codex_backend import DEFAULT_MODEL
from .core import unique_object

WEB_ROOT = Path(__file__).resolve().parent / "_web"
STATIC = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/index.html": ("index.html", "text/html; charset=utf-8"),
    "/style.css": ("style.css", "text/css; charset=utf-8"),
    "/app.js": ("app.js", "text/javascript; charset=utf-8"),
    "/demo-events.json": ("demo-events.json", "application/json"),
}
JSON_TYPE = "application/json; charset=utf-8"
CSP = ("default-src 'none'; script-src 'self'; style-src 'self'; "
       "img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; "
       "base-uri 'none'; form-action 'none'")
RUN_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,95}")
TIME = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z")
JS_INT_MAX = 2**53 - 1
MAX_EVENTS = 200
MAX_EVENTS_BYTES = 16 * 1024 * 1024
MAX_LINE_BYTES = 8192
MAX_STATIC_BYTES = 1024 * 1024
MAX_RUNS = 200
MAX_RUNS_SCAN = 4096
DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
FILE_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK

EVENT_FIELDS = {
    "run_started": ("selected", "total", "workers", "backend", "model", "shards", "resume"),
    "run_finished": ("complete", "processed", "selected", "total"),
    "shard_queued": ("shard", "count"),
    "shard_reused": ("shard", "count"),
    **{kind: ("shard", "count", "attempt") for kind in
       ("shard_started", "shard_retry", "shard_done", "shard_failed")},
}
POSITIVE = {"seq", "shard", "workers", "attempt", "count"}


class SizeLimit(ValueError):
    """A fixed dashboard byte budget was exceeded."""


@contextmanager
def _directory(path, *, parent=None):
    fd = os.open(path, DIR_FLAGS, dir_fd=parent)
    try:
        yield fd
    finally:
        os.close(fd)


@contextmanager
def _private_file(parent, name):
    # dir_fd makes a checked directory rename irrelevant to the opened file.
    # O_NONBLOCK avoids waiting on a named pipe; O_NOFOLLOW rejects symlinks.
    fd = os.open(name, FILE_FLAGS, dir_fd=parent)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise FileNotFoundError
        with os.fdopen(fd, "rb", closefd=False) as stream:
            yield stream, info.st_size
    finally:
        os.close(fd)


def _list_runs(root):
    rows = []
    try:
        with _directory(root) as parent, os.scandir(parent) as entries:
            for entry in islice(entries, MAX_RUNS_SCAN):
                if not RUN_ID.fullmatch(entry.name):
                    continue
                try:
                    with _directory(entry.name, parent=parent) as child:
                        with _private_file(child, "events.jsonl"):
                            rows.append({"id": entry.name, "name": entry.name})
                except OSError:
                    continue
                if len(rows) >= MAX_RUNS:
                    break
    except OSError:
        # It is normal to open the dashboard before any run folder exists.
        return []
    return sorted(rows, key=lambda row: row["id"])


def _valid_field(key, value):
    if key == "at":
        return isinstance(value, str) and TIME.fullmatch(value) is not None
    if key in ("complete", "resume"):
        return type(value) is bool
    if key == "backend":
        return value in ("keyword", "codex")
    if key == "model":
        return value in (None, DEFAULT_MODEL, "custom")
    return type(value) is int and int(key in POSITIVE) <= value <= JS_INT_MAX


def _event(raw):
    try:
        row = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_object)
        kind = row.get("kind") if isinstance(row, dict) else None
        fields = EVENT_FIELDS.get(kind) if isinstance(kind, str) else None
        if fields is None:
            return None
        event = {"kind": kind}
        for key in ("seq", "at", *fields):
            value = row[key]
            if not _valid_field(key, value):
                return None
            event[key] = value
        return event
    except (KeyError, ValueError, RecursionError):
        return None


def _events(root, run, after):
    events = []
    with _directory(root) as parent, _directory(run, parent=parent) as child:
        with _private_file(child, "events.jsonl") as (stream, size):
            if size > MAX_EVENTS_BYTES:
                raise SizeLimit
            # Read a bounded snapshot. A concurrent append is seen on the next request.
            left, previous = size, after
            while left > 0 and len(events) < MAX_EVENTS:
                raw = stream.readline(min(left, MAX_LINE_BYTES + 1))
                if len(raw) > MAX_LINE_BYTES:
                    raise SizeLimit
                if not raw.endswith(b"\n"):
                    break  # A writer commits a row with a trailing newline.
                left -= len(raw)
                event = _event(raw)
                if event is not None and event["seq"] > previous:
                    events.append(event)
                    previous = event["seq"]
    return events


def _event_query(query):
    try:
        values = parse_qsl(query, keep_blank_values=True, strict_parsing=True,
                           encoding="utf-8", errors="strict", max_num_fields=2)
    except (ValueError, UnicodeError):
        return None
    keys = dict(values)
    if len(keys) != len(values) or set(keys) != {"run", "after"}:
        return None
    run, after = keys["run"], keys["after"]
    if not RUN_ID.fullmatch(run) or not re.fullmatch(r"[0-9]{1,16}", after):
        return None
    number = int(after)
    return (run, number) if number <= JS_INT_MAX else None


class _Server(ThreadingHTTPServer):
    allow_reuse_address = True

    def __init__(self, runs, port):
        self.runs = Path(runs)
        self.slots = BoundedSemaphore(8)
        super().__init__(("127.0.0.1", port), _Handler)
        address = self.server_address
        self.hosts = {f"127.0.0.1:{address[1]}", f"localhost:{address[1]}"}
        if address[1] == 80:
            self.hosts.update(("127.0.0.1", "localhost"))

    def process_request(self, request, client_address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.slots.release()

    def handle_error(self, request, client_address):
        # Do not log query strings, paths, or request bodies.
        pass


class _Handler(BaseHTTPRequestHandler):
    server_version = "AgentMapReduce"
    sys_version = ""

    def setup(self):
        self.request.settimeout(5)
        super().setup()

    def log_message(self, fmt, *args):
        pass

    def _reply(self, status, data, content_type):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Security-Policy", CSP)
        self.send_header("Cross-Origin-Resource-Policy", "same-origin")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "no-referrer")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def _json(self, status, payload):
        self._reply(status, json.dumps(payload, separators=(",", ":")).encode(), JSON_TYPE)

    def send_error(self, code, message=None, explain=None):
        # BaseHTTPRequestHandler normally reflects parts of a malformed request.
        self._json(code, {"error": "Request failed"})

    def _origin_ok(self):
        hosts = self.headers.get_all("Host", [])
        origins = self.headers.get_all("Origin", [])
        if len(hosts) != 1 or hosts[0].lower() not in self.server.hosts:
            return False
        if origins and origins != [f"http://{hosts[0].lower()}"]:
            return False
        site = self.headers.get("Sec-Fetch-Site")
        return site in (None, "same-origin", "none")

    def do_GET(self):
        if not self._origin_ok():
            self.send_error(403)
            return
        if len(self.path) > 1024:
            self.send_error(414)
            return
        path, _, query = self.path.partition("?")
        if path in STATIC:
            name, content_type = STATIC[path]
            try:
                with _directory(WEB_ROOT) as root, _private_file(root, name) as (stream, size):
                    if size > MAX_STATIC_BYTES:
                        raise SizeLimit
                    content = stream.read(size)
            except (OSError, SizeLimit):
                self.send_error(404)
                return
            self._reply(200, content, content_type)
        elif path == "/api/runs" and not query:
            self._json(200, _list_runs(self.server.runs))
        elif path == "/api/events":
            inputs = _event_query(query)
            if inputs is None:
                self.send_error(400)
                return
            try:
                rows = _events(self.server.runs, *inputs)
            except SizeLimit:
                self._json(413, {"error": "Event log exceeds the dashboard read limit"})
                return
            except OSError:
                self.send_error(404)
                return
            self._json(200, rows)
        else:
            self.send_error(404)

    do_HEAD = do_GET

    def do_POST(self):
        self.send_error(405)

    do_OPTIONS = do_PUT = do_DELETE = do_PATCH = do_POST


def make_server(runs, port=8765):
    """Create a read-only dashboard server, always bound to IPv4 loopback."""
    return _Server(runs, port)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=Path, default=Path("runs"))
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args(argv)
    if not 1 <= args.port <= 65535:
        parser.error("--port must be 1–65535")
    try:
        with make_server(args.runs, args.port) as server:
            print(f"Dashboard: http://127.0.0.1:{server.server_address[1]}/", flush=True)
            server.serve_forever()
    except KeyboardInterrupt:
        return 0
    except OSError:
        print("Could not start the loopback dashboard; check the port.", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
