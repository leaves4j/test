#!/usr/bin/env python3
import argparse
import json
import os
import queue
import signal
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, asdict
from typing import Callable, Dict, List, Optional, Set
import fnmatch
import stat as statmod

# Watchdog is optional; we can fall back to polling
HAS_WATCHDOG = False
try:
    from watchdog.events import PatternMatchingEventHandler, FileSystemEvent, FileSystemMovedEvent
    from watchdog.observers import Observer
    HAS_WATCHDOG = True
except Exception:
    HAS_WATCHDOG = False


@dataclass
class EventRecord:
    event: str
    src_path: str
    dest_path: Optional[str]
    is_directory: bool
    timestamp: float


class DebouncedBatcher:
    """Collect events and trigger a callback after a period of inactivity."""

    def __init__(self, quiet_seconds: float, on_batch: Callable[[List[EventRecord]], None]):
        self.quiet_seconds = max(0.0, quiet_seconds)
        self.on_batch = on_batch
        self._lock = threading.Lock()
        self._events: List[EventRecord] = []
        self._timer: Optional[threading.Timer] = None

    def add(self, event: EventRecord) -> None:
        with self._lock:
            self._events.append(event)
            self._reset_timer_locked()

    def flush(self) -> None:
        with self._lock:
            events = list(self._events)
            self._events.clear()
            if self._timer is not None:
                self._timer.cancel()
                self._timer = None
        if events:
            self.on_batch(events)

    def _reset_timer_locked(self) -> None:
        if self.quiet_seconds == 0:
            events = list(self._events)
            self._events.clear()
            # Release lock before callback to avoid deadlocks
            def _call():
                self.on_batch(events)
            threading.Thread(target=_call, daemon=True).start()
            return
        if self._timer is not None:
            self._timer.cancel()
        self._timer = threading.Timer(self.quiet_seconds, self._on_timeout)
        self._timer.daemon = True
        self._timer.start()

    def _on_timeout(self) -> None:
        with self._lock:
            events = list(self._events)
            self._events.clear()
            self._timer = None
        if events:
            self.on_batch(events)


if HAS_WATCHDOG:
    class WatchHandler(PatternMatchingEventHandler):
        def __init__(
            self,
            includes: List[str],
            excludes: List[str],
            event_types: Set[str],
            on_event: Callable[[EventRecord], None],
        ):
            super().__init__(
                patterns=includes or ["*"],
                ignore_patterns=excludes or [],
                ignore_directories=False,
                case_sensitive=True,
            )
            self.event_types = event_types
            self.on_event_cb = on_event

        def on_any_event(self, event: 'FileSystemEvent') -> None:
            # Dispatch to specific methods to benefit from PatternMatchingEventHandler filtering
            return super().on_any_event(event)

        def on_created(self, event: 'FileSystemEvent') -> None:
            if "create" in self.event_types:
                self.on_event_cb(self._to_record("create", event))

        def on_modified(self, event: 'FileSystemEvent') -> None:
            if "modify" in self.event_types:
                self.on_event_cb(self._to_record("modify", event))

        def on_deleted(self, event: 'FileSystemEvent') -> None:
            if "delete" in self.event_types:
                self.on_event_cb(self._to_record("delete", event))

        def on_moved(self, event: 'FileSystemMovedEvent') -> None:
            if "move" in self.event_types:
                self.on_event_cb(self._to_record("move", event))

        @staticmethod
        def _to_record(event_name: str, event: 'FileSystemEvent') -> EventRecord:
            dest_path = getattr(event, "dest_path", None)
            return EventRecord(
                event=event_name,
                src_path=os.path.abspath(event.src_path),
                dest_path=os.path.abspath(dest_path) if dest_path else None,
                is_directory=bool(event.is_directory),
                timestamp=time.time(),
            )


class PollingWatcher:
    """Simple polling-based watcher without external dependencies.

    Emits create/modify/delete events. Move events are emitted as separate
    delete + create pairs (true move detection is not available in polling mode).
    """

    def __init__(
        self,
        root_path: str,
        includes: List[str],
        excludes: List[str],
        event_types: Set[str],
        on_event: Callable[[EventRecord], None],
        interval_seconds: float = 0.5,
        recursive: bool = True,
    ) -> None:
        self.root_path = os.path.abspath(root_path)
        self.includes = includes or ["*"]
        self.excludes = excludes or []
        self.event_types = event_types
        self.on_event_cb = on_event
        self.interval_seconds = max(0.05, float(interval_seconds))
        self.recursive = recursive
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        # path -> (is_dir: bool, mtime_ns: int, size: int)
        self._snapshot: Dict[str, tuple] = {}

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)

    def _run_loop(self) -> None:
        # Build initial snapshot without emitting events
        self._snapshot = self._scan_paths()
        while not self._stop.is_set():
            time.sleep(self.interval_seconds)
            current = self._scan_paths()
            self._diff_and_emit(self._snapshot, current)
            self._snapshot = current

    def _is_included(self, path: str, is_dir: bool) -> bool:
        # Exclude check first
        for pattern in self.excludes:
            if fnmatch.fnmatch(path, pattern):
                return False
        # Include must match at least one pattern
        if not self.includes:
            return True
        for pattern in self.includes:
            if fnmatch.fnmatch(path, pattern):
                return True
        return False

    def _walk_paths(self) -> List[str]:
        paths: List[str] = []
        if self.recursive and os.path.isdir(self.root_path):
            for root, dirnames, filenames in os.walk(self.root_path):
                # Filter directories in-place based on excludes to limit traversal
                pruned_dirs = []
                for d in dirnames:
                    full = os.path.join(root, d)
                    if not self._is_included(full, True):
                        # If excluded, skip traversing into it
                        continue
                    pruned_dirs.append(d)
                dirnames[:] = pruned_dirs
                # Add directories (so we can emit create/delete for them as well)
                for d in dirnames:
                    paths.append(os.path.join(root, d))
                for f in filenames:
                    full = os.path.join(root, f)
                    if self._is_included(full, False):
                        paths.append(full)
        else:
            if os.path.isdir(self.root_path):
                for name in os.listdir(self.root_path):
                    full = os.path.join(self.root_path, name)
                    if self._is_included(full, os.path.isdir(full)):
                        paths.append(full)
            elif os.path.exists(self.root_path):
                if self._is_included(self.root_path, os.path.isdir(self.root_path)):
                    paths.append(self.root_path)
        return paths

    def _scan_paths(self) -> Dict[str, tuple]:
        result: Dict[str, tuple] = {}
        for path in self._walk_paths():
            try:
                st = os.lstat(path)
            except FileNotFoundError:
                continue
            is_dir = statmod.S_ISDIR(st.st_mode)
            mtime_ns = st.st_mtime_ns if not is_dir else 0
            size = st.st_size if not is_dir else 0
            result[path] = (is_dir, mtime_ns, size)
        return result

    def _diff_and_emit(self, before: Dict[str, tuple], after: Dict[str, tuple]) -> None:
        before_keys = set(before.keys())
        after_keys = set(after.keys())

        created = after_keys - before_keys
        deleted = before_keys - after_keys
        common = before_keys & after_keys

        ts = time.time()

        if "create" in self.event_types:
            for path in sorted(created):
                is_dir = after[path][0]
                self.on_event_cb(EventRecord("create", path, None, is_dir, ts))

        if "delete" in self.event_types:
            for path in sorted(deleted):
                is_dir = before[path][0]
                self.on_event_cb(EventRecord("delete", path, None, is_dir, ts))

        if "modify" in self.event_types:
            for path in sorted(common):
                b_is_dir, b_mtime, b_size = before[path]
                a_is_dir, a_mtime, a_size = after[path]
                if not a_is_dir and (a_mtime != b_mtime or a_size != b_size):
                    self.on_event_cb(EventRecord("modify", path, None, False, ts))

        # Move events are not emitted in polling backend (would require heuristics)


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Lightweight file watcher with optional command execution and debounced batching.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("path", nargs="?", default=".", help="Path to watch")
    parser.add_argument(
        "--include",
        dest="includes",
        action="append",
        default=["*"],
        help="Glob pattern to include (may be repeated)",
    )
    parser.add_argument(
        "--exclude",
        dest="excludes",
        action="append",
        default=["**/.git/*", "**/__pycache__/*", "**/.mypy_cache/*", "**/.venv/*"],
        help="Glob pattern to exclude (may be repeated)",
    )
    parser.add_argument(
        "--events",
        choices=["create", "modify", "delete", "move", "all"],
        default="all",
        help="Event types to listen for",
    )
    parser.add_argument(
        "--recursive",
        action="store_true",
        default=True,
        help="Watch directories recursively",
    )
    parser.add_argument(
        "--no-recursive",
        dest="recursive",
        action="store_false",
        help="Disable recursive watching",
    )
    parser.add_argument(
        "--command",
        "-c",
        dest="command",
        default=None,
        help="Shell command to execute on changes. Receives env FILEWATCHER_EVENTS (JSON).",
    )
    parser.add_argument(
        "--debounce",
        type=float,
        default=0.5,
        help="Seconds of quiet time before triggering batched command/printing. Use 0 for per-event.",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=0.5,
        help="Polling interval in seconds when using the polling backend.",
    )
    parser.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Print events as JSON lines",
    )
    parser.add_argument(
        "--quiet",
        action="store_true",
        help="Do not print, only run command if provided",
    )
    parser.add_argument(
        "--backend",
        choices=["auto", "watchdog", "polling"],
        default="auto",
        help="Backend to use. 'auto' prefers watchdog if available, otherwise falls back to polling.",
    )
    parser.add_argument(
        "--version",
        action="version",
        version="filewatcher 0.1.0",
    )
    args = parser.parse_args(argv)

    if args.events == "all":
        args.event_types = {"create", "modify", "delete", "move"}
    else:
        args.event_types = {args.events}

    # Normalize include/exclude defaults if user specifies at least one include/exclude; keep all appends
    args.includes = list(args.includes or ["*"])
    args.excludes = list(args.excludes or [])

    return args


def print_events(events: List[EventRecord], as_json: bool) -> None:
    if as_json:
        for ev in events:
            print(json.dumps(asdict(ev), ensure_ascii=False), flush=True)
    else:
        for ev in events:
            dest_info = f" -> {ev.dest_path}" if ev.dest_path else ""
            kind = "DIR" if ev.is_directory else "FILE"
            ts = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ev.timestamp))
            print(f"[{ts}] {ev.event.upper():6s} {kind:4s} {ev.src_path}{dest_info}", flush=True)


def run_command(command: str, events: List[EventRecord]) -> int:
    env = os.environ.copy()
    env["FILEWATCHER_EVENTS"] = json.dumps([asdict(e) for e in events], ensure_ascii=False)
    # Provide a simple convenience var: changed files CSV (src and dest for moves)
    changed_paths: List[str] = []
    for e in events:
        changed_paths.append(e.src_path)
        if e.dest_path:
            changed_paths.append(e.dest_path)
    env["FILEWATCHER_CHANGED_PATHS"] = ",".join(sorted(set(changed_paths)))
    completed = subprocess.run(command, shell=True, env=env)
    return completed.returncode


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)

    watch_path = os.path.abspath(args.path)
    if not os.path.exists(watch_path):
        print(f"Path does not exist: {watch_path}", file=sys.stderr)
        return 2

    stop_event = threading.Event()

    def handle_interrupt(signum, frame):
        stop_event.set()

    signal.signal(signal.SIGINT, handle_interrupt)
    signal.signal(signal.SIGTERM, handle_interrupt)

    # Prepare action on batch
    def on_batch(events: List[EventRecord]) -> None:
        if not args.quiet:
            print_events(events, args.as_json)
        if args.command:
            code = run_command(args.command, events)
            if code != 0:
                # Print non-zero exit to stderr but continue watching
                print(f"Command exited with code {code}", file=sys.stderr)

    batcher = DebouncedBatcher(args.debounce, on_batch)

    backend = args.backend
    if backend == "auto":
        backend = "watchdog" if HAS_WATCHDOG else "polling"

    if backend == "watchdog":
        if not HAS_WATCHDOG:
            print("watchdog backend requested but watchdog is not installed. Falling back to polling.", file=sys.stderr)
            backend = "polling"
        else:
            event_handler = WatchHandler(
                includes=args.includes,
                excludes=args.excludes,
                event_types=args.event_types,
                on_event=batcher.add,
            )
            observer = Observer()
            observer.schedule(event_handler, watch_path, recursive=args.recursive)
            observer.start()
            try:
                if not args.quiet:
                    print(f"Watching {watch_path} (backend=watchdog, recursive={args.recursive})...", flush=True)
                while not stop_event.is_set():
                    time.sleep(0.2)
            finally:
                observer.stop()
                observer.join(timeout=5)
                batcher.flush()
            return 0

    # Polling backend
    watcher = PollingWatcher(
        root_path=watch_path,
        includes=args.includes,
        excludes=args.excludes,
        event_types=args.event_types,
        on_event=batcher.add,
        interval_seconds=args.interval,
        recursive=args.recursive,
    )
    watcher.start()
    try:
        if not args.quiet:
            print(f"Watching {watch_path} (backend=polling, interval={args.interval}s, recursive={args.recursive})...", flush=True)
        while not stop_event.is_set():
            time.sleep(0.2)
    finally:
        watcher.stop()
        batcher.flush()

    return 0


if __name__ == "__main__":
    sys.exit(main())