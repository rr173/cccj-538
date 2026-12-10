#!/usr/bin/env python3
"""
Continuous load client for one station in the East/West migration field.

Runs in a client container and submits the existing-semantics batch publishes
at a fixed rate (default ~5/s), each batch replacing two documents of at most
4 KiB.  It uses :class:`tinydb.service.StationClient` with idempotent retry so
the cutover fence / old-container stop / access-config reload do not lose a
request: the same ``(site, workstation, seq, items)`` is re-sent and the
server's receipt logic returns the original version or ``acked``.

The client can reload its endpoint from a JSON file (``--reload-file``) whose
content is ``{"base_url": "http://west:8080"}``; the file is polled and the
client swaps its base URL atomically.  It prints periodic success/gap stats
and exits non-zero if a two-second success gap is observed or a request
ultimately fails.

Example (East client, before the relocation):

    python deploy/load_client.py --site east --url http://east:8080 \
        --reload-file /config/access.json --rate 5 --duration 120
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import threading
import time
from typing import Any, Optional

# The image copies the package next to this script's build context; when run
# from a checkout, make the repository root importable.
_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from tinydb import ServiceError, StationClient, WriteFenced  # noqa: E402

MAX_GAP_LIMIT = 2.0
DOC_A_BYTES = 3500
DOC_B_BYTES = 1024
START_SEQ = 43


def incompressible(seed: int, length: int) -> str:
    chunks: list[str] = []
    prefix = f'{seed:08d}-'.encode('ascii')
    counter = 0
    while sum(len(c) for c in chunks) < length:
        chunks.append(
            hashlib.sha256(prefix + counter.to_bytes(8, 'big')).hexdigest()
        )
        counter += 1
    return ''.join(chunks)[:length]


def batch_items(seq: int) -> list[list[Any]]:
    return [
        ['instruments', 17, {
            'seq': seq,
            'coefficients': incompressible(100_000 + seq, DOC_A_BYTES),
        }],
        ['instruments', 18, {
            'seq': seq,
            'tag': incompressible(200_000 + seq, DOC_B_BYTES),
        }],
    ]


class GapTracker:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.success_times: list[float] = []
        self.last_success = time.monotonic()
        self.violations: list[float] = []
        self.count = 0

    def record(self) -> None:
        now = time.monotonic()
        with self.lock:
            self.success_times.append(now)
            self.last_success = now
            self.count += 1

    def watchdog(self, stop: threading.Event) -> None:
        while not stop.wait(0.025):
            now = time.monotonic()
            with self.lock:
                gap = now - self.last_success
                if gap >= MAX_GAP_LIMIT:
                    self.violations.append(round(gap, 3))

    def max_gap(self) -> float:
        with self.lock:
            times = self.success_times
            gaps = [b - a for a, b in zip(times, times[1:])]
            return max(gaps) if gaps else 0.0


def reload_watcher(
    client: StationClient, path: Optional[str], stop: threading.Event
) -> None:
    if not path:
        return
    last_mtime: Optional[float] = None
    while not stop.wait(0.25):
        try:
            mtime = os.path.getmtime(path)
            if mtime == last_mtime:
                continue
            last_mtime = mtime
            with open(path, 'r', encoding='utf-8') as handle:
                config = json.load(handle)
            url = config.get('base_url') or config.get('urls', {}).get(
                'east') or config.get('urls', {}).get('west')
            if url:
                old = client.base_url
                client.set_base_url(url)
                print(f'[reload] endpoint {old} -> {url}', flush=True)
        except FileNotFoundError:
            continue
        except Exception as exc:  # pragma: no cover - watcher resilience
            print(f'[reload] failed to read {path}: {exc}', flush=True)


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--site', required=True)
    parser.add_argument('--url', required=True, help='initial service base URL')
    parser.add_argument('--workstation', default='bench-1')
    parser.add_argument('--start-seq', type=int, default=START_SEQ)
    parser.add_argument('--rate', type=float, default=5.0,
                        help='target publishes per second')
    parser.add_argument('--duration', type=float, default=0.0,
                        help='seconds to run; 0 runs until SIGTERM')
    parser.add_argument('--reload-file', default=None)
    parser.add_argument('--max-retry-wait', type=float, default=30.0)
    args = parser.parse_args(argv)

    client = StationClient(args.url, timeout=20)
    if not client.wait_ready(timeout=30):
        print(f'[client-{args.site}] service {args.url} not ready',
              file=sys.stderr, flush=True)
        return 2

    stop = threading.Event()
    tracker = GapTracker()
    watcher = threading.Thread(
        target=reload_watcher, args=(client, args.reload_file, stop),
        daemon=True,
    )
    watcher.start()
    watchdog = threading.Thread(target=tracker.watchdog, args=(stop,),
                               daemon=True)
    watchdog.start()

    interval = 1.0 / max(args.rate, 0.01)
    seq = args.start_seq
    next_send = time.monotonic()
    deadline = time.monotonic() + args.duration if args.duration > 0 else None
    errors: list[BaseException] = []
    retries = 0

    def handle_retry(attempt: int, exc: Exception) -> None:
        nonlocal retries
        retries += 1
        print(f'[client-{args.site}] retry #{attempt}: {type(exc).__name__}: '
              f'{exc}', flush=True)

    try:
        while deadline is None or time.monotonic() < deadline:
            items = batch_items(seq)
            try:
                result = client.publish_with_retry(
                    args.site, args.workstation, seq, items,
                    max_wait=args.max_retry_wait, initial_backoff=0.02,
                    on_retry=handle_retry,
                )
                tracker.record()
                if tracker.count % 25 == 0:
                    print(f'[client-{args.site}] seq={seq} '
                          f'status={result.status} version={result.version} '
                          f'count={tracker.count} max_gap='
                          f'{tracker.max_gap():.3f}s', flush=True)
            except (ServiceError, WriteFenced, OSError) as exc:
                errors.append(exc)
                print(f'[client-{args.site}] FATAL seq={seq}: {exc}',
                      file=sys.stderr, flush=True)
                break
            seq += 1
            next_send += interval
            delay = next_send - time.monotonic()
            if delay > 0:
                if stop.wait(delay):
                    break
            else:
                next_send = time.monotonic()
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()

    max_gap = tracker.max_gap()
    print(json.dumps({
        'site': args.site,
        'completed': tracker.count,
        'next_seq': seq,
        'retries': retries,
        'max_gap_seconds': round(max_gap, 3),
        'gap_violations': tracker.violations,
        'errors': [f'{type(e).__name__}: {e}' for e in errors[:5]],
    }, indent=2), flush=True)

    if errors or tracker.violations or max_gap >= MAX_GAP_LIMIT:
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
