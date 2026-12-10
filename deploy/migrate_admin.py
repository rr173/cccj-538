#!/usr/bin/env python3
"""
Administrator driver for the East -> West online relocation.

Talks to the *West* shared service's admin migration API.  The West backend
itself pulls the live East source over the migration protocol (with optional
application-level bandwidth shaping) and stores the East site journal in its
own data directory -- the two backends never share a data mount.

Steps performed by this script:

1. ``POST /api/v1/admin/migrations`` on West with the East source URL and the
   target journal path *inside the West container* (default
   ``/data/sites/east/pub.log``).
2. Poll until the bulk bootstrap is durable and the tail is caught up.
3. Optionally wait a settle window, then ``POST .../cutover``: the East source
   is fenced, the final tail is replicated and the state digest is verified;
   West then registers the ``east`` site on its shared entry and persists the
   site layout.
4. Print the JSON migration report.

After the report is printed the operator stops the old East container and
reloads the clients' access configuration (see deploy/README.md and
deploy/access-config.example.json).  This script does not stop East or touch
client routing; those are explicit operational steps.

Example:

    python deploy/migrate_admin.py \\
        --west http://west:8080 --source http://east:8080 \\
        --site east --target-journal /data/sites/east/pub.log \\
        --rate 4MiB/s --settle 1
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from typing import Any, Optional

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from tinydb import StationClient, ServiceError  # noqa: E402


def wait_status(client: StationClient, job_id: str, key: str,
                value: Any = True, timeout: float = 180.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last: dict[str, Any] = {}
    while time.monotonic() < deadline:
        last = client._request('GET', f'/api/v1/admin/migrations/{job_id}')
        if last.get('phase') == 'failed':
            raise RuntimeError(
                f'migration job {job_id} failed: {last.get("last_error")}'
            )
        if last.get(key) == value:
            return last
        time.sleep(0.1)
    raise TimeoutError(f'timed out waiting for {key}={value}; last={last}')


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--west', required=True, help='West shared service URL')
    parser.add_argument('--source', required=True, help='old East service URL')
    parser.add_argument('--site', default='east')
    parser.add_argument('--target-journal', default='/data/sites/east/pub.log')
    parser.add_argument('--rate', default='4MiB/s',
                        help='backend link cap, e.g. 4MiB/s; empty = unlimited')
    parser.add_argument('--settle', type=float, default=1.0,
                        help='seconds to drain the tail before cutover')
    parser.add_argument('--no-cutover', action='store_true',
                        help='start and follow only; do not cut over')
    parser.add_argument('--timeout', type=float, default=300.0)
    args = parser.parse_args(argv)

    west = StationClient(args.west, timeout=60)
    if not west.wait_ready(timeout=30):
        print(f'West service {args.west} not ready', file=sys.stderr)
        return 2

    started = west._request(
        'POST', '/api/v1/admin/migrations',
        body={
            'site': args.site,
            'source_url': args.source,
            'target_journal': args.target_journal,
            'rate': args.rate or None,
        },
    )
    job_id = started['job_id']
    print(f'[admin] migration job {job_id} started: {started}', flush=True)

    status = wait_status(west, job_id, 'bootstrap_done', True,
                         timeout=args.timeout)
    print(f'[admin] bootstrap complete: '
          f'{status.get("bootstrap_bytes", 0) / 2**20:.2f} MiB, '
          f'cursor {status.get("cursor")}', flush=True)

    if args.no_cutover:
        print('[admin] following tail; press Ctrl-C to stop (session keeps '
              'running server-side until cutover/cancel)', flush=True)
        try:
            while True:
                status = west._request(
                    'GET', f'/api/v1/admin/migrations/{job_id}')
                print(f"  phase={status['phase']} cursor={status['cursor']} "
                      f"events={status['events_replayed']} "
                      f"version={status['target_version']}", flush=True)
                time.sleep(1.0)
        except KeyboardInterrupt:
            return 130

    time.sleep(args.settle)
    report = west._request(
        'POST', f'/api/v1/admin/migrations/{job_id}/cutover'
    )
    print(json.dumps(report, indent=2, sort_keys=True))
    print('\n[admin] Migration complete and verified. Next operational steps:\n'
          '  1. stop the old East backend container now;\n'
          '  2. reload the clients\' access configuration so the East site '
          f'points at {args.west} (same address serves both sites);\n'
          '  3. verify receipts/reads through the shared entry.',
          flush=True)
    return 0 if report.get('verified') else 1


if __name__ == '__main__':
    raise SystemExit(main())
