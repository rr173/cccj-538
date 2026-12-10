"""
Command-line online migration driver.

Runs on the West backend (or an admin host that can reach both backends) and
pulls a live source station over the migration HTTP API into a fresh local
:class:`PublishDB` journal::

    python -m tinydb.migrate \
        --source http://east-backend:8080 \
        --site east \
        --target-journal /data/sites/east/pub.log \
        --rate 4MiB/s \
        --cutover

Without ``--cutover`` the command only performs the bootstrap and continuous
catch-up replication and then keeps following the tail until interrupted
(useful when an external orchestrator triggers the cutover through the West
admin API).  With ``--cutover`` it performs the barrier, verifies the digest
and prints the JSON :class:`~tinydb.migration.MigrationReport`.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
from typing import Optional

from .migration import (
    HttpMigrationSource,
    MigrationJob,
    RateLimiter,
    parse_bandwidth,
)
from .publisher import PublishDB


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog='python -m tinydb.migrate',
        description='Online-migrate a PublishDB station into a local journal.',
    )
    parser.add_argument('--source', required=True, help='source service base URL')
    parser.add_argument('--site', required=True, help='source station/site id')
    parser.add_argument(
        '--target-journal', required=True, help='fresh local target journal path'
    )
    parser.add_argument(
        '--source-json', default=None,
        help='optional seed JSON for the target (normally unused)',
    )
    parser.add_argument(
        '--rate', default=None,
        help='link cap, e.g. 4MiB/s, 512k, 4194304 (unlimited if omitted)',
    )
    parser.add_argument(
        '--cutover', action='store_true',
        help='perform the cutover barrier and print the migration report',
    )
    parser.add_argument(
        '--poll-wait', type=float, default=0.05,
        help='long-poll wait for tail events (seconds)',
    )
    args = parser.parse_args(argv)

    target_path = os.path.abspath(args.target_journal)
    os.makedirs(os.path.dirname(target_path) or '.', exist_ok=True)
    if os.path.exists(target_path) and os.path.getsize(target_path) > 0:
        print(
            f'refusing to overwrite non-empty target journal {target_path}',
            file=sys.stderr,
        )
        return 2

    rate = parse_bandwidth(args.rate)
    source = HttpMigrationSource(
        args.source,
        site_id=args.site,
        rate_limiter=RateLimiter(rate) if rate else None,
    )
    target = PublishDB(target_path, source_json=args.source_json)
    job = MigrationJob(
        source, target, site_id=args.site, poll_wait=args.poll_wait
    )
    job.start()
    if not job.wait_bootstrap(timeout=120):
        print('bootstrap timed out', file=sys.stderr)
        return 1

    if not args.cutover:
        print(
            f'catch-up following {args.site}: bootstrap '
            f'{job.bootstrap_bytes} bytes; press Ctrl-C to stop',
            flush=True,
        )
        try:
            while True:
                time.sleep(1.0)
                progress = job.progress()
                print(
                    f"  phase={progress['phase']} cursor={progress['cursor']} "
                    f"events={progress['events_replayed']} "
                    f"version={progress['target_version']} "
                    f"error={progress['last_error']}",
                    flush=True,
                )
        except KeyboardInterrupt:
            job.cancel()
            target.close()
            return 130

    # Let the tail settle briefly; the cutover drains the exact remainder.
    time.sleep(0.2)
    report = job.cutover()
    print(json.dumps(report.to_dict(), indent=2, sort_keys=True))
    target.close()
    return 0 if report.verified else 1


if __name__ == '__main__':
    raise SystemExit(main())
