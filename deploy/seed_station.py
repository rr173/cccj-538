#!/usr/bin/env python3
"""
Seed a station data directory for the containerized migration demo.

Creates the ordinary TinyDB JSON source (``base.json``) and opens a
``PublishDB`` journal on top of it, adding the shared field lore:

* ``instruments`` holds ``--corpus-docs`` instrument documents of
  ``--doc-bytes`` high-entropy bytes each (default 2048 x 12 KiB = 24 MiB for
  East);
* workstation ``bench-1`` has request number 42 replacing document 17;
* for East, request 42 is acknowledged (already signed) before migration;
* an unacknowledged probe request 9001 is kept for retry/conflict checks.

The journal is compacted so the service starts from a self-contained
checkpoint.  Idempotent: if the journal already exists it refuses to overwrite.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from typing import Any

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from tinydb import PublishDB  # noqa: E402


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


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--site', required=True, choices=('east', 'west'))
    parser.add_argument('--data-dir', required=True)
    parser.add_argument('--corpus-docs', type=int, default=2048)
    parser.add_argument('--doc-bytes', type=int, default=12 * 1024)
    args = parser.parse_args(argv)

    os.makedirs(args.data_dir, exist_ok=True)
    journal = os.path.join(args.data_dir, 'pub.log')
    base = os.path.join(args.data_dir, 'base.json')
    if os.path.exists(journal) and os.path.getsize(journal) > 0:
        print(f'[seed-{args.site}] journal already seeded: {journal}',
              flush=True)
        return 0

    if args.site == 'east':
        # The field lore always references instruments docs 17 and 18.
        doc_count = max(args.corpus_docs, 18)
        print(f'[seed-east] writing {doc_count} docs x '
              f'{args.doc_bytes} B (~'
              f'{doc_count * args.doc_bytes / 2**20:.0f} MiB)',
              flush=True)
        instruments: dict[str, dict[str, Any]] = {}
        for doc_id in range(1, doc_count + 1):
            instruments[str(doc_id)] = {
                'instrument_id': doc_id,
                'coefficients': incompressible(1 + doc_id, args.doc_bytes),
            }
        with open(base, 'w', encoding='utf-8') as handle:
            json.dump({'instruments': instruments}, handle)
    else:
        with open(base, 'w', encoding='utf-8') as handle:
            json.dump({
                'instruments': {
                    '17': {'instrument_id': 17, 'name': 'west-scope-17'},
                    '18': {'instrument_id': 18, 'name': 'west-meter-18'},
                }
            }, handle)

    pdb = PublishDB(journal, source_json=base)
    pdb.publish('bench-1', 42, [
        ('instruments', 17, {
            'instrument_id': 17,
            'rev': f'{args.site}-42',
            **({'coefficients': incompressible(42, 2048)}
               if args.site == 'east' else {}),
        }),
    ])
    if args.site == 'east':
        pdb.acknowledge('bench-1', 42)
        pdb.publish('bench-1', 9001, [
            ('instruments', 18, {'probe': 'original-east'}),
        ])
        pdb.publish('bench-2', 7, [
            ('instruments', 19, {'bench': 'bench-2-east'}),
        ])
    pdb.compact()
    pdb.close()
    print(f'[seed-{args.site}] ready: {journal} '
          f'(base {os.path.getsize(base) / 2**20:.2f} MiB)', flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
