"""
Representative workload benchmark / write-budget verification.

Load:
  * 8192 parameter groups plus their instrument mappings, each parameter
    document holding ~2 KiB of incompressible text coefficient data;
  * two workstations updating 64 instruments (32 each), one instrument per
    individually-confirmed publish, each publish replacing the instrument's
    coefficient document and its mapping document with equally-sized data;
  * each workstation acknowledging once after reconciliation;
  * two snapshots opened at different times, kept open;
  * one compaction performed while publishing is in progress.

The measurement window starts AFTER integration (the PublishDB is open and
no publish has happened) and ends once all 64 publishes, both
acknowledgments and the compaction are complete. The process-wide
``write_bytes`` counter from ``/proc/self/io`` (which also covers any
subprocesses when summed over the group) is used, and every file under the
database directory -- journal plus all temporary files -- is cross-checked.

Run with ``python3 -I benchmark_workload.py`` (``-I`` keeps planted
``json.py`` modules out of the import path and, together with ``-B``
behavior in the runner, avoids bytecode writes).
"""

import json
import os
import sys
import tempfile

sys.path.insert(0, '/workspace')

from tinydb import PublishDB  # noqa: E402

BUDGET = 128 * 1024 * 1024  # 128 MiB
GROUPS = 8192
COEFF_BYTES = 2 * 1024
TOTAL_UPDATES = 64
INSTRUMENTS_PER_STATION = TOTAL_UPDATES // 2
TABLE_PARAMS = 'parameters'
TABLE_MAPPINGS = 'instruments'


def read_write_bytes() -> int:
    with open('/proc/self/io', encoding='utf-8') as handle:
        for line in handle:
            if line.startswith('write_bytes'):
                return int(line.split()[1])
    raise RuntimeError('write_bytes not available in /proc/self/io')


def incompressible(seed: int) -> str:
    # Deterministic high-entropy text ~2 KiB, mimicking raw coefficients.
    import hashlib
    chunks = []
    prefix = f'{seed:08d}-'.encode('ascii')
    counter = 0
    while sum(len(c) for c in chunks) < COEFF_BYTES:
        chunks.append(
            hashlib.sha256(prefix + counter.to_bytes(8, 'big')).hexdigest()
        )
        counter += 1
    text = ''.join(chunks)
    return text[:COEFF_BYTES]


def total_dir_bytes(path: str) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            total += os.path.getsize(os.path.join(root, name))
    return total


def main() -> int:
    workdir = tempfile.mkdtemp(prefix='pubbench_')
    base = os.path.join(workdir, 'base.json')
    journal_dir = os.path.join(workdir, 'journal')
    journal = os.path.join(journal_dir, 'pub.log')

    # ---- Integration step: build the classic TinyDB JSON database -------
    # This happens BEFORE the measurement window, matching the spec ("after
    # integration, before the first publish"). The file below has exactly
    # the on-disk shape JSONStorage produces (table -> str(doc_id) -> value);
    # it is written in one go because the representative database itself is
    # the given precondition, not part of the measured write budget.
    seed = {
        TABLE_PARAMS: {
            str(doc_id): {
                'instrument_id': doc_id,
                'coefficients': incompressible(doc_id),
            }
            for doc_id in range(1, GROUPS + 1)
        },
        TABLE_MAPPINGS: {
            str(doc_id): {
                'instrument_id': doc_id,
                'mapping': f'channel-{doc_id:05d}',
            }
            for doc_id in range(1, GROUPS + 1)
        },
    }
    with open(base, 'w', encoding='utf-8') as handle:
        json.dump(seed, handle)
    base_size = os.path.getsize(base)
    print(f'seed database: {GROUPS} groups, {base_size / 2**20:.1f} MiB')

    pdb = PublishDB(journal, source_json=base)

    # Sanity: integration preserves table names, IDs and JSON values.
    snap0 = pdb.snapshot()
    assert set(snap0.tables()) == {TABLE_PARAMS, TABLE_MAPPINGS}
    assert len(snap0.table(TABLE_PARAMS)) == GROUPS
    assert snap0.table(TABLE_PARAMS).get(doc_id=1)['instrument_id'] == 1
    snap0.close()

    # =========================== MEASUREMENT START =======================
    start_io = read_write_bytes()
    start_dir = total_dir_bytes(workdir)

    # First snapshot, opened early and kept open throughout.
    snapshot_early = pdb.snapshot()
    early_doc = snapshot_early.table(TABLE_PARAMS).get(doc_id=1)

    max_dir_seen = start_dir
    for index in range(TOTAL_UPDATES):
        station = 'WS-A' if index < INSTRUMENTS_PER_STATION else 'WS-B'
        seq = (index % INSTRUMENTS_PER_STATION) + 1
        doc_id = index + 1  # update instruments 1..64

        # Equally-sized replacement coefficients plus the mapping.
        pdb.publish(station, seq, [
            (TABLE_PARAMS, doc_id, {
                'instrument_id': doc_id,
                'coefficients': incompressible(100_000 + doc_id),
            }),
            (TABLE_MAPPINGS, doc_id, {
                'instrument_id': doc_id,
                'mapping': f'channel-NEW-{doc_id:05d}',
            }),
        ])

        # Second snapshot opens halfway; both stay open during compaction.
        if index == TOTAL_UPDATES // 2:
            snapshot_late = pdb.snapshot()

        # Compaction once, mid-stream, with both snapshots still open.
        if index == (TOTAL_UPDATES * 3) // 4:
            pdb.compact()

        max_dir_seen = max(max_dir_seen, total_dir_bytes(workdir))

    # Both acknowledgments, re-send each once to exercise idempotency.
    pdb.acknowledge('WS-A', INSTRUMENTS_PER_STATION)
    pdb.acknowledge('WS-A', INSTRUMENTS_PER_STATION)
    pdb.acknowledge('WS-B', INSTRUMENTS_PER_STATION)
    pdb.acknowledge('WS-B', INSTRUMENTS_PER_STATION - 1)  # smaller: no-op
    max_dir_seen = max(max_dir_seen, total_dir_bytes(workdir))
    end_io = read_write_bytes()
    # ============================ MEASUREMENT END =========================

    delta_io = end_io - start_io
    end_dir = total_dir_bytes(workdir)

    # ---- Correctness checks ---------------------------------------------
    final = pdb.snapshot()
    for doc_id in range(1, TOTAL_UPDATES + 1):
        station = 'WS-A' if doc_id <= INSTRUMENTS_PER_STATION else 'WS-B'
        seq = ((doc_id - 1) % INSTRUMENTS_PER_STATION) + 1
        assert pdb.lookup(station, seq).status == 'acked'
        # A late-arriving request for an acked number is swallowed.
        assert pdb.publish(station, seq, [
            (TABLE_PARAMS, doc_id, {'irrelevant': True}),
        ]).status == 'acked'
        doc = final.table(TABLE_PARAMS).get(doc_id=doc_id)
        assert doc['coefficients'] == incompressible(100_000 + doc_id)
        assert len(doc['coefficients']) == COEFF_BYTES
        mapping = final.table(TABLE_MAPPINGS).get(doc_id=doc_id)
        assert mapping['mapping'] == f'channel-NEW-{doc_id:05d}'
    # Untouched groups remain exactly as seeded.
    untouched = final.table(TABLE_PARAMS).get(doc_id=GROUPS)
    assert untouched['coefficients'] == incompressible(GROUPS)
    assert pdb.version == TOTAL_UPDATES

    # Snapshot isolation: the early snapshot still shows the seed view.
    assert (
        snapshot_early.table(TABLE_PARAMS).get(doc_id=1)['coefficients']
        == early_doc['coefficients']
        == incompressible(1)
    )
    # The mid snapshot opens right after the update of doc half+1, so it
    # shows new coefficients up to that document and the seed value after.
    half = TOTAL_UPDATES // 2
    assert snapshot_late.table(TABLE_PARAMS).get(doc_id=1)['coefficients'] \
        == incompressible(100_001)
    assert snapshot_late.table(TABLE_PARAMS).get(doc_id=half + 1)[
        'coefficients'] == incompressible(100_000 + half + 1)
    assert snapshot_late.table(TABLE_PARAMS).get(doc_id=half + 2)[
        'coefficients'] == incompressible(half + 2)
    snapshot_early.close()
    snapshot_late.close()
    final.close()

    # Reopen after everything: confirmed state survives.
    pdb.close()
    reopened = PublishDB(journal, source_json=base)
    assert reopened.version == TOTAL_UPDATES
    assert reopened.lookup('WS-A', 1).status == 'acked'
    assert reopened.lookup('WS-B', 1).status == 'acked'
    check = reopened.snapshot()
    assert check.table(TABLE_PARAMS).get(doc_id=64)['coefficients'] \
        == incompressible(100_064)
    check.close()
    reopened.close()

    journal_bytes = os.path.getsize(journal)
    temps = [
        name for name in os.listdir(journal_dir)
        if name.endswith('.tmp')
    ]

    print('--- write accounting (measurement window) ---')
    print(f'process write_bytes delta : {delta_io / 2**20:8.2f} MiB')
    print(f'max bytes ever in db dir  : {max_dir_seen / 2**20:8.2f} MiB')
    print(f'final db dir bytes        : {end_dir / 2**20:8.2f} MiB')
    print(f'final journal size        : {journal_bytes / 2**20:8.2f} MiB')
    print(f'leftover temp files       : {len(temps)}')
    print(f'budget                    : {BUDGET / 2**20:8.2f} MiB')

    ok = delta_io <= BUDGET and not temps
    print('RESULT:', 'PASS (within 128 MiB budget)' if ok else 'FAIL')
    return 0 if ok else 1


if __name__ == '__main__':
    raise SystemExit(main())
