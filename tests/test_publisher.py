"""
Tests for the optional idempotent publishing interface (tinydb.publisher).
"""

import os
import threading

import pytest

from tinydb import (
    TinyDB,
    JSONStorage,
    PublishDB,
    where,
    EmptyBatch,
    DuplicateTarget,
    MissingTarget,
    PublishConflict,
    InvalidRequest,
    JournalCorrupted,
    STATUS_ACKED,
    STATUS_COMMITTED,
    STATUS_UNCOMMITTED,
)


# ---------------------------------------------------------------------------
# Fixtures / helpers
# ---------------------------------------------------------------------------


def seed_database(path: str) -> None:
    """Create a classic TinyDB JSON file with two tables."""
    db = TinyDB(path, storage=JSONStorage)
    db.insert_multiple([{'k': 'a'}, {'k': 'b'}, {'k': 'c'}])
    instruments = db.table('instruments')
    instruments.insert({'name': 'scope'})
    instruments.insert({'name': 'meter'})
    db.close()


@pytest.fixture()
def paths(tmp_path):
    base = tmp_path / 'base.json'
    journal = tmp_path / 'journal' / 'pub.log'
    seed_database(str(base))
    return str(base), str(journal)


def open_db(paths, **kwargs):
    base, journal = paths
    return PublishDB(journal, source_json=base, **kwargs)


def values(pdb, table='_default'):
    snap = pdb.snapshot()
    try:
        return {
            doc.doc_id: dict(doc)
            for doc in snap.table(table).all()
        }
    finally:
        snap.close()


# ---------------------------------------------------------------------------
# Preservation of the original TinyDB data
# ---------------------------------------------------------------------------


def test_seed_preserves_tables_ids_and_values(paths):
    base, journal = paths
    before = open(base_path := paths[0], 'rb').read()
    pdb = open_db(paths)
    snap = pdb.snapshot()

    assert set(snap.tables()) == {'_default', 'instruments'}
    assert snap.table('_default').get(doc_id=1) == {'k': 'a'}
    assert snap.table('_default').get(doc_id=3) == {'k': 'c'}
    assert snap.table('instruments').get(doc_id=1) == {'name': 'scope'}
    assert snap.table('instruments').get(doc_id=2) == {'name': 'meter'}
    snap.close()
    pdb.close()

    # The source TinyDB file must never be modified by the new layer.
    assert open(base_path, 'rb').read() == before


def test_open_without_source_starts_empty(tmp_path):
    pdb = PublishDB(str(tmp_path / 'j.log'))
    snap = pdb.snapshot()
    assert snap.tables() == set()
    snap.close()
    assert pdb.lookup('ws', 1).status == STATUS_UNCOMMITTED
    # No targets yet -> publishing fails atomically.
    with pytest.raises(MissingTarget):
        pdb.publish('ws', 1, [('_default', 1, {'x': 1})])
    pdb.compact()
    pdb.close()


# ---------------------------------------------------------------------------
# Atomic batches and validation
# ---------------------------------------------------------------------------


def test_successful_publish_applies_whole_batch_and_bumps_version(paths):
    pdb = open_db(paths)
    result = pdb.publish('ws', 1, [
        ('_default', 1, {'k': 'a1'}),
        ('instruments', 2, {'name': 'meter1'}),
    ])
    assert result.status == STATUS_COMMITTED
    assert result.version == 1
    assert pdb.version == 1

    assert values(pdb) == {
        1: {'k': 'a1'},
        2: {'k': 'b'},
        3: {'k': 'c'},
    }
    assert values(pdb, 'instruments')[2] == {'name': 'meter1'}
    pdb.close()


def test_missing_target_aborts_entire_batch(paths):
    pdb = open_db(paths)
    with pytest.raises(MissingTarget) as exc:
        pdb.publish('ws', 1, [
            ('_default', 99, {'k': 'x'}),
            ('_default', 2, {'k': 'b2'}),
        ])
    assert exc.value.table == '_default'
    assert exc.value.doc_id == 99
    # Nothing applied.
    assert values(pdb)[2] == {'k': 'b'}
    # No receipt, no version consumed.
    assert pdb.lookup('ws', 1).status == STATUS_UNCOMMITTED
    assert pdb.version == 0
    pdb.close()


def test_missing_table_is_missing_target(paths):
    pdb = open_db(paths)
    with pytest.raises(MissingTarget):
        pdb.publish('ws', 1, [('nope', 1, {'x': 1})])
    pdb.close()


def test_duplicate_target_aborts_batch(paths):
    pdb = open_db(paths)
    with pytest.raises(DuplicateTarget) as exc:
        pdb.publish('ws', 1, [
            ('_default', 1, {'k': 'x'}),
            ('_default', 1, {'k': 'y'}),
        ])
    assert exc.value.doc_id == 1
    assert values(pdb)[1] == {'k': 'a'}
    pdb.close()


def test_empty_batch_rejected(paths):
    pdb = open_db(paths)
    with pytest.raises(EmptyBatch):
        pdb.publish('ws', 1, [])
    pdb.close()


@pytest.mark.parametrize('bad_station', ['', None, 7, b'ws'])
def test_invalid_station(paths, bad_station):
    pdb = open_db(paths)
    with pytest.raises(InvalidRequest):
        pdb.lookup(bad_station, 1)
    with pytest.raises(InvalidRequest):
        pdb.acknowledge(bad_station, 1)
    pdb.close()


@pytest.mark.parametrize('bad_seq', [0, -1, 1.5, True, '1', None])
def test_invalid_sequence(paths, bad_seq):
    pdb = open_db(paths)
    with pytest.raises(InvalidRequest):
        pdb.lookup('ws', bad_seq)
    pdb.close()


def test_invalid_batch_items(paths):
    pdb = open_db(paths)
    with pytest.raises(InvalidRequest):
        pdb.publish('ws', 1, [('_default', 1)])  # not a triple
    with pytest.raises(InvalidRequest):
        pdb.publish('ws', 1, [('', 1, {})])  # empty table name
    with pytest.raises(InvalidRequest):
        pdb.publish('ws', 1, [('_default', 0, {})])  # bad doc id
    with pytest.raises(InvalidRequest):
        pdb.publish('ws', 1, [('_default', 1, object())])
    pdb.close()


def test_caller_mutating_input_does_not_change_stored_data(paths):
    pdb = open_db(paths)
    payload = {'k': 'a1', 'nested': {'x': [1, 2]}}
    pdb.publish('ws', 1, [('_default', 1, payload)])
    payload['nested']['x'].append(3)
    payload['k'] = 'mutated'
    assert values(pdb)[1] == {'k': 'a1', 'nested': {'x': [1, 2]}}
    pdb.close()


# ---------------------------------------------------------------------------
# Versions, independent station numbering and out-of-order delivery
# ---------------------------------------------------------------------------


def test_versions_are_library_wide_and_stations_independent(paths):
    pdb = open_db(paths)
    assert pdb.publish('A', 1, [('_default', 1, {'k': 'a1'})]).version == 1
    # Same sequence number at the other station is a different request.
    assert pdb.publish('B', 1, [('_default', 2, {'k': 'b1'})]).version == 2
    assert pdb.publish('A', 2, [('_default', 3, {'k': 'c1'})]).version == 3

    assert pdb.lookup('A', 1).version == 1
    assert pdb.lookup('B', 1).version == 2
    assert pdb.lookup('A', 2).version == 3
    pdb.close()


def test_out_of_order_arrival(paths):
    pdb = open_db(paths)
    pdb.publish('A', 5, [('_default', 1, {'k': 'a5'})])
    assert pdb.lookup('A', 4).status == STATUS_UNCOMMITTED
    pdb.publish('A', 4, [('_default', 2, {'k': 'b4'})])
    assert pdb.lookup('A', 4).status == STATUS_COMMITTED
    assert values(pdb)[1] == {'k': 'a5'}
    assert values(pdb)[2] == {'k': 'b4'}
    pdb.close()


# ---------------------------------------------------------------------------
# Idempotency and conflicts
# ---------------------------------------------------------------------------


def test_identical_retry_returns_original_version_and_keeps_data(paths):
    pdb = open_db(paths)
    items = [
        ('_default', 1, {'k': 'a1'}),
        ('instruments', 1, {'name': 'scope1'}),
    ]
    first = pdb.publish('A', 1, items)
    # Move on so a naive re-apply would visibly change state.
    pdb.publish('A', 2, [('_default', 1, {'k': 'a2'})])

    retry = pdb.publish('A', 1, items)
    assert retry.status == STATUS_COMMITTED
    assert retry.version == first.version
    assert values(pdb)[1] == {'k': 'a2'}  # unchanged by retry
    pdb.close()


def test_retry_with_reordered_keys_and_dicts_matches(paths):
    pdb = open_db(paths)
    pdb.publish('A', 1, [('_default', 1, {'x': 1, 'y': [1, 2]})])
    # Semantically identical JSON, different textual/dict ordering.
    retry = pdb.publish('A', 1, [('_default', 1, {'y': [1, 2], 'x': 1})])
    assert retry.status == STATUS_COMMITTED
    assert retry.version == 1
    pdb.close()


def test_conflicting_retry_raises_and_keeps_data(paths):
    pdb = open_db(paths)
    pdb.publish('A', 1, [('_default', 1, {'k': 'a1'})])
    pdb.publish('A', 2, [('_default', 1, {'k': 'a2'})])
    with pytest.raises(PublishConflict) as exc:
        pdb.publish('A', 1, [('_default', 1, {'k': 'DIFFERENT'})])
    assert exc.value.version == 1
    assert values(pdb)[1] == {'k': 'a2'}
    assert pdb.version == 2
    pdb.close()


# ---------------------------------------------------------------------------
# Acknowledgment semantics
# ---------------------------------------------------------------------------


def test_acknowledgment_watermark_and_lookups(paths):
    pdb = open_db(paths)
    pdb.publish('A', 1, [('_default', 1, {'k': 'a1'})])
    pdb.publish('A', 3, [('_default', 2, {'k': 'b3'})])

    ack = pdb.acknowledge('A', 3)
    assert ack.watermark == 3
    # Idempotent / non-increasing re-send.
    assert pdb.acknowledge('A', 3).watermark == 3
    assert pdb.acknowledge('A', 1).watermark == 3
    # Watermark only moves forward.
    assert pdb.acknowledge('A', 10).watermark == 10

    # Committed and never-arrived numbers below the bound are acked.
    assert pdb.lookup('A', 1).status == STATUS_ACKED
    assert pdb.lookup('A', 2).status == STATUS_ACKED
    assert pdb.lookup('A', 3).status == STATUS_ACKED
    assert pdb.lookup('A', 11).status == STATUS_UNCOMMITTED
    pdb.close()


def test_acknowledgment_is_per_station(paths):
    pdb = open_db(paths)
    pdb.publish('A', 1, [('_default', 1, {'k': 'a1'})])
    pdb.publish('B', 1, [('_default', 2, {'k': 'b1'})])
    pdb.acknowledge('A', 5)

    assert pdb.lookup('A', 1).status == STATUS_ACKED
    assert pdb.lookup('B', 1).status == STATUS_COMMITTED
    assert pdb.lookup('B', 1).version == 2
    pdb.close()


def test_request_for_acked_sequence_returns_acked_without_changing_data(paths):
    pdb = open_db(paths)
    pdb.publish('A', 1, [('_default', 1, {'k': 'a1'})])
    pdb.acknowledge('A', 2)

    # Same content and even different content are swallowed as acked.
    result = pdb.publish('A', 1, [('_default', 1, {'k': 'a1'})])
    assert result.status == STATUS_ACKED
    assert result.version is None
    result = pdb.publish('A', 2, [('_default', 1, {'k': 'OVERWRITE'})])
    assert result.status == STATUS_ACKED
    assert values(pdb)[1] == {'k': 'a1'}
    assert pdb.version == 1
    pdb.close()


def test_interleaved_publish_and_acknowledge_linearize(paths, tmp_path):
    # Order 1: publish first, then acknowledging the same number.
    pdb = open_db(paths)
    pdb.publish('A', 1, [('_default', 1, {'k': 'a1'})])
    pdb.acknowledge('A', 1)
    assert pdb.lookup('A', 1).status == STATUS_ACKED
    assert pdb.publish('A', 1, [('_default', 1, {'k': 'a1'})]).status \
        == STATUS_ACKED
    pdb.close()

    # Order 2 (fresh journal): acknowledge first, then the request arrives.
    base2 = tmp_path / 'base2.json'
    seed_database(str(base2))
    pdb = PublishDB(str(tmp_path / 'j2.log'), source_json=str(base2))
    pdb.acknowledge('A', 1)
    result = pdb.publish('A', 1, [('_default', 1, {'k': 'a1'})])
    assert result.status == STATUS_ACKED
    assert pdb.version == 0  # nothing applied
    assert values(pdb)[1] == {'k': 'a'}
    pdb.close()


# ---------------------------------------------------------------------------
# Snapshots
# ---------------------------------------------------------------------------


def test_snapshots_are_isolated_point_in_time_views(paths):
    pdb = open_db(paths)
    pdb.publish('A', 1, [('_default', 1, {'k': 'v1'})])
    snap1 = pdb.snapshot()

    pdb.publish('A', 2, [('_default', 1, {'k': 'v2'})])
    snap2 = pdb.snapshot()

    pdb.publish('A', 3, [('_default', 1, {'k': 'v3'})])

    assert snap1.table('_default').get(doc_id=1) == {'k': 'v1'}
    assert snap2.table('_default').get(doc_id=1) == {'k': 'v2'}
    # Ordinary TinyDB table queries work on snapshots.
    hits = snap2.table('_default').search(where('k') == 'v2')
    assert [doc.doc_id for doc in hits] == [1]
    # Both snapshots remain usable simultaneously while publishing goes on.
    assert snap1.tables() == snap2.tables()
    snap1.close()
    snap2.close()
    pdb.close()


def test_snapshot_deepcopies_data(paths):
    pdb = open_db(paths)
    snap = pdb.snapshot()
    doc = snap.table('_default').get(doc_id=1)
    doc['k'] = 'tampered'
    snap.close()
    assert values(pdb)[1] == {'k': 'a'}
    pdb.close()


# ---------------------------------------------------------------------------
# Compaction
# ---------------------------------------------------------------------------


def test_compaction_reclaims_space_and_preserves_everything(paths):
    pdb = open_db(paths)
    for seq in range(1, 11):
        pdb.publish('A', seq, [('_default', 1, {'k': f'v{seq}'})])
    pdb.publish('B', 1, [('_default', 2, {'k': 'b1'})])
    pdb.acknowledge('A', 10)  # all A receipts can be dropped
    journal = paths[1]

    snap_old = pdb.snapshot()
    before = os.path.getsize(journal)
    pdb.compact()
    after = os.path.getsize(journal)
    assert after < before

    # Open snapshots keep working across compaction.
    assert snap_old.table('_default').get(doc_id=1) == {'k': 'v10'}
    snap_old.close()

    # Acknowledged receipts gone (watermark retained), unacked retained.
    assert pdb.lookup('A', 1).status == STATUS_ACKED
    assert pdb.lookup('B', 1).status == STATUS_COMMITTED
    assert pdb.lookup('B', 1).version == 11
    # Data intact.
    assert values(pdb)[1] == {'k': 'v10'}
    assert values(pdb)[2] == {'k': 'b1'}

    # Publishing continues on the compacted journal.
    result = pdb.publish('B', 2, [('_default', 3, {'k': 'c2'})])
    assert result.version == 12
    pdb.close()

    # Reopen: checkpoint + later records replay correctly.
    reopened = open_db(paths)
    assert reopened.version == 12
    assert values(reopened)[3] == {'k': 'c2'}
    assert reopened.lookup('B', 1).version == 11
    assert reopened.lookup('A', 10).status == STATUS_ACKED
    # Retry semantics still work after compaction + reopen.
    assert reopened.publish(
        'B', 1, [('_default', 2, {'k': 'b1'})]
    ).version == 11
    with pytest.raises(PublishConflict):
        reopened.publish('B', 1, [('_default', 2, {'k': 'other'})])
    reopened.close()


def test_compaction_with_snapshots_open_while_publishing(paths):
    pdb = open_db(paths)
    pdb.publish('A', 1, [('_default', 1, {'k': 's1'})])
    snap1 = pdb.snapshot()
    pdb.publish('A', 2, [('_default', 1, {'k': 's2'})])
    snap2 = pdb.snapshot()

    pdb.compact()  # both snapshots still open

    result = pdb.publish('A', 3, [('_default', 1, {'k': 's3'})])
    assert result.version == 3
    assert snap1.table('_default').get(doc_id=1) == {'k': 's1'}
    assert snap2.table('_default').get(doc_id=1) == {'k': 's2'}
    assert values(pdb)[1] == {'k': 's3'}
    snap1.close()
    snap2.close()
    pdb.close()


def test_stale_compaction_temp_is_cleaned_up(paths):
    pdb = open_db(paths)
    pdb.publish('A', 1, [('_default', 1, {'k': 'v1'})])
    journal_dir = os.path.dirname(paths[1])
    stale = os.path.join(
        journal_dir, f'{os.path.basename(paths[1])}.1234.compact.tmp'
    )
    with open(stale, 'wb') as handle:
        handle.write(b'partial checkpoint garbage')
    pdb.close()

    reopened = open_db(paths)
    assert not os.path.exists(stale)
    assert reopened.version == 1
    reopened.close()


# ---------------------------------------------------------------------------
# Crash recovery: torn / corrupted journal tails
# ---------------------------------------------------------------------------


def _truncate_journal(journal: str, remove_bytes: int):
    size = os.path.getsize(journal)
    with open(journal, 'r+b') as handle:
        handle.truncate(size - remove_bytes)


def test_torn_tail_is_discarded_and_database_keeps_working(paths):
    pdb = open_db(paths)
    for seq in range(1, 6):
        pdb.publish('A', seq, [('_default', 1, {'k': f'v{seq}'})])
    pdb.acknowledge('A', 2)
    pdb.close()

    size = os.path.getsize(paths[1])
    # Cut at many offsets: every partial frame at the tail must be dropped
    # atomically and the surviving prefix must stay self-consistent.
    for cut in range(1, min(40, size)):
        _truncate_journal(paths[1], cut)
        reopened = open_db(paths)
        snap = reopened.snapshot()
        current = snap.table('_default').get(doc_id=1)
        snap.close()
        if current == {'k': 'a'}:
            assert reopened.version == 0
        else:
            assert reopened.version == int(current['k'][1:])
        # The repaired journal accepts new durable writes and reopens fine.
        reopened.publish('A', 100, [('_default', 2, {'k': 'repair'})])
        reopened.close()
        again = open_db(paths)
        assert values(again)[2] == {'k': 'repair'}
        again.close()
        # Rebuild the full journal for the next cut by recreating history.
        os.unlink(paths[1])
        rebuilt = open_db(paths)
        for seq in range(1, 6):
            rebuilt.publish('A', seq, [('_default', 1, {'k': f'v{seq}'})])
        rebuilt.acknowledge('A', 2)
        rebuilt.close()

    final = open_db(paths)
    assert values(final)[1] == {'k': 'v5'}
    final.compact()
    final.close()


def test_confirmed_operations_survive_torn_last_write(paths):
    pdb = open_db(paths)
    pdb.publish('A', 1, [('_default', 1, {'k': 'v1'})])
    pdb.publish('A', 2, [('_default', 2, {'k': 'v2'})])
    pdb.acknowledge('A', 1)
    pdb.close()

    # Append a structurally valid publish frame, then tear off its tail at
    # several points. The confirmed publishes/ack must always survive.
    full_size = os.path.getsize(paths[1])
    pdb = open_db(paths)
    pdb.publish('A', 3, [('_default', 3, {'k': 'v3'})])
    pdb.close()
    torn_size = os.path.getsize(paths[1])
    frame_len = torn_size - full_size

    for cut in (1, 2, 5, frame_len // 2, frame_len - 1):
        with open(paths[1], 'r+b') as handle:
            handle.truncate(torn_size - cut)
        reopened = open_db(paths)
        assert reopened.version == 2
        assert values(reopened)[1] == {'k': 'v1'}
        assert values(reopened)[2] == {'k': 'v2'}
        # Doc 3 was the target of the torn publish and must stay original.
        assert values(reopened)[3] == {'k': 'c'}
        assert reopened.lookup('A', 1).status == STATUS_ACKED
        assert reopened.lookup('A', 3).status == STATUS_UNCOMMITTED
        reopened.close()


def test_torn_acknowledgment_is_either_kept_or_dropped_whole(paths):
    pdb = open_db(paths)
    pdb.publish('A', 1, [('_default', 1, {'k': 'v1'})])
    pdb.close()

    good_size = os.path.getsize(paths[1])
    pdb = open_db(paths)
    pdb.acknowledge('A', 1)
    pdb.close()
    ack_size = os.path.getsize(paths[1])
    ack_frame_len = ack_size - good_size

    # Tear the ack frame at every possible offset.
    for cut in range(1, ack_frame_len + 1):
        with open(paths[1], 'r+b') as handle:
            handle.truncate(ack_size - cut)
        reopened = open_db(paths)
        # The publish always survives; the ack is either fully there or not.
        assert reopened.version == 1
        assert values(reopened)[1] == {'k': 'v1'}
        status = reopened.lookup('A', 1).status
        assert status in {STATUS_COMMITTED, STATUS_ACKED}
        if status == STATUS_COMMITTED:
            assert reopened.lookup('A', 1).version == 1
        # Data/receipt consistency: a retry still behaves correctly.
        retry = reopened.publish('A', 1, [('_default', 1, {'k': 'v1'})])
        assert retry.status in {STATUS_COMMITTED, STATUS_ACKED}
        assert values(reopened)[1] == {'k': 'v1'}
        reopened.close()
        # Rebuild the full ack frame for the next cut.
        rebuild = open_db(paths)
        rebuild.acknowledge('A', 1)
        rebuild.close()


def test_empty_database_full_lifecycle_and_reopen(tmp_path):
    journal = tmp_path / 'empty.log'
    pdb = PublishDB(str(journal))
    pdb.compact()  # checkpoint of an empty database
    pdb.close()
    pdb = PublishDB(str(journal))
    assert pdb.snapshot().tables() == set()
    pdb.acknowledge('A', 3)
    assert pdb.lookup('A', 2).status == STATUS_ACKED
    pdb.compact()
    pdb.close()
    reopened = PublishDB(str(journal))
    assert reopened.lookup('A', 2).status == STATUS_ACKED
    assert reopened.lookup('A', 4).status == STATUS_UNCOMMITTED
    reopened.close()


def test_corrupt_checksum_stops_replay_at_that_frame(paths):
    pdb = open_db(paths)
    pdb.publish('A', 1, [('_default', 1, {'k': 'v1'})])
    pdb.publish('A', 2, [('_default', 2, {'k': 'v2'})])
    pdb.close()

    journal = paths[1]
    size = os.path.getsize(journal)
    with open(journal, 'r+b') as handle:
        handle.seek(size - 5)  # inside the last frame's CRC
        handle.write(b'\xff\xff')

    reopened = open_db(paths)
    # Last record rejected atomically; earlier state stays consistent.
    assert reopened.version == 1
    assert values(reopened)[1] == {'k': 'v1'}
    assert reopened.lookup('A', 2).status == STATUS_UNCOMMITTED
    reopened.close()


def test_bad_magic_raises(paths):
    pdb = open_db(paths)
    pdb.publish('A', 1, [('_default', 1, {'k': 'v1'})])
    pdb.close()
    with open(paths[1], 'r+b') as handle:
        handle.seek(0)
        handle.write(b'X')
    with pytest.raises(JournalCorrupted):
        open_db(paths)


def test_torn_checkpoint_temp_leaves_live_journal_intact(paths):
    pdb = open_db(paths)
    pdb.publish('A', 1, [('_default', 1, {'k': 'v1'})])
    pdb.close()

    # Simulate a crash while writing the checkpoint temp file.
    journal = paths[1]
    tmp = f'{journal}.{os.getpid()}.compact.tmp'
    with open(tmp, 'wb') as handle:
        handle.write(b'TDBJNL1\n' + b'partial-data-page')
    reopened = open_db(paths)  # must clean temp and replay the old journal
    assert not os.path.exists(tmp)
    assert reopened.version == 1
    assert values(reopened)[1] == {'k': 'v1'}
    reopened.compact()  # a later successful compaction still works
    reopened.close()


def test_repeated_compaction_and_reopen(paths):
    pdb = open_db(paths)
    for round_no in range(3):
        for seq in range(1, 5):
            pdb.publish(
                f'A{round_no}',
                seq,
                [('_default', 1, {'k': f'r{round_no}s{seq}'})],
            )
        pdb.compact()
        pdb.close()
        pdb = open_db(paths)
    assert values(pdb)[1] == {'k': 'r2s4'}
    pdb.close()


# ---------------------------------------------------------------------------
# Concurrency: interleaved publishers, acknowledgers, snapshots, compaction
# ---------------------------------------------------------------------------


def test_concurrent_workers_keep_invariants(paths):
    pdb = open_db(paths)
    errors = []

    def publisher(station):
        try:
            for seq in range(1, 51):
                pdb.publish(
                    station,
                    seq,
                    [('_default', 1, {'k': f'{station}-{seq}'})],
                )
        except Exception as exc:  # pragma: no cover - failure signal
            errors.append(exc)

    def acker(station):
        try:
            for upper in range(10, 51, 10):
                pdb.acknowledge(station, upper)
        except Exception as exc:  # pragma: no cover - failure signal
            errors.append(exc)

    def compactor():
        try:
            for _ in range(5):
                pdb.compact()
        except Exception as exc:  # pragma: no cover - failure signal
            errors.append(exc)

    def snapshotter():
        try:
            for _ in range(20):
                snap = pdb.snapshot()
                # Every snapshot must show a fully committed, readable view.
                assert snap.table('_default').get(doc_id=1) is not None
                snap.close()
        except Exception as exc:  # pragma: no cover - failure signal
            errors.append(exc)

    threads = [
        threading.Thread(target=publisher, args=('A',)),
        threading.Thread(target=publisher, args=('B',)),
        threading.Thread(target=acker, args=('A',)),
        threading.Thread(target=acker, args=('B',)),
        threading.Thread(target=compactor),
        threading.Thread(target=snapshotter),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert not errors
    pdb.close()

    reopened = open_db(paths)
    # Every station sequence either committed (with a unique version) or
    # got acknowledged; the data always matches some committed request.
    versions = set()
    for station in ('A', 'B'):
        for seq in range(1, 51):
            outcome = reopened.lookup(station, seq)
            assert outcome.status in {STATUS_COMMITTED, STATUS_ACKED}
            if outcome.status == STATUS_COMMITTED:
                assert outcome.version not in versions
                versions.add(outcome.version)
    assert values(reopened)[1]['k'] in {
        f'{station}-{seq}'
        for station in ('A', 'B')
        for seq in range(1, 51)
    }
    reopened.close()


def test_json_round_trip_complex_values(paths):
    pdb = open_db(paths)
    payload = {
        'null': None,
        'bool': True,
        'num': 3.14,
        'text': 'héllo',
        'nested': {'a': [1, {'b': 2}]},
    }
    pdb.publish('A', 1, [('_default', 1, payload)])
    pdb.compact()
    pdb.close()
    reopened = open_db(paths)
    assert values(reopened)[1] == payload
    reopened.close()


def test_journal_contains_no_full_database_rewrite_on_publish(tmp_path):
    # A publish must append a small record, not rewrite the whole database.
    base = tmp_path / 'base.json'
    db = TinyDB(str(base), storage=JSONStorage)
    db.insert({'blob': 'x' * 4096})
    db.close()
    journal = tmp_path / 'j.log'
    pdb = PublishDB(str(journal), source_json=str(base))
    pdb.publish('A', 1, [('_default', 1, {'blob': 'y' * 32})])
    pdb.close()
    # Record: magic + frame header/crc + tiny JSON payload, far below 4 KiB.
    assert os.path.getsize(str(journal)) < 1024
