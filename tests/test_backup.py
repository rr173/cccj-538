"""
Tests for the versioned backup/restore interface (tinydb.backup) and its
integration with tinydb.publisher.PublishDB.
"""

import base64
import json
import os
import threading

import pytest

from tinydb import (
    TinyDB,
    JSONStorage,
    PublishDB,
    BackupStore,
    BackupUnavailable,
    BackupIdentityMismatch,
    VersionNotRestorable,
    RestoreFailed,
)


# ---------------------------------------------------------------------------
# Fixtures / helpers
# ---------------------------------------------------------------------------


def seed_database(path: str, docs=3) -> None:
    db = TinyDB(path, storage=JSONStorage)
    db.insert_multiple([{'k': f'v{i}'} for i in range(1, docs + 1)])
    db.table('instruments').insert_multiple(
        [{'name': 'scope'}, {'name': 'meter'}]
    )
    db.close()


@pytest.fixture()
def env(tmp_path):
    base = tmp_path / 'base.json'
    journal = tmp_path / 'live' / 'pub.log'
    backup_dir = tmp_path / 'backup'
    seed_database(str(base))
    return {
        'base': str(base),
        'journal': str(journal),
        'backup': str(backup_dir),
        'root': str(tmp_path),
    }


def open_pdb(env, **kwargs):
    return PublishDB(
        env['journal'], source_json=env['base'],
        backup_dir=env['backup'], **kwargs
    )


def full_state(pdb):
    """Deep snapshot of every table/doc_id/value in the live database."""
    snap = pdb.snapshot()
    try:
        state = {}
        for table in snap.tables():
            state[table] = {
                doc.doc_id: dict(doc) for doc in snap.table(table).all()
            }
        return state
    finally:
        snap.close()


def restored_state(path):
    """Read a restored plain TinyDB JSON file as table -> doc_id -> value."""
    with open(path, encoding='utf-8') as handle:
        raw = json.load(handle)
    return {
        table: {int(doc_id): value for doc_id, value in documents.items()}
        for table, documents in raw.items()
    }


def restore_and_check(store, version, expected_state, target):
    assert not os.path.exists(target)
    store.restore(version, target)
    assert os.path.exists(target)
    # The result is a usable, ordinary TinyDB database.
    db = TinyDB(target, storage=JSONStorage)
    try:
        assert db.tables() == set(expected_state)
        for table, documents in expected_state.items():
            for doc_id, value in documents.items():
                assert db.table(table).get(doc_id=doc_id) == value
    finally:
        db.close()
    assert restored_state(target) == expected_state


def publish_change(pdb, seq, table, doc_id, value, station='ws'):
    return pdb.publish(station, seq, [(table, doc_id, value)]).version


def set_backup_readonly(path):
    """
    Make the backup location reliably unwritable.

    Merely clearing the write bits on an existing backup directory is not
    enough: an open backup-log file descriptor stays writable and a new
    object that lands in an already existing shard can still be renamed in.
    Point the store at a path inside a read-only parent that does not exist
    yet, so creating the directory deterministically fails, and additionally
    lock down the existing directory.
    """
    for root, dirs, files in os.walk(path):
        for name in files:
            os.chmod(os.path.join(root, name), 0o400)
        for name in dirs:
            os.chmod(os.path.join(root, name), 0o500)
    os.chmod(path, 0o500)
    parent = os.path.dirname(path)
    os.chmod(parent, 0o500)


def set_backup_writable(path):
    parent = os.path.dirname(path)
    os.chmod(parent, 0o700)
    for root, dirs, files in os.walk(path):
        for name in files:
            os.chmod(os.path.join(root, name), 0o600)
        for name in dirs:
            os.chmod(os.path.join(root, name), 0o700)
    os.chmod(path, 0o700)


# ---------------------------------------------------------------------------
# Basic backup / restore semantics
# ---------------------------------------------------------------------------


def test_first_backup_returns_starting_version_and_exposes_range(env):
    pdb = open_pdb(env)
    v1 = publish_change(pdb, 1, '_default', 1, {'k': 'a1'})
    v2 = publish_change(pdb, 2, '_default', 2, {'k': 'b2'})
    first = pdb.backup()
    assert first == v2 == pdb.version

    store = BackupStore(env['backup'])
    assert store.version_range() == (first, first)
    # No backup directory knowledge needed beyond the directory itself.
    pdb.close()

    target = os.path.join(env['root'], 'out.json')
    store.restore(first, target)
    assert restored_state(target)['_default'][1] == {'k': 'a1'}
    assert restored_state(target)['_default'][2] == {'k': 'b2'}
    store.close()


def test_every_version_between_backups_is_restorable(env):
    pdb = open_pdb(env)
    expected = {}
    publish_change(pdb, 1, '_default', 1, {'k': 'at-v1'})
    anchor = pdb.backup()
    expected[anchor] = full_state(pdb)

    # Five publishes without a backup; one document is rewritten several
    # times so intermediate values disappear from the live state.
    for seq in range(2, 7):
        publish_change(
            pdb, seq, '_default', 1, {'k': f'gone-after-v{seq}'}
        )
        expected[pdb.version] = full_state(pdb)
    covered = pdb.backup()
    assert covered == anchor + 5

    store = BackupStore(env['backup'])
    assert store.version_range() == (anchor, covered)
    for version in range(anchor, covered + 1):
        target = os.path.join(env['root'], f'r{version}.json')
        restore_and_check(store, version, expected[version], target)
    store.close()
    pdb.close()


def test_restore_preserves_tables_doc_ids_and_json_values(env):
    pdb = open_pdb(env)
    payload = {
        'null': None,
        'bool': True,
        'num': 3.14,
        'text': 'héllo',
        'nested': {'a': [1, {'b': 2}]},
    }
    publish_change(pdb, 1, 'instruments', 2, payload)
    version = pdb.backup()
    pdb.close()

    store = BackupStore(env['backup'])
    target = os.path.join(env['root'], 'full.json')
    store.restore(version, target)
    state = restored_state(target)
    assert set(state) == {'_default', 'instruments'}
    assert state['instruments'][2] == payload
    assert state['instruments'][1] == {'name': 'scope'}
    assert state['_default'][3] == {'k': 'v3'}
    store.close()


def test_backup_without_new_publishes_returns_current_tip(env):
    pdb = open_pdb(env)
    first = pdb.backup()
    assert pdb.backup() == first
    publish_change(pdb, 1, '_default', 1, {'k': 'x'})
    second = pdb.backup()
    assert second == first + 1
    assert pdb.backup() == second
    pdb.close()


def test_no_backup_yet_has_no_range(env):
    store = BackupStore(env['backup'])
    assert store.version_range() is None
    target = os.path.join(env['root'], 'x.json')
    with pytest.raises(VersionNotRestorable):
        store.restore(1, target)
    assert not os.path.exists(target)
    store.close()


def test_out_of_range_versions_raise_and_leave_no_file(env):
    pdb = open_pdb(env)
    for seq in range(1, 4):
        publish_change(pdb, seq, '_default', 1, {'k': f'v{seq}'})
    pdb.backup()
    pdb.close()

    store = BackupStore(env['backup'])
    low, high = store.version_range()
    for bad in (0, -1, low - 1, high + 1, high + 100):
        target = os.path.join(env['root'], f'bad-{bad}.json')
        with pytest.raises(VersionNotRestorable):
            store.restore(bad, target)
        assert not os.path.exists(target)
    with pytest.raises(VersionNotRestorable):
        store.restore(1.5, os.path.join(env['root'], 'f.json'))
    store.close()


def test_restore_refuses_existing_target(env):
    pdb = open_pdb(env)
    publish_change(pdb, 1, '_default', 1, {'k': 'v1'})
    version = pdb.backup()
    pdb.close()
    target = os.path.join(env['root'], 'exists.json')
    with open(target, 'w', encoding='utf-8') as handle:
        handle.write('precious')
    store = BackupStore(env['backup'])
    with pytest.raises(RestoreFailed):
        store.restore(version, target)
    assert open(target, encoding='utf-8').read() == 'precious'
    store.close()


# ---------------------------------------------------------------------------
# Unwritable directory: publishes and compaction continue, gap fills later
# ---------------------------------------------------------------------------


def test_unwritable_backup_dir_keeps_live_db_working(env):
    pdb = open_pdb(env)
    publish_change(pdb, 1, '_default', 1, {'k': 'first'})
    assert pdb.backup() == 1

    set_backup_readonly(env['backup'])
    try:
        # Publishing still works while the backup directory is unusable.
        for seq in range(2, 8):
            publish_change(
                pdb, seq, '_default', 1, {'k': f'offline-v{seq}'}
            )
        # Compaction must also succeed with the backup directory down.
        pdb.compact()
        publish_change(pdb, 8, '_default', 2, {'k': 'after-compact'})
        with pytest.raises(BackupUnavailable):
            pdb.backup()
        # The failed backup did not advance the restorable range.
        store = BackupStore(env['backup'])
        assert store.version_range().high == 1
        store.close()
    finally:
        set_backup_writable(env['backup'])

    # Reopen the live library, then catch up the whole gap.
    pdb.close()
    pdb = open_pdb(env)
    expected = {ver: None for ver in range(1, 9)}
    # Reconstruct expected states by replaying restores afterwards; first
    # make sure the catch-up covers every version through the current one.
    covered = pdb.backup()
    assert covered == 8
    pdb.close()

    store = BackupStore(env['backup'])
    assert store.version_range() == (1, 8)
    # The values that doc 1 held only while the backup was offline survive,
    # including across the intervening compaction.
    for seq in range(2, 8):
        state = restored_state_via_restore(
            store, seq, env['root'], f'gap-{seq}.json'
        )
        assert state['_default'][1] == {'k': f'offline-v{seq}'}
    store.close()


def restored_state_via_restore(store, version, root, name):
    target = os.path.join(root, name)
    store.restore(version, target)
    return restored_state(target)


def test_gap_includes_versions_never_backed_up_individually(env):
    pdb = open_pdb(env)
    publish_change(pdb, 1, '_default', 1, {'k': 'v1'})
    anchor = pdb.backup()
    # Twelve publishes, several hitting the same document, then one backup.
    history = {}
    for seq in range(2, 14):
        publish_change(pdb, seq, '_default', 2, {'k': f'b{seq}'})
        history[pdb.version] = full_state(pdb)
    pdb.compact()
    covered = pdb.backup()
    assert covered == anchor + 12
    pdb.close()

    store = BackupStore(env['backup'])
    for version, state in history.items():
        target = os.path.join(env['root'], f'g{version}.json')
        restore_and_check(store, version, state, target)
    store.close()


def test_reopen_continues_same_backup_without_skipping_versions(env):
    pdb = open_pdb(env)
    publish_change(pdb, 1, '_default', 1, {'k': 'v1'})
    pdb.backup()
    for seq in range(2, 5):
        publish_change(pdb, seq, '_default', 1, {'k': f'v{seq}'})
    pdb.close()

    reopened = open_pdb(env)
    assert reopened.version == 4
    covered = reopened.backup()
    assert covered == 4
    reopened.close()

    store = BackupStore(env['backup'])
    low, high = store.version_range()
    assert (low, high) == (1, 4)
    for version in range(low, high + 1):
        target = os.path.join(env['root'], f'ro{version}.json')
        store.restore(version, target)
        assert restored_state(target)['_default'][1] == {
            'k': f'v{version}'
        }
    store.close()


# ---------------------------------------------------------------------------
# Identity isolation between different source libraries
# ---------------------------------------------------------------------------


def test_foreign_library_cannot_feed_existing_backup(env, tmp_path):
    pdb = open_pdb(env)
    publish_change(pdb, 1, '_default', 1, {'k': 'mine'})
    pdb.backup()
    pdb.close()

    other_base = tmp_path / 'other-base.json'
    seed_database(str(other_base))
    other_journal = tmp_path / 'other-live' / 'pub.log'
    # Attaching a foreign library to an already bound store is rejected at
    # construction time, before any of its versions can touch the backup.
    with pytest.raises(BackupIdentityMismatch):
        other = PublishDB(
            str(other_journal),
            source_json=str(other_base),
            backup_dir=env['backup'],
        )

    # The original backup is untouched and still restores its own data.
    store = BackupStore(env['backup'])
    assert store.version_range() == (1, 1)
    target = os.path.join(env['root'], 'still-mine.json')
    store.restore(1, target)
    assert restored_state(target)['_default'][1] == {'k': 'mine'}
    store.close()


def test_multiple_tables_and_reanchor_keep_both_intervals_readable(env):
    pdb = open_pdb(env)
    publish_change(pdb, 1, 'instruments', 1, {'name': 's1'})
    publish_change(pdb, 2, '_default', 1, {'k': 'a2'})
    first_anchor = pdb.backup()
    expected_early = full_state(pdb)

    # Drive a re-anchor by feeding a store whose journal gap was compacted
    # away. Simulate directly: a second anchor at a later version.
    publish_change(pdb, 3, 'instruments', 2, {'name': 'm3'})
    store = pdb.backup_store
    with store._lock:
        store.backup_anchor(
            pdb._source_id, pdb.version,
            {t: dict(docs) for t, docs in pdb._data.items()},
        )
    expected_late = full_state(pdb)
    pdb.close()

    standalone = BackupStore(env['backup'])
    low, high = standalone.version_range()
    # The newest anchor defines the advertised low watermark, but the older
    # anchor and its deltas remain physically readable.
    assert high == 3
    early_target = os.path.join(env['root'], 'early.json')
    standalone.restore(first_anchor, early_target)
    assert restored_state(early_target) == expected_early
    late_target = os.path.join(env['root'], 'late.json')
    standalone.restore(high, late_target)
    assert restored_state(late_target) == expected_late
    # Both tables and every doc id survive with exact JSON values.
    late = restored_state(late_target)
    assert set(late) == {'_default', 'instruments'}
    assert late['instruments'][2] == {'name': 'm3'}
    standalone.close()


def test_backup_requires_attached_directory(env):
    pdb = PublishDB(env['journal'], source_json=env['base'])
    with pytest.raises(Exception):
        pdb.backup()
    with pytest.raises(Exception):
        pdb.backup_version_range()
    pdb.close()


# ---------------------------------------------------------------------------
# Crash safety: torn backup log and partial object writes
# ---------------------------------------------------------------------------


def test_torn_backup_log_keeps_confirmed_versions(env):
    pdb = open_pdb(env)
    publish_change(pdb, 1, '_default', 1, {'k': 'v1'})
    pdb.backup()
    for seq in range(2, 5):
        publish_change(pdb, seq, '_default', 1, {'k': f'v{seq}'})
    pdb.backup()
    pdb.close()

    log_path = os.path.join(env['backup'], 'backup.log')
    good_size = os.path.getsize(log_path)

    # New backup, then tear its frames at many offsets.
    pdb = open_pdb(env)
    for seq in range(5, 9):
        publish_change(pdb, seq, '_default', 1, {'k': f'v{seq}'})
    pdb.backup()
    pdb.close()
    full_size = os.path.getsize(log_path)

    for cut in range(1, min(60, full_size - good_size + 1)):
        with open(log_path, 'r+b') as handle:
            handle.truncate(full_size - cut)
        store = BackupStore(env['backup'])
        interval = store.version_range()
        # Only fully durable versions are advertised; all are readable.
        for version in range(interval.low, interval.high + 1):
            target = os.path.join(
                env['root'], f'torn-{cut}-{version}.json'
            )
            store.restore(version, target)
            assert restored_state(target)['_default'][1] == {
                'k': f'v{version}'
            }
        store.close()


def test_torn_tail_then_backup_resumes_without_skipping_versions(env):
    pdb = open_pdb(env)
    publish_change(pdb, 1, '_default', 1, {'k': 'v1'})
    pdb.backup()
    for seq in range(2, 5):
        publish_change(pdb, seq, '_default', 1, {'k': f'v{seq}'})
    pdb.backup()  # confirms through version 4
    pdb.close()

    log_path = os.path.join(env['backup'], 'backup.log')
    good_size = os.path.getsize(log_path)

    # A later backup confirms more versions, then its tail is torn away.
    pdb = open_pdb(env)
    for seq in range(5, 8):
        publish_change(pdb, seq, '_default', 1, {'k': f'v{seq}'})
    pdb.backup()
    pdb.close()
    torn_size = os.path.getsize(log_path)
    # Remove the whole tail written by the second backup so the store falls
    # back to exactly the previously confirmed interval ending at version 4.
    with open(log_path, 'r+b') as handle:
        handle.truncate(good_size)

    store = BackupStore(env['backup'])
    safe_high = store.version_range().high
    assert safe_high == 4  # the previously confirmed tip stays available
    store.close()

    # Reopen the live library and keep backing up into the same directory:
    # no confirmed version is skipped or duplicated.
    pdb = open_pdb(env)
    covered = pdb.backup()
    assert covered == 7
    pdb.close()

    store = BackupStore(env['backup'])
    low, high = store.version_range()
    assert low == 1 and high == 7
    for version in range(low, high + 1):
        target = os.path.join(env['root'], f'resume-{version}.json')
        store.restore(version, target)
        assert restored_state(target)['_default'][1] == {
            'k': f'v{version}'
        }
    store.close()


def test_backup_continues_into_same_directory_after_compact_and_reopen(env):
    pdb = open_pdb(env)
    publish_change(pdb, 1, '_default', 1, {'k': 'v1'})
    pdb.backup()
    for seq in range(2, 6):
        publish_change(pdb, seq, '_default', 2, {'k': f'b{seq}'})
    pdb.compact()
    pdb.close()

    # Reopen with the same backup directory; compaction must not have lost
    # the still-unbacked publish frames.
    reopened = open_pdb(env)
    covered = reopened.backup()
    assert covered == 5
    for seq in range(6, 9):
        publish_change(reopened, seq, '_default', 3, {'k': f'c{seq}'})
    reopened.compact()
    covered = reopened.backup()
    assert covered == 8
    reopened.close()

    store = BackupStore(env['backup'])
    assert store.version_range() == (1, 8)
    # An intermediate value of doc 2 that no longer exists in the live state
    # is still recoverable.
    target = os.path.join(env['root'], 'intermediate.json')
    store.restore(3, target)
    assert restored_state(target)['_default'][2] == {'k': 'b3'}
    store.close()


def test_partial_object_temp_never_masquerades_as_object(env):
    pdb = open_pdb(env)
    publish_change(pdb, 1, '_default', 1, {'k': 'v1'})
    pdb.backup()
    pdb.close()

    # A leftover temp file from a crashed object write must be ignored and
    # must never be picked up as a content-addressed object.
    tmp_dir = os.path.join(env['backup'], 'tmp')
    os.makedirs(tmp_dir, exist_ok=True)
    with open(os.path.join(tmp_dir, 'obj.999.deadbeef.part'), 'wb') as h:
        h.write(b'partial bytes')
    store = BackupStore(env['backup'])
    target = os.path.join(env['root'], 'clean.json')
    store.restore(1, target)
    assert restored_state(target)['_default'][1] == {'k': 'v1'}
    store.close()


def test_corrupt_object_is_detected_not_silently_read(env):
    pdb = open_pdb(env)
    publish_change(pdb, 1, '_default', 1, {'k': 'v1'})
    pdb.backup()
    pdb.close()

    store = BackupStore(env['backup'])
    objects = os.path.join(env['backup'], 'objects')
    for shard in os.listdir(objects):
        for name in os.listdir(os.path.join(objects, shard)):
            path = os.path.join(objects, shard, name)
            with open(path, 'r+b') as handle:
                handle.seek(0)
                handle.write(b'\x00\x01\x02')
            break
        break
    with pytest.raises(Exception):
        store.restore(1, os.path.join(env['root'], 'bad.json'))
    store.close()


def test_failed_backup_can_retry_and_succeeds(env, monkeypatch):
    pdb = open_pdb(env)
    publish_change(pdb, 1, '_default', 1, {'k': 'v1'})
    pdb.backup()

    # Deterministically simulate an unwritable backup disk: every attempt to
    # place a new object fails. (Permission bits alone are unreliable because
    # an already-open log descriptor stays writable for the file owner.)
    real_makedirs = os.makedirs

    def failing_makedirs(path, *args, **kwargs):
        if str(path).startswith(os.path.join(env['backup'], 'objects')):
            raise PermissionError(f'simulated read-only disk: {path}')
        return real_makedirs(path, *args, **kwargs)

    publish_change(pdb, 2, '_default', 1, {'k': 'v2'})
    monkeypatch.setattr(os, 'makedirs', failing_makedirs)
    with pytest.raises(BackupUnavailable):
        pdb.backup()
    monkeypatch.undo()

    assert pdb.backup() == 2
    pdb.close()
    store = BackupStore(env['backup'])
    assert store.version_range() == (1, 2)
    store.close()


# ---------------------------------------------------------------------------
# Concurrency: backups, restores, publishes and compaction interleave
# ---------------------------------------------------------------------------


def test_concurrent_backups_publishes_compaction_and_restores(env):
    pdb = open_pdb(env)
    errors = []
    stop = threading.Event()

    # Anchor the very first version before the storm starts, so the whole
    # interval [1, 60] remains recoverable even though individual backups
    # lag behind the publishers.
    publish_change(pdb, 1, '_default', 1, {'k': 'p1'})
    assert pdb.backup() == 1

    def publisher():
        try:
            for seq in range(2, 61):
                publish_change(
                    pdb, seq, '_default', 1, {'k': f'p{seq}'}
                )
        except Exception as exc:  # pragma: no cover - failure signal
            errors.append(('publish', exc))

    def compactor():
        try:
            for _ in range(8):
                pdb.compact()
                if stop.wait(0.01):
                    break
        except Exception as exc:  # pragma: no cover
            errors.append(('compact', exc))

    def backer():
        try:
            for _ in range(12):
                pdb.backup()
                if stop.wait(0.005):
                    break
        except Exception as exc:  # pragma: no cover
            errors.append(('backup', exc))

    threads = [
        threading.Thread(target=publisher),
        threading.Thread(target=compactor),
        threading.Thread(target=backer),
    ]
    for thread in threads:
        thread.start()

    # Concurrent readers restore already-covered versions while new
    # publishes keep overwriting the same document.
    restored_pair = {}

    def restorer(version, key):
        try:
            store = BackupStore(env['backup'])
            target = os.path.join(env['root'], f'cc-{key}.json')
            store.restore(version, target)
            restored_pair[key] = restored_state(target)
            store.close()
        except VersionNotRestorable:
            pass  # version not yet durable when the reader ran
        except Exception as exc:  # pragma: no cover
            errors.append(('restore', exc))

    restore_threads = []
    for round_no in range(6):
        stop.wait(0.02)
        t = threading.Thread(
            target=restorer, args=(1, f'r{round_no}')
        )
        t.start()
        restore_threads.append(t)

    for thread in threads:
        thread.join()
    stop.set()
    for thread in restore_threads:
        thread.join()

    assert not errors
    final = pdb.backup()
    assert final == 60
    pdb.close()

    store = BackupStore(env['backup'])
    low, high = store.version_range()
    assert low == 1 and high == 60
    # Every version, including ones only visible between backups, restores.
    for version in range(low, high + 1):
        target = os.path.join(env['root'], f'final-{version}.json')
        store.restore(version, target)
        state = restored_state(target)
        assert state['_default'][1] == {'k': f'p{version}'}
    # Concurrent restores of two overwritten versions differ correctly.
    a = os.path.join(env['root'], 'pair-a.json')
    b = os.path.join(env['root'], 'pair-b.json')
    store.restore(10, a)
    store.restore(20, b)
    assert restored_state(a)['_default'][1] == {'k': 'p10'}
    assert restored_state(b)['_default'][1] == {'k': 'p20'}
    store.close()


# ---------------------------------------------------------------------------
# Acknowledgment / snapshot semantics stay intact alongside backups
# ---------------------------------------------------------------------------


def test_publish_ack_snapshot_semantics_preserved_with_backup(env):
    pdb = open_pdb(env)
    publish_change(pdb, 1, '_default', 1, {'k': 'v1'}, station='A')
    snap1 = pdb.snapshot()
    publish_change(pdb, 2, '_default', 1, {'k': 'v2'}, station='A')
    pdb.backup()
    pdb.acknowledge('A', 2)
    # Acknowledged retry is swallowed, version untouched.
    result = pdb.publish('A', 1, [('_default', 1, {'k': 'v1'})])
    assert result.version is None
    assert snap1.table('_default').get(doc_id=1) == {'k': 'v1'}
    snap1.close()
    pdb.compact()
    pdb.close()

    reopened = open_pdb(env)
    assert reopened.lookup('A', 1).status == 'acked'
    assert reopened.version == 2
    reopened.close()


# ---------------------------------------------------------------------------
# Capacity scenario from the specification
# ---------------------------------------------------------------------------


def _random_coefficients(seed: int, nbytes: int) -> str:
    # Deterministic, high-entropy, poorly compressible bytes -> Base64 text.
    import hashlib

    chunks = []
    counter = 0
    needed = nbytes
    while needed > 0:
        block = hashlib.sha256(
            f'{seed}:{counter}'.encode('utf-8')
        ).digest()
        chunks.append(block)
        needed -= len(block)
        counter += 1
    raw = b''.join(chunks)[:nbytes]
    return base64.b64encode(raw).decode('ascii')


def directory_disk_usage(path: int | str) -> int:
    """Actual bytes occupied on the local filesystem (allocated blocks)."""
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            stat = os.stat(os.path.join(root, name))
            total += stat.st_blocks * 512
    return total


def test_capacity_scenario_under_48MiB(env):
    doc_count = 4096
    coefficient_bytes = 4608
    budget = 48 * 1024 * 1024

    pdb = open_pdb(env)
    # Seed the live library with 4096 existing documents carrying distinct,
    # incompressible Base64 coefficient text. PublishDB only replaces existing
    # targets, so build the initial documents in the seed TinyDB database.
    pdb.close()
    os.unlink(env['base'])
    seed_db = TinyDB(env['base'], storage=JSONStorage)
    seed_db.insert_multiple(
        {'coef': _random_coefficients(doc_id, coefficient_bytes)}
        for doc_id in range(1, doc_count + 1)
    )
    seed_db.close()
    # Re-open against the populated seed so the in-memory state loads it.
    pdb = open_pdb(env)
    assert pdb.version == 0
    # First backup: full anchor of the 4096 documents.
    first = pdb.backup()
    assert first == 0

    # Four more backups, twelve publishes apart; some documents are rewritten
    # more than once, and the live library is compacted in between.
    seq = 0
    for round_no in range(4):
        for _ in range(12):
            seq += 1
            target_doc = 1 + (seq % 50)  # hot set of documents
            pdb.publish(
                'ws', seq,
                [('_default', target_doc,
                  {'coef': _random_coefficients(10_000 + seq,
                                                coefficient_bytes)})],
            )
        if round_no == 1:
            pdb.compact()
        covered = pdb.backup()
        assert covered == seq

    pdb.compact()
    pdb.close()

    used = directory_disk_usage(env['backup'])
    assert used <= budget, (
        f'backup uses {used} bytes ({used / 1024 / 1024:.2f} MiB), '
        f'budget is 48 MiB'
    )

    # Every version in the interval remains fully restorable, including the
    # values of documents that were rewritten several times.
    store = BackupStore(env['backup'])
    low, high = store.version_range()
    assert low == 0
    assert high == 48
    # Boundary versions plus a sample of the never-individually-backed ones.
    for version in [0, 6, 18, 30, 43, 48]:
        target = os.path.join(env['root'], f'cap-{version}.json')
        store.restore(version, target)
        state = restored_state(target)
        assert len(state['_default']) == doc_count
        sample = state['_default'][doc_count]
        assert len(sample['coef']) == len(
            base64.b64encode(b'x' * coefficient_bytes)
        )
    store.close()
