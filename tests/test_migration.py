"""
Tests for the online site migration layer (tinydb.migration).

These cover the East->West consolidation scenario from the specification:
identical table/doc/workstation/seq keys stay isolated per station, the
source keeps accepting writes during transfer, the cutover preserves every
receipt/ack/version and supports the existing idempotency/conflict semantics
on the replica, and a replica reopens as an independent PublishDB.
"""

from __future__ import annotations

import json
import os
import threading
import time

import pytest

from tinydb import (
    PublishDB,
    PublishConflict,
    WriteFenced,
    STATUS_ACKED,
    STATUS_COMMITTED,
    STATUS_UNCOMMITTED,
)
from tinydb.migration import (
    CutoverResult,
    HttpMigrationSource,
    LocalMigrationSource,
    MigrationError,
    MigrationJob,
    MigrationReport,
    MigrationSessionRegistry,
    MigrationTransportError,
    RateLimiter,
    UnknownMigrationSession,
    online_migrate,
    parse_bandwidth,
)


# ---------------------------------------------------------------------------
# Helpers / fixtures
# ---------------------------------------------------------------------------


def seed_station(path: str, *, site_tag: str, ack_42: bool = False) -> PublishDB:
    """Create a station library shaped like the field East/West libraries."""
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    base = path + '.base.json'
    with open(base, 'w', encoding='utf-8') as handle:
        json.dump({
            'instruments': {
                '17': {'name': f'{site_tag}-scope-17', 'tag': site_tag},
                '18': {'name': f'{site_tag}-meter-18'},
            },
            '_default': {
                '1': {'k': f'{site_tag}-seed'},
            },
        }, handle)
    pdb = PublishDB(path, source_json=base)
    # Both stations have workstation bench-1 with request number 42.
    result = pdb.publish('bench-1', 42, [
        ('instruments', 17, {'name': f'{site_tag}-scope-42', 'rev': 42}),
    ])
    assert result.version == 1
    if ack_42:
        pdb.acknowledge('bench-1', 42)
    # An unacknowledged request used for retry/conflict checks after move.
    pdb.publish('bench-1', 9001, [
        ('instruments', 18, {'probe': 'original', 'site': site_tag}),
    ])
    # Another workstation with its own numbering.
    pdb.publish('bench-2', 7, [
        ('_default', 1, {'k': f'{site_tag}-bench2'}),
    ])
    return pdb


def wait_until(predicate, timeout: float = 5.0, interval: float = 0.01) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


# ---------------------------------------------------------------------------
# Bandwidth helper
# ---------------------------------------------------------------------------


@pytest.mark.parametrize('value,expected', [
    ('4MiB/s', 4 * 1024 ** 2),
    ('4 MB/s', 4 * 1000 ** 2),
    ('512k', 512 * 1000),
    ('4M', 4 * 1000 ** 2),
    (4_194_304, 4_194_304.0),
    (None, None),
    ('', None),
])
def test_parse_bandwidth(value, expected):
    assert parse_bandwidth(value) == expected


def test_rate_limiter_paces_with_fake_clock():
    clock = [0.0]
    slept = []

    def fake_sleep(seconds: float) -> None:
        slept.append(seconds)
        clock[0] += seconds  # the "sleep" advances the fake clock

    limiter = RateLimiter(
        100.0, burst=100, clock=lambda: clock[0], sleep=fake_sleep,
    )
    limiter.acquire(100)  # full initial bucket
    limiter.acquire(100)   # no credit: needs one second at 100 B/s
    assert slept and abs(slept[-1] - 1.0) < 1e-9
    # After the simulated wait the second acquisition is satisfied.
    assert clock[0] >= 1.0


def test_rate_limiter_pace_real_time():
    limiter = RateLimiter(1024 * 1024, burst=64 * 1024)
    start = time.monotonic()
    limiter.pace(b'x' * (256 * 1024), chunk_size=64 * 1024)
    elapsed = time.monotonic() - start
    # 256 KiB at 1 MiB/s with a 64 KiB initial burst -> ~0.1875 s minimum.
    assert elapsed >= 0.15


# ---------------------------------------------------------------------------
# Basic one-shot migration
# ---------------------------------------------------------------------------


def test_online_migration_copies_everything_and_continues_numbering(tmp_path):
    east_path = str(tmp_path / 'east' / 'pub.log')
    target_path = str(tmp_path / 'west' / 'sites' / 'east' / 'pub.log')
    east = seed_station(east_path, site_tag='east', ack_42=True)
    target = PublishDB(target_path)

    report = online_migrate(east, target, site_id='east')

    assert report.status == 'completed'
    assert report.verified is True
    assert report.bootstrap_version == east.version == 3
    assert report.source_final_version == 3
    assert report.target_final_version == 3
    assert report.state_digest == east.state_digest()
    assert isinstance(report.to_json(), str)
    assert report.ack_watermarks == {'bench-1': 42}

    # Already-signed number stays acked on the replica.
    assert target.lookup('bench-1', 42).status == STATUS_ACKED
    # Unacked requests keep their original committed versions.
    assert target.lookup('bench-1', 9001) == (STATUS_COMMITTED, 2)
    assert target.lookup('bench-2', 7) == (STATUS_COMMITTED, 3)
    assert target.lookup('bench-1', 5000).status == STATUS_UNCOMMITTED

    # Table names / doc ids / values preserved exactly.
    snap = target.snapshot()
    try:
        assert set(snap.tables()) == {'instruments', '_default'}
        assert snap.table('instruments').get(doc_id=17) == {
            'name': 'east-scope-42', 'rev': 42,
        }
        assert snap.table('instruments').get(doc_id=18) == {
            'probe': 'original', 'site': 'east',
        }
        assert snap.table('_default').get(doc_id=1) == {
            'k': 'east-bench2',
        }
    finally:
        snap.close()

    # Idempotent retry returns the original version; conflicting retry raises
    # with the original version and leaves data untouched.
    retry = target.publish('bench-1', 9001, [
        ('instruments', 18, {'probe': 'original', 'site': 'east'}),
    ])
    assert retry.status == STATUS_COMMITTED
    assert retry.version == 2
    with pytest.raises(PublishConflict) as exc:
        target.publish('bench-1', 9001, [
            ('instruments', 18, {'probe': 'DIFFERENT'}),
        ])
    assert exc.value.version == 2
    assert target.version == 3  # no new version consumed
    doc = target.snapshot().table('instruments').get(doc_id=18)
    assert doc == {'probe': 'original', 'site': 'east'}

    # The replica continues the station's own version sequence.
    new_result = target.publish('bench-1', 9002, [
        ('instruments', 17, {'name': 'east-after-move'}),
    ])
    assert new_result.version == 4
    assert target.version == 4

    # The source is fenced by the cutover barrier.
    with pytest.raises(WriteFenced):
        east.publish('bench-1', 9002, [('instruments', 17, {})])
    # Reads/lookups on the frozen source still work.
    assert east.lookup('bench-1', 42).status == STATUS_ACKED

    east.close()
    target.close()

    # The West replica is independently durable: reopen without the source
    # JSON and everything (including the post-move publish) survives.
    reopened = PublishDB(target_path)
    assert reopened.version == 4
    assert reopened.lookup('bench-1', 42).status == STATUS_ACKED
    assert reopened.lookup('bench-1', 9001).version == 2
    assert reopened.lookup('bench-1', 9002).version == 4
    snap = reopened.snapshot()
    assert snap.table('instruments').get(doc_id=17) == {
        'name': 'east-after-move',
    }
    snap.close()
    reopened.close()


def test_migration_keeps_up_with_continuous_load_and_crosses_cutover(tmp_path):
    east = seed_station(str(tmp_path / 'east.log'), site_tag='E', ack_42=True)
    target = PublishDB(str(tmp_path / 'replica.log'))
    source = LocalMigrationSource(east, 'east')
    job = MigrationJob(source, target, site_id='east', poll_wait=0.005)
    job.start()
    assert job.wait_bootstrap(10)

    errors: list[Exception] = []
    success_times: list[float] = []
    committed_seqs: list[int] = []
    times_lock = threading.Lock()
    stop = threading.Event()
    seq_state = {'seq': 43}

    def publisher() -> None:
        while not stop.is_set():
            seq = seq_state['seq']
            seq_state['seq'] += 1
            items = [
                ('instruments', 17, {'seq': seq, 'coeff': 'a' * 2048}),
                ('instruments', 18, {'seq': seq, 'tag': 'b' * 1024}),
            ]
            try:
                east.publish('bench-1', seq, items)
                with times_lock:
                    success_times.append(time.monotonic())
                    committed_seqs.append(seq)
            except WriteFenced:
                # Cutover reached: the load would be re-routed in the field.
                return
            except Exception as exc:  # pragma: no cover - failure signal
                errors.append(exc)
                return
            # ~5 publishes per second.
            time.sleep(0.2)

    worker = threading.Thread(target=publisher)
    worker.start()
    time.sleep(0.6)  # traffic before/during bootstrap catch-up

    report = job.cutover()
    stop.set()
    worker.join(timeout=5)
    assert not errors
    assert report.verified

    # Every request the source committed before the barrier is replicated with
    # its original per-station version and contiguous history.
    final_version = east.version
    assert target.version == final_version
    load_seqs = list(committed_seqs)
    assert load_seqs == list(range(43, 43 + len(load_seqs)))
    versions = []
    for seq in load_seqs:
        outcome = target.lookup('bench-1', seq)
        assert outcome.status == STATUS_COMMITTED, seq
        versions.append(outcome.version)  # type: ignore[arg-type]
    # Seed publishes occupied versions 1..3 (42, 9001, bench-2/7); load seqs
    # are sent in order and therefore receive contiguous versions 4..N.
    assert versions == list(range(4, 4 + len(load_seqs)))
    assert len(set(versions)) == len(versions)

    # The last batch's content is the current committed document state.
    last_seq = load_seqs[-1]
    snap = target.snapshot()
    try:
        assert snap.table('instruments').get(doc_id=17) == {
            'seq': last_seq, 'coeff': 'a' * 2048,
        }
        assert snap.table('instruments').get(doc_id=18) == {
            'seq': last_seq, 'tag': 'b' * 1024,
        }
    finally:
        snap.close()

    # Cadence: the source never stalled for two seconds while migrating.
    if len(success_times) >= 2:
        gaps = [
            b - a for a, b in zip(success_times, success_times[1:])
        ]
        assert max(gaps) < 2.0

    east.close()
    target.close()


def test_migration_session_registry_lifecycle(tmp_path):
    with pytest.raises(UnknownMigrationSession):
        MigrationSessionRegistry().poll('nope', 0)
    base = tmp_path / 'base.json'
    base.write_text(json.dumps({'t': {'1': {'v': 1}}}))
    pdb = PublishDB(str(tmp_path / 'j.log'), source_json=str(base))
    reg = MigrationSessionRegistry()
    session = reg.begin('east', pdb)
    assert session.cursor == pdb.event_seq == 0
    pdb.publish('ws', 1, [('t', 1, {'v': 2})])
    batch, cursor = reg.poll(session.session_id, session.cursor, wait=0.01)
    assert len(batch) == 1 and batch[0]['e'] == cursor == 1
    result = reg.cutover(session.session_id, cursor)
    assert isinstance(result, CutoverResult)
    assert result.fenced is True
    with pytest.raises(WriteFenced):
        pdb.publish('ws', 2, [('t', 1, {'v': 3})])
    reg.close(session.session_id)
    with pytest.raises(UnknownMigrationSession):
        reg.get(session.session_id)
    pdb.close()


def test_job_retries_transport_errors_and_then_completes(tmp_path):
    east = seed_station(str(tmp_path / 'east.log'), site_tag='E')
    target = PublishDB(str(tmp_path / 'replica.log'))

    class FlakySource(LocalMigrationSource):
        def __init__(self, pdb):
            super().__init__(pdb, 'east')
            self.fail_polls = 3
            self.poll_calls = 0

        def poll(self, session_id, after, wait=0.0):
            self.poll_calls += 1
            if self.fail_polls > 0:
                self.fail_polls -= 1
                raise MigrationTransportError('simulated link reset')
            return super().poll(session_id, after, wait)

    source = FlakySource(east)
    job = MigrationJob(source, target, site_id='east', poll_wait=0.005)
    job.start()
    assert job.wait_bootstrap(10)
    # Let the catch-up loop hit the injected transient failures and retry.
    time.sleep(0.6)
    report = job.cutover()
    assert report.verified
    assert source.poll_calls > 3
    assert target.state_digest() == east.state_digest()
    east.close()
    target.close()


def test_migration_preserves_pagination_tasks_and_credentials(tmp_path):
    base = tmp_path / 'base.json'
    docs = {
        str(i): {'calibration_seq': i % 5, 'coefficients': 'c' * 64}
        for i in range(1, 21)
    }
    base.write_text(json.dumps({'instruments': docs}))
    east = PublishDB(str(tmp_path / 'east.log'), source_json=str(base))
    task = east.open_page_task(
        'instruments', 'calibration_seq', 0, 10_000_000, page_size=5
    )
    # Publish after opening the pinned task, creating rollback boundaries.
    east.publish('bench-1', 1, [
        ('instruments', 1, {'calibration_seq': 99, 'coefficients': 'NEW'}),
    ])

    target = PublishDB(str(tmp_path / 'replica.log'))
    report = online_migrate(east, target, site_id='east')
    assert report.verified

    # The signed credential and task secret survive the checkpoint transfer.
    page0 = target.read_page(task.credential)
    assert page0.task_id == task.task_id
    assert page0.version == task.version
    # Pages are ordered by (calibration_seq, numeric doc_id), not doc_id alone.
    keys = [
        (d.document['calibration_seq'], d.doc_id)
        for d in page0.documents
    ]
    assert keys == sorted(keys)
    assert [d.doc_id for d in page0.documents] == [5, 10, 15, 20, 1]
    # Pinned view still shows the pre-publish value for doc 1.
    doc1 = next(d for d in page0.documents if d.doc_id == 1)
    assert doc1.document == {'calibration_seq': 1, 'coefficients': 'c' * 64}
    east.close()
    target.close()

    reopened = PublishDB(str(tmp_path / 'replica.log'))
    page = reopened.read_page(task.credential)
    assert [d.doc_id for d in page.documents] == [5, 10, 15, 20, 1]
    reopened.close()


def test_migration_refuses_nonempty_target(tmp_path):
    east = seed_station(str(tmp_path / 'east.log'), site_tag='E')
    base = tmp_path / 't-base.json'
    base.write_text(json.dumps({'t': {'1': {'v': 1}}}))
    nonempty = PublishDB(str(tmp_path / 'nonempty.log'), source_json=str(base))
    source = LocalMigrationSource(east)
    job = MigrationJob(source, nonempty)
    job.start()
    # Bootstrap install must fail; the job records failure.
    assert job.wait_bootstrap(10) is False or job.phase == 'failed'
    with pytest.raises(MigrationError):
        job.cutover()
    nonempty.close()
    east.close()


def test_migration_survives_source_compaction_during_replication(tmp_path):
    east = seed_station(str(tmp_path / 'east.log'), site_tag='E', ack_42=True)
    target = PublishDB(str(tmp_path / 'replica.log'))
    source = LocalMigrationSource(east, 'east')
    job = MigrationJob(source, target, site_id='east', poll_wait=0.005)
    job.start()
    assert job.wait_bootstrap(10)

    stop = threading.Event()
    errors: list[Exception] = []

    def churn() -> None:
        seq = 2000
        try:
            while not stop.is_set():
                east.publish('bench-9', seq, [
                    ('instruments', 17, {'seq': seq, 'blob': 'z' * 512}),
                ])
                seq += 1
                if seq % 7 == 0:
                    east.compact()  # source compaction mid-migration
                time.sleep(0.005)
        except WriteFenced:
            return
        except Exception as exc:  # pragma: no cover - failure signal
            errors.append(exc)

    worker = threading.Thread(target=churn)
    worker.start()
    time.sleep(0.8)
    report = job.cutover()
    stop.set()
    worker.join(timeout=5)
    assert not errors
    assert report.verified
    assert target.state_digest() == east.state_digest()
    # The replica journal is a valid standalone database after the streaming
    # replication (its own checkpoint + event frames).
    target.close()
    east.close()
    reopened = PublishDB(str(tmp_path / 'replica.log'))
    assert reopened.version == report.target_final_version
    assert reopened.state_digest() == report.state_digest
    reopened.close()


def test_cancel_stops_job_and_releases_session(tmp_path):
    east = seed_station(str(tmp_path / 'east.log'), site_tag='E')
    target = PublishDB(str(tmp_path / 'target.log'))
    source = LocalMigrationSource(east)
    job = MigrationJob(source, target, poll_wait=0.01)
    job.start()
    assert job.wait_bootstrap(10)
    job.cancel()
    assert job.phase == 'cancelled'
    # Source remains usable and unfenced after cancel.
    result = east.publish('bench-1', 5000, [('instruments', 17, {'x': 1})])
    assert result.version == east.version
    east.close()
    target.close()


def test_http_source_against_inprocess_server(tmp_path):
    from http.server import ThreadingHTTPServer
    from tinydb.service import _PublishHandler  # type: ignore

    east = seed_station(str(tmp_path / 'east.log'), site_tag='E', ack_42=True)
    hub = PublishHubLike(east)
    registry = MigrationSessionRegistry()

    class Server(ThreadingHTTPServer):
        daemon_threads = True
        allow_reuse_address = True

    server = Server(('127.0.0.1', 0), _PublishHandler)
    server.hub = hub  # type: ignore[attr-defined]
    server.source_registry = registry  # type: ignore[attr-defined]
    server.manager = None  # type: ignore[attr-defined]
    server.config = None  # type: ignore[attr-defined]
    server.logger = None  # type: ignore[attr-defined]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        url = f'http://127.0.0.1:{server.server_address[1]}'
        source = HttpMigrationSource(url, site_id='east', timeout=10)
        bootstrap = source.begin()
        assert bootstrap.cursor == east.event_seq
        assert bootstrap.checkpoint['v'] == east.version
        target = PublishDB(str(tmp_path / 'http-replica.log'))
        job = MigrationJob(source, target, site_id='east', poll_wait=0.01)
        job.start()
        assert job.wait_bootstrap(10)
        report = job.cutover()
        assert report.verified
        assert target.lookup('bench-1', 42).status == STATUS_ACKED
        source.close(bootstrap.session_id)
    finally:
        server.shutdown()
        server.server_close()
        east.close()


class PublishHubLike:
    """Minimal hub stand-in exposing ``get`` for the HTTP handler."""

    def __init__(self, pdb: PublishDB) -> None:
        self._pdb = pdb

    def get(self, site_id: str) -> PublishDB:
        assert site_id == 'east'
        return self._pdb
