"""
Representative online-migration scenario / acceptance verification.

This script reproduces the field scenario from the migration specification:

* East and West backends are independent PublishDB libraries with their own
  data directories (here modelled by two hubs / two journals; ``--mode http``
  additionally spawns real ``tinydb.service`` subprocesses).
* The East library starts with about 24 MiB of hard-to-compress instrument
  documents (2048 x 12 KiB of SHA-256-chain text).
* The backend-to-backend link is capped at 4 MiB/s by a token-bucket limiter
  on the migration transfer (in HTTP mode the cap is applied while reading
  the source HTTP response).
* Two client groups continuously submit valid batches at ~5 publishes/s per
  station from before migration start until after the old East library is
  stopped and the access configuration is reloaded.  Every batch replaces two
  documents of at most 4 KiB each.
* The migration runs online: East keeps accepting writes during the bulk
  transfer and tail replication; the cutover barrier fences East, replicates
  the final tail and verifies a state digest; then the old East endpoint is
  stopped and the client route table is atomically reloaded onto the shared
  West entry.
* Every legal request must succeed; a per-station gap of two seconds without
  a successful publish counts as an interruption.
* Afterwards the West backend serves both stations with every original
  receipt/ack/version, the retry/conflict semantics hold on the migrated
  station, identical keys stay isolated, and the journals reopen
  independently.

Run:  python3 -I -B benchmark_migration.py            # in-process throttled
      python3 -I -B benchmark_migration.py --mode http # real subprocesses
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Optional

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from tinydb import (  # noqa: E402
    PublishDB,
    PublishConflict,
    PublishHub,
    WriteFenced,
    StationClient,
)
from tinydb.migration import (  # noqa: E402
    HttpMigrationSource,
    MigrationJob,
    RateLimiter,
    parse_bandwidth,
)

# ---------------------------------------------------------------------------
# Scenario constants (match the deployment statement)
# ---------------------------------------------------------------------------

DOC_COUNT = 2048
DOC_BYTES = 12 * 1024              # 2048 * 12 KiB = 24 MiB exactly
TARGET_RATE = 4 * 1024 * 1024      # 4 MiB/s backend link
LOAD_RATE = 5.0                    # publishes per second per station
BATCH_DOC_BYTES = 3500             # each replaced document <= 4 KiB
START_SEQ = 43                     # bench-1 already has request 42 seeded
WARMUP_SECONDS = 1.0
TAIL_SETTLE_SECONDS = 0.6
POST_RELOAD_SECONDS = 4.0
MAX_GAP_LIMIT = 2.0                # seconds without a successful publish
SWITCH_RETRY_DEADLINE = 30.0


# ---------------------------------------------------------------------------
# Deterministic high-entropy content
# ---------------------------------------------------------------------------


def incompressible(seed: int, length: int) -> str:
    """Deterministic high-entropy text of exactly ``length`` chars."""
    chunks: list[str] = []
    prefix = f'{seed:08d}-'.encode('ascii')
    counter = 0
    while sum(len(chunk) for chunk in chunks) < length:
        chunks.append(
            hashlib.sha256(prefix + counter.to_bytes(8, 'big')).hexdigest()
        )
        counter += 1
    return ''.join(chunks)[:length]


def batch_items(seq: int) -> list[list[Any]]:
    """Two document replacements, each under 4 KiB."""
    return [
        ['instruments', 17, {
            'seq': seq,
            'coefficients': incompressible(100_000 + seq, BATCH_DOC_BYTES),
        }],
        ['instruments', 18, {
            'seq': seq,
            'tag': incompressible(200_000 + seq, 1024),
        }],
    ]


# ---------------------------------------------------------------------------
# Route table (models the reloadable access configuration)
# ---------------------------------------------------------------------------


class ContainerStopped(RuntimeError):
    """Raised by the old East endpoint after its container is stopped."""


class StoppedEndpoint:
    def publish(self, site: str, workstation: str, seq: int, items: Any) -> Any:
        raise ContainerStopped(f'old {site} backend container is stopped')

    def lookup(self, site: str, workstation: str, seq: int) -> Any:
        raise ContainerStopped(f'old {site} backend container is stopped')


class RouteTable:
    """Atomically swappable station -> endpoint routing."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._routes: dict[str, Any] = {}
        self.config_path: Optional[str] = None

    def set(self, site: str, endpoint: Any) -> None:
        with self._lock:
            self._routes[site] = endpoint

    def resolve(self, site: str) -> Any:
        with self._lock:
            return self._routes[site]

    def write_config(self, path: str, mapping: dict[str, str]) -> None:
        self.config_path = path
        payload = {
            'version': 1,
            'routes': mapping,
            'updated_at': time.time(),
        }
        tmp = path + '.tmp'
        with open(tmp, 'w', encoding='utf-8') as handle:
            json.dump(payload, handle, indent=2, sort_keys=True)
        os.replace(tmp, path)


# ---------------------------------------------------------------------------
# Load generator + interruption watchdog
# ---------------------------------------------------------------------------


@dataclass
class StationLoad:
    site: str
    workstation: str = 'bench-1'
    interval: float = 1.0 / LOAD_RATE
    seqs: list[int] = field(default_factory=list)
    results: dict[int, Any] = field(default_factory=dict)
    success_times: list[float] = field(default_factory=list)
    last_success: float = 0.0
    errors: list[BaseException] = field(default_factory=list)
    retries: int = 0


class LoadRunner:
    def __init__(self, routes: RouteTable, stations: tuple[str, ...]) -> None:
        self.routes = routes
        self.loads = {site: StationLoad(site=site) for site in stations}
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self._watch_stop = threading.Event()
        self.violations: list[tuple[str, float]] = []
        self._watch_lock = threading.Lock()

    def start(self) -> None:
        for site in self.loads:
            load = self.loads[site]
            load.last_success = time.monotonic()
            thread = threading.Thread(
                target=self._worker, args=(load,), name=f'load-{site}',
                daemon=True,
            )
            thread.start()
            self._threads.append(thread)
        watchdog = threading.Thread(target=self._watchdog, name='gap-watch',
                                   daemon=True)
        watchdog.start()
        self._threads.append(watchdog)

    def stop(self) -> None:
        self._stop.set()
        self._watch_stop.set()
        for thread in self._threads:
            thread.join(timeout=10)

    def _record_success(self, load: StationLoad, seq: int, result: Any) -> None:
        now = time.monotonic()
        load.success_times.append(now)
        load.seqs.append(seq)
        load.results[seq] = result
        with self._watch_lock:
            load.last_success = now

    def _submit(self, load: StationLoad, seq: int, items: Any) -> Any:
        """Submit one request with idempotent failover across the switch."""
        deadline = time.monotonic() + SWITCH_RETRY_DEADLINE
        backoff = 0.01
        last_exc: Optional[BaseException] = None
        while time.monotonic() < deadline:
            endpoint = self.routes.resolve(load.site)
            try:
                return endpoint.publish(load.site, load.workstation, seq, items)
            except (WriteFenced, ContainerStopped, OSError) as exc:
                # Cutover fence / old container gone: the same idempotent
                # request is retried and the route table may already have
                # been reloaded to the shared West entry.
                last_exc = exc
                load.retries += 1
                time.sleep(min(backoff, 0.05))
                backoff = min(backoff * 1.5, 0.05)
            except PublishConflict:
                raise
            except Exception as exc:  # transport/client errors are retryable
                last_exc = exc
                load.retries += 1
                time.sleep(min(backoff, 0.05))
                backoff = min(backoff * 1.5, 0.05)
        assert last_exc is not None
        raise last_exc

    def _worker(self, load: StationLoad) -> None:
        seq = START_SEQ
        next_send = time.monotonic()
        while not self._stop.is_set():
            items = batch_items(seq)
            try:
                result = self._submit(load, seq, items)
                self._record_success(load, seq, result)
            except BaseException as exc:  # failure signal for the scenario
                load.errors.append(exc)
                return
            seq += 1
            next_send += load.interval
            delay = next_send - time.monotonic()
            if delay > 0:
                if self._stop.wait(delay):
                    return
            else:
                # Behind schedule (e.g. switch retry): resync cadence.
                next_send = time.monotonic()

    def _watchdog(self) -> None:
        while not self._watch_stop.wait(0.025):
            now = time.monotonic()
            with self._watch_lock:
                for site, load in self.loads.items():
                    gap = now - load.last_success
                    if gap >= MAX_GAP_LIMIT:
                        self.violations.append((site, round(gap, 3)))

    def max_gaps(self) -> dict[str, float]:
        result: dict[str, float] = {}
        for site, load in self.loads.items():
            times = load.success_times
            gaps = [b - a for a, b in zip(times, times[1:])]
            result[site] = max(gaps) if gaps else 0.0
        return result


# ---------------------------------------------------------------------------
# Seed data
# ---------------------------------------------------------------------------


def build_seed_workdir(workdir: str) -> dict[str, str]:
    os.makedirs(workdir, exist_ok=True)
    east_base = os.path.join(workdir, 'east-base.json')
    west_base = os.path.join(workdir, 'west-base.json')

    print(f'[seed] writing East corpus: {DOC_COUNT} docs x {DOC_BYTES} B '
          f'= {DOC_COUNT * DOC_BYTES / 2**20:.0f} MiB ...', flush=True)
    instruments = {}
    for doc_id in range(1, DOC_COUNT + 1):
        instruments[str(doc_id)] = {
            'instrument_id': doc_id,
            'coefficients': incompressible(1 + doc_id, DOC_BYTES),
        }
    with open(east_base, 'w', encoding='utf-8') as handle:
        json.dump({'instruments': instruments}, handle)
    east_base_size = os.path.getsize(east_base)
    print(f'[seed] east base JSON on disk: {east_base_size / 2**20:.2f} MiB',
          flush=True)

    with open(west_base, 'w', encoding='utf-8') as handle:
        json.dump({
            'instruments': {
                '17': {'instrument_id': 17, 'name': 'west-scope-17'},
                '18': {'instrument_id': 18, 'name': 'west-meter-18'},
            }
        }, handle)
    return {'east_base': east_base, 'west_base': west_base}


def seed_east_library(east_journal: str, east_base: str) -> PublishDB:
    east = PublishDB(east_journal, source_json=east_base)
    # The shared lore: bench-1 request 42 exists at both stations.  At East
    # it has already been signed (acknowledged) before relocation.
    east.publish('bench-1', 42, [
        ('instruments', 17, {'instrument_id': 17, 'rev': 'east-42'}),
    ])
    east.acknowledge('bench-1', 42)
    # An unacknowledged request whose retry/conflict behaviour must survive.
    east.publish('bench-1', 9001, [
        ('instruments', 18, {'probe': 'original-east'}),
    ])
    east.publish('bench-2', 7, [
        ('instruments', 19, {'bench': 'bench-2-east'}),
    ])
    return east


def seed_west_library(west_journal: str, west_base: str) -> PublishDB:
    west = PublishDB(west_journal, source_json=west_base)
    west.publish('bench-1', 42, [
        ('instruments', 17, {'instrument_id': 17, 'rev': 'west-42'}),
    ])
    return west


# ---------------------------------------------------------------------------
# Local (in-process, throttled) topology
# ---------------------------------------------------------------------------


def run_local(workdir: str, rate_bps: float) -> tuple[bool, dict[str, Any]]:
    paths = build_seed_workdir(workdir)
    east_dir = os.path.join(workdir, 'east-container')
    west_dir = os.path.join(workdir, 'west-container')
    os.makedirs(east_dir, exist_ok=True)
    os.makedirs(west_dir, exist_ok=True)
    east_journal = os.path.join(east_dir, 'pub.log')
    west_journal = os.path.join(west_dir, 'pub.log')
    east_replica_journal = os.path.join(west_dir, 'sites', 'east', 'pub.log')
    os.makedirs(os.path.dirname(east_replica_journal), exist_ok=True)

    east = seed_east_library(east_journal, paths['east_base'])
    west = seed_west_library(west_journal, paths['west_base'])
    east_hub = PublishHub({'east': east})
    west_hub = PublishHub({'west': west})

    routes = RouteTable()
    routes.set('east', east_hub)
    routes.set('west', west_hub)
    access_config = os.path.join(workdir, 'access-config.json')
    routes.write_config(access_config, {
        'east': f'file://{east_journal} (old east container)',
        'west': f'file://{west_journal} (west backend)',
    })

    runner = LoadRunner(routes, ('east', 'west'))
    runner.start()
    print(f'[load] two groups started at {LOAD_RATE:.0f} publish/s each',
          flush=True)
    time.sleep(WARMUP_SECONDS)

    # ---- Admin initiates the East relocation ---------------------------
    limiter = RateLimiter(rate_bps)
    target = PublishDB(east_replica_journal)
    source = LocalSourceShim(east, 'east')
    job = MigrationJob(source, target, site_id='east', limiter=limiter,
                       poll_wait=0.01)
    mig_started = time.monotonic()
    job.start()
    print(f'[migration] started; link cap {rate_bps / 2**20:.1f} MiB/s; '
          f'East continues serving writes', flush=True)

    if not job.wait_bootstrap(timeout=120):
        raise RuntimeError('migration bootstrap did not complete')
    print(f'[migration] bulk checkpoint transferred: '
          f'{job.bootstrap_bytes / 2**20:.2f} MiB in '
          f'{time.monotonic() - mig_started:.2f}s', flush=True)

    # Let the tail catch up under sustained load.
    settle_deadline = time.monotonic() + 10
    while time.monotonic() < settle_deadline:
        lag = east.event_seq - job.cursor
        if lag <= 2:
            break
        time.sleep(0.02)
    time.sleep(TAIL_SETTLE_SECONDS)

    # ---- Cutover barrier + report --------------------------------------
    report = job.cutover()
    cutover_at = time.monotonic()
    print(f'[migration] cutover verified: source v{report.source_final_version} '
          f'-> target v{report.target_final_version}, '
          f'{report.events_replayed} tail events, digest '
          f'{report.state_digest[:16]}', flush=True)
    report_path = os.path.join(workdir, 'migration-report.json')
    with open(report_path, 'w', encoding='utf-8') as handle:
        json.dump(report.to_dict(), handle, indent=2, sort_keys=True)

    # ---- Old East container stops immediately after the report ----------
    routes.set('east', StoppedEndpoint())
    try:
        east.close()
    except Exception:
        pass
    print('[cutover] old East container stopped', flush=True)

    # ---- Reload access configuration: both stations use West entry ------
    west_hub.add_site('east', target)
    routes.write_config(access_config, {
        'east': 'http://west-shared/api/v1/sites/east',
        'west': 'http://west-shared/api/v1/sites/west',
    })
    routes.set('east', west_hub)
    reload_at = time.monotonic()
    print('[reload] access configuration reloaded; East traffic now served '
          'by the West backend', flush=True)

    # ---- Traffic continues through and after the switch ----------------
    time.sleep(POST_RELOAD_SECONDS)
    runner.stop()
    mig_window = reload_at - mig_started
    print(f'[timing] migration start -> config reload: {mig_window:.2f}s '
          f'(cutover at +{cutover_at - mig_started:.2f}s)', flush=True)

    return verify_local(
        runner=runner, east=east, west=west, target=target,
        west_hub=west_hub, report=report, workdir=workdir,
        mig_window=mig_window, cutover_offset=cutover_at - mig_started,
        east_replica_journal=east_replica_journal,
        west_journal=west_journal,
    )


class LocalSourceShim:
    """Adapt a PublishDB to the MigrationSource protocol without a registry
    owned by the scenario (MigrationJob only needs begin/poll/cutover/close)."""

    def __init__(self, pdb: PublishDB, site_id: str) -> None:
        from tinydb.migration import LocalMigrationSource
        self._inner = LocalMigrationSource(pdb, site_id)
        self.site_id = site_id

    def begin(self):
        return self._inner.begin()

    def poll(self, session_id, after, wait=0.0):
        return self._inner.poll(session_id, after, wait)

    def cutover(self, session_id, after):
        return self._inner.cutover(session_id, after)

    def close(self, session_id=None):
        return self._inner.close(session_id)


def verify_local(
    *,
    runner: LoadRunner,
    east: PublishDB,
    west: PublishDB,
    target: PublishDB,
    west_hub: PublishHub,
    report: Any,
    workdir: str,
    mig_window: float,
    cutover_offset: float,
    east_replica_journal: str,
    west_journal: str,
) -> tuple[bool, dict[str, Any]]:
    failures: list[str] = []
    max_gaps = runner.max_gaps()
    print('\n================ scenario verification ================')
    for site, load in runner.loads.items():
        print(f'[{site}] completed publishes: {len(load.seqs)} '
              f'(retries {load.retries}, errors {len(load.errors)}), '
              f'max success gap {max_gaps[site]:.3f}s, '
              f'watchdog violations {len([v for v in runner.violations if v[0] == site])}')
        if load.errors:
            failures.append(f'{site}: load errors: {load.errors[:3]}')
        if max_gaps[site] >= MAX_GAP_LIMIT:
            failures.append(f'{site}: interruption gap {max_gaps[site]:.3f}s >= 2s')
        if any(s == site for s, _ in runner.violations):
            failures.append(f'{site}: watchdog reported a >=2s gap')

    if not report.verified:
        failures.append('migration report not verified')

    # ---- East history continuity on the West-hosted replica ------------
    east_load = runner.loads['east']
    east_seqs = east_load.seqs
    if east_seqs != list(range(START_SEQ, START_SEQ + len(east_seqs))):
        failures.append(f'east seqs not a contiguous prefix: '
                        f'{east_seqs[:5]}...{east_seqs[-5:]}')
    expected_east_versions = list(range(4, 4 + len(east_seqs)))  # seeds 1..3
    actual_east_versions = []
    for seq in east_seqs:
        outcome = west_hub.lookup('east', 'bench-1', seq)
        if outcome.status != 'committed':
            failures.append(f'east seq {seq} status {outcome.status}')
        actual_east_versions.append(outcome.version)
    if actual_east_versions != expected_east_versions:
        failures.append(
            f'east version chain mismatch: got {actual_east_versions[:3]}..'
            f'{actual_east_versions[-3:]} expected {expected_east_versions[:3]}..'
            f'{expected_east_versions[-3:]}'
        )
    if target.version != 3 + len(east_seqs):
        failures.append(
            f'east replica version {target.version} != '
            f'3 + {len(east_seqs)} = {3 + len(east_seqs)}'
        )

    # Lore semantics on the migrated station.
    if west_hub.lookup('east', 'bench-1', 42).status != 'acked':
        failures.append('east bench-1/42 should remain acked after migration')
    probe_retry = west_hub.publish('east', 'bench-1', 9001, [
        ('instruments', 18, {'probe': 'original-east'}),
    ])
    if probe_retry.version != 2 or probe_retry.status != 'committed':
        failures.append(f'east probe identical retry wrong: {probe_retry}')
    try:
        west_hub.publish('east', 'bench-1', 9001, [
            ('instruments', 18, {'probe': 'CONFLICT'}),
        ])
        failures.append('east probe conflicting retry did not raise')
    except PublishConflict as exc:
        if exc.version != 2:
            failures.append(f'east conflict version {exc.version} != 2')
    if west_hub.lookup('east', 'bench-2', 7).version != 3:
        failures.append('east bench-2/7 receipt version not preserved')

    # Final document state equals the last applied batch per station.
    if east_seqs:
        last = east_seqs[-1]
        docs = {d['doc_id']: d['document']
                for d in west_hub.read_documents('east', [
                    ('instruments', 17), ('instruments', 18)])}
        if docs[17] != batch_items(last)[0][2]:
            failures.append('east doc 17 final state mismatch')
        if docs[18] != batch_items(last)[1][2]:
            failures.append('east doc 18 final state mismatch')

    # ---- West station independent and continuous ------------------------
    west_load = runner.loads['west']
    west_seqs = west_load.seqs
    if west_seqs != list(range(START_SEQ, START_SEQ + len(west_seqs))):
        failures.append('west seqs not contiguous')
    expected_west_versions = list(range(2, 2 + len(west_seqs)))  # seed 42 -> v1
    actual_west_versions = [
        west_hub.lookup('west', 'bench-1', seq).version for seq in west_seqs
    ]
    if actual_west_versions != expected_west_versions:
        failures.append('west version chain mismatch')
    if west.version != 1 + len(west_seqs):
        failures.append(f'west version {west.version} != {1 + len(west_seqs)}')
    if west_hub.lookup('west', 'bench-1', 42).version != 1:
        failures.append('west bench-1/42 original version changed')
    if west_seqs:
        last_w = west_seqs[-1]
        wdocs = {d['doc_id']: d['document']
                 for d in west_hub.read_documents('west', [
                     ('instruments', 17), ('instruments', 18)])}
        if wdocs[17] != batch_items(last_w)[0][2]:
            failures.append('west doc 17 final state mismatch')

    # ---- Identical keys resolve to different records --------------------
    east17 = west_hub.read_documents('east', [('instruments', 17)])[0]['document']
    west17 = west_hub.read_documents('west', [('instruments', 17)])[0]['document']
    if east17 is west17 or east17.get('seq') != east_seqs[-1] \
            or west17.get('seq') != west_seqs[-1]:
        failures.append('cross-site identical keys collided')
    if west_hub.lookup('east', 'bench-1', 42).status == \
            west_hub.lookup('west', 'bench-1', 42).status:
        # East is acked; West committed: this is the required distinction.
        failures.append('east/west bench-1/42 outcomes should differ')

    # ---- Report accounting / throughput ---------------------------------
    effective = report.bootstrap_bytes / max(report.duration_seconds, 1e-9)
    print(f'[report] bootstrap {report.bootstrap_bytes / 2**20:.2f} MiB, '
          f'events {report.events_replayed}, transferred '
          f'{report.bytes_transferred / 2**20:.2f} MiB, '
          f'job duration {report.duration_seconds:.2f}s, '
          f'effective bulk rate {effective / 2**20:.2f} MiB/s '
          f'(cap {report.rate_bps / 2**20:.1f} MiB/s)'
          if report.rate_bps else
          f'[report] transferred {report.bytes_transferred} bytes')
    print(f'[timing] start->reload {mig_window:.2f}s; '
          f'cutover offset {cutover_offset:.2f}s')

    # ---- Durability: reopen both West-side journals independently --------
    west_hub.close_all()  # closes `west` and the migrated `target`
    # `east` was closed when the old container was stopped; closing again is
    # idempotent.
    try:
        east.close()
    except Exception:
        pass

    reopened_east = PublishDB(east_replica_journal)
    try:
        if reopened_east.version != 3 + len(east_seqs):
            failures.append(
                f'reopened east version {reopened_east.version} != '
                f'{3 + len(east_seqs)}')
        if reopened_east.lookup('bench-1', 42).status != 'acked':
            failures.append('reopened east lost acked watermark')
        if reopened_east.lookup('bench-1', east_seqs[-1]).version \
                != expected_east_versions[-1]:
            failures.append('reopened east lost final receipt')
        snap = reopened_east.snapshot()
        try:
            doc = snap.table('instruments').get(doc_id=17)
            if doc != batch_items(east_seqs[-1])[0][2]:
                failures.append('reopened east doc 17 mismatch')
            corpus_doc = snap.table('instruments').get(doc_id=DOC_COUNT)
            if not isinstance(corpus_doc, dict) or \
                    len(corpus_doc.get('coefficients', '')) != DOC_BYTES:
                failures.append('reopened east corpus doc integrity failure')
        finally:
            snap.close()
    finally:
        reopened_east.close()

    reopened_west = PublishDB(os.path.join(workdir, 'west-container', 'pub.log'))
    try:
        if reopened_west.version != 1 + len(west_seqs):
            failures.append('reopened west version mismatch')
    finally:
        reopened_west.close()

    summary = {
        'mode': 'local',
        'passed': not failures,
        'failures': failures,
        'east_publishes': len(east_seqs),
        'west_publishes': len(west_seqs),
        'east_max_gap': max_gaps['east'],
        'west_max_gap': max_gaps['west'],
        'watchdog_violations': runner.violations,
        'migration_window_seconds': mig_window,
        'cutover_offset_seconds': cutover_offset,
        'report': report.to_dict(),
    }
    with open(os.path.join(workdir, 'scenario-result.json'), 'w',
              encoding='utf-8') as handle:
        json.dump(summary, handle, indent=2, sort_keys=True)

    print('\n' + ('RESULT: PASS' if not failures else 'RESULT: FAIL'))
    for failure in failures:
        print('  FAIL:', failure)
    return not failures, summary


# ---------------------------------------------------------------------------
# HTTP topology (real service subprocesses)
# ---------------------------------------------------------------------------


def wait_http(client: StationClient, timeout: float = 30.0) -> bool:
    return client.wait_ready(timeout=timeout)


def run_http(workdir: str, rate_bps: float) -> tuple[bool, dict[str, Any]]:
    paths = build_seed_workdir(workdir)
    east_dir = os.path.join(workdir, 'east-container')
    west_dir = os.path.join(workdir, 'west-container')
    os.makedirs(east_dir, exist_ok=True)
    os.makedirs(west_dir, exist_ok=True)
    east_journal = os.path.join(east_dir, 'pub.log')
    west_journal = os.path.join(west_dir, 'pub.log')

    # Seed journals in-process, then hand them to service subprocesses.
    east = seed_east_library(east_journal, paths['east_base'])
    east.compact()  # self-contained checkpoint for the service
    east.close()
    west = seed_west_library(west_journal, paths['west_base'])
    west.compact()
    west.close()

    repo_root = os.path.dirname(os.path.abspath(__file__))
    east_cfg = os.path.join(workdir, 'east-service.json')
    west_cfg = os.path.join(workdir, 'west-service.json')
    json.dump({
        'host': '127.0.0.1', 'port': 0,
        'sites': {'east': {'journal': east_journal,
                           'source_json': paths['east_base']}},
    }, open(east_cfg, 'w'))
    json.dump({
        'host': '127.0.0.1', 'port': 0,
        'sites': {'west': {'journal': west_journal,
                           'source_json': paths['west_base']}},
    }, open(west_cfg, 'w'))

    env = dict(os.environ)
    env['PYTHONPATH'] = repo_root + os.pathsep + env.get('PYTHONPATH', '')
    log_east = open(os.path.join(workdir, 'east-service.log'), 'wb')
    log_west = open(os.path.join(workdir, 'west-service.log'), 'wb')
    east_proc = subprocess.Popen(
        [sys.executable, '-B', '-m', 'tinydb.service', '--config', east_cfg],
        cwd=repo_root, env=env, stdout=log_east, stderr=subprocess.STDOUT,
    )
    west_proc = subprocess.Popen(
        [sys.executable, '-B', '-m', 'tinydb.service', '--config', west_cfg],
        cwd=repo_root, env=env, stdout=log_west, stderr=subprocess.STDOUT,
    )
    try:
        east_port = _read_service_port(east_proc, os.path.join(workdir, 'east-service.log'))
        west_port = _read_service_port(west_proc, os.path.join(workdir, 'west-service.log'))
        east_url = f'http://127.0.0.1:{east_port}'
        west_url = f'http://127.0.0.1:{west_port}'
        east_client = StationClient(east_url, timeout=20)
        west_client = StationClient(west_url, timeout=20)
        if not wait_http(east_client) or not wait_http(west_client):
            raise RuntimeError('service subprocesses did not become ready; '
                               f'see {workdir}/*-service.log')
        print(f'[http] east={east_url} west={west_url} ready', flush=True)

        # Load groups drive the two stations over HTTP.  The east client's
        # base URL is swapped to the shared West entry at config reload.
        routes = RouteTable()

        class HttpEndpoint:
            def __init__(self, client: StationClient, site: str) -> None:
                self.client = client
                self.site = site

            def publish(self, site, workstation, seq, items):
                return self.client.publish_with_retry(
                    site, workstation, seq, items,
                    max_wait=SWITCH_RETRY_DEADLINE, initial_backoff=0.02,
                )

        east_ep = HttpEndpoint(east_client, 'east')
        west_ep = HttpEndpoint(west_client, 'west')
        routes.set('east', east_ep)
        routes.set('west', west_ep)
        runner = LoadRunner(routes, ('east', 'west'))
        runner.start()
        time.sleep(WARMUP_SECONDS)

        target_journal = os.path.join(west_dir, 'sites', 'east', 'pub.log')
        os.makedirs(os.path.dirname(target_journal), exist_ok=True)
        mig_started = time.monotonic()
        started = west_client._request(
            'POST', '/api/v1/admin/migrations',
            body={
                'site': 'east',
                'source_url': east_url,
                'target_journal': target_journal,
                'rate': f'{rate_bps / 2**20:g}MiB/s',
            },
        )
        job_id = started['job_id']
        print(f'[migration] west admin job {job_id} started over HTTP',
              flush=True)

        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            status = west_client._request(
                'GET', f'/api/v1/admin/migrations/{job_id}'
            )
            if status['bootstrap_done']:
                break
            time.sleep(0.05)
        else:
            raise RuntimeError('HTTP migration bootstrap timeout')
        time.sleep(TAIL_SETTLE_SECONDS)

        report = west_client._request(
            'POST', f'/api/v1/admin/migrations/{job_id}/cutover'
        )
        cutover_at = time.monotonic()
        print(f'[migration] HTTP cutover verified: '
              f'v{report["source_final_version"]}->'
              f'v{report["target_final_version"]}', flush=True)
        with open(os.path.join(workdir, 'migration-report.json'), 'w') as h:
            json.dump(report, h, indent=2, sort_keys=True)

        # Stop the old East container/process.
        east_proc.send_signal(signal.SIGTERM)
        try:
            east_proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            east_proc.kill()
            east_proc.wait(timeout=10)
        routes.set('east', StoppedEndpoint())
        print('[cutover] east service process stopped', flush=True)

        # Reload access config: East client now uses the shared West entry.
        east_client.set_base_url(west_url)
        routes.set('east', HttpEndpoint(west_client, 'east'))
        routes.write_config(os.path.join(workdir, 'access-config.json'), {
            'east': west_url + '/api/v1/sites/east',
            'west': west_url + '/api/v1/sites/west',
        })
        reload_at = time.monotonic()
        print('[reload] east clients re-pointed at the shared West service',
              flush=True)

        time.sleep(POST_RELOAD_SECONDS)
        runner.stop()
        mig_window = reload_at - mig_started

        # Stop West so its journals are closed durably before verification.
        west_proc.send_signal(signal.SIGTERM)
        try:
            west_proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            west_proc.kill()
            west_proc.wait(timeout=10)

        return verify_http(
            runner=runner, workdir=workdir, target_journal=target_journal,
            west_journal=west_journal, report=report,
            mig_window=mig_window, cutover_offset=cutover_at - mig_started,
        )
    finally:
        for proc in (east_proc, west_proc):
            if proc.poll() is None:
                proc.kill()
        log_east.close()
        log_west.close()


def _read_service_port(proc: subprocess.Popen, log_path: str,
                       timeout: float = 30.0) -> int:
    """The CLI prints the listening address; parse the ephemeral port."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            with open(log_path, 'rb') as handle:
                raise RuntimeError(
                    f'service exited early:\n{handle.read().decode("utf-8", "replace")}'
                )
        try:
            with open(log_path, 'r', encoding='utf-8', errors='replace') as h:
                for line in h:
                    if 'PublishDB service listening on' in line:
                        # First whitespace token after the marker is the
                        # actual bound host:port (the configured port may be 0).
                        rest = line.split('listening on', 1)[1].split()
                        address = rest[0]
                        return int(address.rsplit(':', 1)[1])
        except FileNotFoundError:
            pass
        time.sleep(0.05)
    raise RuntimeError(f'timed out waiting for service port in {log_path}')


def verify_http(
    *, runner: LoadRunner, workdir: str, target_journal: str,
    west_journal: str, report: dict[str, Any], mig_window: float,
    cutover_offset: float,
) -> tuple[bool, dict[str, Any]]:
    failures: list[str] = []
    max_gaps = runner.max_gaps()
    print('\n================ HTTP scenario verification ================')
    for site, load in runner.loads.items():
        print(f'[{site}] completed {len(load.seqs)} publishes, '
              f'retries {load.retries}, errors {len(load.errors)}, '
              f'max gap {max_gaps[site]:.3f}s')
        if load.errors:
            failures.append(f'{site}: errors {load.errors[:3]}')
        if max_gaps[site] >= MAX_GAP_LIMIT:
            failures.append(f'{site}: gap {max_gaps[site]:.3f}s')
    if not report.get('verified'):
        failures.append('report not verified')

    east_replica = PublishDB(target_journal)
    west_db = PublishDB(west_journal)
    try:
        east_seqs = runner.loads['east'].seqs
        west_seqs = runner.loads['west'].seqs
        if east_seqs != list(range(START_SEQ, START_SEQ + len(east_seqs))):
            failures.append('east seq prefix mismatch')
        expected_east = list(range(4, 4 + len(east_seqs)))
        actual_east = [east_replica.lookup('bench-1', s).version for s in east_seqs]
        if actual_east != expected_east:
            failures.append('east version chain mismatch')
        if east_replica.lookup('bench-1', 42).status != 'acked':
            failures.append('east 42 not acked')
        if east_replica.version != 3 + len(east_seqs):
            failures.append('east replica version mismatch')
        if west_seqs != list(range(START_SEQ, START_SEQ + len(west_seqs))):
            failures.append('west seq prefix mismatch')
        expected_west = list(range(2, 2 + len(west_seqs)))
        actual_west = [west_db.lookup('bench-1', s).version for s in west_seqs]
        if actual_west != expected_west:
            failures.append('west version chain mismatch')
        if west_db.lookup('bench-1', 42).version != 1:
            failures.append('west 42 version mismatch')
    finally:
        east_replica.close()
        west_db.close()

    summary = {
        'mode': 'http', 'passed': not failures, 'failures': failures,
        'east_publishes': len(runner.loads['east'].seqs),
        'west_publishes': len(runner.loads['west'].seqs),
        'east_max_gap': max_gaps['east'], 'west_max_gap': max_gaps['west'],
        'migrations_window_seconds': mig_window,
        'cutover_offset_seconds': cutover_offset,
        'report': report,
    }
    with open(os.path.join(workdir, 'scenario-result.json'), 'w',
              encoding='utf-8') as handle:
        json.dump(summary, handle, indent=2, sort_keys=True)
    print('\n' + ('RESULT: PASS' if not failures else 'RESULT: FAIL'))
    for failure in failures:
        print('  FAIL:', failure)
    return not failures, summary


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode', choices=('local', 'http'), default='local')
    parser.add_argument('--workdir', default=None,
                        help='working directory (default: temp dir)')
    parser.add_argument('--rate', default='4MiB/s',
                        help='migration link cap (default 4MiB/s)')
    parser.add_argument('--keep', action='store_true',
                        help='keep the working directory after the run')
    args = parser.parse_args(argv)

    rate_bps = parse_bandwidth(args.rate) or float(TARGET_RATE)
    workdir = args.workdir or tempfile.mkdtemp(prefix='migration-scenario_')
    os.makedirs(workdir, exist_ok=True)
    print(f'[scenario] mode={args.mode} workdir={workdir} rate={rate_bps/2**20:.1f} MiB/s')

    started = time.monotonic()
    try:
        if args.mode == 'local':
            ok, _summary = run_local(workdir, rate_bps)
        else:
            ok, _summary = run_http(workdir, rate_bps)
    except Exception as exc:
        print(f'[scenario] ERROR: {type(exc).__name__}: {exc}', flush=True)
        import traceback
        traceback.print_exc()
        ok = False
    print(f'[scenario] total wall time {time.monotonic() - started:.1f}s')
    if not args.keep and args.workdir is None and ok:
        # Keep the artifacts when run under the default temp dir?  The
        # report paths are useful evidence; retain them and print the path.
        print(f'[scenario] artifacts retained under {workdir}')
    return 0 if ok else 1


if __name__ == '__main__':
    raise SystemExit(main())
