"""
Online migration for :class:`~tinydb.publisher.PublishDB` sites.

A *site* is one station's independent publishing library (for example the
East station's ``PublishDB`` running in its own container).  This module
moves a live source site into a fresh target :class:`PublishDB` on the West
backend while the source keeps accepting writes, and performs a gap-free
cutover that preserves every table name, document id, receipt, acknowledgment
watermark and publish version.

Replication protocol
--------------------

A migration session starts by capturing a self-contained checkpoint of the
source under the database lock (the same payload a compaction checkpoint
writes).  From that instant every state-changing journal frame is also
fanned out to the session as an ordered event carrying a monotonic event
ordinal ``e``.  The target installs the checkpoint as its own first journal
frame and then applies the event stream in order::

    begin   -> Bootstrap(checkpoint, cursor=E0)
    poll    -> events with e > cursor           (repeat while catching up)
    cutover -> barrier: fence source writes, return the final events,
               final version and a state digest

The cutover runs under the source database lock and sets the write fence, so
no publish can commit after the barrier without being part of the returned
final stream.  The target verifies its digest against the source digest before
a :class:`MigrationReport` is emitted.  Requests in flight across the switch
use the existing ``(station, workstation, seq, content)`` idempotency: a
committed request is replicated with its original receipt and version, while
a request that never committed is retried against the new site and applied
there.

Transports
----------

- :class:`LocalMigrationSource` drives two in-process databases directly
  (used by tests and the throttled representative scenario).
- :class:`HttpMigrationSource` talks to the JSON migration endpoints exposed
  by :mod:`tinydb.service` over TCP, so the East and West backends stay in
  separate containers with no shared data directory.

A :class:`RateLimiter` models the bounded backend-to-backend link (the field
scenario uses 4 MiB/s) and paces the bulk checkpoint transfer.
"""

from __future__ import annotations

import json
import secrets
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from typing import Any, Callable, NamedTuple, Optional, Protocol

from .publisher import PublishDB, PublishError, WriteFenced

__all__ = (
    'MigrationError',
    'MigrationTransportError',
    'MigrationSessionError',
    'MigrationVerificationError',
    'MigrationCutoverError',
    'UnknownMigrationSession',
    'RateLimiter',
    'parse_bandwidth',
    'Bootstrap',
    'EventBatch',
    'CutoverResult',
    'MigrationReport',
    'MigrationSession',
    'MigrationSessionRegistry',
    'MigrationSource',
    'LocalMigrationSource',
    'HttpMigrationSource',
    'MigrationJob',
    'MigrationManager',
    'online_migrate',
    'migrate',
    'migrate_database',
    'Migrator',
    'OnlineMigration',
)

#: HTTP path prefix shared by the service and the HTTP source client.
MIGRATION_API_PREFIX = '/api/v1/migration'
ADMIN_API_PREFIX = '/api/v1/admin/migrations'


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------


class MigrationError(PublishError):
    """Base class for online migration failures."""


class MigrationTransportError(MigrationError):
    """The migration transport could not reach or read the source."""


class MigrationSessionError(MigrationError):
    """A migration session is in an invalid state."""


class UnknownMigrationSession(MigrationSessionError):
    """The requested migration session id does not exist."""


class MigrationVerificationError(MigrationError):
    """Source and target states diverged at cutover."""


class MigrationCutoverError(MigrationError):
    """The cutover barrier could not be completed."""


# ---------------------------------------------------------------------------
# Bandwidth shaping
# ---------------------------------------------------------------------------


def parse_bandwidth(value: Any) -> Optional[float]:
    """
    Parse a bandwidth specification into bytes per second.

    Accepts ``4194304``, ``4MiB/s``, ``4 MB/s``, ``4M``, ``4m``,
    ``512k`` etc.  ``None``/empty means unlimited.
    """
    if value is None:
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    text = str(value).strip().lower()
    if not text:
        return None
    text = text.replace(' ', '')
    per_second = False
    if text.endswith('/s'):
        per_second = True
        text = text[:-2]
    elif text.endswith('pers'):
        per_second = True
        text = text[:-4]
    multiplier = 1.0
    # Binary units first so "mib" is not caught by "m".
    binary_units = (
        ('gib', 1024 ** 3),
        ('mib', 1024 ** 2),
        ('kib', 1024),
        ('gb', 1000 ** 3),
        ('mb', 1000 ** 2),
        ('kb', 1000),
        ('g', 1000 ** 3),
        ('m', 1000 ** 2),
        ('k', 1000),
    )
    for suffix, factor in binary_units:
        if text.endswith(suffix):
            multiplier = float(factor)
            text = text[: -len(suffix)]
            break
    try:
        rate = float(text) * multiplier
    except ValueError as exc:
        raise MigrationError(
            f'cannot parse bandwidth {value!r}'
        ) from exc
    if rate <= 0:
        raise MigrationError(f'bandwidth must be positive, got {value!r}')
    return rate if per_second or multiplier != 1.0 else rate


class RateLimiter:
    """
    Token-bucket byte rate limiter (thread-safe).

    ``bytes_per_second=None`` disables shaping.  The bucket starts full with
    ``burst`` bytes so a transfer may send one initial chunk without waiting;
    subsequent chunks are paced to the configured rate.
    """

    def __init__(
        self,
        bytes_per_second: Optional[float] = None,
        *,
        burst: Optional[int] = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.rate = (
            float(bytes_per_second)
            if bytes_per_second is not None
            else None
        )
        self.burst = int(burst) if burst is not None else (
            max(64 * 1024, int(self.rate or 0))
        )
        self._clock = clock
        self._sleep = sleep
        self._lock = threading.Lock()
        self._tokens = float(self.burst)
        self._last = clock()

    def acquire(self, size: int) -> None:
        """Wait until ``size`` bytes of credit are available."""
        if self.rate is None or size <= 0:
            return
        while True:
            with self._lock:
                now = self._clock()
                self._tokens = min(
                    float(self.burst),
                    self._tokens + (now - self._last) * self.rate,
                )
                self._last = now
                if self._tokens >= size:
                    self._tokens -= size
                    return
                # Keep the partially accumulated balance; sleep only for the
                # remaining deficit so the next refill completes the grant.
                wait = (size - self._tokens) / self.rate
            self._sleep(max(0.0, wait))

    def pace(self, data: bytes, chunk_size: int = 64 * 1024) -> int:
        """Transfer ``data`` through the limiter in chunks; return length."""
        total = len(data)
        offset = 0
        while offset < total:
            chunk = min(chunk_size, total - offset)
            self.acquire(chunk)
            offset += chunk
        return total


# ---------------------------------------------------------------------------
# Wire DTOs
# ---------------------------------------------------------------------------


class Bootstrap(NamedTuple):
    """Consistent starting state of a migration session."""

    session_id: str
    site_id: str
    #: Event ordinal of the last event consolidated by the checkpoint.
    cursor: int
    #: Self-contained checkpoint record (same shape as a compaction checkpoint).
    checkpoint: dict[str, Any]


class EventBatch(NamedTuple):
    """Ordered replication events ``{'e', 't', 'r'}``."""

    events: list[dict[str, Any]]
    cursor: int


class CutoverResult(NamedTuple):
    """Result of the source-side cutover barrier."""

    session_id: str
    cursor: int
    version: int
    digest: str
    events: list[dict[str, Any]]
    fenced: bool


@dataclass
class MigrationReport:
    """Human- and machine-readable outcome of a completed migration."""

    site_id: str
    status: str = 'completed'
    session_id: str = ''
    started_at: float = 0.0
    completed_at: float = 0.0
    duration_seconds: float = 0.0
    bootstrap_bytes: int = 0
    event_bytes: int = 0
    bytes_transferred: int = 0
    events_replayed: int = 0
    bootstrap_version: int = 0
    source_final_version: int = 0
    target_final_version: int = 0
    cursor: int = 0
    document_count: int = 0
    receipt_count: int = 0
    ack_watermarks: dict[str, int] = field(default_factory=dict)
    state_digest: str = ''
    verified: bool = False
    rate_bps: Optional[float] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            'site_id': self.site_id,
            'status': self.status,
            'session_id': self.session_id,
            'started_at': self.started_at,
            'completed_at': self.completed_at,
            'duration_seconds': round(self.duration_seconds, 6),
            'bootstrap_bytes': self.bootstrap_bytes,
            'event_bytes': self.event_bytes,
            'bytes_transferred': self.bytes_transferred,
            'events_replayed': self.events_replayed,
            'bootstrap_version': self.bootstrap_version,
            'source_final_version': self.source_final_version,
            'target_final_version': self.target_final_version,
            'cursor': self.cursor,
            'document_count': self.document_count,
            'receipt_count': self.receipt_count,
            'ack_watermarks': dict(self.ack_watermarks),
            'state_digest': self.state_digest,
            'verified': self.verified,
            'rate_bps': self.rate_bps,
        }

    def to_json(self) -> str:
        return json.dumps(
            self.to_dict(), sort_keys=True, separators=(',', ':'),
            ensure_ascii=False,
        )


# ---------------------------------------------------------------------------
# Source-side session (shared by the in-process source and the HTTP service)
# ---------------------------------------------------------------------------


class MigrationSession:
    """
    One live replication session attached to a source :class:`PublishDB`.

    The bootstrap checkpoint is captured at construction under the database
    lock; the append listener records every later operation event in order.
    """

    def __init__(
        self,
        session_id: str,
        site_id: str,
        pdb: PublishDB,
        checkpoint: dict[str, Any],
        cursor: int,
        *,
        fence_reason: str = 'migration cutover',
    ) -> None:
        self.session_id = session_id
        self.site_id = site_id
        self.pdb = pdb
        self.checkpoint = checkpoint
        self.cursor = cursor
        self.fence_reason = fence_reason
        self.created_at = time.monotonic()
        self.cutover_done = False
        self._cond = threading.Condition()
        self._events: list[dict[str, Any]] = []

    def listener(self, record_type: int, record: dict[str, Any]) -> None:
        try:
            event_id = int(record.get('e', 0))
        except (TypeError, ValueError):
            event_id = 0
        envelope = {'e': event_id, 't': int(record_type), 'r': record}
        with self._cond:
            self._events.append(envelope)
            self._cond.notify_all()

    def poll(
        self, after: int, wait: float = 0.0
    ) -> tuple[list[dict[str, Any]], int]:
        """Return events with ordinal greater than ``after`` in order."""
        deadline = time.monotonic() + max(0.0, float(wait))
        with self._cond:
            while True:
                batch = [env for env in self._events if env['e'] > after]
                if batch or wait <= 0:
                    cursor = batch[-1]['e'] if batch else after
                    return batch, cursor
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return [], after
                self._cond.wait(timeout=remaining)

    def cutover(self, after: int) -> CutoverResult:
        """
        Barrier: fence the source and return every remaining event.

        Runs under the source database lock, so no publish can commit between
        the fence and the final capture.  A publish already holding the lock
        finishes first and its event is present in the stream.
        """
        pdb = self.pdb
        with pdb._lock:  # type: ignore[attr-defined]
            pdb._write_fence = self.fence_reason  # type: ignore[attr-defined]
            batch, cursor = self.poll(after, wait=0.0)
            final_cursor = max(cursor, pdb.event_seq)
            result = CutoverResult(
                session_id=self.session_id,
                cursor=final_cursor,
                version=pdb.version,
                digest=pdb.state_digest(),
                events=batch,
                fenced=True,
            )
            self.cutover_done = True
        return result


class MigrationSessionRegistry:
    """Registry of active :class:`MigrationSession` objects on a source."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._sessions: dict[str, MigrationSession] = {}

    def begin(self, site_id: str, pdb: PublishDB) -> MigrationSession:
        session_id = 'mig_' + secrets.token_hex(12)
        with pdb._lock:  # type: ignore[attr-defined]
            checkpoint = pdb._build_checkpoint()  # type: ignore[attr-defined]
            cursor = pdb.event_seq
            session = MigrationSession(
                session_id, site_id, pdb, checkpoint, cursor
            )
            pdb.add_append_listener(session.listener)
        with self._lock:
            self._sessions[session_id] = session
        return session

    def get(self, session_id: str) -> MigrationSession:
        with self._lock:
            session = self._sessions.get(session_id)
        if session is None:
            raise UnknownMigrationSession(f'unknown migration session {session_id!r}')
        return session

    def poll(
        self, session_id: str, after: int, wait: float = 0.0
    ) -> EventBatch:
        session = self.get(session_id)
        events, cursor = session.poll(after, wait)
        return EventBatch(events=events, cursor=cursor)

    def cutover(self, session_id: str, after: int) -> CutoverResult:
        session = self.get(session_id)
        return session.cutover(after)

    def close(self, session_id: str) -> None:
        with self._lock:
            session = self._sessions.pop(session_id, None)
        if session is not None:
            session.pdb.remove_append_listener(session.listener)

    def list_sessions(self) -> tuple[MigrationSession, ...]:
        with self._lock:
            return tuple(self._sessions.values())


# ---------------------------------------------------------------------------
# Transport abstraction
# ---------------------------------------------------------------------------


class MigrationSource(Protocol):
    """A source site that can be replicated from."""

    site_id: str

    def begin(self) -> Bootstrap: ...

    def poll(
        self, session_id: str, after: int, wait: float = 0.0
    ) -> EventBatch: ...

    def cutover(self, session_id: str, after: int) -> CutoverResult: ...

    def close(self, session_id: Optional[str] = None) -> None: ...


class LocalMigrationSource:
    """
    In-process source transport over a :class:`MigrationSessionRegistry`.

    Used by the library tests and by the throttled representative scenario
    where two ``PublishDB`` instances stand in for the East and West
    containers.
    """

    def __init__(
        self,
        pdb: PublishDB,
        site_id: str = 'east',
        registry: Optional[MigrationSessionRegistry] = None,
    ) -> None:
        self._pdb = pdb
        self.site_id = site_id
        self._registry = registry or MigrationSessionRegistry()
        self._session_id: Optional[str] = None

    @property
    def registry(self) -> MigrationSessionRegistry:
        return self._registry

    def begin(self) -> Bootstrap:
        session = self._registry.begin(self.site_id, self._pdb)
        self._session_id = session.session_id
        return Bootstrap(
            session_id=session.session_id,
            site_id=self.site_id,
            cursor=session.cursor,
            checkpoint=session.checkpoint,
        )

    def poll(
        self, session_id: str, after: int, wait: float = 0.0
    ) -> EventBatch:
        return self._registry.poll(session_id, after, wait)

    def cutover(self, session_id: str, after: int) -> CutoverResult:
        return self._registry.cutover(session_id, after)

    def close(self, session_id: Optional[str] = None) -> None:
        sid = session_id or self._session_id
        if sid is not None:
            self._registry.close(sid)
            if sid == self._session_id:
                self._session_id = None


class HttpMigrationSource:
    """
    HTTP transport for a source served by :mod:`tinydb.service`.

    The bulk checkpoint response is read through an optional
    :class:`RateLimiter`, which shapes the backend-to-backend link exactly
    like a traffic shaper on the container network would.
    """

    def __init__(
        self,
        base_url: str,
        *,
        site_id: str = 'east',
        timeout: float = 30.0,
        rate_limiter: Optional[RateLimiter] = None,
        headers: Optional[dict[str, str]] = None,
    ) -> None:
        self.base_url = base_url.rstrip('/')
        self.site_id = site_id
        self.timeout = timeout
        self._limiter = rate_limiter
        self._headers = dict(headers or {})
        self._session_id: Optional[str] = None

    def _url(self, path: str, query: Optional[dict[str, Any]] = None) -> str:
        url = self.base_url + path
        if query:
            clean = {
                key: str(value)
                for key, value in query.items()
                if value is not None
            }
            if clean:
                url += '?' + urllib.parse.urlencode(clean)
        return url

    def _request_json(
        self,
        method: str,
        path: str,
        body: Optional[dict[str, Any]] = None,
        query: Optional[dict[str, Any]] = None,
    ) -> Any:
        data = None
        headers = dict(self._headers)
        if body is not None:
            data = json.dumps(
                body, separators=(',', ':'), ensure_ascii=False
            ).encode('utf-8')
            headers['Content-Type'] = 'application/json'
        request = urllib.request.Request(
            self._url(path, query),
            data=data,
            headers=headers,
            method=method,
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as resp:
                if self._limiter is not None:
                    chunks: list[bytes] = []
                    while True:
                        chunk = resp.read(64 * 1024)
                        if not chunk:
                            break
                        self._limiter.acquire(len(chunk))
                        chunks.append(chunk)
                    raw = b''.join(chunks)
                else:
                    raw = resp.read()
        except urllib.error.HTTPError as exc:
            detail = ''
            try:
                detail = exc.read().decode('utf-8', 'replace')[:2000]
            except Exception:  # pragma: no cover - defensive
                pass
            raise MigrationTransportError(
                f'source request {method} {path} failed: HTTP {exc.code}: '
                f'{detail}'
            ) from exc
        except (urllib.error.URLError, OSError, TimeoutError) as exc:
            raise MigrationTransportError(
                f'cannot reach migration source {self.base_url}: {exc}'
            ) from exc
        try:
            return json.loads(raw.decode('utf-8'))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise MigrationTransportError(
                f'source returned invalid JSON from {path}: {exc}'
            ) from exc

    def begin(self) -> Bootstrap:
        payload = self._request_json(
            'POST', f'{MIGRATION_API_PREFIX}/sessions',
            body={'site': self.site_id},
        )
        try:
            self._session_id = str(payload['session_id'])
            return Bootstrap(
                session_id=self._session_id,
                site_id=str(payload.get('site', self.site_id)),
                cursor=int(payload['cursor']),
                checkpoint=payload['checkpoint'],
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise MigrationTransportError(
                f'malformed migration begin response: {exc}'
            ) from exc

    def poll(
        self, session_id: str, after: int, wait: float = 0.0
    ) -> EventBatch:
        payload = self._request_json(
            'GET',
            f'{MIGRATION_API_PREFIX}/sessions/{session_id}/events',
            query={'after': after, 'wait': max(0.0, float(wait))},
        )
        try:
            events = payload['events']
            cursor = int(payload['cursor'])
        except (KeyError, TypeError, ValueError) as exc:
            raise MigrationTransportError(
                f'malformed event batch response: {exc}'
            ) from exc
        return EventBatch(events=list(events), cursor=cursor)

    def cutover(self, session_id: str, after: int) -> CutoverResult:
        payload = self._request_json(
            'POST',
            f'{MIGRATION_API_PREFIX}/sessions/{session_id}/cutover',
            body={'after': after},
        )
        try:
            return CutoverResult(
                session_id=str(payload['session_id']),
                cursor=int(payload['cursor']),
                version=int(payload['version']),
                digest=str(payload['digest']),
                events=list(payload.get('events', [])),
                fenced=bool(payload.get('fenced', True)),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise MigrationTransportError(
                f'malformed cutover response: {exc}'
            ) from exc

    def close(self, session_id: Optional[str] = None) -> None:
        sid = session_id or self._session_id
        if not sid:
            return
        try:
            self._request_json(
                'DELETE', f'{MIGRATION_API_PREFIX}/sessions/{sid}'
            )
        except MigrationTransportError:
            # Session may already be gone (cutover/container stop).
            pass
        if sid == self._session_id:
            self._session_id = None


# ---------------------------------------------------------------------------
# Orchestrator
# ---------------------------------------------------------------------------


class MigrationJob:
    """
    Drive one online migration from a :class:`MigrationSource` into a target
    :class:`PublishDB`.

    Typical usage::

        job = MigrationJob(LocalMigrationSource(east_db), west_east_db,
                            limiter=RateLimiter('4MiB/s'))
        job.start()
        job.wait_bootstrap()
        report = job.cutover()   # barrier + verification
    """

    def __init__(
        self,
        source: MigrationSource,
        target: PublishDB,
        *,
        site_id: Optional[str] = None,
        limiter: Optional[RateLimiter] = None,
        poll_wait: float = 0.05,
        name: Optional[str] = None,
    ) -> None:
        self.source = source
        self.target = target
        self.site_id = site_id or getattr(source, 'site_id', 'site')
        self.limiter = limiter
        self.poll_wait = max(0.0, float(poll_wait))
        self.name = name or f'migrate-{self.site_id}'

        self._thread: Optional[threading.Thread] = None
        self._stop = threading.Event()
        self._cutover_requested = threading.Event()
        self._bootstrap_done = threading.Event()
        self._lock = threading.Lock()

        self.phase = 'new'
        self.started_at: float = 0.0
        self.completed_at: float = 0.0
        self.bootstrap_bytes = 0
        self.event_bytes = 0
        self.events_replayed = 0
        self.cursor = 0
        self.bootstrap_version = 0
        self.session_id = ''
        self.last_error: Optional[str] = None
        self._report: Optional[MigrationReport] = None
        self._bootstrap: Optional[Bootstrap] = None

    # -- lifecycle ---------------------------------------------------------

    def start(self) -> 'MigrationJob':
        if self._thread is not None and self._thread.is_alive():
            return self
        self.started_at = time.time()
        self.phase = 'bootstrap'
        self._stop.clear()
        self._cutover_requested.clear()
        self._bootstrap_done.clear()
        self._thread = threading.Thread(
            target=self._run, name=self.name, daemon=True
        )
        self._thread.start()
        return self

    def wait_bootstrap(self, timeout: Optional[float] = 60.0) -> bool:
        return self._bootstrap_done.wait(timeout)

    @property
    def bootstrap_ready(self) -> bool:
        return self._bootstrap_done.is_set()

    @property
    def report(self) -> Optional[MigrationReport]:
        return self._report

    def cancel(self, timeout: float = 10.0) -> None:
        """Stop replication without cutover and release the source session."""
        self._stop.set()
        self._cutover_requested.set()
        if self._thread is not None:
            self._thread.join(timeout)
        try:
            self.source.close(self.session_id or None)
        except Exception:  # pragma: no cover - cleanup best effort
            pass
        if self.phase not in ('completed', 'failed'):
            self.phase = 'cancelled'

    # -- worker loop -------------------------------------------------------

    def _pace_json(self, obj: Any) -> int:
        if self.limiter is None:
            return 0
        payload = json.dumps(
            obj, separators=(',', ':'), ensure_ascii=False
        ).encode('utf-8')
        self.limiter.pace(payload)
        return len(payload)

    def _apply_batch(self, batch: list[dict[str, Any]]) -> None:
        for envelope in batch:
            record_type = int(envelope['t'])
            record = envelope['r']
            self.target.apply_replicated_event(record_type, record)
            self.events_replayed += 1
            try:
                self.cursor = max(self.cursor, int(envelope['e']))
            except (KeyError, TypeError, ValueError):
                pass

    def _run(self) -> None:
        try:
            bootstrap = self.source.begin()
            self._bootstrap = bootstrap
            self.session_id = bootstrap.session_id
            self.cursor = bootstrap.cursor
            self.bootstrap_version = int(
                bootstrap.checkpoint.get('v', 0)
            )

            # The bulk transfer is the checkpoint JSON.  Pacing it models the
            # bounded inter-container link; the target install is local.
            payload = json.dumps(
                bootstrap.checkpoint,
                separators=(',', ':'),
                ensure_ascii=False,
            ).encode('utf-8')
            if self.limiter is not None:
                self.limiter.pace(payload)
            self.bootstrap_bytes = len(payload)

            self.target.install_checkpoint(bootstrap.checkpoint)
            self._bootstrap_done.set()
            self.phase = 'catching_up'

            while not self._stop.is_set() and not self._cutover_requested.is_set():
                try:
                    batch = self.source.poll(
                        bootstrap.session_id, self.cursor,
                        wait=self.poll_wait,
                    )
                except MigrationTransportError as exc:
                    # Transient link failure: keep the session cursor and
                    # retry; migration must survive a noisy network while
                    # clients keep retrying their own idempotent requests.
                    self.last_error = str(exc)
                    if self._stop.wait(0.1):
                        return
                    continue
                if batch.events:
                    self.event_bytes += self._pace_json(batch.events)
                    self._apply_batch(batch.events)
                    self.cursor = batch.cursor
                else:
                    self.cursor = batch.cursor
        except Exception as exc:  # pragma: no cover - failure path
            self.last_error = f'{type(exc).__name__}: {exc}'
            self.phase = 'failed'
            self._bootstrap_done.set()
            return

    # -- cutover -----------------------------------------------------------

    def cutover(self, timeout: float = 60.0) -> MigrationReport:
        """
        Barrier, drain the final tail, verify convergence and build the report.

        The background catch-up thread is joined first so only one applier
        touches the target and event order is preserved.
        """
        if self._report is not None:
            return self._report
        if self._thread is None:
            raise MigrationSessionError('migration job was never started')

        self._cutover_requested.set()
        self._thread.join(timeout)
        if self._thread.is_alive():
            raise MigrationCutoverError(
                'migration worker did not stop before cutover'
            )
        if self.phase == 'failed':
            raise MigrationError(
                f'migration failed before cutover: {self.last_error}'
            )

        sid = self.session_id or (
            self._bootstrap.session_id if self._bootstrap else ''
        )
        try:
            result = self.source.cutover(sid, self.cursor)
        except WriteFenced as exc:  # pragma: no cover - defensive
            raise MigrationCutoverError(str(exc)) from exc

        if result.events:
            self.event_bytes += self._pace_json(result.events)
            self._apply_batch(result.events)
            self.cursor = result.cursor
        else:
            self.cursor = max(self.cursor, result.cursor)

        target_digest = self.target.state_digest()
        if target_digest != result.digest or \
                self.target.version != result.version:
            raise MigrationVerificationError(
                'migration cutover verification failed: '
                f'source version={result.version} digest={result.digest} '
                f'vs target version={self.target.version} '
                f'digest={target_digest}'
            )

        document_count = sum(
            len(docs) for docs in self.target._data.values()  # type: ignore[attr-defined]
        )
        receipt_count = sum(
            len(bucket) for bucket in self.target._receipts.values()  # type: ignore[attr-defined]
        )
        report = MigrationReport(
            site_id=self.site_id,
            status='completed',
            session_id=result.session_id,
            started_at=self.started_at,
            completed_at=time.time(),
            duration_seconds=max(0.0, time.time() - self.started_at),
            bootstrap_bytes=self.bootstrap_bytes,
            event_bytes=self.event_bytes,
            bytes_transferred=self.bootstrap_bytes + self.event_bytes,
            events_replayed=self.events_replayed,
            bootstrap_version=self.bootstrap_version,
            source_final_version=result.version,
            target_final_version=self.target.version,
            cursor=self.cursor,
            document_count=document_count,
            receipt_count=receipt_count,
            ack_watermarks=dict(self.target._acks),  # type: ignore[attr-defined]
            state_digest=result.digest,
            verified=True,
            rate_bps=self.limiter.rate if self.limiter else None,
        )
        self._report = report
        self.completed_at = report.completed_at
        self.phase = 'completed'
        return report

    def progress(self) -> dict[str, Any]:
        return {
            'name': self.name,
            'site_id': self.site_id,
            'phase': self.phase,
            'session_id': self.session_id,
            'bootstrap_done': self._bootstrap_done.is_set(),
            'bootstrap_bytes': self.bootstrap_bytes,
            'event_bytes': self.event_bytes,
            'events_replayed': self.events_replayed,
            'cursor': self.cursor,
            'target_version': self.target.version,
            'last_error': self.last_error,
            'report': self._report.to_dict() if self._report else None,
        }


# ---------------------------------------------------------------------------
# Manager (used by the West service to host several migration jobs)
# ---------------------------------------------------------------------------


class MigrationManager:
    """
    Owns migration jobs started through the West service admin API.

    When a job completes successfully the target site is registered with the
    shared :class:`~tinydb.service.PublishHub` (via ``on_completed``) so the
    West backend immediately serves both stations.
    """

    def __init__(
        self,
        *,
        on_completed: Optional[Callable[[str, PublishDB, MigrationReport], None]] = None,
    ) -> None:
        self._lock = threading.Lock()
        self._jobs: dict[str, MigrationJob] = {}
        self._on_completed = on_completed

    def start_job(
        self,
        job_id: str,
        source: MigrationSource,
        target: PublishDB,
        *,
        site_id: str,
        limiter: Optional[RateLimiter] = None,
    ) -> MigrationJob:
        job = MigrationJob(
            source, target, site_id=site_id, limiter=limiter, name=job_id
        )
        with self._lock:
            self._jobs[job_id] = job
        job.start()
        return job

    def get(self, job_id: str) -> MigrationJob:
        with self._lock:
            job = self._jobs.get(job_id)
        if job is None:
            raise UnknownMigrationSession(f'unknown migration job {job_id!r}')
        return job

    def list_jobs(self) -> tuple[MigrationJob, ...]:
        with self._lock:
            return tuple(self._jobs.values())

    def cutover(self, job_id: str) -> MigrationReport:
        job = self.get(job_id)
        report = job.cutover()
        if self._on_completed is not None:
            self._on_completed(job.site_id, job.target, report)
        return report

    def cancel(self, job_id: str) -> None:
        self.get(job_id).cancel()


# ---------------------------------------------------------------------------
# One-shot convenience
# ---------------------------------------------------------------------------


def online_migrate(
    source_pdb: PublishDB,
    target_pdb: PublishDB,
    *,
    site_id: str = 'east',
    rate: Optional[Any] = None,
    poll_wait: float = 0.05,
) -> MigrationReport:
    """
    Migrate one live in-process :class:`PublishDB` into a fresh target.

    The source keeps serving concurrent publishes while the bootstrap is
    transferred; the call performs the cutover barrier and verification
    before returning the report.  For long-running migrations where the
    cutover is triggered by an administrator, use :class:`MigrationJob`
    directly.
    """
    limiter = RateLimiter(parse_bandwidth(rate)) if rate is not None else None
    source = LocalMigrationSource(source_pdb, site_id=site_id)
    job = MigrationJob(
        source, target_pdb, site_id=site_id,
        limiter=limiter, poll_wait=poll_wait,
    )
    job.start()
    job.wait_bootstrap()
    return job.cutover()


# Descriptive aliases for callers that prefer this vocabulary.
migrate = online_migrate
migrate_database = online_migrate
Migrator = MigrationJob
OnlineMigration = MigrationJob
