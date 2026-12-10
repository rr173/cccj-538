"""
Multi-station publishing service for :class:`~tinydb.publisher.PublishDB`.

The field deployment runs one service entry on the West backend that hosts
both stations (``east`` and ``west``).  Each station is an independent
:class:`PublishDB` with its own journal, table names, document ids, receipt
namespaces and publish-version sequence; identical ``(table, doc_id)`` or
``(workstation, seq)`` values at the two stations therefore never collide.

The same module also provides the JSON-over-HTTP API used by workstations and
by the online migration transport (:mod:`tinydb.migration`):

- ``POST /api/v1/sites/{site}/publish``
- ``GET  /api/v1/sites/{site}/receipts/{workstation}/{seq}``
- ``POST /api/v1/sites/{site}/acknowledge``
- ``POST /api/v1/sites/{site}/read``  (a specified group of documents)
- migration session endpoints (served by the old East backend)
- admin migration endpoints (served by the West backend)

The server uses only the Python standard library so the deployment image needs
no third-party web framework.  :class:`StationClient` is the matching client
with idempotent retries for cutover/transport failures.
"""

from __future__ import annotations

import copy
import json
import os
import signal
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Optional

from .migration import (
    ADMIN_API_PREFIX,
    MIGRATION_API_PREFIX,
    HttpMigrationSource,
    MigrationError,
    MigrationManager,
    MigrationSessionRegistry,
    MigrationTransportError,
    RateLimiter,
    UnknownMigrationSession,
    parse_bandwidth,
)
from .publisher import (
    AckResult,
    DuplicateTarget,
    EmptyBatch,
    InvalidRequest,
    JournalCorrupted,
    LookupResult,
    MissingTarget,
    PublishConflict,
    PublishDB,
    PublishError,
    PublishResult,
    WriteFenced,
)

__all__ = (
    'UnknownSite',
    'ServiceError',
    'PublishHub',
    'ServiceConfig',
    'PublishHTTPServer',
    'StationClient',
    'create_server',
    'main',
)

API_PREFIX = '/api/v1'
_MAX_BODY_BYTES = 256 * 1024 * 1024


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------


class UnknownSite(PublishError):
    """The service does not host a station with the requested id."""

    def __init__(self, site_id: str) -> None:
        super().__init__(f'unknown station/site: {site_id!r}')
        self.site_id = site_id


class ServiceError(Exception):
    """A non-2xx response from :class:`StationClient`."""

    def __init__(
        self,
        status: int,
        code: str,
        message: str,
        payload: Optional[dict[str, Any]] = None,
    ) -> None:
        super().__init__(f'HTTP {status} {code}: {message}')
        self.status = status
        self.code = code
        self.message = message
        self.payload = payload or {}

    @property
    def retryable(self) -> bool:
        return self.status in (408, 429, 500, 502, 503, 504) \
            or self.code in ('site_fenced', 'transport_error')


# ---------------------------------------------------------------------------
# Multi-site hub
# ---------------------------------------------------------------------------


class PublishHub:
    """
    Registry of station -> independent :class:`PublishDB`.

    All operations take the site id explicitly, so the two stations' state
    and numbering stay isolated even when their table names, document IDs,
    workstation names and request numbers are identical.
    """

    def __init__(
        self, sites: Optional[dict[str, PublishDB]] = None
    ) -> None:
        self._lock = threading.RLock()
        self._sites: dict[str, PublishDB] = {}
        for site_id, pdb in (sites or {}).items():
            self.add_site(site_id, pdb)

    def add_site(
        self, site_id: str, pdb: PublishDB, *, replace: bool = False
    ) -> PublishDB:
        if not isinstance(site_id, str) or not site_id:
            raise InvalidRequest('site id must be a non-empty string')
        if not isinstance(pdb, PublishDB):
            raise InvalidRequest('site must be a PublishDB instance')
        with self._lock:
            if site_id in self._sites and not replace:
                raise InvalidRequest(f'site {site_id!r} is already registered')
            self._sites[site_id] = pdb
            return pdb

    def remove_site(self, site_id: str) -> Optional[PublishDB]:
        with self._lock:
            return self._sites.pop(site_id, None)

    def get(self, site_id: str) -> PublishDB:
        with self._lock:
            pdb = self._sites.get(site_id)
        if pdb is None:
            raise UnknownSite(site_id)
        return pdb

    def has_site(self, site_id: str) -> bool:
        with self._lock:
            return site_id in self._sites

    def site_ids(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(sorted(self._sites))

    def versions(self) -> dict[str, int]:
        with self._lock:
            return {
                site_id: pdb.version
                for site_id, pdb in self._sites.items()
            }

    def close_all(self) -> None:
        with self._lock:
            for pdb in self._sites.values():
                pdb.close()
            self._sites.clear()

    # -- station-scoped publishing semantics ------------------------------

    def publish(
        self,
        site: str,
        workstation: str,
        seq: int,
        items: Any,
    ) -> PublishResult:
        return self.get(site).publish(workstation, seq, items)

    def lookup(
        self, site: str, workstation: str, seq: int
    ) -> LookupResult:
        return self.get(site).lookup(workstation, seq)

    def acknowledge(
        self, site: str, workstation: str, upper: int
    ) -> AckResult:
        return self.get(site).acknowledge(workstation, upper)

    def read_documents(
        self,
        site: str,
        targets: Any,
    ) -> list[dict[str, Any]]:
        """
        Read one specified group of ``(table, doc_id)`` targets.

        The whole group is read under the site database lock from one
        committed state, so the response is a consistent view ("一次读取看到
        的是该站的完整已提交状态").  Values are deep-copied; a missing
        document is reported with ``found=False`` and ``document=None``
        rather than failing the whole group.
        """
        pdb = self.get(site)
        normalized = _normalize_targets(targets)
        results: list[dict[str, Any]] = []
        with pdb._lock:  # type: ignore[attr-defined]
            for table, doc_id in normalized:
                value = pdb._data.get(table, {}).get(doc_id)  # type: ignore[attr-defined]
                results.append({
                    'table': table,
                    'doc_id': doc_id,
                    'found': value is not None,
                    'document': copy.deepcopy(value),
                })
        return results

    def read_table_documents(
        self, site: str, table: str, doc_ids: list[int]
    ) -> list[dict[str, Any]]:
        if not isinstance(table, str) or not table:
            raise InvalidRequest('table must be a non-empty string')
        targets = [(table, doc_id) for doc_id in doc_ids]
        return self.read_documents(site, targets)


def _normalize_targets(targets: Any) -> list[tuple[str, int]]:
    if isinstance(targets, (str, bytes)) or not hasattr(targets, '__iter__'):
        raise InvalidRequest(
            'read targets must be an iterable of (table, doc_id) pairs'
        )
    normalized: list[tuple[str, int]] = []
    for target in targets:
        if not isinstance(target, (list, tuple)) or len(target) != 2:
            raise InvalidRequest(
                'each read target must be a (table, doc_id) pair'
            )
        table, doc_id = target
        if not isinstance(table, str) or not table:
            raise InvalidRequest('table name must be a non-empty string')
        if not isinstance(doc_id, int) or isinstance(doc_id, bool) \
                or doc_id <= 0:
            raise InvalidRequest('doc_id must be a positive integer')
        normalized.append((table, doc_id))
    if not normalized:
        raise InvalidRequest('read must specify at least one document')
    return normalized


# ---------------------------------------------------------------------------
# Service configuration
# ---------------------------------------------------------------------------


class ServiceConfig:
    """
    JSON service configuration::

        {
          "host": "0.0.0.0",
          "port": 8080,
          "config_path": "/etc/publish/sites.json",
          "sites": {
            "east": {"journal": "/data/east/pub.log",
                     "source_json": "/data/east/base.json"},
            "west": {"journal": "/data/west/pub.log",
                     "source_json": "/data/west/base.json"}
          }
        }
    """

    def __init__(
        self,
        host: str = '0.0.0.0',
        port: int = 8080,
        sites: Optional[dict[str, dict[str, Optional[str]]]] = None,
        config_path: Optional[str] = None,
    ) -> None:
        self.host = host
        self.port = port
        self.sites = dict(sites or {})
        self.config_path = config_path

    @classmethod
    def load(cls, path: str) -> 'ServiceConfig':
        with open(path, 'r', encoding='utf-8') as handle:
            raw = json.load(handle)
        if not isinstance(raw, dict):
            raise InvalidRequest(f'service config {path!r} must be a JSON object')
        sites = raw.get('sites', {})
        if not isinstance(sites, dict):
            raise InvalidRequest("config key 'sites' must be an object")
        normalized: dict[str, dict[str, Optional[str]]] = {}
        for site_id, spec in sites.items():
            if not isinstance(spec, dict) or 'journal' not in spec:
                raise InvalidRequest(
                    f"site {site_id!r} config must contain 'journal'"
                )
            normalized[str(site_id)] = {
                'journal': str(spec['journal']),
                'source_json': spec.get('source_json'),
                'backup_dir': spec.get('backup_dir'),
            }
        return cls(
            host=str(raw.get('host', '0.0.0.0')),
            port=int(raw.get('port', 8080)),
            sites=normalized,
            config_path=os.path.abspath(path),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            'host': self.host,
            'port': self.port,
            'sites': self.sites,
        }

    def save_sites(self, path: Optional[str] = None) -> None:
        """Atomically persist the current site layout (after migration)."""
        target = path or self.config_path
        if not target:
            return
        directory = os.path.dirname(os.path.abspath(target)) or '.'
        os.makedirs(directory, exist_ok=True)
        tmp = f'{target}.{os.getpid()}.tmp'
        with open(tmp, 'w', encoding='utf-8') as handle:
            json.dump(self.to_dict(), handle, indent=2, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, target)
        try:
            fd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        except OSError:
            pass


def open_hub_from_config(
    config: ServiceConfig,
    *,
    registry: Optional[MigrationSessionRegistry] = None,
) -> tuple[PublishHub, dict[str, PublishDB]]:
    """Open every configured site and return ``(hub, pdbs)``."""
    hub = PublishHub()
    pdbs: dict[str, PublishDB] = {}
    for site_id, spec in config.sites.items():
        pdb = PublishDB(
            spec['journal'],
            source_json=spec.get('source_json'),
            backup_dir=spec.get('backup_dir'),
        )
        hub.add_site(site_id, pdb)
        pdbs[site_id] = pdb
    return hub, pdbs


# ---------------------------------------------------------------------------
# HTTP server
# ---------------------------------------------------------------------------


class PublishHTTPServer(ThreadingHTTPServer):
    """Threaded HTTP server exposing :class:`PublishHub` and migrations."""

    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        hub: PublishHub,
        *,
        manager: Optional[MigrationManager] = None,
        source_registry: Optional[MigrationSessionRegistry] = None,
        config: Optional[ServiceConfig] = None,
        logger: Optional[Any] = None,
    ) -> None:
        super().__init__(server_address, _PublishHandler)
        self.hub = hub
        self.config = config
        self.source_registry = source_registry or MigrationSessionRegistry()

        def _on_completed(site_id: str, pdb: PublishDB, report: Any) -> None:
            # The West backend now serves the migrated station itself.
            if not hub.has_site(site_id):
                hub.add_site(site_id, pdb)
            else:
                hub.remove_site(site_id)
                hub.add_site(site_id, pdb)
            if config is not None:
                # Persist the expanded site layout for a service restart.
                # This is best-effort: the migrated journal is already
                # durable and the site is live in the hub, so a read-only
                # config mount must not fail the confirmed cutover.
                try:
                    spec = config.sites.setdefault(site_id, {})
                    spec['journal'] = pdb._path  # type: ignore[attr-defined]
                    config.save_sites()
                except OSError as exc:
                    logger = getattr(self, 'logger', None)
                    if logger is not None and hasattr(logger, 'warning'):
                        logger.warning(
                            'migration completed and site %r is live, but '
                            'persisting service config failed: %s',
                            site_id, exc,
                        )

        self.manager = manager or MigrationManager(
            on_completed=_on_completed
        )
        self.logger = logger


def create_server(
    host: str = '0.0.0.0',
    port: int = 8080,
    hub: Optional[PublishHub] = None,
    *,
    config: Optional[ServiceConfig] = None,
    manager: Optional[MigrationManager] = None,
    source_registry: Optional[MigrationSessionRegistry] = None,
) -> PublishHTTPServer:
    if hub is None:
        hub = PublishHub()
    return PublishHTTPServer(
        (host, port),
        hub,
        manager=manager,
        source_registry=source_registry,
        config=config,
    )


class _PublishHandler(BaseHTTPRequestHandler):
    server_version = 'PublishDBService/1.0'
    protocol_version = 'HTTP/1.1'

    # -- plumbing ----------------------------------------------------------

    @property
    def service(self) -> PublishHTTPServer:
        return self.server  # type: ignore[return-value]

    def log_message(self, fmt: str, *args: Any) -> None:
        logger = getattr(self.service, 'logger', None)
        if logger is not None:
            logger.info('%s - %s', self.address_string(), fmt % args)

    def _send_json(
        self, status: int, payload: Any, *, headers: Optional[dict[str, str]] = None
    ) -> None:
        body = json.dumps(
            payload, ensure_ascii=False, separators=(',', ':')
        ).encode('utf-8')
        self.send_response(status)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Cache-Control', 'no-store')
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _read_json(self) -> Any:
        length = int(self.headers.get('Content-Length', 0) or 0)
        if length <= 0:
            return {}
        if length > _MAX_BODY_BYTES:
            raise InvalidRequest(f'request body too large: {length} bytes')
        raw = self.rfile.read(length)
        try:
            return json.loads(raw.decode('utf-8'))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise InvalidRequest(f'request body is not valid JSON: {exc}')

    def _query(self) -> dict[str, str]:
        parsed = urllib.parse.urlparse(self.path)
        return {
            key: values[-1]
            for key, values in urllib.parse.parse_qs(
                parsed.query, keep_blank_values=True
            ).items()
        }

    def _path(self) -> str:
        return urllib.parse.urlparse(self.path).path.rstrip('/') or '/'

    def _handle_error(self, exc: Exception) -> None:
        if isinstance(exc, UnknownSite):
            self._send_json(404, {
                'error': 'unknown_site', 'site': exc.site_id,
                'message': str(exc),
            })
        elif isinstance(exc, MissingTarget):
            self._send_json(404, {
                'error': 'missing_target',
                'table': exc.table, 'doc_id': exc.doc_id,
                'message': str(exc),
            })
        elif isinstance(exc, DuplicateTarget):
            self._send_json(400, {
                'error': 'duplicate_target',
                'table': exc.table, 'doc_id': exc.doc_id,
                'message': str(exc),
            })
        elif isinstance(exc, PublishConflict):
            self._send_json(409, {
                'error': 'publish_conflict',
                'station': exc.station, 'seq': exc.seq,
                'version': exc.version, 'message': str(exc),
            })
        elif isinstance(exc, WriteFenced):
            self._send_json(503, {
                'error': 'site_fenced',
                'retryable': True,
                'reason': exc.reason,
                'message': str(exc),
            }, headers={'Retry-After': '1'})
        elif isinstance(exc, UnknownMigrationSession):
            self._send_json(404, {
                'error': 'unknown_session', 'message': str(exc),
            })
        elif isinstance(exc, MigrationTransportError):
            self._send_json(502, {
                'error': 'migration_transport',
                'retryable': True, 'message': str(exc),
            })
        elif isinstance(exc, MigrationError):
            self._send_json(409, {
                'error': 'migration_error', 'message': str(exc),
            })
        elif isinstance(exc, (InvalidRequest, EmptyBatch)):
            self._send_json(400, {
                'error': 'invalid_request', 'message': str(exc),
            })
        elif isinstance(exc, JournalCorrupted):
            self._send_json(500, {
                'error': 'journal_corrupted', 'message': str(exc),
            })
        else:  # pragma: no cover - defensive
            self._send_json(500, {
                'error': 'internal_error', 'message': f'{type(exc).__name__}: {exc}',
            })

    # -- routing -----------------------------------------------------------

    def do_GET(self) -> None:  # noqa: N802 - http.server API
        try:
            path = self._path()
            query = self._query()
            if path in ('/health', f'{API_PREFIX}/health'):
                self._send_json(200, {'ok': True, 'service': 'publishdb'})
                return
            if path == f'{API_PREFIX}/sites':
                hub = self.service.hub
                self._send_json(200, {
                    'sites': [
                        {'site': sid, 'version': hub.get(sid).version}
                        for sid in hub.site_ids()
                    ],
                })
                return
            handled = self._route_get(path, query)
            if handled:
                return
            self._send_json(404, {'error': 'not_found', 'path': path})
        except Exception as exc:  # pragma: no cover - top-level guard
            self._handle_error(exc)

    def do_POST(self) -> None:  # noqa: N802
        try:
            path = self._path()
            body = self._read_json()
            handled = self._route_post(path, body)
            if handled:
                return
            self._send_json(404, {'error': 'not_found', 'path': path})
        except Exception as exc:
            self._handle_error(exc)

    def do_DELETE(self) -> None:  # noqa: N802
        try:
            path = self._path()
            handled = self._route_delete(path)
            if handled:
                return
            self._send_json(404, {'error': 'not_found', 'path': path})
        except Exception as exc:
            self._handle_error(exc)

    # -- GET routes --------------------------------------------------------

    def _route_get(self, path: str, query: dict[str, str]) -> bool:
        hub = self.service.hub
        reg = self.service.source_registry

        # /api/v1/sites/{site}
        prefix = f'{API_PREFIX}/sites/'
        if path.startswith(prefix):
            rest = path[len(prefix):]
            segments = rest.split('/')
            if len(segments) == 1 and segments[0]:
                site = urllib.parse.unquote(segments[0])
                pdb = hub.get(site)
                snap = pdb.snapshot()
                try:
                    tables = sorted(snap.tables())
                finally:
                    snap.close()
                self._send_json(200, {
                    'site': site,
                    'version': pdb.version,
                    'tables': tables,
                    'write_fenced': pdb.write_fenced,
                })
                return True
            # /sites/{site}/receipts/{workstation}/{seq}
            if len(segments) == 4 and segments[1] == 'receipts':
                site = urllib.parse.unquote(segments[0])
                workstation = urllib.parse.unquote(segments[2])
                seq = _parse_positive_int(segments[3], 'seq')
                result = hub.lookup(site, workstation, seq)
                self._send_json(200, result._asdict())
                return True
            # /sites/{site}/tables/{table}/documents?ids=1,2
            if len(segments) == 4 and segments[1] == 'tables' \
                    and segments[3] == 'documents':
                site = urllib.parse.unquote(segments[0])
                table = urllib.parse.unquote(segments[2])
                ids = _parse_id_list(query.get('ids', ''))
                docs = hub.read_table_documents(site, table, ids)
                self._send_json(200, {'site': site, 'table': table,
                                      'documents': docs})
                return True

        # Migration source: session events / listing.
        if path == f'{MIGRATION_API_PREFIX}/sessions':
            sessions = [
                {
                    'session_id': s.session_id,
                    'site': s.site_id,
                    'cursor': s.cursor,
                    'cutover_done': s.cutover_done,
                }
                for s in reg.list_sessions()
            ]
            self._send_json(200, {'sessions': sessions})
            return True
        if path.startswith(f'{MIGRATION_API_PREFIX}/sessions/') \
                and path.endswith('/events'):
            sid = path[len(f'{MIGRATION_API_PREFIX}/sessions/'):-len('/events')]
            after = _parse_nonneg_int(query.get('after', '0'), 'after')
            wait = float(query.get('wait', '0.05'))
            batch = reg.poll(sid, after, wait=min(wait, 5.0))
            self._send_json(200, {
                'session_id': sid,
                'cursor': batch.cursor,
                'events': batch.events,
            })
            return True

        # Admin migration job status / listing.
        if path == f'{ADMIN_API_PREFIX}':
            jobs = [job.progress() for job in self.service.manager.list_jobs()]
            self._send_json(200, {'jobs': jobs})
            return True
        if path.startswith(f'{ADMIN_API_PREFIX}/'):
            job_id = path[len(f'{ADMIN_API_PREFIX}/'):]
            if '/' not in job_id:
                self._send_json(200, self.service.manager.get(job_id).progress())
                return True
        return False

    # -- POST routes -------------------------------------------------------

    def _route_post(self, path: str, body: Any) -> bool:
        hub = self.service.hub
        reg = self.service.source_registry

        prefix = f'{API_PREFIX}/sites/'
        if path.startswith(prefix):
            rest = path[len(prefix):]
            segments = rest.split('/')
            if len(segments) == 2 and segments[1] == 'publish':
                site = urllib.parse.unquote(segments[0])
                if not isinstance(body, dict):
                    raise InvalidRequest('publish body must be a JSON object')
                workstation = body.get('workstation', body.get('station'))
                seq = body.get('seq')
                items = body.get('items')
                result = hub.publish(site, str(workstation), seq, items)
                self._send_json(200, result._asdict())
                return True
            if len(segments) == 2 and segments[1] == 'acknowledge':
                site = urllib.parse.unquote(segments[0])
                if not isinstance(body, dict):
                    raise InvalidRequest('acknowledge body must be a JSON object')
                workstation = body.get('workstation', body.get('station'))
                upper = body.get('upper', body.get('watermark'))
                result = hub.acknowledge(site, str(workstation), upper)
                self._send_json(200, result._asdict())
                return True
            if len(segments) == 2 and segments[1] == 'read':
                site = urllib.parse.unquote(segments[0])
                targets = _read_targets(body)
                docs = hub.read_documents(site, targets)
                self._send_json(200, {'site': site, 'documents': docs})
                return True

        # Migration source: begin a session.
        if path == f'{MIGRATION_API_PREFIX}/sessions':
            site_id = str(body.get('site', body.get('site_id', '')))
            pdb = hub.get(site_id)
            session = reg.begin(site_id, pdb)
            self._send_json(200, {
                'session_id': session.session_id,
                'site': site_id,
                'cursor': session.cursor,
                'checkpoint': session.checkpoint,
            })
            return True
        if path.startswith(f'{MIGRATION_API_PREFIX}/sessions/') \
                and path.endswith('/cutover'):
            sid = path[
                len(f'{MIGRATION_API_PREFIX}/sessions/'):-len('/cutover')
            ]
            after = _parse_nonneg_int(
                body.get('after', 0) if isinstance(body, dict) else 0,
                'after',
            )
            result = reg.cutover(sid, after)
            self._send_json(200, result._asdict())
            return True

        # Admin: start a migration job on this (West) service.
        if path == f'{ADMIN_API_PREFIX}':
            if not isinstance(body, dict):
                raise InvalidRequest('migration request must be a JSON object')
            site_id = str(body.get('site', body.get('site_id', '')))
            source_url = str(body.get('source_url', ''))
            if not source_url:
                raise InvalidRequest("'source_url' is required")
            target_journal = body.get('target_journal')
            if not target_journal:
                data_root = str(body.get('data_root', './migration-data'))
                target_journal = os.path.join(
                    data_root, site_id, 'pub.log'
                )
            target_journal = os.path.abspath(str(target_journal))
            os.makedirs(os.path.dirname(target_journal), exist_ok=True)
            if os.path.exists(target_journal) and os.path.getsize(target_journal) > 0:
                raise InvalidRequest(
                    f'target journal {target_journal!r} already exists; '
                    'choose a fresh migration directory'
                )
            rate = parse_bandwidth(body.get('rate'))
            source = HttpMigrationSource(
                source_url,
                site_id=site_id,
                timeout=float(body.get('timeout', 60.0)),
                rate_limiter=RateLimiter(rate) if rate else None,
            )
            target = PublishDB(target_journal)
            job_id = 'job_' + os.urandom(8).hex()
            job = self.service.manager.start_job(
                job_id, source, target, site_id=site_id,
                limiter=None,
            )
            self._send_json(202, {'job_id': job_id, **job.progress()})
            return True
        if path.startswith(f'{ADMIN_API_PREFIX}/') \
                and path.endswith('/cutover'):
            job_id = path[len(f'{ADMIN_API_PREFIX}/'):-len('/cutover')]
            report = self.service.manager.cutover(job_id)
            self._send_json(200, report.to_dict())
            return True
        if path.startswith(f'{ADMIN_API_PREFIX}/') \
                and path.endswith('/cancel'):
            job_id = path[len(f'{ADMIN_API_PREFIX}/'):-len('/cancel')]
            self.service.manager.cancel(job_id)
            self._send_json(200, {'job_id': job_id, 'cancelled': True})
            return True
        return False

    # -- DELETE routes -----------------------------------------------------

    def _route_delete(self, path: str) -> bool:
        if path.startswith(f'{MIGRATION_API_PREFIX}/sessions/'):
            sid = path[len(f'{MIGRATION_API_PREFIX}/sessions/'):]
            self.service.source_registry.close(sid)
            self._send_json(200, {'session_id': sid, 'closed': True})
            return True
        if path.startswith(f'{ADMIN_API_PREFIX}/') \
                and path.endswith('/cancel'):
            job_id = path[len(f'{ADMIN_API_PREFIX}/'):-len('/cancel')]
            self.service.manager.cancel(job_id)
            self._send_json(200, {'job_id': job_id, 'cancelled': True})
            return True
        return False


def _parse_positive_int(value: Any, name: str) -> int:
    try:
        result = int(value)
    except (TypeError, ValueError) as exc:
        raise InvalidRequest(f'{name} must be a positive integer') from exc
    if isinstance(value, bool) or result <= 0:
        raise InvalidRequest(f'{name} must be a positive integer')
    return result


def _parse_nonneg_int(value: Any, name: str) -> int:
    try:
        result = int(value)
    except (TypeError, ValueError) as exc:
        raise InvalidRequest(f'{name} must be a non-negative integer') from exc
    if result < 0:
        raise InvalidRequest(f'{name} must be non-negative')
    return result


def _parse_id_list(raw: str) -> list[int]:
    if not raw.strip():
        raise InvalidRequest("query parameter 'ids' is required")
    ids: list[int] = []
    for part in raw.split(','):
        part = part.strip()
        if part:
            ids.append(_parse_positive_int(part, 'doc_id'))
    if not ids:
        raise InvalidRequest("query parameter 'ids' must contain doc ids")
    return ids


def _read_targets(body: Any) -> list[tuple[str, int]]:
    if not isinstance(body, dict):
        raise InvalidRequest('read body must be a JSON object')
    if 'targets' in body:
        targets = body['targets']
        if not isinstance(targets, list):
            raise InvalidRequest("'targets' must be a list of [table, doc_id]")
        result: list[tuple[str, int]] = []
        for target in targets:
            if not isinstance(target, (list, tuple)) or len(target) != 2:
                raise InvalidRequest(
                    'each target must be a [table, doc_id] pair'
                )
            table, doc_id = target
            result.append((str(table), _parse_positive_int(doc_id, 'doc_id')))
        return result
    table = body.get('table')
    doc_ids = body.get('doc_ids', body.get('ids'))
    if not isinstance(table, str) or not table:
        raise InvalidRequest("read requires 'targets' or 'table'")
    if not isinstance(doc_ids, list) or not doc_ids:
        raise InvalidRequest("'doc_ids' must be a non-empty list")
    return [
        (table, _parse_positive_int(doc_id, 'doc_id'))
        for doc_id in doc_ids
    ]


# ---------------------------------------------------------------------------
# HTTP client for workstations / load generators
# ---------------------------------------------------------------------------


class StationClient:
    """
    JSON client for :class:`PublishHTTPServer`.

    ``base_url`` may be swapped atomically (the access-config reload) while
    worker threads use the client; use :meth:`publish_with_retry` for the
    idempotent cutover-safe submission path.
    """

    def __init__(
        self,
        base_url: str,
        *,
        timeout: float = 15.0,
        headers: Optional[dict[str, str]] = None,
    ) -> None:
        self._base_url = base_url.rstrip('/')
        self._timeout = timeout
        self._headers = dict(headers or {})
        self._lock = threading.Lock()

    @property
    def base_url(self) -> str:
        with self._lock:
            return self._base_url

    def set_base_url(self, base_url: str) -> None:
        with self._lock:
            self._base_url = base_url.rstrip('/')

    def _request(
        self,
        method: str,
        path: str,
        body: Optional[dict[str, Any]] = None,
        query: Optional[dict[str, Any]] = None,
    ) -> Any:
        url = self.base_url + path
        if query:
            url += '?' + urllib.parse.urlencode(
                {k: str(v) for k, v in query.items() if v is not None}
            )
        data = None
        headers = dict(self._headers)
        if body is not None:
            data = json.dumps(
                body, separators=(',', ':'), ensure_ascii=False
            ).encode('utf-8')
            headers['Content-Type'] = 'application/json'
        request = urllib.request.Request(
            url, data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(request, timeout=self._timeout) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as exc:
            try:
                payload = json.loads(exc.read().decode('utf-8'))
            except Exception:
                payload = {}
            code = str(payload.get('error', f'http_{exc.code}'))
            message = str(payload.get('message', exc.reason))
            raise ServiceError(exc.code, code, message, payload) from exc
        except (urllib.error.URLError, OSError, TimeoutError) as exc:
            raise ServiceError(
                503, 'transport_error', f'cannot reach {url}: {exc}'
            ) from exc
        if not raw:
            return None
        return json.loads(raw.decode('utf-8'))

    # -- station API -------------------------------------------------------

    def publish(
        self,
        site: str,
        workstation: str,
        seq: int,
        items: list[tuple[str, int, Any]],
    ) -> PublishResult:
        payload = self._request(
            'POST',
            f'{API_PREFIX}/sites/{urllib.parse.quote(site)}/publish',
            body={
                'workstation': workstation,
                'seq': seq,
                'items': items,
            },
        )
        return PublishResult(
            status=str(payload['status']),
            version=payload.get('version'),
        )

    def lookup(
        self, site: str, workstation: str, seq: int
    ) -> LookupResult:
        payload = self._request(
            'GET',
            f'{API_PREFIX}/sites/{urllib.parse.quote(site)}'
            f'/receipts/{urllib.parse.quote(workstation)}/{seq}',
        )
        return LookupResult(
            status=str(payload['status']),
            version=payload.get('version'),
        )

    def acknowledge(
        self, site: str, workstation: str, upper: int
    ) -> AckResult:
        payload = self._request(
            'POST',
            f'{API_PREFIX}/sites/{urllib.parse.quote(site)}/acknowledge',
            body={'workstation': workstation, 'upper': upper},
        )
        return AckResult(watermark=int(payload['watermark']))

    def read(
        self, site: str, targets: list[tuple[str, int]]
    ) -> list[dict[str, Any]]:
        payload = self._request(
            'POST',
            f'{API_PREFIX}/sites/{urllib.parse.quote(site)}/read',
            body={'targets': targets},
        )
        return list(payload['documents'])

    def read_table(
        self, site: str, table: str, doc_ids: list[int]
    ) -> list[dict[str, Any]]:
        payload = self._request(
            'POST',
            f'{API_PREFIX}/sites/{urllib.parse.quote(site)}/read',
            body={'table': table, 'doc_ids': doc_ids},
        )
        return list(payload['documents'])

    def sites(self) -> list[dict[str, Any]]:
        return list(self._request('GET', f'{API_PREFIX}/sites')['sites'])

    def health(self) -> bool:
        try:
            payload = self._request('GET', f'{API_PREFIX}/health')
            return bool(payload.get('ok'))
        except ServiceError:
            return False

    def wait_ready(self, timeout: float = 30.0, interval: float = 0.1) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.health():
                return True
            threading.Event().wait(interval)
        return self.health()

    def publish_with_retry(
        self,
        site: str,
        workstation: str,
        seq: int,
        items: list[tuple[str, int, Any]],
        *,
        max_wait: float = 10.0,
        initial_backoff: float = 0.02,
        on_retry: Optional[Callable[[int, Exception], None]] = None,
    ) -> PublishResult:
        """
        Submit one idempotent request, retrying cutover/transport failures.

        The same ``(site, workstation, seq, items)`` is re-sent, so retries
        are safe: a committed request returns its original version (or
        ``acked``), and a request that never committed is applied once.
        """
        deadline = time.monotonic() + max_wait
        backoff = initial_backoff
        attempt = 0
        while True:
            attempt += 1
            try:
                return self.publish(site, workstation, seq, items)
            except ServiceError as exc:
                if not exc.retryable or time.monotonic() >= deadline:
                    raise
                if on_retry is not None:
                    on_retry(attempt, exc)
                threading.Event().wait(min(backoff, 0.2))
                backoff = min(backoff * 1.5, 0.2)


# ---------------------------------------------------------------------------
# Command line entry point
# ---------------------------------------------------------------------------


def main(argv: Optional[list[str]] = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(
        prog='python -m tinydb.service',
        description='Serve PublishDB stations over the shared JSON API.',
    )
    parser.add_argument('--config', help='path to a ServiceConfig JSON file')
    parser.add_argument('--host', default=None)
    parser.add_argument('--port', type=int, default=None)
    parser.add_argument('--site', help='single-site quick mode: site id')
    parser.add_argument('--journal', help='single-site quick mode journal')
    parser.add_argument('--source-json', dest='source_json', default=None)
    args = parser.parse_args(argv)

    if args.config:
        config = ServiceConfig.load(args.config)
    elif args.site and args.journal:
        config = ServiceConfig(
            host=args.host or '0.0.0.0',
            port=args.port or 8080,
            sites={
                args.site: {
                    'journal': args.journal,
                    'source_json': args.source_json,
                    'backup_dir': None,
                }
            },
        )
    else:
        parser.error('either --config or both --site and --journal are required')

    if args.host:
        config.host = args.host
    if args.port is not None:
        config.port = args.port

    hub, _pdbs = open_hub_from_config(config)
    server = create_server(config.host, config.port, hub, config=config)

    stop_event = threading.Event()

    def _handle_signal(signum: int, frame: Any) -> None:  # noqa: ARG001
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    thread = threading.Thread(
        target=server.serve_forever, name='publish-http', daemon=True
    )
    thread.start()
    bound_host, bound_port = server.server_address[:2]
    print(
        f'PublishDB service listening on {bound_host}:{bound_port} '
        f'configured={config.host}:{config.port} sites={hub.site_ids()}',
        flush=True,
    )
    try:
        stop_event.wait()
    finally:
        server.shutdown()
        server.server_close()
        hub.close_all()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())

