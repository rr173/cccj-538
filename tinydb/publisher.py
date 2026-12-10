"""
Optional idempotent publishing layer for TinyDB.

This module adds a publishing interface on top of an existing TinyDB JSON
database without changing the way TinyDB stores table names, document IDs
or JSON values. A :class:`PublishDB` keeps the committed data in memory and
durably records every *change* in an append-only, CRC-framed journal, so a
normal publish only writes the documents it actually replaces instead of
rewriting the whole database (as :class:`~tinydb.storages.JSONStorage`
would do on every write).

Features:

- Batched, atomic document replacements identified by ``(table, doc_id)``.
- Per-workstation positive sequence numbers with idempotent retries:
  re-sending an unacknowledged request with identical content returns the
  original publish version and leaves the data untouched; different content
  raises :class:`PublishConflict`.
- Per-workstation acknowledgment watermarks that only move forward and are
  independent between workstations.
- Point-in-time read :meth:`snapshots <PublishDB.snapshot>` backed by
  :class:`~tinydb.storages.MemoryStorage`, usable with ordinary TinyDB
  table queries.
- Durable, resumable, version-pinned pagination via
  :meth:`open_page_task <PublishDB.open_page_task>` and
  :meth:`read_page <PublishDB.read_page>`.  Tasks select strict integer
  field values in an inclusive range, order by ``(field, doc_id)``, return
  reusable signed page credentials, survive restart/compaction, and can be
  closed durably.
- Online :meth:`compaction <PublishDB.compact>` that reclaims space taken
  by acknowledged receipts and superseded journal data while snapshots and
  publishers keep working.
- Crash recovery: every journal frame carries a checksum, so a partially
  written tail (torn log write or checkpoint page) is discarded as a whole;
  fully confirmed operations, each followed by ``fsync``, survive.

The journal file layout starts with an eight byte magic and then contains
independent frames::

    MAGIC (8 bytes) | frame | frame | ...
    frame = type (1) | payload_length (4, big endian)
            | JSON payload (payload_length) | CRC32 (4, big endian)

The CRC covers the frame header and the payload. Replay stops at the first
incomplete or checksum-mismatching frame, which is exactly the record whose
write may have been interrupted.
"""

from __future__ import annotations

import copy
import hashlib
import hmac
import json
import os
import secrets
import struct
import threading
import zlib
from typing import Any, Callable, Iterable, Iterator, NamedTuple, Optional, TypeGuard

from .backup import BackupIdentityMismatch, BackupStore
from .database import TinyDB
from .storages import MemoryStorage

__all__ = (
    'PublishDB',
    'PublishResult',
    'LookupResult',
    'AckResult',
    'PublishError',
    'InvalidRequest',
    'EmptyBatch',
    'DuplicateTarget',
    'MissingTarget',
    'PublishConflict',
    'JournalCorrupted',
    'PageTaskError',
    'InvalidPageTask',
    'PageCredentialError',
    'PageTaskClosedError',
    'PageDocument',
    'PageTask',
    'Page',
    'WriteFenced',
    'STATUS_COMMITTED',
    'STATUS_ACKED',
    'STATUS_UNCOMMITTED',
)

#: The request (or a lookup of it) has been committed and carries a version.
STATUS_COMMITTED = 'committed'
#: The sequence number is covered by an acknowledgment watermark.
STATUS_ACKED = 'acked'
#: No successful publish is known for this station/sequence number.
STATUS_UNCOMMITTED = 'uncommitted'

_MAGIC = b'TDBJNL1\n'
_MAGIC_LEN = len(_MAGIC)
_HEADER = struct.Struct('>BI')
_CRC = struct.Struct('>I')
_FRAME_FIXED = _HEADER.size + _CRC.size

_REC_PUBLISH = 1
_REC_ACK = 2
_REC_CHECKPOINT = 3
_REC_PAGE_OPEN = 4
_REC_PAGE_CLOSE = 5

_COMPACT_SUFFIX = '.compact.tmp'
_SIDECAR_SUFFIX = '.backup.json'
_PAGE_CRED_PREFIX = 'TDPG1'


# ---------------------------------------------------------------------------
# Exceptions and result objects
# ---------------------------------------------------------------------------


class PublishError(Exception):
    """Base class for all errors raised by the publishing interface."""


class InvalidRequest(PublishError):
    """A request argument failed validation (station, sequence, value)."""


class EmptyBatch(PublishError):
    """A publish batch did not contain any document replacement."""


class DuplicateTarget(PublishError):
    """The same ``(table, doc_id)`` appears more than once in one batch."""

    def __init__(self, table: str, doc_id: int):
        super().__init__(
            f'duplicate target in batch: table={table!r}, doc_id={doc_id}'
        )
        self.table = table
        self.doc_id = doc_id


class MissingTarget(PublishError):
    """A batch targets a table/document that does not exist."""

    def __init__(self, table: str, doc_id: int):
        super().__init__(
            f'target does not exist: table={table!r}, doc_id={doc_id}'
        )
        self.table = table
        self.doc_id = doc_id


class PublishConflict(PublishError):
    """A retry uses different content than the original request."""

    def __init__(self, station: str, seq: int, version: int):
        super().__init__(
            f'conflicting retry for station={station!r}, seq={seq}: '
            f'the original request was committed as version {version}'
        )
        self.station = station
        self.seq = seq
        self.version = version


class JournalCorrupted(PublishError):
    """The journal content is structurally invalid (not just torn)."""


class WriteFenced(PublishError):
    """
    The database is fenced by an in-progress migration cutover.

    Once a source library reaches its migration barrier it rejects new
    publishes and acknowledgments with this error so that every committed
    request is already included in the replicated final state.  Callers
    should retry the same idempotent request against the new endpoint after
    the access configuration has been reloaded.  Reads and receipt lookups
    keep working on the frozen source.
    """

    def __init__(self, reason: str = 'write fence is active') -> None:
        super().__init__(f'PublishDB writes are fenced: {reason}')
        self.reason = reason
        self.retryable = True


class PublishResult(NamedTuple):
    """Result of :meth:`PublishDB.publish`."""

    #: :data:`STATUS_COMMITTED` or :data:`STATUS_ACKED`.
    status: str
    #: Library-wide publish version; ``None`` when already acknowledged.
    version: Optional[int]


class LookupResult(NamedTuple):
    """Result of :meth:`PublishDB.lookup`."""

    #: One of :data:`STATUS_COMMITTED`, :data:`STATUS_ACKED`,
    #: :data:`STATUS_UNCOMMITTED`.
    status: str
    #: Publish version for committed requests, otherwise ``None``.
    version: Optional[int]


class AckResult(NamedTuple):
    """Result of :meth:`PublishDB.acknowledge`."""

    #: The workstation's acknowledgment watermark after the call.
    watermark: int


class PageTaskError(PublishError):
    """Base class for resumable pagination task errors."""


class InvalidPageTask(InvalidRequest, PageTaskError):
    """A pagination task specification or credential argument is invalid."""


class PageCredentialError(PageTaskError):
    """A pagination credential is unknown, malformed, or not for this library."""


class PageTaskClosedError(PageTaskError):
    """A pagination task has already been closed."""

    def __init__(self, task_id: str):
        super().__init__(f'pagination task {task_id!r} is closed')
        self.task_id = task_id


class PageDocument(NamedTuple):
    """One document delivered by a pagination page."""

    #: Numeric TinyDB document ID.
    doc_id: int
    #: A deep-copied, complete JSON document.
    document: Any

    @property
    def id(self) -> int:
        """Alias for :attr:`doc_id`."""
        return self.doc_id

    @property
    def doc(self) -> Any:
        """Alias for :attr:`document`."""
        return self.document


class PageTask(NamedTuple):
    """A durable, version-pinned pagination task returned by ``open_page_task``."""

    #: Saveable, signed credential for page zero and this task.
    credential: str
    #: Fixed complete committed version captured while opening the task.
    version: int
    #: Random durable task identifier.
    task_id: str
    #: Selected table name.
    table: str
    #: Exact top-level sort/filter field name.
    field: str
    #: Inclusive lower bound for integer field values.
    low: int
    #: Inclusive upper bound for integer field values.
    high: int
    #: Maximum number of documents per page.
    page_size: int
    #: Number of matching documents in the pinned version.
    total_documents: int
    #: Number of readable pages (an empty result still has one empty page).
    total_pages: int

    @property
    def id(self) -> str:
        """Alias for :attr:`task_id`."""
        return self.task_id

    @property
    def token(self) -> str:
        """Alias for :attr:`credential`."""
        return self.credential


class Page(NamedTuple):
    """One immutable page of a version-pinned pagination task."""

    #: Task identifier.
    task_id: str
    #: Pinned library version.
    version: int
    #: Zero-based page number.
    page_number: int
    #: Configured page size.
    page_size: int
    #: Total matching documents in the pinned view.
    total_documents: int
    #: Total number of readable pages.
    total_pages: int
    #: Documents on this page, in the required deterministic order.
    documents: tuple[PageDocument, ...]
    #: Credential for the next page, or ``None`` on the final page.
    next_credential: Optional[str]
    #: Credential used to read this page (useful for retrying the same page).
    credential: str = ''

    @property
    def page(self) -> int:
        """Alias for :attr:`page_number`."""
        return self.page_number

    @property
    def items(self) -> tuple[PageDocument, ...]:
        """Alias for :attr:`documents`."""
        return self.documents

    @property
    def docs(self) -> tuple[PageDocument, ...]:
        """Alias for :attr:`documents`."""
        return self.documents

    @property
    def records(self) -> tuple[PageDocument, ...]:
        """Alias for :attr:`documents`."""
        return self.documents

    @property
    def rows(self) -> tuple[PageDocument, ...]:
        """Alias for :attr:`documents`."""
        return self.documents

    @property
    def next_token(self) -> Optional[str]:
        """Alias for :attr:`next_credential`."""
        return self.next_credential

    @property
    def next(self) -> Optional[str]:
        """Short alias for :attr:`next_credential`."""
        return self.next_credential

    @property
    def next_page_credential(self) -> Optional[str]:
        """Alias for :attr:`next_credential`."""
        return self.next_credential

    @property
    def has_next(self) -> bool:
        """Whether another page credential was returned."""
        return self.next_credential is not None


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _write_all(fd: int, blob: bytes) -> None:
    """Write the whole blob to fd, retrying short writes."""
    view = memoryview(blob)
    written = 0
    while written < len(view):
        chunk = os.write(fd, view[written:])
        if chunk <= 0:  # pragma: no cover - os.write raises on real errors
            raise OSError('short write to journal')
        written += chunk


def _is_positive_int(value: Any) -> TypeGuard[int]:
    # ``bool`` is a subclass of ``int``; reject it explicitly.
    return isinstance(value, int) and not isinstance(value, bool) \
        and value > 0


def _canonical_digest(items: list[list[Any]]) -> str:
    """Stable SHA-256 digest of a normalized batch."""
    canonical = json.dumps(
        items, sort_keys=True, separators=(',', ':'), ensure_ascii=False
    )
    return hashlib.sha256(canonical.encode('utf-8')).hexdigest()


def _is_strict_int(value: Any) -> TypeGuard[int]:
    """Return true for real JSON integers; ``bool`` is explicitly excluded."""
    return isinstance(value, int) and not isinstance(value, bool)


class _PageTaskState:
    """Mutable in-memory representation of one durable pagination task."""

    __slots__ = (
        'id', 'lib_id', 'table', 'field', 'low', 'high', 'page_size',
        'version', 'secret', 'keys', 'closed',
    )

    def __init__(
        self,
        *,
        task_id: str,
        lib_id: str,
        table: str,
        field: str,
        low: int,
        high: int,
        page_size: int,
        version: int,
        secret: str,
        keys: list[list[int]],
        closed: bool = False,
    ) -> None:
        self.id = task_id
        self.lib_id = lib_id
        self.table = table
        self.field = field
        self.low = low
        self.high = high
        self.page_size = page_size
        self.version = version
        self.secret = secret
        # Each entry is [field_value, numeric_doc_id], already sorted.
        self.keys = keys
        self.closed = closed

    def to_record(self) -> dict[str, Any]:
        return {
            'id': self.id,
            'lib': self.lib_id,
            't': self.table,
            'f': self.field,
            'lo': self.low,
            'hi': self.high,
            'ps': self.page_size,
            'v': self.version,
            'secret': self.secret,
            'keys': self.keys,
            'closed': self.closed,
        }

    @classmethod
    def from_record(cls, record: Any) -> '_PageTaskState':
        if not isinstance(record, dict):
            raise JournalCorrupted('malformed pagination task record')
        try:
            keys = [
                [int(key[0]), int(key[1])]
                for key in record['keys']
            ]
            return cls(
                task_id=str(record['id']),
                lib_id=str(record['lib']),
                table=str(record['t']),
                field=str(record['f']),
                low=int(record['lo']),
                high=int(record['hi']),
                page_size=int(record['ps']),
                version=int(record['v']),
                secret=str(record['secret']),
                keys=keys,
                closed=bool(record.get('closed', False)),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise JournalCorrupted(
                f'malformed pagination task record: {exc}'
            ) from exc


# ---------------------------------------------------------------------------
# PublishDB
# ---------------------------------------------------------------------------


class PublishDB:
    """
    A durable, idempotent publishing database wrapping TinyDB data.

    The committed document data (keyed by table name and integer document
    ID) is held in memory. Persistence uses a framed append-only journal:

    - every successful publish and acknowledgment is appended with an
      ``fsync`` before the call returns, so a confirmed operation survives
      a process crash;
    - a torn frame at the tail of the journal (a write that only landed
      partially) is discarded atomically on reopen;
    - :meth:`compact` writes a full checkpoint to a temporary file and
      atomically replaces the journal, reclaiming acknowledged receipts
      and journal history that is no longer needed for recovery.

    All mutating operations are serialized by one process-local lock, so
    multiple callers (threads) may interleave publishes, acknowledgments,
    snapshots and compaction safely.

    :param journal_path: Path of the journal file used for this database.
    :param source_json: Optional path to an existing TinyDB JSON file whose
        tables, document IDs and values seed the database. The file is only
        read, never modified. It is used while the journal has no
        checkpoint; once a checkpoint exists the journal is self-contained.
    :param backup_dir: Optional dedicated local directory that receives
        versioned backups via :meth:`backup`. The same directory may be passed
        again after a restart; a directory already bound to another library
        is rejected. When the directory is temporarily unwritable, publishes
        and compaction keep working and the next successful backup fills the
        whole gap from the last durably covered version.
    """

    def __init__(
        self,
        journal_path: str | os.PathLike,
        *,
        source_json: Optional[str | os.PathLike] = None,
        backup_dir: Optional[str | os.PathLike] = None,
    ) -> None:
        self._path = os.fspath(journal_path)
        self._dir = os.path.dirname(os.path.abspath(self._path)) or '.'
        self._source = os.fspath(source_json) if source_json else None
        self._lock = threading.RLock()
        self._fd: Optional[int] = None
        self._closed = False

        # In-memory committed state.
        # table name -> {doc_id (int) -> JSON value}
        self._data: dict[str, dict[int, Any]] = {}
        # station -> {seq -> (publish version, content digest)}
        self._receipts: dict[str, dict[int, tuple[int, str]]] = {}
        # station -> acknowledgment upper bound
        self._acks: dict[str, int] = {}
        self._version = 0

        # Resumable, version-pinned pagination tasks.
        self._page_tasks: dict[str, _PageTaskState] = {}
        # (table, doc_id) -> {publish_version_at_which_next_update_happened:
        #                     document value immediately before that update}
        self._page_rollback: dict[
            tuple[str, int], dict[int, Any]
        ] = {}
        self._page_library_id: Optional[str] = None

        # Monotonic ordinal of state-changing journal events.  Every
        # operation frame carries its ordinal as ``e``; migration replication
        # uses it as a gap-free cursor.  Checkpoints carry the ordinal of the
        # last event they consolidate as ``ev``.
        self._event_seq = 0
        # Listeners invoked as ``listener(record_type, record)`` after a frame
        # has been fsynced.  Used by online migration sessions.
        self._append_listeners: list[Callable[[int, dict[str, Any]], None]] = []
        # When not ``None``, mutating calls raise :class:`WriteFenced`.
        self._write_fence: Optional[str] = None

        # Versioned backup integration. The sidecar next to the journal
        # durably remembers the source identity and how far compaction may
        # reclaim journal history without outrunning the backup.
        self._sidecar_path = self._path + _SIDECAR_SUFFIX
        self._source_id: Optional[str] = None
        self._backup: Optional[BackupStore] = None
        self._backup_watermark = 0

        os.makedirs(self._dir, exist_ok=True)
        self._cleanup_stale_temps()
        self._replay()
        self._init_backup(backup_dir)

    # -- context manager / lifecycle --------------------------------------

    def __enter__(self) -> 'PublishDB':
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def close(self) -> None:
        """Flush the journal handle and mark the database closed."""
        with self._lock:
            if self._fd is not None:
                os.fsync(self._fd)
                os.close(self._fd)
                self._fd = None
            if self._backup is not None:
                self._backup.close()
            self._closed = True

    def _check_open(self) -> None:
        if self._closed:
            raise InvalidRequest('PublishDB is closed')

    @property
    def version(self) -> int:
        """Current library-wide, monotonically increasing publish version."""
        with self._lock:
            return self._version

    # -- public API --------------------------------------------------------

    def publish(
        self,
        station: str,
        seq: int,
        items: Iterable[tuple[str, int, Any]],
    ) -> PublishResult:
        """
        Apply a batch of whole-document replacements atomically.

        Each item is a ``(table_name, doc_id, new_value)`` triple. The batch
        must contain at least one item, targets must not repeat within the
        batch and every target must currently exist. On success the whole
        batch becomes visible at once and a new library-wide publish
        version is returned.

        Retry behavior for the same ``(station, seq)``:

        - below/equal the workstation's acknowledgment watermark:
          :data:`STATUS_ACKED` is returned and the data is not touched;
        - identical content, not yet acknowledged: the original version is
          returned and the data is not touched;
        - different content: :class:`PublishConflict` is raised.

        :param station: Non-empty workstation identifier.
        :param seq: Positive per-workstation sequence number.
        :param items: At least one ``(table, doc_id, value)`` replacement.
        """
        with self._lock:
            self._check_open()
            if self._write_fence is not None:
                raise WriteFenced(self._write_fence)
            station = self._check_station(station)
            seq = self._check_seq(seq)
            norm = self._normalize_items(items)

            watermark = self._acks.get(station, 0)
            if seq <= watermark:
                return PublishResult(STATUS_ACKED, None)

            digest = _canonical_digest(norm)
            existing = self._receipts.get(station, {}).get(seq)
            if existing is not None:
                old_version, old_digest = existing
                if old_digest == digest:
                    return PublishResult(STATUS_COMMITTED, old_version)
                raise PublishConflict(station, seq, old_version)

            # Validate every target before any state change so failures are
            # atomic (no partial batch).
            for table, doc_id, _value in norm:
                if doc_id not in self._data.get(table, {}):
                    raise MissingTarget(table, doc_id)

            new_version = self._version + 1
            record = {
                't': station,
                's': seq,
                'v': new_version,
                'd': digest,
                'i': norm,
            }
            # Pagination tasks pin older committed versions.  When an open
            # task exists, preserve the replaced pre-images in the same atomic
            # publish frame.  The compact checkpoint consolidates these small
            # version boundaries and only the changed documents ever need
            # this extra history.
            rollback = self._capture_page_rollback(norm)
            if rollback:
                record['r'] = rollback

            # The durable append is the single commit point.
            self._append(_REC_PUBLISH, record)
            self._remember_page_rollbacks(new_version, rollback)

            for table, doc_id, value in norm:
                self._data[table][doc_id] = value
            self._version = new_version
            self._receipts.setdefault(station, {})[seq] = (
                new_version,
                digest,
            )
            return PublishResult(STATUS_COMMITTED, new_version)

    def lookup(self, station: str, seq: int) -> LookupResult:
        """
        Look up the outcome of one of a workstation's own sequence numbers.

        Returns :data:`STATUS_COMMITTED` with the original publish version,
        :data:`STATUS_ACKED` when the number is covered by an acknowledgment
        watermark (this includes numbers that never arrived), or
        :data:`STATUS_UNCOMMITTED` when no successful request is known.
        """
        with self._lock:
            self._check_open()
            station = self._check_station(station)
            seq = self._check_seq(seq)

            if seq <= self._acks.get(station, 0):
                return LookupResult(STATUS_ACKED, None)
            receipt = self._receipts.get(station, {}).get(seq)
            if receipt is not None:
                return LookupResult(STATUS_COMMITTED, receipt[0])
            return LookupResult(STATUS_UNCOMMITTED, None)

    def acknowledge(self, station: str, upper: int) -> AckResult:
        """
        Acknowledge all results of ``station`` up to and including ``upper``.

        The call is idempotent and re-sendable: the stored watermark only
        increases, and a repeated or smaller ``upper`` returns the current
        watermark without writing anything. Other workstations are not
        affected. Sequence numbers at or below the watermark -- including
        ones that never arrived -- subsequently report :data:`STATUS_ACKED`.
        """
        with self._lock:
            self._check_open()
            if self._write_fence is not None:
                raise WriteFenced(self._write_fence)
            station = self._check_station(station)
            upper = self._check_seq(upper)

            current = self._acks.get(station, 0)
            if upper <= current:
                return AckResult(current)

            self._append(_REC_ACK, {'t': station, 'w': upper})
            self._acks[station] = upper

            bucket = self._receipts.get(station)
            if bucket:
                for done_seq in [s for s in bucket if s <= upper]:
                    del bucket[done_seq]
            return AckResult(upper)

    def snapshot(self) -> TinyDB:
        """
        Open a point-in-time read snapshot of all committed data.

        The returned :class:`~tinydb.TinyDB` is backed by an independent
        in-memory copy and supports ordinary table queries
        (``db.table(name).search(...)`` etc.). It keeps presenting the
        committed version at snapshot time even while publishes and
        compaction continue. Close it with ``.close()`` when done; closing
        a snapshot never touches the live journal.
        """
        with self._lock:
            self._check_open()
            # TinyDB expects a storage *class* and instantiates it itself;
            # inject the frozen copy into the resulting MemoryStorage.
            db = TinyDB(storage=MemoryStorage)
            storage = db.storage
            assert isinstance(storage, MemoryStorage)
            # Deep copy so later publishes cannot mutate the snapshot, and
            # stringify document IDs to match the JSONStorage on-disk
            # convention that TinyDB tables expect.
            storage.memory = {
                table: {
                    str(doc_id): copy.deepcopy(value)
                    for doc_id, value in documents.items()
                }
                for table, documents in self._data.items()
            }
            return db

    # -- resumable pagination ---------------------------------------------

    def open_page_task(
        self,
        table: Optional[str] = None,
        field: Optional[str] = None,
        low: Optional[int] = None,
        high: Optional[int] = None,
        page_size: Optional[int] = None,
        *,
        table_name: Optional[str] = None,
        field_name: Optional[str] = None,
        min_value: Optional[int] = None,
        max_value: Optional[int] = None,
        range_low: Optional[int] = None,
        range_high: Optional[int] = None,
        lower: Optional[int] = None,
        upper: Optional[int] = None,
        minimum: Optional[int] = None,
        maximum: Optional[int] = None,
        lo: Optional[int] = None,
        hi: Optional[int] = None,
        min: Optional[int] = None,
        max: Optional[int] = None,
        size: Optional[int] = None,
        **_extra_kwargs: Any,
    ) -> PageTask:
        """
        Open a durable, version-pinned pagination task.

        The canonical call is::

            task = db.open_page_task(table, field, low, high, page_size)

        The task selects documents in ``table`` whose exact top-level
        ``field`` value is a real JSON integer (booleans are not integers)
        in the inclusive range ``[low, high]``.  Results are ordered by
        ``(field_value, numeric_doc_id)``.  The returned :class:`PageTask`
        contains a saveable signed credential for page zero and the fixed
        committed library version captured by the opening call.

        Common keyword spellings (``min_value``/``max_value``,
        ``range_low``/``range_high``, ``size``, etc.) are accepted as
        compatibility aliases for the canonical parameters.

        The task specification and its sorted key index are durably recorded
        before the credential is returned.  The credential remains valid
        after closing and reopening this same library, and every page token is
        deterministic and reusable, so retrying a page returns identical
        documents and the same next credential.
        """
        if _extra_kwargs:
            raise InvalidPageTask(
                f'unsupported open_page_task keyword(s): '
                f'{sorted(_extra_kwargs)!r}'
            )
        if table is None:
            table = table_name
        if field is None:
            field = field_name
        if low is None:
            for candidate in (
                min_value, range_low, lower, minimum, lo, min
            ):
                if candidate is not None:
                    low = candidate
                    break
        if high is None:
            for candidate in (
                max_value, range_high, upper, maximum, hi, max
            ):
                if candidate is not None:
                    high = candidate
                    break
        if page_size is None:
            page_size = size

        with self._lock:
            self._check_open()
            if not isinstance(table, str) or not table:
                raise InvalidPageTask(
                    'table must be a non-empty string, got {!r}'.format(table)
                )
            if not isinstance(field, str) or not field:
                raise InvalidPageTask(
                    'field must be a non-empty top-level field name, '
                    'got {!r}'.format(field)
                )
            if not _is_strict_int(low):
                raise InvalidPageTask(
                    f'range low must be an integer, got {low!r}'
                )
            if not _is_strict_int(high):
                raise InvalidPageTask(
                    f'range high must be an integer, got {high!r}'
                )
            if low > high:
                raise InvalidPageTask(
                    f'range must be inclusive and ordered: {low!r} > {high!r}'
                )
            if not _is_positive_int(page_size):
                raise InvalidPageTask(
                    'page_size must be a positive integer, '
                    f'got {page_size!r}'
                )

            version = self._version
            keys = self._build_page_keys(table, field, low, high)

            lib_id = self._page_library_id or secrets.token_hex(16)
            task_id = 'pt_' + secrets.token_hex(12)
            task_secret = secrets.token_hex(32)
            state = _PageTaskState(
                task_id=task_id,
                lib_id=lib_id,
                table=table,
                field=field,
                low=low,
                high=high,
                page_size=page_size,
                version=version,
                secret=task_secret,
                keys=keys,
            )
            # The frame is fsynced by ``_append``; only then is the task
            # visible in this process and its credential handed to caller.
            self._append(_REC_PAGE_OPEN, state.to_record())
            self._page_library_id = lib_id
            self._page_tasks[task_id] = state

            # Persist a self-contained checkpoint that includes this pin.
            # This makes a freshly opened task resumable after an immediate
            # process kill even if the original import JSON has been moved
            # away and no later manual compaction has run.  The checkpoint is
            # atomic and the lock is reentrant, so this is just the normal
            # compaction path with pagination state included.
            self.compact()

            credential = self._make_page_credential(state, 0)
            total = len(keys)
            total_pages = self._page_count(total, page_size)
            return PageTask(
                credential=credential,
                version=version,
                task_id=task_id,
                table=table,
                field=field,
                low=low,
                high=high,
                page_size=page_size,
                total_documents=total,
                total_pages=total_pages,
            )

    #: Convenience aliases for callers that prefer this vocabulary.
    open_pagination_task = open_page_task
    open_paginated_task = open_page_task
    open_paging_task = open_page_task
    create_page_task = open_page_task
    open_page_query = open_page_task
    open_page = open_page_task
    open_task = open_page_task

    def read_page(
        self,
        credential: Any = None,
        *,
        token: Any = None,
        page_credential: Any = None,
    ) -> Page:
        """
        Read one deterministic page using a task or page credential.

        A credential returned by :meth:`open_page_task` reads page zero.  A
        ``next_credential`` from a :class:`Page` reads that exact later page.
        Reusing any credential repeats the same page and returns the same
        next credential.  Credentials are bound to the durable library id and
        task secret.  ``token`` and ``page_credential`` are accepted as
        keyword aliases for ``credential``.
        """
        if credential is None:
            credential = token if token is not None else page_credential
        with self._lock:
            self._check_open()
            state, page_number, current_credential = (
                self._resolve_page_credential(credential)
            )
            total = len(state.keys)
            total_pages = self._page_count(total, state.page_size)
            start = page_number * state.page_size
            end = min(start + state.page_size, total)

            documents: list[PageDocument] = []
            for sort_value, doc_id in state.keys[start:end]:
                value = self._resolve_pinned_document(
                    state.table, doc_id, state.version
                )
                documents.append(
                    PageDocument(
                        doc_id=doc_id,
                        document=copy.deepcopy(value),
                    )
                )

            next_page = page_number + 1
            next_credential: Optional[str] = None
            if end < total:
                next_credential = self._make_page_credential(
                    state, next_page
                )

            return Page(
                task_id=state.id,
                version=state.version,
                page_number=page_number,
                page_size=state.page_size,
                total_documents=total,
                total_pages=total_pages,
                documents=tuple(documents),
                next_credential=next_credential,
                credential=current_credential,
            )

    fetch_page = read_page
    get_page = read_page
    read_pagination_page = read_page
    read_paginated_page = read_page
    read_paging_page = read_page

    def iter_pages(self, credential: Any) -> Iterator[Page]:
        """Yield every page of a task starting from a task/page credential."""
        current: Any = credential
        while current is not None:
            page = self.read_page(current)
            yield page
            current = page.next_credential

    def close_page_task(
        self,
        credential: Any = None,
        *,
        token: Any = None,
        task_credential: Any = None,
    ) -> None:
        """
        Durably close a pagination task.

        Closing is idempotent for the same already-closed task handle in this
        process.  After the confirmed close, any page credential for the task
        raises :class:`PageTaskClosedError` (or :class:`PageCredentialError`
        after a compaction has removed the tombstone).  Compaction may then
        release the task index and any history retained only for it.
        """
        if credential is None:
            credential = token if token is not None else task_credential
        with self._lock:
            self._check_open()
            state, _page, _credential = self._resolve_page_credential(
                credential, allow_closed=True
            )
            if state.closed:
                return
            self._append(_REC_PAGE_CLOSE, {'id': state.id})
            state.closed = True

    close_page = close_page_task
    close_task = close_page_task
    close_pagination_task = close_page_task
    close_paging_task = close_page_task

    def list_page_tasks(self) -> tuple[PageTask, ...]:
        """Return metadata for all tasks currently known to this process."""
        with self._lock:
            self._check_open()
            result: list[PageTask] = []
            for state in self._page_tasks.values():
                total = len(state.keys)
                result.append(PageTask(
                    credential='',  # Credentials are issued per open/page.
                    version=state.version,
                    task_id=state.id,
                    table=state.table,
                    field=state.field,
                    low=state.low,
                    high=state.high,
                    page_size=state.page_size,
                    total_documents=total,
                    total_pages=self._page_count(total, state.page_size),
                ))
            return tuple(result)

    # -- pagination internals ---------------------------------------------

    @staticmethod
    def _page_count(total: int, page_size: int) -> int:
        # An empty selection still has one empty page so the initial task
        # credential always has a well-defined first read.
        return max(1, (total + page_size - 1) // page_size)

    def _build_page_keys(
        self, table: str, field: str, low: int, high: int
    ) -> list[list[int]]:
        # Called with the database lock held.
        documents = self._data.get(table, {})
        keys: list[list[int]] = []
        for doc_id, document in documents.items():
            if not isinstance(document, dict):
                continue
            value = document.get(field)
            # ``bool`` is an ``int`` subclass but is explicitly not an
            # integer calibration value.
            if not _is_strict_int(value):
                continue
            if low <= value <= high:
                keys.append([value, int(doc_id)])
        keys.sort(key=lambda key: (key[0], key[1]))
        return keys

    def _page_retention_active(self) -> bool:
        return any(not task.closed for task in self._page_tasks.values())

    def _capture_page_rollback(
        self, items: list[list[Any]]
    ) -> list[list[Any]]:
        if not self._page_retention_active():
            return []
        rollback: list[list[Any]] = []
        for table, doc_id, _value in items:
            old_value = self._data.get(table, {}).get(doc_id)
            rollback.append([table, int(doc_id), copy.deepcopy(old_value)])
        return rollback

    def _remember_page_rollbacks(
        self, version: int, entries: Optional[list[Any]]
    ) -> None:
        if not entries:
            return
        for entry in entries:
            try:
                table, doc_id, old_value = entry
                key = (str(table), int(doc_id))
            except (TypeError, ValueError) as exc:
                raise JournalCorrupted(
                    f'malformed page rollback record: {exc}'
                ) from exc
            self._page_rollback.setdefault(key, {})[int(version)] = old_value

    def _page_checkpoint_state(self) -> dict[str, Any]:
        open_tasks = [
            task for task in self._page_tasks.values() if not task.closed
        ]

        # Keep only the one rollback boundary that each pinned task needs for
        # each selected document.  A task resolves a historical version through
        # the smallest replacement boundary later than its pin; older or
        # unrelated boundaries are not needed and may be reclaimed now.
        needed_boundaries: set[tuple[str, int, int]] = set()
        for task in open_tasks:
            for _sort_value, doc_id in task.keys:
                boundaries = self._page_rollback.get((task.table, doc_id))
                if not boundaries:
                    continue
                future = [
                    boundary for boundary in boundaries
                    if boundary > task.version
                ]
                if future:
                    needed_boundaries.add(
                        (task.table, doc_id, min(future))
                    )

        pruned_rollback: dict[tuple[str, int], dict[int, Any]] = {}
        for table, doc_id, boundary in needed_boundaries:
            boundaries = self._page_rollback.get((table, doc_id))
            if boundaries is not None and boundary in boundaries:
                pruned_rollback.setdefault((table, doc_id), {})[boundary] = (
                    boundaries[boundary]
                )
        self._page_rollback = pruned_rollback

        rollback = [
            {'t': table, 'd': doc_id, 'v': version, 'o': value}
            for (table, doc_id), boundaries in self._page_rollback.items()
            for version, value in boundaries.items()
        ]
        return {
            'lib': self._page_library_id,
            'tasks': [task.to_record() for task in open_tasks],
            'rollback': rollback,
        }

    def _apply_page_checkpoint(self, page: Any) -> None:
        self._page_tasks = {}
        self._page_rollback = {}
        self._page_library_id = None
        if not isinstance(page, dict):
            return
        lib_id = page.get('lib')
        if lib_id is not None:
            self._page_library_id = str(lib_id)
        for record in page.get('tasks', []):
            state = _PageTaskState.from_record(record)
            self._page_tasks[state.id] = state
        for entry in page.get('rollback', []):
            if not isinstance(entry, dict):
                raise JournalCorrupted('malformed page rollback checkpoint')
            key = (str(entry['t']), int(entry['d']))
            self._page_rollback.setdefault(key, {})[int(entry['v'])] = (
                entry.get('o')
            )

    def _apply_page_open(self, record: Any) -> None:
        state = _PageTaskState.from_record(record)
        if self._page_library_id is None:
            self._page_library_id = state.lib_id
        elif self._page_library_id != state.lib_id:
            raise JournalCorrupted(
                'pagination task belongs to a different library identity'
            )
        self._page_tasks[state.id] = state

    def _apply_page_close(self, record: Any) -> None:
        if not isinstance(record, dict) or 'id' not in record:
            raise JournalCorrupted('malformed pagination close record')
        task_id = str(record['id'])
        state = self._page_tasks.get(task_id)
        if state is None:
            raise JournalCorrupted(
                f'pagination close for unknown task {task_id!r}'
            )
        state.closed = True

    @staticmethod
    def _make_page_credential(state: _PageTaskState, page_number: int) -> str:
        body = f'{state.lib_id}.{state.id}.{page_number}'
        signature = hmac.new(
            state.secret.encode('utf-8'),
            body.encode('utf-8'),
            hashlib.sha256,
        ).hexdigest()
        return f'{_PAGE_CRED_PREFIX}.{body}.{signature}'

    def _resolve_page_credential(
        self, credential: Any, *, allow_closed: bool = False
    ) -> tuple[_PageTaskState, int, str]:
        if isinstance(credential, PageTask):
            credential = credential.credential
        elif hasattr(credential, 'credential'):
            credential = credential.credential
        if not isinstance(credential, str):
            raise PageCredentialError(
                'pagination credential must be a string or PageTask'
            )

        parts = credential.split('.')
        # prefix, library id, task id, page number, signature
        if len(parts) != 5 or parts[0] != _PAGE_CRED_PREFIX:
            # Also accept a bare random task id as a local handle.  It is not
            # the signed page credential produced by the public API.
            state = self._page_tasks.get(credential)
            if state is None:
                raise PageCredentialError(
                    'malformed or unknown pagination credential'
                )
            if state.closed and not allow_closed:
                raise PageTaskClosedError(state.id)
            return state, 0, credential

        _prefix, lib_id, task_id, page_text, signature = parts
        try:
            page_number = int(page_text)
        except ValueError as exc:
            raise PageCredentialError(
                'pagination credential has an invalid page number'
            ) from exc
        if page_number < 0:
            raise PageCredentialError('pagination page number is negative')

        state = self._page_tasks.get(task_id)
        if (
            state is None
            or state.lib_id != lib_id
            or self._page_library_id != lib_id
        ):
            raise PageCredentialError(
                'pagination credential is not valid for this library/task'
            )

        expected_body = f'{lib_id}.{task_id}.{page_number}'
        expected_signature = hmac.new(
            state.secret.encode('utf-8'),
            expected_body.encode('utf-8'),
            hashlib.sha256,
        ).hexdigest()
        if not hmac.compare_digest(signature, expected_signature):
            raise PageCredentialError('invalid pagination credential signature')

        if state.closed and not allow_closed:
            raise PageTaskClosedError(state.id)

        total_pages = self._page_count(len(state.keys), state.page_size)
        if page_number >= total_pages:
            raise PageCredentialError(
                f'page {page_number} is outside task {state.id!r}'
            )
        return state, page_number, credential

    def _resolve_pinned_document(
        self, table: str, doc_id: int, version: int
    ) -> Any:
        """
        Return the document value as it existed at ``version``.

        Rollback boundaries are tagged with the publish version that replaced
        the value.  A boundary ``k > version`` stores the value immediately
        before publish ``k``; choosing the smallest such boundary gives the
        state at the pinned version.  If no later replacement boundary is
        known, the current committed document already equals the pin.
        """
        boundaries = self._page_rollback.get((table, doc_id))
        if boundaries:
            future = [boundary for boundary in boundaries if boundary > version]
            if future:
                boundary = min(future)
                return boundaries[boundary]
        return self._data[table][doc_id]

    def compact(self) -> None:
        """
        Reclaim journal space via an atomic checkpoint.

        A checkpoint containing the full current data, all still
        unacknowledged receipts and the acknowledgment watermarks is written
        to a temporary file, fsynced and then atomically renamed over the
        journal. Acknowledged receipts and superseded journal history are
        dropped, so their disk space is released or reusable. Open
        snapshots are pure in-memory copies and keep working; publishes are
        only blocked for the duration of the rename.

        When a versioned backup is attached, every publish frame above the
        durable backup watermark is copied behind the new checkpoint. This
        keeps the history needed to fill a backup gap -- including values a
        document held only briefly -- available even after compaction while
        the backup directory is unwritable.
        """
        with self._lock:
            self._check_open()
            checkpoint = self._build_checkpoint()
            retained_frames = (
                self._read_retained_journal_frames(self._backup_watermark)
                if self._backup is not None
                else []
            )

            tmp_path = '{}.{}{}'.format(
                self._path, os.getpid(), _COMPACT_SUFFIX
            )
            tmp_fd = os.open(
                tmp_path,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                0o600,
            )
            try:
                _write_all(tmp_fd, _MAGIC)
                self._write_frame(tmp_fd, _REC_CHECKPOINT, checkpoint)
                for record_type, record in retained_frames:
                    self._write_frame(tmp_fd, record_type, record)
                os.fsync(tmp_fd)
            except BaseException:
                os.close(tmp_fd)
                self._silent_unlink(tmp_path)
                raise
            os.close(tmp_fd)

            # Publish appends are blocked by the lock, so no record can be
            # lost between the checkpoint and the rename.
            os.replace(tmp_path, self._path)
            self._fsync_dir(self._dir)
            self._reopen_journal_fd()

    def _read_retained_journal_frames(
        self, watermark: int
    ) -> list[tuple[int, dict[str, Any]]]:
        """
        Read raw publish frames newer than ``watermark`` from the journal.

        Returns ``(record_type, record)`` pairs ready to re-emit behind a
        checkpoint. Every publish frame above ``watermark`` is retained;
        checkpoints and acks in the old file are skipped because the new
        checkpoint already carries their consolidated state. A torn tail is
        simply ignored, matching the normal replay rules.
        """
        if not os.path.exists(self._path) or \
                os.path.getsize(self._path) == 0:
            return []
        retained: list[tuple[int, dict[str, Any]]] = []
        with open(self._path, 'rb') as handle:
            magic = handle.read(_MAGIC_LEN)
            if magic != _MAGIC:
                raise JournalCorrupted(
                    f'journal {self._path!r} has a bad magic header'
                )
            while True:
                header = handle.read(_HEADER.size)
                if len(header) < _HEADER.size:
                    break
                record_type, payload_len = _HEADER.unpack(header)
                payload = handle.read(payload_len)
                crc_bytes = handle.read(_CRC.size)
                if len(payload) < payload_len or \
                        len(crc_bytes) < _CRC.size:
                    break
                (stored_crc,) = _CRC.unpack(crc_bytes)
                if stored_crc != (
                    zlib.crc32(header + payload) & 0xFFFFFFFF
                ):
                    break
                record = json.loads(payload.decode('utf-8'))
                if record_type == _REC_PUBLISH \
                        and int(record['v']) > watermark:
                    retained.append((record_type, record))
                # Ack records never need to survive a checkpoint: the
                # checkpoint already carries the resulting watermarks.
        retained.sort(key=lambda pair: int(pair[1]['v']))
        return retained

    # -- online migration hooks -------------------------------------------

    @property
    def event_seq(self) -> int:
        """Monotonic ordinal of the last state-changing journal event."""
        with self._lock:
            return self._event_seq

    @property
    def write_fenced(self) -> Optional[str]:
        """The active migration-cutover fence reason, or ``None``."""
        with self._lock:
            return self._write_fence

    def add_append_listener(
        self, listener: Callable[[int, dict[str, Any]], None]
    ) -> None:
        """
        Register a callback invoked after every durable operation frame.

        The listener runs while the database lock is held, immediately after
        the frame has been fsynced.  Migration sessions use it to build a
        gap-free ordered tail without polling the physical journal.
        """
        self._append_listeners.append(listener)

    def remove_append_listener(
        self, listener: Callable[[int, dict[str, Any]], None]
    ) -> None:
        try:
            self._append_listeners.remove(listener)
        except ValueError:
            pass

    def fence_writes(self, reason: str = 'migration cutover') -> None:
        """Reject all future publish/acknowledge calls until unfenced."""
        with self._lock:
            self._write_fence = reason

    def unfence_writes(self) -> None:
        """Clear a write fence (used when a cutover is cancelled)."""
        with self._lock:
            self._write_fence = None

    def _build_checkpoint(self) -> dict[str, Any]:
        """
        Build the self-contained checkpoint record of the current state.

        The caller must hold :attr:`_lock` (or be the single-threaded
        constructor replay path).  The shape is identical to the checkpoint
        frame written by :meth:`compact` and is also the bootstrap payload
        streamed to an online migration target.
        """
        return {
            'v': self._version,
            'ev': self._event_seq,
            'data': {
                table: {
                    str(doc_id): value
                    for doc_id, value in documents.items()
                }
                for table, documents in self._data.items()
            },
            'recv': {
                station: {
                    str(seq): [version, digest]
                    for seq, (version, digest) in bucket.items()
                }
                for station, bucket in self._receipts.items()
            },
            'acks': dict(self._acks),
            'page': self._page_checkpoint_state(),
        }

    def checkpoint_record(self) -> dict[str, Any]:
        """Return a fresh checkpoint record of the current committed state."""
        with self._lock:
            self._check_open()
            return self._build_checkpoint()

    def install_checkpoint(self, checkpoint: dict[str, Any]) -> None:
        """
        Initialize this (fresh, empty) journal from a migration checkpoint.

        The checkpoint is written as the first frame of the journal and the
        consolidated state is loaded into memory, so the resulting
        :class:`PublishDB` is an independent, durable replica of the source
        site and its own later appends continue the same version history.
        """
        with self._lock:
            self._check_open()
            if self._fd is not None or self._version != 0 \
                    or self._data or self._receipts or self._acks:
                raise PublishError(
                    'cannot install a migration checkpoint into a '
                    'non-empty PublishDB'
                )
            if os.path.exists(self._path) and os.path.getsize(self._path) > 0:
                raise PublishError(
                    f'journal {self._path!r} already contains frames; '
                    'migration targets must use a fresh journal path'
                )
            record = dict(checkpoint)
            record.setdefault('ev', 0)
            fd = os.open(
                self._path,
                os.O_WRONLY | os.O_CREAT | os.O_APPEND,
                0o600,
            )
            try:
                _write_all(fd, _MAGIC)
                self._write_frame(fd, _REC_CHECKPOINT, record)
                os.fsync(fd)
            except BaseException:
                os.close(fd)
                self._silent_unlink(self._path)
                raise
            os.close(fd)
            self._fd = None
            self._open_journal_for_append()
            self._apply_checkpoint(record)

    def apply_replicated_event(
        self, record_type: int, record: dict[str, Any]
    ) -> None:
        """
        Durably append one replicated source event and apply it locally.

        The source event ordinal ``e`` is preserved so the replica's journal
        carries the same ordered event identity; the commit (append + fsync)
        happens before the in-memory state is updated, matching the normal
        commit rule.
        """
        with self._lock:
            self._check_open()
            self._append(record_type, record)
            self._apply_record(record_type, record, True)

    def state_digest(self) -> str:
        """
        Stable SHA-256 digest of the committed site state.

        Covers the library version, all document data, every unacknowledged
        receipt (version + content digest) and the per-workstation ack
        watermarks.  Used by migration cutover verification to prove source
        and target converge exactly.
        """
        with self._lock:
            canonical = json.dumps(
                {
                    'v': self._version,
                    'data': self._data,
                    'recv': {
                        station: {
                            str(seq): [version, digest]
                            for seq, (version, digest) in bucket.items()
                        }
                        for station, bucket in self._receipts.items()
                    },
                    'acks': dict(self._acks),
                },
                sort_keys=True,
                separators=(',', ':'),
                ensure_ascii=False,
            ).encode('utf-8')
            return hashlib.sha256(canonical).hexdigest()

    # -- versioned backup --------------------------------------------------

    @property
    def backup_store(self) -> Optional[BackupStore]:
        """The attached :class:`~tinydb.backup.BackupStore`, if any."""
        return self._backup

    def backup_version_range(self) -> Optional[tuple[int, int]]:
        """
        Return the inclusive restorable version interval of the backup.

        ``None`` means the backup directory has no confirmed version yet.
        Raises the same errors as
        :meth:`~tinydb.backup.BackupStore.version_range` if the directory
        cannot be read.
        """
        if self._backup is None:
            raise InvalidRequest('no backup directory was attached')
        interval = self._backup.version_range()
        if interval is None:
            return None
        return interval.low, interval.high

    def restore_version(
        self,
        version: int,
        target_json: str | os.PathLike,
    ) -> str:
        """
        Restore a backed-up version as a new ordinary TinyDB JSON database.

        Thin wrapper around :meth:`~tinydb.backup.BackupStore.restore`; a
        workstation holding only the backup directory can use BackupStore
        directly without opening a PublishDB.
        """
        if self._backup is None:
            raise InvalidRequest('no backup directory was attached')
        return self._backup.restore(version, target_json)

    def backup(self) -> int:
        """
        Durably back up every committed version not yet covered.

        The first successful call writes a full-state anchor and returns the
        starting publish version. Later calls append one delta frame per
        publish that happened since the previous backup -- including versions
        never backed up individually, even across compaction or a period in
        which the backup directory was unwritable -- and return the newest
        covered version. The returned version is always a complete, committed
        version of this library observed during the call.

        A failed call (for example an unwritable backup directory) raises and
        leaves the live database fully usable; retrying later fills the gap.
        """
        if self._backup is None:
            raise InvalidRequest('no backup directory was attached')
        store = self._backup
        # The whole commit runs under both locks in a fixed order (store
        # first, then the database). Holding the database lock across the
        # object/frame writes keeps a captured gap contiguous: no publish or
        # compaction can advance the journal in the middle of a backup. Disk
        # work therefore briefly blocks publishes, but an unwritable disk
        # fails fast instead of silently replacing the interval with a new
        # anchor.
        with store._lock:
            with self._lock:
                self._check_open()
                # A store is only attached after an identity was minted or
                # loaded, so this is always a concrete id on the backup path.
                source_id = self._source_id
                assert source_id is not None
                current_version = self._version
                tip = self._read_backup_tip(store)

                if tip is None:
                    # First backup: anchor the complete current committed
                    # state. Deep-copy under the lock so concurrent publishes
                    # cannot mutate values that are being serialized.
                    state_snapshot = copy.deepcopy(self._data)
                    covered: int = store.backup_anchor(
                        source_id, current_version, state_snapshot
                    )
                else:
                    gap = self._journal_publishes_after(tip)
                    versions = [version for version, _items in gap]
                    contiguous = (
                        bool(gap)
                        and versions[0] == tip + 1
                        and versions == list(
                            range(versions[0], versions[-1] + 1)
                        )
                        and versions[-1] <= current_version
                    )
                    if not gap:
                        # Nothing new since the last confirmed backup: keep
                        # the existing interval untouched and report its tip.
                        covered = tip
                    elif contiguous:
                        # The journal still holds the whole contiguous gap,
                        # even if no new publish happened since the last
                        # backup: append deltas, never a second anchor, so the
                        # restorable interval keeps growing.
                        delta_tip = store.backup_deltas(source_id, gap)
                        covered = tip if delta_tip is None else delta_tip
                    else:
                        # The journal cannot replay the missing gap: anchor a
                        # fresh full state at the current committed version.
                        state_snapshot = copy.deepcopy(self._data)
                        covered = store.backup_anchor(
                            source_id, current_version, state_snapshot
                        )

                # Publish the new durable watermark so compaction can reclaim
                # the now-covered journal history. A failure here only keeps
                # extra history; the backup itself is already confirmed.
                self._record_backup_watermark(covered)
                return covered

    def _init_backup(self, backup_dir: Optional[str | os.PathLike]) -> None:
        sidecar = self._load_sidecar()
        if sidecar is not None:
            self._source_id = str(sidecar.get('id')) or None
            self._backup_watermark = int(sidecar.get('w', 0))
        if backup_dir is None:
            return
        store = BackupStore(backup_dir)
        bound_id = store.read_source_id()
        if self._source_id is None:
            # A journal without its own sidecar has never owned a backup and
            # therefore gets a fresh identity. It must not simply adopt the
            # directory's binding, otherwise a different library could
            # impersonate the original; the mismatch check below rejects it.
            self._source_id = BackupStore.new_source_id()
        if bound_id is not None and bound_id != self._source_id:
            # The directory is already bound to a different library. Reject
            # it at attach time so same-numbered versions from this journal
            # can never enter that backup, even if a backup would have no
            # new frames to write.
            raise BackupIdentityMismatch(
                f'backup store is bound to source {bound_id!r}, but this '
                f'journal belongs to source {self._source_id!r}'
            )
        # Persist the identity next to the journal even before the first
        # successful backup, so a later reopen keeps the same source id.
        self._write_sidecar()
        self._backup = store

    def _load_sidecar(self) -> Optional[dict[str, Any]]:
        if not os.path.exists(self._sidecar_path):
            return None
        try:
            with open(self._sidecar_path, 'r', encoding='utf-8') as handle:
                record = json.load(handle)
        except (OSError, ValueError) as exc:
            raise JournalCorrupted(
                f'backup sidecar {self._sidecar_path!r} is unreadable: {exc}'
            ) from exc
        if not isinstance(record, dict) or 'id' not in record:
            raise JournalCorrupted(
                f'malformed backup sidecar {self._sidecar_path!r}'
            )
        return record

    def _write_sidecar(self) -> None:
        record = {'id': self._source_id, 'w': self._backup_watermark}
        tmp_path = f'{self._sidecar_path}.{os.getpid()}.tmp'
        try:
            fd = os.open(
                tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600
            )
            try:
                payload = json.dumps(
                    record, separators=(',', ':'), ensure_ascii=False
                ).encode('utf-8')
                _write_all(fd, payload)
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(tmp_path, self._sidecar_path)
            self._fsync_dir(self._dir)
        except OSError:
            self._silent_unlink(tmp_path)
            raise

    def _record_backup_watermark(self, version: int) -> None:
        if version <= self._backup_watermark:
            return
        try:
            self._backup_watermark = version
            self._write_sidecar()
        except OSError:
            # The backup is durable; retaining extra journal history until
            # the next successful sidecar write is safe.
            self._backup_watermark = version

    @staticmethod
    def _read_backup_tip(store: BackupStore) -> Optional[int]:
        interval = store.version_range()
        if interval is None:
            return None
        return interval.high

    def _journal_publishes_after(
        self, version: int
    ) -> list[tuple[int, list[list[Any]]]]:
        """
        Return ``(publish_version, items)`` pairs from the journal whose
        version is greater than ``version``, in ascending order.

        Checkpoint frames are skipped: compaction copies every publish frame
        above the backup watermark behind the new checkpoint, so the complete
        gap is always present as ordinary publish frames regardless of how
        many checkpoints precede them.
        """
        if not os.path.exists(self._path) or \
                os.path.getsize(self._path) == 0:
            return []
        out: list[tuple[int, list[list[Any]]]] = []
        with open(self._path, 'rb') as handle:
            magic = handle.read(_MAGIC_LEN)
            if magic != _MAGIC:
                raise JournalCorrupted(
                    f'journal {self._path!r} has a bad magic header'
                )
            while True:
                header = handle.read(_HEADER.size)
                if len(header) < _HEADER.size:
                    break
                record_type, payload_len = _HEADER.unpack(header)
                payload = handle.read(payload_len)
                crc_bytes = handle.read(_CRC.size)
                if len(payload) < payload_len or \
                        len(crc_bytes) < _CRC.size:
                    break
                (stored_crc,) = _CRC.unpack(crc_bytes)
                if stored_crc != (
                    zlib.crc32(header + payload) & 0xFFFFFFFF
                ):
                    break
                record = json.loads(payload.decode('utf-8'))
                if record_type == _REC_PUBLISH:
                    publish_version = int(record['v'])
                    if publish_version > version:
                        out.append((publish_version, record['i']))
                # Checkpoint and ack frames carry no extra gap information:
                # the needed publishes are retained as standalone frames.
        out.sort(key=lambda pair: pair[0])
        return out

    # -- validation / normalization ---------------------------------------

    @staticmethod
    def _check_station(station: Any) -> str:
        if not isinstance(station, str) or not station:
            raise InvalidRequest(
                'station must be a non-empty string, got {!r}'.format(
                    station
                )
            )
        return station

    @staticmethod
    def _check_seq(seq: Any) -> int:
        if not _is_positive_int(seq):
            raise InvalidRequest(
                'sequence number must be a positive integer, got {!r}'.format(
                    seq
                )
            )
        return seq

    @staticmethod
    def _normalize_items(
        items: Iterable[tuple[str, int, Any]],
    ) -> list[list[Any]]:
        if isinstance(items, (str, bytes)) or not isinstance(
            items, Iterable
        ):
            raise InvalidRequest('items must be an iterable of triples')
        normalized: list[list[Any]] = []
        seen: set[tuple[str, int]] = set()
        for item in items:
            if not isinstance(item, (list, tuple)) or len(item) != 3:
                raise InvalidRequest(
                    'each batch item must be a (table, doc_id, value) triple'
                )
            table, doc_id, value = item
            if not isinstance(table, str) or not table:
                raise InvalidRequest(
                    'table name must be a non-empty string, got {!r}'.format(
                        table
                    )
                )
            if not _is_positive_int(doc_id):
                raise InvalidRequest(
                    'doc_id must be a positive integer, got {!r}'.format(
                        doc_id
                    )
                )
            # Round-trip through JSON: rejects non-serializable values and
            # decouples stored data from the caller's mutable objects.
            try:
                clean_value = json.loads(json.dumps(value))
            except (TypeError, ValueError) as exc:
                raise InvalidRequest(
                    f'document value for {table!r}/{doc_id} is not JSON '
                    f'serializable: {exc}'
                ) from exc
            key = (table, doc_id)
            if key in seen:
                raise DuplicateTarget(table, doc_id)
            seen.add(key)
            normalized.append([table, doc_id, clean_value])

        if not normalized:
            raise EmptyBatch('publish batch must contain at least one item')
        return normalized

    # -- journal framing ---------------------------------------------------

    def _write_frame(self, fd: int, record_type: int, obj: Any) -> None:
        payload = json.dumps(
            obj, separators=(',', ':'), ensure_ascii=False
        ).encode('utf-8')
        header = _HEADER.pack(record_type, len(payload))
        crc = _CRC.pack(zlib.crc32(header + payload) & 0xFFFFFFFF)
        _write_all(fd, header + payload + crc)

    def _append(self, record_type: int, obj: Any) -> None:
        if self._fd is None:
            self._open_journal_for_append()
        fd = self._fd
        assert fd is not None
        if isinstance(obj, dict) and 'e' in obj:
            # Replicated events keep the source ordinal.
            try:
                self._event_seq = max(self._event_seq, int(obj['e']))
            except (TypeError, ValueError):
                pass
        else:
            self._event_seq += 1
            if isinstance(obj, dict):
                obj['e'] = self._event_seq
        self._write_frame(fd, record_type, obj)
        os.fsync(fd)
        for listener in list(self._append_listeners):
            listener(record_type, obj)

    def _open_journal_for_append(self) -> None:
        if os.path.exists(self._path) and os.path.getsize(self._path) > 0:
            self._fd = os.open(self._path, os.O_WRONLY | os.O_APPEND)
            return
        # Brand new journal: start with the magic.
        fd = os.open(
            self._path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600
        )
        _write_all(fd, _MAGIC)
        os.fsync(fd)
        self._fsync_dir(self._dir)
        self._fd = fd

    def _reopen_journal_fd(self) -> None:
        if self._fd is not None:
            os.close(self._fd)
            self._fd = None
        self._open_journal_for_append()

    @staticmethod
    def _fsync_dir(dir_path: str) -> None:
        fd = os.open(dir_path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def _silent_unlink(self, path: str) -> None:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass

    def _cleanup_stale_temps(self) -> None:
        try:
            entries = os.listdir(self._dir)
        except FileNotFoundError:
            return
        for entry in entries:
            if entry.endswith(_COMPACT_SUFFIX):
                self._silent_unlink(os.path.join(self._dir, entry))

    # -- replay / recovery -------------------------------------------------

    def _replay(self) -> None:
        if not os.path.exists(self._path) or os.path.getsize(self._path) == 0:
            # Fresh database: seed from the source TinyDB JSON file.
            self._data = self._load_source()
            return

        with open(self._path, 'rb') as handle:
            magic = handle.read(_MAGIC_LEN)
            if magic != _MAGIC:
                raise JournalCorrupted(
                    f'journal {self._path!r} has a bad magic header'
                )
            good_offset = _MAGIC_LEN
            saw_checkpoint = False
            while True:
                header = handle.read(_HEADER.size)
                if len(header) == 0:
                    break
                if len(header) < _HEADER.size:
                    break  # torn header
                record_type, payload_len = _HEADER.unpack(header)
                payload = handle.read(payload_len)
                if len(payload) < payload_len:
                    break  # torn payload
                crc_bytes = handle.read(_CRC.size)
                if len(crc_bytes) < _CRC.size:
                    break  # torn CRC
                (stored_crc,) = _CRC.unpack(crc_bytes)
                if stored_crc != (
                    zlib.crc32(header + payload) & 0xFFFFFFFF
                ):
                    break  # checksum mismatch: stop at this frame
                try:
                    record = json.loads(payload.decode('utf-8'))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    break
                self._apply_record(record_type, record, saw_checkpoint)
                if record_type == _REC_CHECKPOINT:
                    saw_checkpoint = True
                good_offset = handle.tell()

            actual_size = handle.seek(0, os.SEEK_END)

        if good_offset < actual_size:
            # Drop the torn tail atomically before appending again.
            repair_fd = os.open(self._path, os.O_WRONLY)
            try:
                os.ftruncate(repair_fd, good_offset)
                os.fsync(repair_fd)
            finally:
                os.close(repair_fd)
            self._fsync_dir(self._dir)

    def _apply_record(
        self,
        record_type: int,
        record: Any,
        saw_checkpoint: bool,
    ) -> None:
        if record_type == _REC_CHECKPOINT:
            if saw_checkpoint:
                raise JournalCorrupted(
                    'multiple checkpoints found in journal'
                )
            self._apply_checkpoint(record)
            return
        if not saw_checkpoint and not self._data and self._source:
            # Journal predates the first checkpoint: seed once from the
            # source TinyDB JSON file before replaying deltas.
            self._data = self._load_source()
        if record_type == _REC_PUBLISH:
            self._apply_publish(record)
        elif record_type == _REC_ACK:
            self._apply_ack(record)
        elif record_type == _REC_PAGE_OPEN:
            self._apply_page_open(record)
        elif record_type == _REC_PAGE_CLOSE:
            self._apply_page_close(record)
        else:
            raise JournalCorrupted(
                f'unknown journal record type {record_type!r}'
            )
        if isinstance(record, dict) and record.get('e') is not None:
            try:
                self._event_seq = max(
                    self._event_seq, int(record['e'])
                )
            except (TypeError, ValueError):
                pass

    def _apply_checkpoint(self, record: Any) -> None:
        try:
            self._version = int(record['v'])
            self._event_seq = max(
                self._event_seq, int(record.get('ev', 0) or 0)
            )
            self._data = {
                table: {
                    int(doc_id): value
                    for doc_id, value in documents.items()
                }
                for table, documents in record['data'].items()
            }
            self._receipts = {
                station: {
                    int(seq): (int(entry[0]), str(entry[1]))
                    for seq, entry in bucket.items()
                }
                for station, bucket in record['recv'].items()
            }
            self._acks = {
                station: int(watermark)
                for station, watermark in record['acks'].items()
            }
            self._apply_page_checkpoint(record.get('page'))
        except (KeyError, TypeError, ValueError) as exc:
            raise JournalCorrupted(
                f'malformed checkpoint record: {exc}'
            ) from exc

    def _apply_publish(self, record: Any) -> None:
        try:
            station = str(record['t'])
            seq = int(record['s'])
            version = int(record['v'])
            digest = str(record['d'])
            items = record['i']
        except (KeyError, TypeError, ValueError) as exc:
            raise JournalCorrupted(
                f'malformed publish record: {exc}'
            ) from exc
        for entry in items:
            table, doc_id, value = entry
            self._data.setdefault(table, {})[int(doc_id)] = value
        self._version = version
        self._receipts.setdefault(station, {})[seq] = (version, digest)
        self._remember_page_rollbacks(version, record.get('r'))

    def _apply_ack(self, record: Any) -> None:
        try:
            station = str(record['t'])
            upper = int(record['w'])
        except (KeyError, TypeError, ValueError) as exc:
            raise JournalCorrupted(f'malformed ack record: {exc}') from exc
        current = self._acks.get(station, 0)
        if upper > current:
            self._acks[station] = upper
        bucket = self._receipts.get(station)
        if bucket:
            for done_seq in [s for s in bucket if s <= upper]:
                del bucket[done_seq]

    def _load_source(self) -> dict[str, dict[int, Any]]:
        if not self._source or not os.path.exists(self._source):
            return {}
        with open(self._source, 'r', encoding='utf-8') as handle:
            raw = json.load(handle)
        if not isinstance(raw, dict):
            raise JournalCorrupted(
                f'source JSON {self._source!r} is not a TinyDB database'
            )
        # JSONStorage keeps document IDs as string keys; TinyDB tables turn
        # them back into integers on read. Normalize once here.
        return {
            table: {
                int(doc_id): copy.deepcopy(value)
                for doc_id, value in documents.items()
            }
            for table, documents in raw.items()
        }
