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
import json
import os
import struct
import threading
import zlib
from typing import Any, Iterable, NamedTuple, Optional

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

_COMPACT_SUFFIX = '.compact.tmp'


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


def _is_positive_int(value: Any) -> bool:
    # ``bool`` is a subclass of ``int``; reject it explicitly.
    return isinstance(value, int) and not isinstance(value, bool) \
        and value > 0


def _canonical_digest(items: list[list[Any]]) -> str:
    """Stable SHA-256 digest of a normalized batch."""
    canonical = json.dumps(
        items, sort_keys=True, separators=(',', ':'), ensure_ascii=False
    )
    return hashlib.sha256(canonical.encode('utf-8')).hexdigest()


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
    """

    def __init__(
        self,
        journal_path: str | os.PathLike,
        *,
        source_json: Optional[str | os.PathLike] = None,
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

        os.makedirs(self._dir, exist_ok=True)
        self._cleanup_stale_temps()
        self._replay()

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
            # The durable append is the single commit point.
            self._append(_REC_PUBLISH, record)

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
            # Deep copy so later publishes cannot mutate the snapshot, and
            # stringify document IDs to match the JSONStorage on-disk
            # convention that TinyDB tables expect.
            db.storage.memory = {
                table: {
                    str(doc_id): copy.deepcopy(value)
                    for doc_id, value in documents.items()
                }
                for table, documents in self._data.items()
            }
            return db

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
        """
        with self._lock:
            self._check_open()
            checkpoint = {
                'v': self._version,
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
            }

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
        self._write_frame(self._fd, record_type, obj)
        os.fsync(self._fd)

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
        else:
            raise JournalCorrupted(
                f'unknown journal record type {record_type!r}'
            )

    def _apply_checkpoint(self, record: Any) -> None:
        try:
            self._version = int(record['v'])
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
