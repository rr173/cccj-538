"""
Versioned backup and restore layer for :class:`~tinydb.publisher.PublishDB`.

A :class:`BackupStore` lives in a *separate* local directory that is the only
thing a recovery workstation needs. It captures complete, committed states of
one specific publishing library and can materialize any captured version as a
brand new, ordinary :class:`~tinydb.TinyDB` JSON database.

Design goals (mirroring the guarantees of the publishing journal):

- **Every covered version is restorable.** A backup covers a contiguous,
  library-wide version interval ``[first, last]``. Versions that were only
  reached between two backup calls are stored as small delta frames, so a value
  that a document held briefly and lost again before the next backup is still
  recoverable.
- **Bounded space.** Document values are stored once per distinct content in a
  content-addressed object store; manifests and delta frames only reference
  those objects by SHA-256 digest. Repeated rewrites therefore add one object
  per distinct value, not a full database copy.
- **Crash safety.** Objects are written to a temporary file, fsynced and
  atomically renamed; the append-only backup log is CRC framed, so a torn tail
  is discarded as a whole. A version only becomes visible as restorable once
  its complete frame is durable.
- **Identity binding.** A store is permanently bound to one source library via
  a random source id stored both next to the live journal and inside the
  backup. Another :class:`~tinydb.publisher.PublishDB` that happens to use the
  same version numbers can never feed this store.

On-disk layout::

    <backup_dir>/
        ID                       source id this store is bound to
        backup.log               MAGIC | anchor frame | delta frame | ...
        tmp/                     partial object and frame writes
        objects/<aa>/<62 hex>    one file per distinct document value

Backup log framing reuses the journal convention::

    frame = type (1) | payload_length (4, big endian)
            | JSON payload (payload_length) | CRC32 (4, big endian)
"""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import struct
import threading
import zlib
from typing import Any, NamedTuple, Optional

from .database import TinyDB
from .storages import JSONStorage

__all__ = (
    'BackupStore',
    'VersionRange',
    'BackupError',
    'BackupUnavailable',
    'BackupIdentityMismatch',
    'VersionNotRestorable',
    'RestoreFailed',
)

_MAGIC = b'TDBBAK1\n'
_MAGIC_LEN = len(_MAGIC)
_HEADER = struct.Struct('>BI')
_CRC = struct.Struct('>I')

#: Full-state anchor frame: ``{'id', 'v', 'm'}`` with a manifest digest.
_REC_ANCHOR = 1
#: One committed publish: ``{'v', 'c': [[table, doc_id, digest], ...]}``.
_REC_DELTA = 2

_ID_FILE = 'ID'
_LOG_FILE = 'backup.log'
_OBJECTS_DIR = 'objects'
_TMP_DIR = 'tmp'
_TMP_SUFFIX = '.part'


# ---------------------------------------------------------------------------
# Exceptions and result objects
# ---------------------------------------------------------------------------


class BackupError(Exception):
    """Base class for all errors raised by the backup interface."""


class BackupUnavailable(BackupError):
    """The backup directory cannot be read or written right now."""


class BackupIdentityMismatch(BackupError):
    """The store belongs to a different source publishing library."""


class VersionNotRestorable(BackupError):
    """A requested version is outside the store's restorable interval."""

    def __init__(self, version: int, low: Optional[int], high: Optional[int]):
        if low is None or high is None:
            message = (
                f'version {version} is not restorable: the backup store does '
                f'not contain any confirmed version yet'
            )
        else:
            message = (
                f'version {version} is outside the restorable interval '
                f'[{low}, {high}]'
            )
        super().__init__(message)
        self.version = version
        self.low = low
        self.high = high


class RestoreFailed(BackupError):
    """A restore could not be completed; no partial result is left behind."""


class VersionRange(NamedTuple):
    """Inclusive interval of restorable, committed publish versions."""

    #: First version available in the store.
    low: int
    #: Newest version available in the store.
    high: int


# ---------------------------------------------------------------------------
# Small framing / hashing helpers
# ---------------------------------------------------------------------------


def _write_all(fd: int, blob: bytes) -> None:
    view = memoryview(blob)
    written = 0
    while written < len(view):
        chunk = os.write(fd, view[written:])
        if chunk <= 0:  # pragma: no cover - os.write raises on real errors
            raise OSError('short write')
        written += chunk


def _frame(record_type: int, obj: Any) -> bytes:
    payload = json.dumps(
        obj, separators=(',', ':'), ensure_ascii=False
    ).encode('utf-8')
    header = _HEADER.pack(record_type, len(payload))
    crc = _CRC.pack(zlib.crc32(header + payload) & 0xFFFFFFFF)
    return header + payload + crc


def _canonical_value(value: Any) -> bytes:
    """Canonical JSON encoding used both for hashing and object content."""
    return json.dumps(
        value, sort_keys=True, separators=(',', ':'), ensure_ascii=False
    ).encode('utf-8')


def _fsync_dir(dir_path: str) -> None:
    fd = os.open(dir_path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _silent_unlink(path: str) -> None:
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass


# ---------------------------------------------------------------------------
# BackupStore
# ---------------------------------------------------------------------------


class BackupStore:
    """
    A content-addressed, versioned backup directory for one PublishDB.

    Instances are thread-safe and may be shared between a backup thread and
    concurrent restore readers. Restore operations only read the directory and
    never take the write lock, so several versions can be recovered at the
    same time while backups proceed.

    :param backup_dir: A dedicated local directory for this backup. It is
        created if missing; mixing unrelated files in it is not supported.
    """

    def __init__(self, backup_dir: str | os.PathLike) -> None:
        self._dir = os.path.abspath(os.fspath(backup_dir))
        self._log_path = os.path.join(self._dir, _LOG_FILE)
        self._id_path = os.path.join(self._dir, _ID_FILE)
        self._objects_dir = os.path.join(self._dir, _OBJECTS_DIR)
        self._tmp_dir = os.path.join(self._dir, _TMP_DIR)
        self._lock = threading.RLock()
        self._log_fd: Optional[int] = None

    # -- lifecycle ---------------------------------------------------------

    def close(self) -> None:
        """Close any cached append handle held by the store."""
        with self._lock:
            if self._log_fd is not None:
                os.fsync(self._log_fd)
                os.close(self._log_fd)
                self._log_fd = None

    def __enter__(self) -> 'BackupStore':
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    @property
    def directory(self) -> str:
        """Absolute path of the backup directory."""
        return self._dir

    # -- directory / identity management ----------------------------------

    def _ensure_layout(self) -> None:
        """Create the directory skeleton; raises when it is not writable."""
        try:
            os.makedirs(self._dir, exist_ok=True)
            os.makedirs(self._objects_dir, exist_ok=True)
            os.makedirs(self._tmp_dir, exist_ok=True)
        except OSError as exc:
            raise BackupUnavailable(
                f'backup directory {self._dir!r} cannot be prepared: {exc}'
            ) from exc

    def bind(self, source_id: str) -> None:
        """
        Bind the store to ``source_id``, or verify an existing binding.

        A fresh store records the id. An already initialized store must carry
        the same id, otherwise :class:`BackupIdentityMismatch` is raised, which
        keeps a different library's same-numbered versions out of this backup.
        """
        with self._lock:
            self._ensure_layout()
            try:
                with open(self._id_path, 'r', encoding='utf-8') as handle:
                    existing = handle.read().strip()
            except FileNotFoundError:
                self._atomic_write_text(self._id_path, source_id + '\n')
                _fsync_dir(self._dir)
                return
            if existing != source_id:
                raise BackupIdentityMismatch(
                    f'backup store {self._dir!r} is bound to source '
                    f'{existing!r}, refusing source {source_id!r}'
                )

    @staticmethod
    def new_source_id() -> str:
        """Generate a fresh, unguessable source-library identifier."""
        return secrets.token_hex(16)

    def read_source_id(self) -> Optional[str]:
        """Return the bound source id, or ``None`` for an unbound store."""
        try:
            with open(self._id_path, 'r', encoding='utf-8') as handle:
                value = handle.read().strip()
        except FileNotFoundError:
            return None
        return value or None

    def _atomic_write_text(self, path: str, text: str) -> None:
        tmp_path = os.path.join(
            self._tmp_dir,
            f'{os.path.basename(path)}.{os.getpid()}.{secrets.token_hex(4)}'
            + _TMP_SUFFIX,
        )
        try:
            fd = os.open(
                tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600
            )
            try:
                _write_all(fd, text.encode('utf-8'))
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(tmp_path, path)
            _fsync_dir(self._dir)
        except OSError as exc:
            _silent_unlink(tmp_path)
            raise BackupUnavailable(
                f'cannot write {path!r} in backup directory: {exc}'
            ) from exc

    # -- object store ------------------------------------------------------

    def _object_path(self, digest: str) -> str:
        return os.path.join(self._objects_dir, digest[:2], digest[2:])

    def _store_object(self, value: Any) -> str:
        """
        Persist one document value content-addressed by its canonical digest.

        The object is fully fsynced and renamed before it can be referenced,
        so a crash never leaves a partially written object under a digest.
        Returns the digest; identical content is stored only once.
        """
        blob = _canonical_value(value)
        digest = hashlib.sha256(blob).hexdigest()
        final_path = self._object_path(digest)
        shard_dir = os.path.dirname(final_path)
        tmp_path = os.path.join(
            self._tmp_dir,
            f'obj.{os.getpid()}.{secrets.token_hex(6)}{_TMP_SUFFIX}',
        )
        try:
            if os.path.exists(final_path):
                return digest
            os.makedirs(shard_dir, exist_ok=True)
            fd = os.open(
                tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600
            )
            try:
                _write_all(fd, blob)
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(tmp_path, final_path)
            _fsync_dir(shard_dir)
        except OSError as exc:
            _silent_unlink(tmp_path)
            raise BackupUnavailable(
                f'cannot store backup object: {exc}'
            ) from exc
        return digest

    def _read_object(self, digest: str) -> Any:
        path = self._object_path(digest)
        try:
            with open(path, 'rb') as handle:
                blob = handle.read()
        except OSError as exc:
            raise BackupError(
                f'backup object {digest!r} is missing or unreadable: {exc}'
            ) from exc
        actual = hashlib.sha256(blob).hexdigest()
        if actual != digest:
            raise BackupError(
                f'backup object {digest!r} failed its checksum '
                f'(got {actual!r})'
            )
        return json.loads(blob.decode('utf-8'))

    # -- backup log --------------------------------------------------------

    def _open_log_for_append(self) -> None:
        if self._log_fd is not None:
            return
        if os.path.exists(self._log_path) and \
                os.path.getsize(self._log_path) > 0:
            self._log_fd = os.open(self._log_path, os.O_WRONLY | os.O_APPEND)
            return
        fd = os.open(
            self._log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600
        )
        _write_all(fd, _MAGIC)
        os.fsync(fd)
        _fsync_dir(self._dir)
        self._log_fd = fd

    def _append_frame(self, record_type: int, obj: Any) -> None:
        frame = _frame(record_type, obj)
        try:
            self._open_log_for_append()
            assert self._log_fd is not None
            _write_all(self._log_fd, frame)
            os.fsync(self._log_fd)
        except OSError as exc:
            # Drop a possibly stale handle so the next attempt reopens it.
            if self._log_fd is not None:
                try:
                    os.close(self._log_fd)
                except OSError:
                    pass
                self._log_fd = None
            raise BackupUnavailable(
                f'cannot append to backup log: {exc}'
            ) from exc

    def _read_log(self) -> list[tuple[int, Any]]:
        """
        Parse the backup log, dropping a torn or corrupt tail frame.

        Only complete, checksum-valid frames are returned, so the method never
        observes a partially written version. It is read-only and therefore
        works on a directory that is currently not writable.
        """
        try:
            if not os.path.exists(self._log_path) or \
                    os.path.getsize(self._log_path) == 0:
                return []
            with open(self._log_path, 'rb') as handle:
                magic = handle.read(_MAGIC_LEN)
                if magic != _MAGIC:
                    raise BackupError(
                        f'backup log {self._log_path!r} has a bad magic header'
                    )
                frames: list[tuple[int, Any]] = []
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
                        break
                    try:
                        record = json.loads(payload.decode('utf-8'))
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        break
                    frames.append((record_type, record))
                return frames
        except BackupError:
            raise
        except OSError as exc:
            raise BackupUnavailable(
                f'cannot read backup log {self._log_path!r}: {exc}'
            ) from exc

    def _tip(self) -> tuple[Optional[int], Optional[str]]:
        """Return ``(newest_version, anchor_manifest_digest)`` from the log."""
        frames = self._read_log()
        anchor_digest: Optional[str] = None
        newest: Optional[int] = None
        for record_type, record in frames:
            if record_type == _REC_ANCHOR:
                anchor_digest = str(record['m'])
                newest = int(record['v'])
            elif record_type == _REC_DELTA:
                newest = int(record['v'])
            else:  # pragma: no cover - unknown frames stop interpretation
                raise BackupError(
                    f'unknown backup log record type {record_type!r}'
                )
        return newest, anchor_digest

    # -- backup operations (driven by PublishDB) --------------------------

    def backup_anchor(
        self,
        source_id: str,
        version: int,
        state: dict[str, dict[int, Any]],
    ) -> int:
        """
        Record a full-state anchor at an already committed ``version``.

        Every current document value is placed in the object store and a
        manifest object plus an anchor frame are durably appended. Used for
        the first successful backup and whenever the live library history no
        longer reaches the store's current tip.
        """
        with self._lock:
            self.bind(source_id)
            manifest: dict[str, dict[str, str]] = {}
            for table, documents in state.items():
                entries: dict[str, str] = {}
                for doc_id, value in documents.items():
                    entries[str(doc_id)] = self._store_object(value)
                manifest[table] = entries
            manifest_digest = self._store_object(manifest)
            self._append_frame(
                _REC_ANCHOR,
                {'id': source_id, 'v': version, 'm': manifest_digest},
            )
            return version

    def backup_deltas(
        self,
        source_id: str,
        publishes: list[tuple[int, list[list[Any]]]],
    ) -> Optional[int]:
        """
        Record one frame per committed publish, each referencing value objects.

        ``publishes`` are ``(version, items)`` pairs in ascending version
        order with the canonical ``[table, doc_id, value]`` items as held by
        the publishing journal. All objects are written first; the frames are
        appended afterwards, so a crash either hides a version completely or
        leaves it fully readable. Returns the covered version, or ``None``
        when there was nothing new to back up.
        """
        with self._lock:
            self.bind(source_id)
            tip, _anchor = self._tip()
            if not publishes:
                return tip
            first_version = publishes[0][0]
            if tip is not None and first_version != tip + 1:
                # The live library cannot replay the missing gap; the caller
                # must anchor a fresh full state instead.
                raise BackupError(
                    f'cannot append versions from {first_version}: backup tip '
                    f'is {tip}, expected {tip + 1}'
                )
            prepared: list[tuple[int, list[list[Any]]]] = []
            for version, items in publishes:
                changes: list[list[Any]] = []
                for table, doc_id, value in items:
                    digest = self._store_object(value)
                    changes.append([str(table), int(doc_id), digest])
                prepared.append((version, changes))
            for version, changes in prepared:
                self._append_frame(
                    _REC_DELTA, {'v': version, 'c': changes}
                )
            return prepared[-1][0]

    # -- restore / introspection ------------------------------------------

    def version_range(self) -> Optional[VersionRange]:
        """
        Return the inclusive restorable version interval.

        ``None`` means no backup has ever completed. Only versions whose
        frames are fully durable can appear here.
        """
        with self._lock:
            frames = self._read_log()
            low: Optional[int] = None
            high: Optional[int] = None
            for record_type, record in frames:
                version = int(record['v'])
                if record_type == _REC_ANCHOR:
                    low = version
                    high = version
                elif record_type == _REC_DELTA:
                    high = version
                else:  # pragma: no cover - defensive
                    raise BackupError(
                        f'unknown backup log record type {record_type!r}'
                    )
            if low is None:
                return None
            assert high is not None
            return VersionRange(low, high)

    def _state_at(self, version: int) -> dict[str, dict[int, Any]]:
        """Reconstruct the full committed state at ``version``."""
        frames = self._read_log()
        if not frames:
            raise VersionNotRestorable(version, None, None)

        # Locate the newest anchor at or below the requested version.
        anchor_index = -1
        for index, (record_type, record) in enumerate(frames):
            if record_type == _REC_ANCHOR and int(record['v']) <= version:
                anchor_index = index
        if anchor_index < 0:
            low = int(frames[0][1]['v'])
            high = int(frames[-1][1]['v'])
            raise VersionNotRestorable(version, low, high)

        anchor_record = frames[anchor_index][1]
        manifest = self._read_object(str(anchor_record['m']))
        state: dict[str, dict[int, Any]] = {}
        for table, entries in manifest.items():
            state[table] = {
                int(doc_id): self._read_object(digest)
                for doc_id, digest in entries.items()
            }

        high = int(anchor_record['v'])
        for record_type, record in frames[anchor_index + 1:]:
            frame_version = int(record['v'])
            if frame_version > version:
                break
            if record_type == _REC_ANCHOR:
                # A newer anchor at or below the requested version replaces
                # the baseline and resets the accumulated state.
                manifest = self._read_object(str(record['m']))
                state = {
                    table: {
                        int(doc_id): self._read_object(digest)
                        for doc_id, digest in entries.items()
                    }
                    for table, entries in manifest.items()
                }
                high = frame_version
                continue
            if record_type != _REC_DELTA:
                raise BackupError('a delta frame was expected in the log')
            for table, doc_id, digest in record['c']:
                state.setdefault(str(table), {})[int(doc_id)] = \
                    self._read_object(str(digest))
            high = frame_version

        if high != version:
            present_low = int(frames[0][1]['v'])
            present_high = int(frames[-1][1]['v'])
            raise VersionNotRestorable(
                version, present_low, present_high
            )
        return state

    def restore(self, version: int, target_json: str | os.PathLike) -> str:
        """
        Restore ``version`` as a brand new ordinary TinyDB JSON database.

        The output is written to a temporary file in the target directory and
        atomically renamed only after every referenced object has been read
        and checksum-verified and the JSON has been serialized and fsynced.
        Any failure removes the temporary file, so a failed call never leaves
        a file that looks like a successful restore.

        :param version: Any version inside :meth:`version_range`.
        :param target_json: Destination JSON path; it must not already exist.
        :raises VersionNotRestorable: if ``version`` is outside the interval.
        :raises RestoreFailed: if the target exists or the output cannot be
            written durably.
        """
        if not isinstance(version, int) or isinstance(version, bool) \
                or version < 0:
            raise VersionNotRestorable(version, None, None)

        target = os.path.abspath(os.fspath(target_json))
        if os.path.exists(target):
            raise RestoreFailed(
                f'restore target {target!r} already exists; refusing to '
                f'overwrite an existing database'
            )
        target_dir = os.path.dirname(target) or '.'
        try:
            os.makedirs(target_dir, exist_ok=True)
        except OSError as exc:
            raise RestoreFailed(
                f'cannot create restore directory {target_dir!r}: {exc}'
            ) from exc

        # Read-only reconstruction; no backup write lock is needed, so
        # restores run concurrently with each other and with backups.
        state = self._state_at(version)
        json_state = {
            table: {
                str(doc_id): value for doc_id, value in documents.items()
            }
            for table, documents in state.items()
        }
        serialized = json.dumps(
            json_state, ensure_ascii=False, indent=2
        ).encode('utf-8')

        tmp_path = os.path.join(
            target_dir,
            f'.{os.path.basename(target)}.restore.{os.getpid()}.'
            f'{secrets.token_hex(6)}{_TMP_SUFFIX}',
        )
        try:
            fd = os.open(
                tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600
            )
            try:
                _write_all(fd, serialized)
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(tmp_path, target)
            _fsync_dir(target_dir)
        except OSError as exc:
            _silent_unlink(tmp_path)
            raise RestoreFailed(
                f'could not durably write restore file {target!r}: {exc}'
            ) from exc

        # Re-open the finished file through ordinary TinyDB machinery to prove
        # it is a valid, complete database before reporting success.
        try:
            probe = TinyDB(target, storage=JSONStorage)
            try:
                probe.tables()
            finally:
                probe.close()
        except Exception as exc:
            _silent_unlink(target)
            raise RestoreFailed(
                f'restored file {target!r} failed validation: {exc}'
            ) from exc
        return target
