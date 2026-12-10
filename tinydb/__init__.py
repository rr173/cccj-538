"""
TinyDB is a tiny, document oriented database optimized for your happiness :)

TinyDB stores different types of Python data types using a configurable
storage mechanism. It comes with a syntax for querying data and storing
data in multiple tables.

.. codeauthor:: Markus Siemens <markus@m-siemens.de>

Usage example:

>>> from tinydb import TinyDB, where
>>> from tinydb.storages import MemoryStorage
>>> db = TinyDB(storage=MemoryStorage)
>>> db.insert({'data': 5})  # Insert into '_default' table
>>> db.search(where('data') == 5)
[{'data': 5}]
>>> # Document IDs are available via Document.doc_id, not an ``_id`` field
>>> # Now let's create a new table
>>> tbl = db.table('our_table')
>>> for i in range(10):
...     tbl.insert({'data': i})
...
>>> len(tbl.search(where('data') < 5))
5
"""

from .queries import Query, where
from .storages import Storage, JSONStorage
from .database import TinyDB
from .publisher import (
    PublishDB,
    PublishResult,
    LookupResult,
    AckResult,
    PublishError,
    InvalidRequest,
    EmptyBatch,
    DuplicateTarget,
    MissingTarget,
    PublishConflict,
    JournalCorrupted,
    PageTaskError,
    InvalidPageTask,
    PageCredentialError,
    PageTaskClosedError,
    PageDocument,
    PageTask,
    Page,
    STATUS_COMMITTED,
    STATUS_ACKED,
    STATUS_UNCOMMITTED,
)
from .backup import (
    BackupStore,
    VersionRange,
    BackupError,
    BackupUnavailable,
    BackupIdentityMismatch,
    VersionNotRestorable,
    RestoreFailed,
)
from .version import __version__

__all__ = (
    'TinyDB',
    'Storage',
    'JSONStorage',
    'Query',
    'where',
    # Optional idempotent publishing interface (see tinydb.publisher).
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
    'STATUS_COMMITTED',
    'STATUS_ACKED',
    'STATUS_UNCOMMITTED',
    # Versioned backup/restore interface (see tinydb.backup).
    'BackupStore',
    'VersionRange',
    'BackupError',
    'BackupUnavailable',
    'BackupIdentityMismatch',
    'VersionNotRestorable',
    'RestoreFailed',
)
