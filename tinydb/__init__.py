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
    WriteFenced,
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
from .migration import (
    MigrationError,
    MigrationTransportError,
    MigrationSessionError,
    MigrationVerificationError,
    MigrationCutoverError,
    UnknownMigrationSession,
    RateLimiter,
    parse_bandwidth,
    Bootstrap,
    EventBatch,
    CutoverResult,
    MigrationReport,
    MigrationSession,
    MigrationSessionRegistry,
    MigrationSource,
    LocalMigrationSource,
    HttpMigrationSource,
    MigrationJob,
    MigrationManager,
    online_migrate,
    migrate,
    migrate_database,
    Migrator,
    OnlineMigration,
)
from .version import __version__

# The HTTP/multi-station service layer (tinydb.service) is imported lazily so
# that ``python -m tinydb.service`` executes its ``__main__`` entry point
# without runpy's "module already imported" warning, while
# ``from tinydb import PublishHub`` still works through module __getattr__.
_SERVICE_EXPORTS = {
    'UnknownSite': ('tinydb.service', 'UnknownSite'),
    'ServiceError': ('tinydb.service', 'ServiceError'),
    'PublishHub': ('tinydb.service', 'PublishHub'),
    'ServiceConfig': ('tinydb.service', 'ServiceConfig'),
    'PublishHTTPServer': ('tinydb.service', 'PublishHTTPServer'),
    'StationClient': ('tinydb.service', 'StationClient'),
    'create_server': ('tinydb.service', 'create_server'),
    'service_main': ('tinydb.service', 'main'),
}


def __getattr__(name: str):
    if name in _SERVICE_EXPORTS:
        import importlib
        module_name, attr = _SERVICE_EXPORTS[name]
        module = importlib.import_module(module_name)
        value = getattr(module, attr)
        globals()[name] = value
        return value
    raise AttributeError(f'module {__name__!r} has no attribute {name!r}')


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(_SERVICE_EXPORTS))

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
    'WriteFenced',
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
    # Online site migration and the multi-station service (tinydb.migration,
    # tinydb.service).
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
    'UnknownSite',
    'ServiceError',
    'PublishHub',
    'ServiceConfig',
    'PublishHTTPServer',
    'StationClient',
    'create_server',
    'service_main',
)
