"""
Compatibility alias for :mod:`tinydb.migration` (online site migration).
"""

from .online_migration import *  # noqa: F401,F403
from .online_migration import (  # noqa: F401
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
