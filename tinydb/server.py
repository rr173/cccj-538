"""
Alias module for :mod:`tinydb.service`.

The multi-station HTTP service lives in :mod:`tinydb.service`; this module
provides the conventional ``tinydb.server`` import path.
"""

from .service import (
    UnknownSite,
    ServiceError,
    PublishHub,
    ServiceConfig,
    PublishHTTPServer,
    StationClient,
    create_server,
    main,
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
