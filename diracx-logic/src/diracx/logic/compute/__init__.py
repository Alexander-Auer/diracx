"""DiracX's adapter to interCEde, the library that talks to Computing Elements.

This package is the only part of DiracX that imports interCEde (a test checks
it): everything else uses the types it exports.
"""

from __future__ import annotations

__all__ = [
    "BackendFactory",
    "CEConfigError",
    "CEConnection",
    "CEError",
    "Capabilities",
    "CopyRequest",
    "FetchedOutput",
    "FileCredentialProvider",
    "OpResult",
    "StoredHandle",
    "SubmitResult",
    "WorkRequest",
    "check_backend",
    "connect",
    "job_status_for",
    "pilot_status_for",
    "set_backend_factory",
]

from .adapter import (
    BackendFactory,
    Capabilities,
    CEConfigError,
    CEConnection,
    CEError,
    CopyRequest,
    FetchedOutput,
    OpResult,
    StoredHandle,
    SubmitResult,
    WorkRequest,
    check_backend,
    connect,
    job_status_for,
    pilot_status_for,
    set_backend_factory,
)
from .credentials import FileCredentialProvider
