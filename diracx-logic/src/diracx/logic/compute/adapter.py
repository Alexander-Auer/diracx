"""DiracX's side of interCEde: the only place that talks to it.

Everything else in DiracX uses the types defined here, never interCEde's, so
that a change in interCEde's API changes this package and nothing else
(DX-ADR-003: a compute backend is policy plus an interCEde-driven CE).

* :func:`connect` opens the backend of one queue for one cycle, with a
  :class:`~diracx.logic.compute.credentials.FileCredentialProvider`.
* :class:`CEConnection` submits, asks for statuses, collects output, purges and
  kills, taking and returning :class:`StoredHandle` (the whole interCEde job
  handle as JSON, and its key) and :class:`SubmissionStatus`.
* :func:`check_backend` builds a backend without any I/O, to check a queue's
  configuration when the queue file is loaded.
* :func:`set_backend_factory` lets the tests replace how backends are built,
  typically by one shared in-memory fake whose state survives between cycles.

Errors from interCEde are raised as :class:`CEError`. interCEde's messages
name what failed and never a secret; this module adds none.
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from intercede import (
    CopyVars,
    FileRef,
    InterCEdeError,
    JobBackend,
    JobHandle,
    JobStatus,
    Killable,
    OutputRetriever,
    Purgeable,
    Resources,
    SubmissionSpec,
    registry,
)
from intercede.auth import CredentialProvider

from diracx.core.models import JobStatus as DiracXJobStatus
from diracx.core.models.director import CredentialRef, SubmissionStatus
from diracx.core.models.pilot import PilotStatus

from .credentials import FileCredentialProvider, known_hosts_for

# How much of a job's stdout and stderr is kept when its output is collected
OUTPUT_LIMIT_BYTES = 64 * 1024

BackendFactory = Callable[[Mapping[str, Any], CredentialProvider], JobBackend]
"""Builds an unopened backend from a queue's ``backend`` section and a provider."""

_backend_factory: BackendFactory = registry.get_backend


def set_backend_factory(factory: BackendFactory | None) -> BackendFactory:
    """Replace how backends are built; for tests.

    interCEde's registry builds a new backend at every call, so an in-memory
    fake built through it forgets its jobs between cycles. Tests give a factory
    returning one shared fake instead.

    Args:
        factory: The new factory, or None for interCEde's registry.

    Returns:
        The factory that was in use, to restore it afterwards.
    """
    global _backend_factory
    previous = _backend_factory
    _backend_factory = factory or registry.get_backend
    return previous


# ---------------------------------------------------------------------------
# The types the rest of DiracX uses
# ---------------------------------------------------------------------------


class CEError(Exception):
    """A whole CE operation failed: nothing in it can be trusted to have happened.

    Attributes:
        operation: ``submit``, ``get_status``, ``get_output``, ``purge`` or ``kill``.
        error: The class name of the underlying error, low-cardinality enough
            for a metric label (e.g. ``ResourceUnavailableError``).
    """

    def __init__(self, operation: str, error: str, message: str) -> None:
        super().__init__(f"{operation} failed: {error}: {message}")
        self.operation = operation
        self.error = error


class CEConfigError(ValueError):
    """A queue's backend section is not usable."""


@dataclass(frozen=True)
class Capabilities:
    """The optional operations a queue's backend has."""

    output: bool
    purge: bool
    kill: bool


@dataclass(frozen=True)
class StoredHandle:
    """A submitted job's handle, as stored in ``DirectorSubmissions``.

    Attributes:
        key: The handle's key, unique across CEs (``backend:resource:id``).
        data: The whole handle as JSON: later calls need its routing, not only its ID.
    """

    key: str
    data: str


@dataclass(frozen=True)
class CopyRequest:
    """What differs between the copies of one submission."""

    environment: Mapping[str, str] = field(default_factory=dict)
    """Identifiers, readable by the site."""
    secrets: Mapping[str, bytes] = field(default_factory=dict)
    """File name to content, staged at mode 0600 in the copy's working directory."""


@dataclass(frozen=True)
class WorkRequest:
    """What every copy of one submission shares.

    A local ``executable`` is shipped with the job by every backend: give a
    script, never a system binary such as ``/bin/echo``, or this machine's
    binary is what runs at the CE.
    """

    executable: str
    arguments: Sequence[str] = ()
    environment: Mapping[str, str] = field(default_factory=dict)
    inputs: Mapping[str, Path] = field(default_factory=dict)
    """Name in the working directory to local file, shipped with the job."""
    cpus: int = 1
    memory_mb: int | None = None
    wall_time_s: int | None = None
    tag: str | None = None


@dataclass(frozen=True)
class SubmitResult:
    """The outcome of a submission, keyed by copy index."""

    handles: dict[int, StoredHandle]
    failures: dict[int, str]


@dataclass(frozen=True)
class FetchedOutput:
    """A finished job's output, read back from the CE."""

    ok: bool
    reason: str | None = None
    stdout: str | None = None
    stderr: str | None = None
    files: dict[str, Path] = field(default_factory=dict)


@dataclass(frozen=True)
class OpResult:
    """The outcome of a per-job operation (purge, kill)."""

    ok: bool
    reason: str | None = None


# ---------------------------------------------------------------------------
# Status maps
# ---------------------------------------------------------------------------

_STATUS: dict[JobStatus, SubmissionStatus] = {
    JobStatus.SUBMITTED: SubmissionStatus.SUBMITTED,
    JobStatus.WAITING: SubmissionStatus.WAITING,
    JobStatus.RUNNING: SubmissionStatus.RUNNING,
    JobStatus.DONE: SubmissionStatus.DONE,
    JobStatus.FAILED: SubmissionStatus.FAILED,
    JobStatus.ABORTED: SubmissionStatus.ABORTED,
    JobStatus.UNKNOWN: SubmissionStatus.UNKNOWN,
}


def pilot_status_for(status: SubmissionStatus) -> PilotStatus | None:
    """Map a submission's status to its pilot's status.

    interCEde uses DIRAC's pilot status names, so the map is one to one.

    Args:
        status: The submission's status.

    Returns:
        The pilot status, or None for ``Reserved`` and ``Unknown``, which leave
        the pilot as it is (Unknown becomes Aborted only after a grace period).
    """
    if status in (SubmissionStatus.RESERVED, SubmissionStatus.UNKNOWN):
        return None
    return PilotStatus(status.value)


def job_status_for(status: SubmissionStatus) -> tuple[DiracXJobStatus, str] | None:
    """Map a push job's submission status to the job's status and minor status.

    ``Done`` maps to ``Completing``: the job is ``Done`` once its output has
    been handled. ``Aborted`` (the CE dropped the job, the job did not fail)
    maps to ``Rescheduled``, which the caller applies by rescheduling the job.

    Args:
        status: The submission's status.

    Returns:
        The job status and minor status, or None for ``Reserved`` and
        ``Unknown``, which leave the job as it is.
    """
    return _JOB_STATUS.get(status)


_JOB_STATUS: dict[SubmissionStatus, tuple[DiracXJobStatus, str]] = {
    SubmissionStatus.SUBMITTED: (DiracXJobStatus.MATCHED, "Submitted to CE"),
    SubmissionStatus.WAITING: (DiracXJobStatus.MATCHED, "Waiting at CE"),
    SubmissionStatus.RUNNING: (DiracXJobStatus.RUNNING, "Running at CE"),
    SubmissionStatus.DONE: (DiracXJobStatus.COMPLETING, "Finished at CE"),
    SubmissionStatus.FAILED: (DiracXJobStatus.FAILED, "Payload failed at CE"),
    SubmissionStatus.ABORTED: (DiracXJobStatus.RESCHEDULED, "Aborted by CE"),
}


# ---------------------------------------------------------------------------
# Building and opening backends
# ---------------------------------------------------------------------------


def _settings(backend: Mapping[str, Any], credential: CredentialRef) -> dict[str, Any]:
    """Return the backend section with what is read from beside the credential.

    An SSH backend needs the host keys to expect; the stacks write them next
    to the key, at every start, so they are read at every connection.

    Args:
        backend: The queue's backend section.
        credential: The queue's credential reference.

    Returns:
        A copy of the section, completed.
    """
    config = dict(backend)
    if "known_hosts" not in config and (hosts := known_hosts_for(credential)):
        config["known_hosts"] = hosts
    if credential.path is not None and (credential.path / "certificates").is_dir():
        # A TLS CE's CA, trusted the way a grid host trusts its CAs. Process
        # wide: an interim for the integration stacks, until CAs come from the
        # host or a secret store.
        os.environ.setdefault("X509_CERT_DIR", str(credential.path / "certificates"))
    return config


def check_backend(
    backend: Mapping[str, Any], credential: CredentialRef, *, needs_output: bool
) -> Capabilities:
    """Build a queue's backend without any I/O, and report what it can do.

    Args:
        backend: The queue's backend section.
        credential: The queue's credential reference; nothing is read from it
            but the host keys of an SSH key, when they are there.
        needs_output: Whether the queue must collect its jobs' output (push mode).

    Returns:
        The backend's optional capabilities.

    Raises:
        CEConfigError: The section is invalid, names something this version
            of interCEde does not have, or lacks a needed capability.
    """
    config = dict(backend)
    if config.get("kind") == "batch" and config.get("transport") == "ssh":
        # Host keys are read at every connection; any value checks the rest
        config.setdefault("known_hosts", known_hosts_for(credential) or "checked later")
    try:
        built = _backend_factory(config, FileCredentialProvider(credential))
    except InterCEdeError as exc:
        raise CEConfigError(f"{type(exc).__name__}: {exc}") from None
    capabilities = Capabilities(
        output=isinstance(built, OutputRetriever),
        purge=isinstance(built, Purgeable),
        kill=isinstance(built, Killable),
    )
    if needs_output and not capabilities.output:
        raise CEConfigError(
            f"backend {config.get('kind')!r} cannot collect output, "
            "which push mode needs"
        )
    return capabilities


@asynccontextmanager
async def connect(
    backend: Mapping[str, Any], credential: CredentialRef
) -> AsyncIterator[CEConnection]:
    """Open a queue's backend for the length of the block.

    Construction does no I/O; opening and closing are cheap. Open one per
    queue per cycle, and never keep one between tasks: the next cycle may run
    on another worker.

    Args:
        backend: The queue's backend section.
        credential: The queue's credential reference, read at every CE call.

    Yields:
        The open connection.

    Raises:
        CEError: The backend could not be built or opened.
    """
    try:
        built = _backend_factory(
            _settings(backend, credential), FileCredentialProvider(credential)
        )
    except InterCEdeError as exc:
        raise CEError("connect", type(exc).__name__, str(exc)) from exc
    try:
        async with built as opened:
            yield CEConnection(opened)
    except InterCEdeError as exc:
        raise CEError("connect", type(exc).__name__, str(exc)) from exc


def _handle(stored: StoredHandle) -> JobHandle:
    return JobHandle.model_validate_json(stored.data)


def _stored(handle: JobHandle) -> StoredHandle:
    return StoredHandle(key=handle.key, data=handle.model_dump_json())


def _read_capped(path: Path | None) -> str | None:
    if path is None or not path.is_file():
        return None
    with path.open("rb") as f:
        return f.read(OUTPUT_LIMIT_BYTES).decode(errors="replace")


class CEConnection:
    """An open backend, spoken to in DiracX's types."""

    def __init__(self, backend: JobBackend) -> None:
        self._backend = backend
        self.capabilities = Capabilities(
            output=isinstance(backend, OutputRetriever),
            purge=isinstance(backend, Purgeable),
            kill=isinstance(backend, Killable),
        )

    async def submit(
        self, work: WorkRequest, copies: Sequence[CopyRequest]
    ) -> SubmitResult:
        """Submit one copy of ``work`` per entry of ``copies``.

        Args:
            work: What every copy shares.
            copies: What each copy has of its own.

        Returns:
            The handles of the submitted copies and the reasons for the
            refused ones, by copy index.

        Raises:
            CEError: Nothing was submitted.
        """
        try:
            spec = SubmissionSpec(
                executable=work.executable,
                arguments=list(work.arguments),
                environment=dict(work.environment),
                inputs=[
                    FileRef(name=name, source=str(path))
                    for name, path in work.inputs.items()
                ],
                resources=Resources(
                    cpus=work.cpus,
                    memory_mb=work.memory_mb,
                    wall_time_s=work.wall_time_s,
                ),
                tag=work.tag,
            )
            submission = await self._backend.submit(
                spec,
                [
                    CopyVars(environment=dict(c.environment), secrets=dict(c.secrets))
                    for c in copies
                ],
            )
        except Exception as exc:
            raise CEError("submit", type(exc).__name__, _message(exc)) from exc
        return SubmitResult(
            handles={i: _stored(h) for i, h in submission.handles.items()},
            failures=dict(submission.failures),
        )

    async def get_status(
        self, handles: Sequence[StoredHandle]
    ) -> dict[str, SubmissionStatus]:
        """Return the status of each job, keyed by handle key.

        Args:
            handles: The jobs to ask about.

        Returns:
            One status per handle; a job the CE does not know is ``Unknown``.

        Raises:
            CEError: The CE could not be asked.
        """
        if not handles:
            return {}
        try:
            statuses = await self._backend.get_status([_handle(h) for h in handles])
        except Exception as exc:
            raise CEError("get_status", type(exc).__name__, _message(exc)) from exc
        return {handle.key: _STATUS[status] for handle, status in statuses.items()}

    async def get_output(
        self, handles: Sequence[StoredHandle], dest: Path
    ) -> dict[str, FetchedOutput]:
        """Collect finished jobs' output into ``dest``.

        Args:
            handles: The jobs to collect.
            dest: A directory owned by the caller.

        Returns:
            Per handle key, the output read back (stdout and stderr capped),
            or why it could not be. A backend without the capability reports
            every job as not collected.

        Raises:
            CEError: The whole operation failed.
        """
        if not handles:
            return {}
        if not isinstance(self._backend, OutputRetriever):
            return {
                h.key: FetchedOutput(ok=False, reason="backend keeps no output")
                for h in handles
            }
        try:
            outcomes = await self._backend.get_output(
                [_handle(h) for h in handles], dest
            )
        except Exception as exc:
            raise CEError("get_output", type(exc).__name__, _message(exc)) from exc
        result = {}
        for handle, outcome in outcomes.items():
            if not outcome.ok or outcome.value is None:
                result[handle.key] = FetchedOutput(ok=False, reason=outcome.reason)
                continue
            result[handle.key] = FetchedOutput(
                ok=True,
                stdout=_read_capped(outcome.value.stdout),
                stderr=_read_capped(outcome.value.stderr),
                files=dict(outcome.value.files),
            )
        return result

    async def purge(self, handles: Sequence[StoredHandle]) -> dict[str, OpResult]:
        """Release the jobs' remaining state at the CE.

        Args:
            handles: The jobs to release.

        Returns:
            Per handle key, whether it was released. A backend without the
            capability reports success: there is nothing to release.

        Raises:
            CEError: The whole operation failed.
        """
        return await self._per_job("purge", Purgeable, handles)

    async def kill(self, handles: Sequence[StoredHandle]) -> dict[str, OpResult]:
        """Cancel the jobs that are still active.

        Args:
            handles: The jobs to cancel.

        Returns:
            Per handle key, whether it was cancelled.

        Raises:
            CEError: The whole operation failed.
        """
        return await self._per_job("kill", Killable, handles)

    async def _per_job(
        self, operation: str, protocol: type, handles: Sequence[StoredHandle]
    ) -> dict[str, OpResult]:
        if not handles:
            return {}
        if not isinstance(self._backend, protocol):
            return {h.key: OpResult(ok=True, reason="not supported") for h in handles}
        try:
            outcomes = await getattr(self._backend, operation)(
                [_handle(h) for h in handles]
            )
        except Exception as exc:
            raise CEError(operation, type(exc).__name__, _message(exc)) from exc
        return {
            handle.key: OpResult(ok=outcome.ok, reason=outcome.reason)
            for handle, outcome in outcomes.items()
        }


def _message(exc: Exception) -> str:
    """Return an error's message, if it comes from interCEde.

    interCEde's messages never repeat a secret. Any other error is reported
    by its class only: its message was not written with that promise.

    Args:
        exc: The error.

    Returns:
        A message safe to log.
    """
    if isinstance(exc, InterCEdeError):
        return str(exc)
    return "unexpected error (see the worker's traceback)"
