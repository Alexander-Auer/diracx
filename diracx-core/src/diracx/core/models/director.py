"""Models of the director: its queues, its submissions and their statuses.

The director submits pilots and push jobs to Computing Elements (see
``diracx.logic.director``). Until the ``Resources`` section of the CS is
modelled (diracx issue #1005), the queues it serves are listed in a YAML file,
whose schema is :class:`QueuesFile`. Everything here is plain data: checking a
queue's ``backend`` section against interCEde is done when the file is loaded,
in ``diracx.logic.director.queues``.
"""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from pathlib import Path
from typing import Annotated, Any, Literal, Self

from pydantic import (
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

from ._base import BaseModel

# An integer of 1 or more. Not pydantic's PositiveInt (gt=0): its OpenAPI
# "exclusiveMinimum" is a number, which the client generator refuses.
AtLeastOne = Annotated[int, Field(ge=1)]


class DirectorMode(StrEnum):
    """What the director sends to a queue."""

    PILOT = "pilot"
    """Pilots, which fetch jobs themselves."""
    PUSH = "push"
    """DiracX jobs themselves, for sites that cannot run pilots."""


class SubmissionStatus(StrEnum):
    """Status of one submission in ``DirectorSubmissions``.

    ``Reserved`` is the director's own: the row is written, and committed,
    before the CE is called, so a crash leaves a row to clean up, never work
    nobody knows about. The others are interCEde's job statuses, which use
    DIRAC's pilot status names.
    """

    RESERVED = "Reserved"
    SUBMITTED = "Submitted"
    WAITING = "Waiting"
    RUNNING = "Running"
    DONE = "Done"
    FAILED = "Failed"
    ABORTED = "Aborted"
    UNKNOWN = "Unknown"


FINAL_SUBMISSION_STATUSES = frozenset(
    {SubmissionStatus.DONE, SubmissionStatus.FAILED, SubmissionStatus.ABORTED}
)
"""Statuses a submission never leaves."""

ACTIVE_SUBMISSION_STATUSES = frozenset(SubmissionStatus) - FINAL_SUBMISSION_STATUSES
"""Statuses that count against a queue's limits, ``Reserved`` included."""


class _FileModel(BaseModel):
    """Base of the queue file's models: unknown keys are typos, and refused."""

    model_config = ConfigDict(extra="forbid", use_attribute_docstrings=True)


class QueueLimits(_FileModel):
    """How much the director may have at a queue."""

    max_total: AtLeastOne = 10
    """Most submissions not yet finished, waiting or running."""
    max_waiting: AtLeastOne = 3
    """Most submissions not yet running (``Reserved``, ``Submitted``, ``Waiting``)."""
    max_per_cycle: AtLeastOne = 2
    """Most copies submitted in one cycle."""

    @model_validator(mode="after")
    def _consistent(self) -> Self:
        if self.max_waiting > self.max_total:
            raise ValueError("max_waiting cannot be larger than max_total")
        return self


class QueueResources(_FileModel):
    """What each copy asks of the resource."""

    cpus: AtLeastOne = 1
    memory_mb: AtLeastOne | None = None
    wall_time_s: AtLeastOne | None = None


class CredentialRef(_FileModel):
    """Where the credential of a queue is read from, at every CE call.

    Never the credential itself: the file is read when interCEde asks for it,
    so a credential renewed on disk is picked up without a restart.
    """

    type: Literal["token", "ssh-key", "api-key", "none"]
    """``token``: a bearer token; ``ssh-key``: an SSH private key, and the
    host keys to expect; ``api-key``: a cloud API key and secret; ``none``: a
    backend that needs no credential."""

    path: Path | None = None
    """A folder holding the files of the credential, as the interCEde stacks
    write them (``token``; ``id_ed25519`` and ``known_hosts``; ``key`` and
    ``secret``), or, for a token, the token file itself. A relative path is
    relative to the queue file."""

    @model_validator(mode="after")
    def _path_when_needed(self) -> Self:
        if self.type != "none" and self.path is None:
            raise ValueError(f"a credential of type {self.type!r} needs a path")
        return self


class PilotBundle(_FileModel):
    """The pilot the director sends: configuration, not code."""

    script: str
    """The script every copy runs: a path (relative to the queue file), or
    ``builtin:placeholder`` for the placeholder pilot shipped with DiracX."""
    arguments: list[str] = []
    environment: dict[str, str] = {}
    """Added to every copy's environment. Never a secret: the site can read it."""


class DirectorGroup(_FileModel):
    """A named set of sites one director instance serves."""

    sites: list[str] = []
    """The sites of the group; empty means any. Only used to check the queues."""
    description: str = ""


class DirectorQueue(_FileModel):
    """One place the director sends work to."""

    name: str = Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.@-]+$")
    """Unique in the file; used in locks, metrics and the database."""
    site: str = Field(min_length=1, max_length=128)
    group: str = Field(min_length=1, max_length=128)
    vo: str = Field(min_length=1, max_length=128)
    modes: list[DirectorMode] = Field(min_length=1)
    limits: QueueLimits = QueueLimits()
    resources: QueueResources = QueueResources()
    backend: dict[str, Any]
    """Exactly what interCEde's ``registry.get_backend`` takes; checked at load."""
    credential: CredentialRef
    pilot_bundle: str = "placeholder"
    """The pilot bundle sent in ``pilot`` mode."""
    ce_name: str | None = Field(None, max_length=128)
    """How the CE is named in pilot records; defaults to the backend's endpoint or host."""
    dry_run: bool = False
    """Compute and log what would be sent, but send nothing."""

    @field_validator("modes")
    @classmethod
    def _no_duplicate_modes(cls, modes: list[DirectorMode]) -> list[DirectorMode]:
        if len(set(modes)) != len(modes):
            raise ValueError("a mode is listed more than once")
        return modes

    @field_validator("backend")
    @classmethod
    def _backend_has_kind(cls, backend: dict[str, Any]) -> dict[str, Any]:
        if "kind" not in backend:
            raise ValueError("the backend section needs a kind")
        return backend

    @property
    def ce(self) -> str:
        """The CE's name, as recorded with pilots and in job parameters."""
        if self.ce_name:
            return self.ce_name
        return str(
            self.backend.get("endpoint")
            or self.backend.get("host")
            or self.backend.get("kind")
        )


BUILTIN_BUNDLES = {
    "placeholder": PilotBundle(
        script="builtin:placeholder",
        environment={"PILOT_SLEEP": "20", "PILOT_OFFLINE": "1"},
    )
}


class QueuesFile(_FileModel):
    """The interim queue list: the file named by ``DIRACX_DIRECTOR_QUEUES_FILE``."""

    groups: dict[str, DirectorGroup] = {}
    """Director groups; a queue's group must be listed here."""
    queues: list[DirectorQueue] = []
    pilot_bundles: dict[str, PilotBundle] = {}
    """Pilot bundles by name; ``placeholder`` is built in, and may be replaced."""

    @model_validator(mode="after")
    def _consistent(self) -> Self:
        problems = []
        seen: set[str] = set()
        bundles = BUILTIN_BUNDLES | self.pilot_bundles
        for queue in self.queues:
            if queue.name in seen:
                problems.append(f"queue {queue.name!r} is defined more than once")
            seen.add(queue.name)
            group = self.groups.get(queue.group)
            if group is None:
                problems.append(
                    f"queue {queue.name!r}: group {queue.group!r} is not in groups"
                )
            elif group.sites and queue.site not in group.sites:
                problems.append(
                    f"queue {queue.name!r}: site {queue.site!r} is not "
                    f"one of group {queue.group!r}'s sites"
                )
            if DirectorMode.PILOT in queue.modes and queue.pilot_bundle not in bundles:
                problems.append(
                    f"queue {queue.name!r}: pilot bundle {queue.pilot_bundle!r} "
                    "is not defined"
                )
        if problems:
            raise ValueError("; ".join(problems))
        return self

    def bundle(self, name: str) -> PilotBundle:
        """Return a pilot bundle by name, the built-in ones included.

        Args:
            name: The bundle's name.

        Returns:
            The bundle.
        """
        return (BUILTIN_BUNDLES | self.pilot_bundles)[name]

    def queue(self, name: str) -> DirectorQueue:
        """Return a queue by name.

        Args:
            name: The queue's name.

        Returns:
            The queue.

        Raises:
            KeyError: No queue has that name.
        """
        for queue in self.queues:
            if queue.name == name:
                return queue
        raise KeyError(name)


class QueueInfo(BaseModel):
    """A queue as ``GET /api/director/queues`` shows it: no credential, no secret."""

    name: str
    site: str
    group: str
    vo: str
    modes: list[DirectorMode]
    limits: QueueLimits
    backend_kind: str
    """The interCEde backend kind, e.g. ``htcondor-ce`` or ``batch``."""
    ce: str
    dry_run: bool
    backed_off: bool
    """Whether the queue is skipped after failing, for ``backoff_remaining`` cycles."""
    backoff_remaining: int
    consecutive_failures: int
    last_error: str | None
    last_cycle: datetime | None
    counts: dict[str, int]
    """Submissions not purged, by status."""
