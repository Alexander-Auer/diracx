"""Tables of the director: its submissions to CEs, and the state of its queues."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import Index, Integer, String, Text
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from diracx.db.sql.utils import EnumBackedBool, str32, str64, str128, str255
from diracx.db.sql.utils.types import SmarterDateTime


class DirectorDBBase(DeclarativeBase):
    """Declarative base mapping string aliases to SQL column types.

    Attributes:
        type_annotation_map: SQL types associated with the string aliases.
    """

    type_annotation_map = {
        str32: String(32),
        str64: String(64),
        str128: String(128),
        str255: String(255),
    }


class DirectorSubmissions(DirectorDBBase):
    """One job the director started at a CE through interCEde: a pilot or a push job.

    This is the director's identifier table (DX-ADR-003): the bridge between
    DiracX and the CE's own job states. Both modes share it, which is what
    lets one engine serve both. No secret is ever stored here.

    Attributes:
        submission_id: A UUIDv7, so key order is creation order.
        kind: ``pilot`` or ``push``: which work source owns the submission.
        vo: VO the submission is for.
        site: Site of the queue.
        queue: Name of the director queue.
        director_group: Director group of the queue.
        pilot_stamp: The pilot's stamp, for pilots.
        job_id: The DiracX job, for push jobs.
        claim_key: Unique while a push job's attempt is claimed: the per-job lock
            that keeps two cycles from pushing the same job.
        handle: The whole interCEde job handle as JSON: later calls need its
            routing, not only the CE's job ID.
        handle_key: The handle's key, unique across CEs, for the reverse lookup.
        status: ``Reserved``, then interCEde's last known status.
        status_since: When the status last changed.
        last_checked: When the CE was last asked about it.
        created: When the row was written.
        purged: Whether the job's remaining state was released at the CE.
        reason: Why a copy was refused, or why the status is final.
        secret_hash: SHA-256 of the pilot's secret, for the day DiracX checks it.
    """

    __tablename__ = "DirectorSubmissions"

    submission_id: Mapped[str] = mapped_column(
        "SubmissionID", String(36), primary_key=True
    )
    kind: Mapped[str32] = mapped_column("Kind")
    vo: Mapped[str128] = mapped_column("VO")
    site: Mapped[str128] = mapped_column("Site")
    queue: Mapped[str128] = mapped_column("Queue")
    director_group: Mapped[str128] = mapped_column("DirectorGroup")
    pilot_stamp: Mapped[str | None] = mapped_column("PilotStamp", String(32))
    job_id: Mapped[int | None] = mapped_column("JobID", Integer)
    claim_key: Mapped[str | None] = mapped_column("ClaimKey", String(64), unique=True)
    handle: Mapped[str | None] = mapped_column("Handle", Text)
    handle_key: Mapped[str | None] = mapped_column(
        "HandleKey", String(255), unique=True
    )
    status: Mapped[str32] = mapped_column("Status")
    status_since: Mapped[datetime] = mapped_column("StatusSince", SmarterDateTime)
    last_checked: Mapped[datetime | None] = mapped_column(
        "LastChecked", SmarterDateTime
    )
    created: Mapped[datetime] = mapped_column("Created", SmarterDateTime)
    purged: Mapped[bool] = mapped_column("Purged", EnumBackedBool(), default=False)
    reason: Mapped[str | None] = mapped_column("Reason", String(255))
    secret_hash: Mapped[str | None] = mapped_column("SecretHash", String(64))

    __table_args__ = (
        Index("idx_director_queue_status", "Queue", "Status"),
        Index("idx_director_queue_purged", "Queue", "Purged"),
        Index("idx_director_stamp", "PilotStamp"),
        Index("idx_director_job", "JobID"),
    )


class DirectorQueueState(DirectorDBBase):
    """What the director remembers about each queue between cycles.

    Attributes:
        queue: Name of the director queue.
        director_group: Director group of the queue.
        vo: VO of the queue.
        consecutive_failures: Cycles in a row in which a whole CE call failed.
        backoff_remaining: Cycles still to skip after the last failure.
        last_error: The last whole-call failure, as interCEde reported it.
        last_cycle: When the last cycle ran (skipped ones included).
        last_success: When a cycle last reached the CE without failing.
    """

    __tablename__ = "DirectorQueueState"

    queue: Mapped[str128] = mapped_column("Queue", primary_key=True)
    director_group: Mapped[str128] = mapped_column("DirectorGroup")
    vo: Mapped[str128] = mapped_column("VO")
    consecutive_failures: Mapped[int] = mapped_column(
        "ConsecutiveFailures", Integer, default=0
    )
    backoff_remaining: Mapped[int] = mapped_column(
        "BackoffRemaining", Integer, default=0
    )
    last_error: Mapped[str | None] = mapped_column("LastError", String(255))
    last_cycle: Mapped[datetime | None] = mapped_column("LastCycle", SmarterDateTime)
    last_success: Mapped[datetime | None] = mapped_column(
        "LastSuccess", SmarterDateTime
    )
