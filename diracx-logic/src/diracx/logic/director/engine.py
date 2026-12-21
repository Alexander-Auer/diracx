"""The director's engine: one cycle of one queue, shared by both modes.

A cycle, run while holding the queue's mutex (see ``diracx.tasks.director``):

1. **Back off?** A queue whose CE failed recently is skipped for a few cycles.
2. **Clean up** ``Reserved`` rows a crashed cycle left behind.
3. **Monitor**: one ``get_status`` for all the queue's submissions that are not
   final; changes go to the work source that owns them, then to the table.
   A submission ``Unknown`` for longer than the grace period becomes ``Aborted``.
4. **Finish**: finished submissions go to their work source (a push job's output
   is collected), then are purged at the CE, once.
5. **Room**: ``min(max_total - active, max_waiting - waiting)``, counted from the
   table (interCEde has no "free slots" call; DIRAC's fallback works the same).
6. **Work**: each work source says how much it has, push jobs first, capped by
   the room and ``max_per_cycle``.
7. **Reserve**: one ``Reserved`` row per copy, committed *before* the CE is called.
8. **Submit**, and record each copy's handle, or close the rows of refused ones.

A whole CE call failing stops the cycle and backs the queue off.

The engine knows nothing of OpenTelemetry (``diracx-logic`` does not depend on
it): it reports through a :class:`CycleObserver`, which the task implements.
Time is a parameter (``now``), so tests can jump past grace periods.
"""

from __future__ import annotations

import logging
import tempfile
from collections import Counter
from collections.abc import Iterator, Sequence
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

from diracx.core.models.director import (
    DirectorMode,
    DirectorQueue,
    QueuesFile,
    SubmissionStatus,
)
from diracx.core.settings import DirectorSettings
from diracx.db.sql import DirectorSubmissionsDB

from ..compute import (
    CEConnection,
    CEError,
    CopyRequest,
    StoredHandle,
    WorkRequest,
    connect,
)

logger = logging.getLogger(__name__)

_WAITING = frozenset(
    {
        SubmissionStatus.RESERVED,
        SubmissionStatus.SUBMITTED,
        SubmissionStatus.WAITING,
        SubmissionStatus.UNKNOWN,
    }
)


# ---------------------------------------------------------------------------
# What work sources and observers look like
# ---------------------------------------------------------------------------


@dataclass
class PlannedCopy:
    """One copy a work source wants submitted.

    Attributes:
        row: Its ``DirectorSubmissions`` row (``SubmissionID``, ``Kind``,
            ``PilotStamp`` or ``JobID``...), without the queue's columns,
            which the engine adds.
        copy: What the copy has of its own.
        reserved: Whether the source already reserved the row (a push job is
            reserved when it is claimed).
    """

    row: dict[str, Any]
    copy: CopyRequest
    reserved: bool = False


@dataclass
class PlannedSubmission:
    """One interCEde submission: what its copies share, and the copies."""

    work: WorkRequest
    copies: list[PlannedCopy]


@dataclass
class StatusChange:
    """A submission whose status changed at the CE."""

    row: dict[str, Any]
    status: SubmissionStatus
    reason: str | None = None


@dataclass
class CycleContext:
    """What a work source may use during one cycle."""

    queue: DirectorQueue
    queues_file: QueuesFile
    settings: DirectorSettings
    director_db: DirectorSubmissionsDB
    now: datetime
    workdir: Path
    _last_stamp: datetime | None = None

    def stamp(self) -> datetime:
        """Return a time for a job status update: the wall clock, always increasing.

        Several job status updates in one cycle need increasing times, or
        only one of them is applied. JobLoggingDB orders records by
        ``StatusTimeOrder``, which keeps milliseconds, so the steps are at
        least 1 ms apart. The wall clock (not ``now``) is used because the
        job logic stamps its own updates (rescheduling) with it.
        """
        stamp = datetime.now(UTC)
        if self._last_stamp is not None:
            stamp = max(stamp, self._last_stamp + timedelta(milliseconds=1))
        self._last_stamp = stamp
        return stamp

    def queue_columns(self) -> dict[str, str]:
        """Return the columns every row of this queue has."""
        return {
            "VO": self.queue.vo,
            "Site": self.queue.site,
            "Queue": self.queue.name,
            "DirectorGroup": self.queue.group,
        }

    async def claim(self, row: dict[str, Any]) -> bool:
        """Reserve one row under its ``ClaimKey``, in a transaction of its own.

        Args:
            row: The row, with a ``ClaimKey``.

        Returns:
            Whether the claim was taken.
        """
        async with self.director_db as db:
            return await db.try_claim(row | self.queue_columns(), self.now)


class WorkSource(Protocol):
    """The mode-specific part of the director: what to send and what to do with it."""

    mode: DirectorMode

    async def how_many(self, ctx: CycleContext, room: int) -> int:
        """Return how many copies this source would send now, at most ``room``."""
        ...

    async def plan(self, ctx: CycleContext, count: int) -> list[PlannedSubmission]:
        """Build at most ``count`` copies to submit (claiming what must be claimed)."""
        ...

    async def submitted(
        self, ctx: CycleContext, copies: list[tuple[PlannedCopy, StoredHandle]]
    ) -> None:
        """Record copies the CE accepted (register pilots, update jobs)."""
        ...

    async def not_sent(
        self, ctx: CycleContext, rows: list[dict[str, Any]], reason: str
    ) -> None:
        """Release what copies that never reached the CE held (claimed jobs)."""
        ...

    async def status_changed(
        self, ctx: CycleContext, changes: list[StatusChange]
    ) -> None:
        """Reflect status changes into DiracX (pilot or job statuses)."""
        ...

    async def finished(
        self, ctx: CycleContext, rows: list[dict[str, Any]], ce: CEConnection
    ) -> None:
        """Handle finished submissions before they are purged (collect output)."""
        ...


class CycleObserver(Protocol):
    """Receives what happens in a cycle; the task turns it into spans and metrics."""

    def phase(self, name: str) -> AbstractContextManager[None]:
        """Wrap a phase of the cycle: ``monitor``, ``finish`` or ``submit``."""
        ...

    def ce_call(self, operation: str, handles: int) -> AbstractContextManager[None]:
        """Wrap one interCEde call; exceptions must propagate."""
        ...

    def submissions(self, mode: DirectorMode, outcome: str, count: int) -> None:
        """Count copies by outcome: ``submitted``, ``refused`` or ``error``."""
        ...

    def status_changes(
        self, mode: DirectorMode, status: SubmissionStatus, count: int
    ) -> None:
        """Count status changes recorded."""
        ...

    def unknown_aborted(self, mode: DirectorMode, count: int) -> None:
        """Count submissions aborted after the Unknown grace period."""
        ...

    def purged(self, mode: DirectorMode, count: int) -> None:
        """Count submissions purged at the CE."""
        ...


class NullObserver:
    """An observer that records nothing."""

    @contextmanager
    def phase(self, name: str) -> Iterator[None]:
        """Record nothing."""
        yield

    @contextmanager
    def ce_call(self, operation: str, handles: int) -> Iterator[None]:
        """Record nothing."""
        yield

    def submissions(self, mode: DirectorMode, outcome: str, count: int) -> None:
        """Record nothing."""

    def status_changes(
        self, mode: DirectorMode, status: SubmissionStatus, count: int
    ) -> None:
        """Record nothing."""

    def unknown_aborted(self, mode: DirectorMode, count: int) -> None:
        """Record nothing."""

    def purged(self, mode: DirectorMode, count: int) -> None:
        """Record nothing."""


@dataclass
class CycleReport:
    """What one queue cycle did, for logs, spans and tests."""

    queue: str
    group: str
    backed_off: bool = False
    backoff_remaining: int = 0
    error: str | None = None
    submitted: Counter[str] = field(default_factory=Counter)
    refused: Counter[str] = field(default_factory=Counter)
    would_submit: Counter[str] = field(default_factory=Counter)
    changed: int = 0
    purged: int = 0
    unknown_aborted: int = 0
    stale_closed: int = 0
    room: int = 0

    def as_attributes(self) -> dict[str, Any]:
        """Return the report as flat span attributes."""
        return {
            "diracx.director.queue": self.queue,
            "diracx.director.group": self.group,
            "diracx.director.backed_off": self.backed_off,
            "diracx.director.submitted": sum(self.submitted.values()),
            "diracx.director.refused": sum(self.refused.values()),
            "diracx.director.changed": self.changed,
            "diracx.director.purged": self.purged,
            "diracx.director.room": self.room,
        }


# ---------------------------------------------------------------------------
# The cycle
# ---------------------------------------------------------------------------


def _stored(row: dict[str, Any]) -> StoredHandle:
    return StoredHandle(key=row["HandleKey"], data=row["Handle"])


async def run_queue_cycle(
    queue: DirectorQueue,
    *,
    queues_file: QueuesFile,
    settings: DirectorSettings,
    director_db: DirectorSubmissionsDB,
    sources: Sequence[WorkSource],
    now: datetime,
    observer: CycleObserver | None = None,
) -> CycleReport:
    """Run one cycle of one queue.

    The caller holds the queue's mutex: two cycles of one queue must never
    overlap. ``director_db`` is not in a transaction: the engine commits each
    step on its own, ``Reserved`` rows before the CE is called.

    Args:
        queue: The queue.
        queues_file: The loaded queue file (for pilot bundles).
        settings: The director's settings.
        director_db: The director's database, outside any transaction.
        sources: The work sources of the queue's modes; push first, so claimed
            jobs get the room before pilots.
        now: The time of the cycle.
        observer: Receives what happens, for telemetry.

    Returns:
        What the cycle did.
    """
    observer = observer or NullObserver()
    report = CycleReport(queue=queue.name, group=queue.group)
    by_mode = {source.mode: source for source in sources if source.mode in queue.modes}
    dry_run = settings.dry_run or queue.dry_run

    async with director_db as db:
        remaining = await db.take_backoff(queue.name, queue.group, queue.vo, now)
    if remaining > 0:
        report.backed_off = True
        report.backoff_remaining = remaining - 1
        logger.info(
            "Queue %s is backed off for %d more cycle(s)",
            queue.name,
            remaining - 1,
            extra={"diracx.director.queue": queue.name},
        )
        return report

    with tempfile.TemporaryDirectory(prefix=f"director-{queue.name}-") as tmp:
        ctx = CycleContext(
            queue=queue,
            queues_file=queues_file,
            settings=settings,
            director_db=director_db,
            now=now,
            workdir=Path(tmp),
        )
        try:
            await _close_stale(ctx, by_mode, report)
            async with connect(queue.backend, queue.credential) as ce:
                with observer.phase("monitor"):
                    await _monitor(ctx, ce, by_mode, observer, report)
                with observer.phase("finish"):
                    await _finish(ctx, ce, by_mode, observer, report, dry_run)
                with observer.phase("submit"):
                    await _submit(ctx, ce, by_mode, observer, report, dry_run)
        except CEError as exc:
            report.error = str(exc)
            logger.warning(
                "Queue %s: %s; backing off for %d cycle(s)",
                queue.name,
                exc,
                settings.failed_queue_cycles,
                extra={"diracx.director.queue": queue.name},
            )

    async with director_db as db:
        await db.record_outcome(
            queue.name, report.error, settings.failed_queue_cycles, now
        )
    return report


async def _close_stale(
    ctx: CycleContext, by_mode: dict[DirectorMode, WorkSource], report: CycleReport
) -> None:
    """Close the ``Reserved`` rows an interrupted cycle left behind."""
    older_than = ctx.now - timedelta(seconds=ctx.settings.stale_reserved_seconds)
    async with ctx.director_db as db:
        stale = await db.stale_reserved(ctx.queue.name, older_than)
    if not stale:
        return
    reason = "left Reserved by an interrupted cycle"
    for mode, source in by_mode.items():
        rows = [row for row in stale if row["Kind"] == mode]
        if rows:
            await source.not_sent(ctx, rows, reason)
    async with ctx.director_db as db:
        await db.close_unsent(
            {row["SubmissionID"]: reason for row in stale},
            ctx.now,
            status=SubmissionStatus.ABORTED,
        )
    report.stale_closed = len(stale)
    logger.warning(
        "Queue %s: closed %d stale reservation(s)", ctx.queue.name, len(stale)
    )


async def _monitor(
    ctx: CycleContext,
    ce: CEConnection,
    by_mode: dict[DirectorMode, WorkSource],
    observer: CycleObserver,
    report: CycleReport,
) -> None:
    async with ctx.director_db as db:
        rows = await db.submitted_active(ctx.queue.name)
    if not rows:
        return
    with observer.ce_call("get_status", len(rows)):
        statuses = await ce.get_status([_stored(row) for row in rows])

    grace = timedelta(seconds=ctx.settings.unknown_grace_seconds)
    changes: list[StatusChange] = []
    unchanged: list[str] = []
    for row in rows:
        old = SubmissionStatus(row["Status"])
        new = statuses.get(row["HandleKey"], SubmissionStatus.UNKNOWN)
        reason = None
        if new is SubmissionStatus.UNKNOWN and old is SubmissionStatus.UNKNOWN:
            since = row["StatusSince"]
            if since.tzinfo is None:
                since = since.replace(tzinfo=ctx.now.tzinfo)
            if ctx.now - since > grace:
                new = SubmissionStatus.ABORTED
                reason = f"Unknown at the CE for more than {grace.total_seconds():.0f}s"
        if new is old:
            unchanged.append(row["SubmissionID"])
        else:
            changes.append(StatusChange(row=row, status=new, reason=reason))

    # The work sources first: if updating DiracX fails, the table still has
    # the old status, and the next cycle applies the change again
    for mode, source in by_mode.items():
        mine = [change for change in changes if change.row["Kind"] == mode]
        if mine:
            await source.status_changed(ctx, mine)
    async with ctx.director_db as db:
        await db.set_statuses(
            {c.row["SubmissionID"]: (c.status, c.reason) for c in changes}, ctx.now
        )
        await db.touch(unchanged, ctx.now)

    report.changed = len(changes)
    for (mode, status), count in Counter(
        (DirectorMode(c.row["Kind"]), c.status) for c in changes
    ).items():
        observer.status_changes(mode, status, count)
    for mode, count in Counter(
        DirectorMode(c.row["Kind"])
        for c in changes
        if c.reason and c.status is SubmissionStatus.ABORTED
    ).items():
        observer.unknown_aborted(mode, count)
        report.unknown_aborted += count


async def _finish(
    ctx: CycleContext,
    ce: CEConnection,
    by_mode: dict[DirectorMode, WorkSource],
    observer: CycleObserver,
    report: CycleReport,
    dry_run: bool,
) -> None:
    async with ctx.director_db as db:
        rows = await db.final_unpurged(ctx.queue.name)
    rows = [row for row in rows if row["HandleKey"]]
    if not rows:
        return
    for mode, source in by_mode.items():
        mine = [row for row in rows if row["Kind"] == mode]
        if mine:
            await source.finished(ctx, mine, ce)
    if dry_run:
        logger.info(
            "Queue %s: dry run, %d job(s) not purged", ctx.queue.name, len(rows)
        )
        return
    # The rows are final before the purge, and marked purged after one
    # attempt each: a purged job reads Unknown on some CEs, and is never
    # purged twice
    with observer.ce_call("purge", len(rows)):
        outcomes = await ce.purge([_stored(row) for row in rows])
    for row in rows:
        outcome = outcomes.get(row["HandleKey"])
        if outcome is not None and not outcome.ok:
            logger.info(
                "Queue %s: purging %s failed: %s",
                ctx.queue.name,
                row["HandleKey"],
                outcome.reason,
            )
    async with ctx.director_db as db:
        await db.mark_purged([row["SubmissionID"] for row in rows])
    report.purged = len(rows)
    for mode, count in Counter(DirectorMode(row["Kind"]) for row in rows).items():
        observer.purged(mode, count)


async def _submit(
    ctx: CycleContext,
    ce: CEConnection,
    by_mode: dict[DirectorMode, WorkSource],
    observer: CycleObserver,
    report: CycleReport,
    dry_run: bool,
) -> None:
    limits = ctx.queue.limits
    async with ctx.director_db as db:
        counts = await db.count_active(ctx.queue.name)
    active = sum(counts.values())
    waiting = sum(n for status, n in counts.items() if status in _WAITING)
    room = max(
        0,
        min(
            limits.max_total - active,
            limits.max_waiting - waiting,
            limits.max_per_cycle,
        ),
    )
    report.room = room

    for mode in (DirectorMode.PUSH, DirectorMode.PILOT):
        source = by_mode.get(mode)
        if source is None or room <= 0:
            continue
        count = min(await source.how_many(ctx, room), room)
        if count <= 0:
            continue
        if dry_run:
            report.would_submit[mode] += count
            logger.info(
                "Queue %s: dry run, would submit %d %s cop(y/ies)",
                ctx.queue.name,
                count,
                mode,
            )
            room -= count
            continue
        planned = await source.plan(ctx, count)
        copies = sum(len(p.copies) for p in planned)
        room -= copies
        if not planned:
            continue
        await _reserve(ctx, planned)
        for submission in planned:
            await _send(ctx, ce, source, submission, observer, report)


async def _reserve(ctx: CycleContext, planned: list[PlannedSubmission]) -> None:
    """Write and commit the ``Reserved`` rows, before anything reaches the CE."""
    rows = [
        copy.row | ctx.queue_columns()
        for submission in planned
        for copy in submission.copies
        if not copy.reserved
    ]
    if rows:
        async with ctx.director_db as db:
            await db.reserve(rows, ctx.now)


async def _send(
    ctx: CycleContext,
    ce: CEConnection,
    source: WorkSource,
    submission: PlannedSubmission,
    observer: CycleObserver,
    report: CycleReport,
) -> None:
    mode = source.mode
    ids = [copy.row["SubmissionID"] for copy in submission.copies]
    try:
        with observer.ce_call("submit", len(submission.copies)):
            result = await ce.submit(
                submission.work, [copy.copy for copy in submission.copies]
            )
    except CEError as exc:
        # Nothing was submitted: release what the copies hold, close their rows
        rows = [copy.row for copy in submission.copies]
        await source.not_sent(ctx, rows, str(exc))
        async with ctx.director_db as db:
            await db.close_unsent({i: str(exc) for i in ids}, ctx.now)
        observer.submissions(mode, "error", len(ids))
        raise

    accepted = [
        (copy, result.handles[i])
        for i, copy in enumerate(submission.copies)
        if i in result.handles
    ]
    refused = {
        copy.row["SubmissionID"]: result.failures.get(i, "no handle returned")
        for i, copy in enumerate(submission.copies)
        if i not in result.handles
    }
    async with ctx.director_db as db:
        await db.record_submitted(
            {
                copy.row["SubmissionID"]: (handle.key, handle.data)
                for copy, handle in accepted
            },
            ctx.now,
        )
        if refused:
            await db.close_unsent(refused, ctx.now)
    if accepted:
        await source.submitted(ctx, accepted)
    if refused:
        refused_rows = [
            c.row for c in submission.copies if c.row["SubmissionID"] in refused
        ]
        await source.not_sent(ctx, refused_rows, "refused by the CE")
        logger.warning(
            "Queue %s: the CE refused %d of %d cop(y/ies): %s",
            ctx.queue.name,
            len(refused),
            len(ids),
            sorted(set(refused.values())),
        )
    report.submitted[mode] += len(accepted)
    report.refused[mode] += len(refused)
    observer.submissions(mode, "submitted", len(accepted))
    if refused:
        observer.submissions(mode, "refused", len(refused))
