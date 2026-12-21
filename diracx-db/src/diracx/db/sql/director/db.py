"""SQL operations of the director: its submissions to CEs, and its queues' state."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import datetime
from typing import Any

from sqlalchemy import and_, case, delete, func, insert, literal, select, update
from sqlalchemy.exc import IntegrityError

from diracx.core.models.director import (
    ACTIVE_SUBMISSION_STATUSES,
    FINAL_SUBMISSION_STATUSES,
    SubmissionStatus,
)
from diracx.core.models.search import SearchSpec, SortSpec

from ..utils import BaseSQLDB, execute_in_chunks, fetch_in_chunks
from .schema import DirectorDBBase, DirectorQueueState, DirectorSubmissions

_FINAL = sorted(FINAL_SUBMISSION_STATUSES)
_ACTIVE = sorted(ACTIVE_SUBMISSION_STATUSES)
_REASON_LENGTH = 255


def _cut(text: str | None) -> str | None:
    return None if text is None else text[:_REASON_LENGTH]


class DirectorSubmissionsDB(BaseSQLDB):
    """The director's identifier table and the state of its queues.

    Attributes:
        metadata: SQLAlchemy metadata containing the director's tables.
    """

    metadata = DirectorDBBase.metadata

    # -- submissions: writing -------------------------------------------------

    async def reserve(self, rows: list[dict[str, Any]], now: datetime) -> None:
        """Insert submissions in the ``Reserved`` state, before the CE is called.

        Args:
            rows: One mapping per copy, with ``SubmissionID``, ``Kind``, ``VO``,
                ``Site``, ``Queue``, ``DirectorGroup`` and optionally
                ``PilotStamp``, ``JobID``, ``ClaimKey`` and ``SecretHash``.
            now: The time to record as creation and status time.

        Raises:
            IntegrityError: A ``ClaimKey`` is already taken.
        """
        if not rows:
            return
        await self.conn.execute(
            insert(DirectorSubmissions),
            [
                {
                    "Status": SubmissionStatus.RESERVED,
                    "StatusSince": now,
                    "Created": now,
                    "Purged": False,
                }
                | row
                for row in rows
            ],
        )

    async def try_claim(self, row: dict[str, Any], now: datetime) -> bool:
        """Reserve one submission under a claim key, unless the key is taken.

        The key is unique, so of two cycles claiming the same job attempt, on
        any worker, exactly one gets it. Use one transaction per claim.

        Args:
            row: The submission, as for :meth:`reserve`, with a ``ClaimKey``.
            now: The time to record.

        Returns:
            True if the claim was taken, False if someone else holds it.
        """
        taken = await self.conn.scalar(
            select(func.count()).where(DirectorSubmissions.claim_key == row["ClaimKey"])
        )
        if taken:
            return False
        try:
            await self.reserve([row], now)
        except IntegrityError:
            # A concurrent claim won between the check and the insert
            return False
        return True

    async def record_submitted(
        self, handles: Mapping[str, tuple[str, str]], now: datetime
    ) -> int:
        """Store the handles of submitted copies; their status becomes ``Submitted``.

        Args:
            handles: Submission ID to the handle's key and the handle as JSON.
            now: The time to record.

        Returns:
            The number of submissions updated (only ``Reserved`` ones are).
        """
        updated = 0
        for submission_id, (key, data) in handles.items():
            result = await self.conn.execute(
                update(DirectorSubmissions)
                .where(
                    DirectorSubmissions.submission_id == submission_id,
                    DirectorSubmissions.status == SubmissionStatus.RESERVED,
                )
                .values(
                    Handle=data,
                    HandleKey=key,
                    Status=SubmissionStatus.SUBMITTED,
                    StatusSince=now,
                    LastChecked=now,
                )
            )
            updated += result.rowcount
        return updated

    async def close_unsent(
        self,
        reasons: Mapping[str, str],
        now: datetime,
        status: SubmissionStatus = SubmissionStatus.FAILED,
    ) -> None:
        """Close submissions that never reached the CE, and release their claims.

        For copies the CE refused, a whole submission that failed, a dry run,
        or ``Reserved`` rows a crash left behind. Nothing is left at the CE to
        purge, so they are marked purged.

        Args:
            reasons: Submission ID to why it was not sent.
            now: The time to record.
            status: The final status to give them.
        """
        for submission_id, reason in reasons.items():
            await self.conn.execute(
                update(DirectorSubmissions)
                .where(DirectorSubmissions.submission_id == submission_id)
                .values(
                    Status=status,
                    StatusSince=now,
                    Reason=_cut(reason),
                    Purged=True,
                    ClaimKey=None,
                )
            )

    async def set_statuses(
        self,
        changes: Mapping[str, tuple[SubmissionStatus, str | None]],
        now: datetime,
    ) -> None:
        """Record status changes seen at the CE.

        Args:
            changes: Submission ID to its new status and an optional reason.
            now: The time of the change.
        """
        if not changes:
            return

        def build(ids: list[str]):
            chunk = {i: changes[i] for i in ids}
            column = DirectorSubmissions.__table__.c
            return (
                update(DirectorSubmissions)
                .where(DirectorSubmissions.submission_id.in_(ids))
                .values(
                    Status=case(
                        *[
                            (column.SubmissionID == i, literal(str(s)))
                            for i, (s, _) in chunk.items()
                        ],
                        else_=column.Status,
                    ),
                    Reason=case(
                        *[
                            (column.SubmissionID == i, literal(_cut(r)))
                            for i, (_, r) in chunk.items()
                            if r is not None
                        ],
                        else_=column.Reason,
                    )
                    if any(r is not None for _, r in chunk.values())
                    else column.Reason,
                    StatusSince=now,
                    LastChecked=now,
                )
            )

        await execute_in_chunks(self.conn, build, list(changes))

    async def touch(self, submission_ids: Iterable[str], now: datetime) -> None:
        """Record that the CE was asked about submissions whose status did not change.

        Args:
            submission_ids: The submissions.
            now: When the CE was asked.
        """
        ids = list(submission_ids)
        if not ids:
            return
        await execute_in_chunks(
            self.conn,
            lambda chunk: (
                update(DirectorSubmissions)
                .where(DirectorSubmissions.submission_id.in_(chunk))
                .values(LastChecked=now)
            ),
            ids,
        )

    async def mark_purged(self, submission_ids: Iterable[str]) -> None:
        """Record that the CE released the jobs; their claims are released too.

        Args:
            submission_ids: The submissions.
        """
        ids = list(submission_ids)
        if not ids:
            return
        await execute_in_chunks(
            self.conn,
            lambda chunk: (
                update(DirectorSubmissions)
                .where(DirectorSubmissions.submission_id.in_(chunk))
                .values(Purged=True, ClaimKey=None)
            ),
            ids,
        )

    # -- submissions: reading -------------------------------------------------

    async def submitted_active(self, queue: str) -> list[dict[str, Any]]:
        """Return a queue's submissions that reached the CE and are not final.

        Args:
            queue: The queue.

        Returns:
            The rows, oldest first.
        """
        stmt = (
            select(DirectorSubmissions.__table__)
            .where(
                DirectorSubmissions.queue == queue,
                DirectorSubmissions.status.in_(_ACTIVE),
                DirectorSubmissions.status != SubmissionStatus.RESERVED,
                DirectorSubmissions.handle_key.is_not(None),
            )
            .order_by(DirectorSubmissions.submission_id)
        )
        return [dict(row._mapping) for row in await self.conn.execute(stmt)]

    async def final_unpurged(self, queue: str) -> list[dict[str, Any]]:
        """Return a queue's finished submissions not yet purged at the CE.

        Args:
            queue: The queue.

        Returns:
            The rows, oldest first.
        """
        stmt = (
            select(DirectorSubmissions.__table__)
            .where(
                DirectorSubmissions.queue == queue,
                DirectorSubmissions.status.in_(_FINAL),
                DirectorSubmissions.purged.is_(False),
            )
            .order_by(DirectorSubmissions.submission_id)
        )
        return [dict(row._mapping) for row in await self.conn.execute(stmt)]

    async def stale_reserved(
        self, queue: str, older_than: datetime
    ) -> list[dict[str, Any]]:
        """Return a queue's ``Reserved`` submissions created before a time.

        A row stays ``Reserved`` only if a cycle crashed between writing it and
        recording the CE's answer.

        Args:
            queue: The queue.
            older_than: The time before which a reservation is stale.

        Returns:
            The rows.
        """
        stmt = select(DirectorSubmissions.__table__).where(
            DirectorSubmissions.queue == queue,
            DirectorSubmissions.status == SubmissionStatus.RESERVED,
            DirectorSubmissions.created < older_than,
        )
        return [dict(row._mapping) for row in await self.conn.execute(stmt)]

    async def count_active(
        self, queue: str, kind: str | None = None
    ) -> dict[SubmissionStatus, int]:
        """Count a queue's submissions that are not final, by status.

        Args:
            queue: The queue.
            kind: Only submissions of this kind (``pilot``, ``push``), or all.

        Returns:
            The count of each status present.
        """
        stmt = (
            select(DirectorSubmissions.status, func.count())
            .where(
                DirectorSubmissions.queue == queue,
                DirectorSubmissions.status.in_(_ACTIVE),
            )
            .group_by(DirectorSubmissions.status)
        )
        if kind is not None:
            stmt = stmt.where(DirectorSubmissions.kind == kind)
        return {
            SubmissionStatus(status): count
            for status, count in await self.conn.execute(stmt)
        }

    async def active_by_queue(self) -> list[dict[str, Any]]:
        """Count the submissions that are not final, per queue, kind and status.

        Returns:
            One row per combination, with ``VO``, ``DirectorGroup``, ``Queue``,
            ``Kind``, ``Status`` and ``count``.
        """
        table = DirectorSubmissions
        columns = [
            table.vo,
            table.director_group,
            table.queue,
            table.kind,
            table.status,
        ]
        stmt = (
            select(*columns, func.count().label("count"))
            .where(table.status.in_(_ACTIVE))
            .group_by(*columns)
        )
        return [dict(row._mapping) for row in await self.conn.execute(stmt)]

    async def counts_by_queue(self, queues: list[str]) -> dict[str, dict[str, int]]:
        """Count the submissions not purged, per queue and status.

        Args:
            queues: The queues.

        Returns:
            Per queue, the count of each status present.
        """
        result: dict[str, dict[str, int]] = {queue: {} for queue in queues}
        if not queues:
            return result
        rows = await fetch_in_chunks(
            self.conn,
            lambda chunk: (
                select(
                    DirectorSubmissions.queue,
                    DirectorSubmissions.status,
                    func.count(),
                )
                .where(
                    DirectorSubmissions.queue.in_(chunk),
                    DirectorSubmissions.purged.is_(False),
                )
                .group_by(DirectorSubmissions.queue, DirectorSubmissions.status)
            ),
            queues,
        )
        for queue, status, count in rows:
            result[queue][status] = count
        return result

    async def search(
        self,
        parameters: list[str] | None,
        search: list[SearchSpec],
        sorts: list[SortSpec],
        *,
        distinct: bool = False,
        per_page: int = 100,
        page: int | None = None,
    ) -> tuple[int, list[dict[str, Any]]]:
        """Search the submissions.

        Args:
            parameters: The columns to return; None for all.
            search: Search conditions.
            sorts: Sort specifications.
            distinct: Whether to return distinct rows.
            per_page: Maximum number of rows per page.
            page: One-based page number, or None for no paging.

        Returns:
            The number of matching rows and the requested page of them.
        """
        return await self._search(
            table=DirectorSubmissions,
            parameters=parameters,
            search=search,
            sorts=sorts,
            distinct=distinct,
            per_page=per_page,
            page=page,
        )

    async def summary(
        self, group_by: list[str], search: list[SearchSpec]
    ) -> list[dict[str, str | int]]:
        """Count the submissions, grouped by the given columns.

        Args:
            group_by: The columns to group by.
            search: Search conditions to apply first.

        Returns:
            One row per group, with its ``count``.
        """
        return await self._summary(
            table=DirectorSubmissions, group_by=group_by, search=search
        )

    # -- queue state ----------------------------------------------------------

    async def queue_states(self, queues: list[str] | None = None) -> dict[str, dict]:
        """Return what is remembered about queues.

        Args:
            queues: The queues, or None for all.

        Returns:
            Per queue, its state row; queues never seen are absent.
        """
        stmt = select(DirectorQueueState.__table__)
        if queues is not None:
            stmt = stmt.where(DirectorQueueState.queue.in_(queues))
        return {row.Queue: dict(row._mapping) for row in await self.conn.execute(stmt)}

    async def take_backoff(self, queue: str, group: str, vo: str, now: datetime) -> int:
        """Start a queue's cycle: use up one back-off cycle, if any is left.

        Args:
            queue: The queue.
            group: Its director group.
            vo: Its VO.
            now: The time of the cycle.

        Returns:
            The back-off cycles that were left before this one: when more than
            zero, the cycle is skipped.
        """
        remaining = await self.conn.scalar(
            select(DirectorQueueState.backoff_remaining).where(
                DirectorQueueState.queue == queue
            )
        )
        if remaining is None:
            await self.conn.execute(
                insert(DirectorQueueState).values(
                    Queue=queue,
                    DirectorGroup=group,
                    VO=vo,
                    ConsecutiveFailures=0,
                    BackoffRemaining=0,
                    LastCycle=now,
                )
            )
            return 0
        await self.conn.execute(
            update(DirectorQueueState)
            .where(DirectorQueueState.queue == queue)
            .values(
                # Read just above: the queue's mutex keeps anyone else from
                # changing it in between
                BackoffRemaining=max(remaining - 1, 0),
                DirectorGroup=group,
                VO=vo,
                LastCycle=now,
            )
        )
        return remaining

    async def record_outcome(
        self, queue: str, error: str | None, backoff_cycles: int, now: datetime
    ) -> None:
        """Record how a queue's cycle went with its CE.

        Args:
            queue: The queue; :meth:`take_backoff` must have been called for it.
            error: The whole-call failure, or None when the CE answered.
            backoff_cycles: How many cycles to skip after a failure.
            now: The time of the cycle.
        """
        if error is None:
            values: dict[str, Any] = {
                "ConsecutiveFailures": 0,
                "BackoffRemaining": 0,
                "LastError": None,
                "LastSuccess": now,
            }
        else:
            values = {
                "ConsecutiveFailures": DirectorQueueState.consecutive_failures + 1,
                "BackoffRemaining": backoff_cycles,
                "LastError": _cut(error),
            }
        await self.conn.execute(
            update(DirectorQueueState)
            .where(DirectorQueueState.queue == queue)
            .values(**values)
        )

    async def forget_queues(self, keep: list[str]) -> None:
        """Delete the state of queues no longer in the queue file.

        Args:
            keep: The queues to keep.
        """
        await self.conn.execute(
            delete(DirectorQueueState).where(
                and_(DirectorQueueState.queue.not_in(keep))
            )
        )
