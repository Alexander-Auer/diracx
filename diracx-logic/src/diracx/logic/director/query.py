"""What the director shows through the API: its queues and its submissions.

Everything here is read-only. A submission is shown with its handle's key
(``HandleKey``), never the stored handle itself, and never the hash of a
pilot's secret: those columns can be neither returned nor searched on.
"""

from __future__ import annotations

from typing import Any

from diracx.core.exceptions import InvalidQueryError
from diracx.core.models.director import QueueInfo
from diracx.core.models.search import (
    ScalarSearchOperator,
    ScalarSearchSpec,
    SearchParams,
    SearchSpec,
    SummaryParams,
)
from diracx.core.settings import DirectorSettings
from diracx.db.sql import DirectorSubmissionsDB

from .queues import load_queues

MAX_PER_PAGE = 10000

# Columns of DirectorSubmissions the API never returns nor filters on
HIDDEN_COLUMNS = frozenset({"Handle", "SecretHash"})
SHOWN_COLUMNS = [
    "SubmissionID",
    "Kind",
    "VO",
    "Site",
    "Queue",
    "DirectorGroup",
    "PilotStamp",
    "JobID",
    "ClaimKey",
    "HandleKey",
    "Status",
    "StatusSince",
    "LastChecked",
    "Created",
    "Purged",
    "Reason",
]


def _check_columns(names: list[str]) -> None:
    hidden = sorted(set(names) & HIDDEN_COLUMNS)
    if hidden:
        raise InvalidQueryError(f"These columns cannot be used: {', '.join(hidden)}")


def _constrained(
    search: list[SearchSpec], vo_constraint: str | None
) -> list[SearchSpec]:
    _check_columns([spec["parameter"] for spec in search])
    if vo_constraint is None:
        return list(search)
    return [
        *search,
        ScalarSearchSpec(
            parameter="VO", operator=ScalarSearchOperator.EQUAL, value=vo_constraint
        ),
    ]


async def search(
    director_db: DirectorSubmissionsDB,
    vo_constraint: str | None,
    page: int = 1,
    per_page: int = 100,
    body: SearchParams | None = None,
) -> tuple[int, list[dict[str, Any]]]:
    """Search the director's submissions.

    Args:
        director_db: The director's database.
        vo_constraint: The VO to restrict results to, or None for all VOs.
        page: One-based page number.
        per_page: Rows per page, capped at ``MAX_PER_PAGE``.
        body: Columns, conditions, sort order and distinct flag.

    Returns:
        The number of matching submissions and the requested page of them.

    Raises:
        InvalidQueryError: A hidden column was asked for, filtered or sorted on.
    """
    body = body or SearchParams()
    parameters = body.parameters or SHOWN_COLUMNS
    _check_columns(parameters)
    _check_columns([spec["parameter"] for spec in body.sort])
    return await director_db.search(
        parameters,
        _constrained(body.search, vo_constraint),
        body.sort,
        distinct=body.distinct,
        page=page,
        per_page=min(per_page, MAX_PER_PAGE),
    )


async def summary(
    director_db: DirectorSubmissionsDB,
    body: SummaryParams,
    vo_constraint: str | None,
) -> list[dict[str, Any]]:
    """Count the director's submissions, grouped by the requested columns.

    Args:
        director_db: The director's database.
        body: Grouping columns and conditions.
        vo_constraint: The VO to restrict results to, or None for all VOs.

    Returns:
        One row per group, with its ``count``.

    Raises:
        InvalidQueryError: A hidden column was grouped or filtered on.
    """
    _check_columns(body.grouping)
    return await director_db.summary(
        body.grouping, _constrained(body.search, vo_constraint)
    )


async def list_queues(
    director_db: DirectorSubmissionsDB,
    settings: DirectorSettings,
    vo_constraint: str | None,
) -> list[QueueInfo]:
    """Return the queues of the queue file, with their state and counts.

    Args:
        director_db: The director's database (back-off state, counts).
        settings: Where the queue file is.
        vo_constraint: The VO to restrict results to, or None for all VOs.

    Returns:
        One entry per queue, without credentials; none when no queue file
        is set.

    Raises:
        QueueConfigError: The queue file cannot be used.
    """
    if settings.queues_file is None:
        return []
    queues_file = load_queues(settings.queues_file)
    queues = [
        q for q in queues_file.queues if vo_constraint is None or q.vo == vo_constraint
    ]
    names = [q.name for q in queues]
    states = await director_db.queue_states(names)
    counts = await director_db.counts_by_queue(names)
    result = []
    for queue in queues:
        state = states.get(queue.name, {})
        backoff = int(state.get("BackoffRemaining") or 0)
        result.append(
            QueueInfo(
                name=queue.name,
                site=queue.site,
                group=queue.group,
                vo=queue.vo,
                modes=queue.modes,
                limits=queue.limits,
                backend_kind=str(queue.backend["kind"]),
                ce=queue.ce,
                dry_run=queue.dry_run,
                backed_off=backoff > 0,
                backoff_remaining=backoff,
                consecutive_failures=int(state.get("ConsecutiveFailures") or 0),
                last_error=state.get("LastError"),
                last_cycle=state.get("LastCycle"),
                counts=counts.get(queue.name, {}),
            )
        )
    return result
