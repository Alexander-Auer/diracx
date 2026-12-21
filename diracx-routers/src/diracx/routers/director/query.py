"""List the director's queues; search and summarize its submissions.

Results are restricted to the caller's VO, except for service
administrators, who see every VO.
"""

from __future__ import annotations

from http import HTTPStatus
from typing import Annotated, Any

from fastapi import Body, Depends, HTTPException, Query, Response

from diracx.core.models.director import QueueInfo
from diracx.core.models.search import SearchParams, SummaryParams
from diracx.core.properties import SERVICE_ADMINISTRATOR
from diracx.core.settings import DirectorSettings
from diracx.db.sql import DirectorSubmissionsDB
from diracx.logic.director import QueueConfigError
from diracx.logic.director import query as query_bl

from ..fastapi_classes import DiracxRouter
from ..utils.users import AuthorizedUserInfo, verify_dirac_access_token
from .access_policies import ActionType, CheckDirectorPolicyCallable

router = DiracxRouter()


def _vo_constraint_for(user_info: AuthorizedUserInfo) -> str | None:
    if SERVICE_ADMINISTRATOR in user_info.properties:
        return None
    return user_info.vo


@router.get("/queues")
async def queues(
    director_db: DirectorSubmissionsDB,
    settings: DirectorSettings,
    user_info: Annotated[AuthorizedUserInfo, Depends(verify_dirac_access_token)],
    check_permissions: CheckDirectorPolicyCallable,
) -> list[QueueInfo]:
    """List the director's queues, with their back-off state and submission counts.

    Credentials are never shown: only the backend kind and the CE. Counts
    are of the submissions not yet purged, by status. An empty list means
    the director has no queue file.

    \f

    Args:
        director_db: The director's database.
        settings: The director's settings, naming the queue file.
        user_info: Authenticated identity, used to scope the queues by VO.
        check_permissions: Access-policy dependency.

    Returns:
        One entry per queue the caller may see.

    Raises:
        HTTPException: The caller may not read the director's state (403),
            or the queue file cannot be used (503).
    """
    await check_permissions(action=ActionType.READ)
    try:
        return await query_bl.list_queues(
            director_db, settings, _vo_constraint_for(user_info)
        )
    except QueueConfigError as exc:
        raise HTTPException(
            status_code=HTTPStatus.SERVICE_UNAVAILABLE,
            detail=f"The director's queue file cannot be used: {exc}",
        ) from exc


EXAMPLE_SEARCHES = {
    "Show all": {
        "summary": "Show all",
        "description": "Every submission the caller may see.",
        "value": {},
    },
    "Active pilots of a queue": {
        "summary": "Active pilots of a queue",
        "description": "Pilots of one queue that have not finished.",
        "value": {
            "search": [
                {"parameter": "Queue", "operator": "eq", "value": "htcondor-test"},
                {"parameter": "Kind", "operator": "eq", "value": "pilot"},
                {
                    "parameter": "Status",
                    "operator": "in",
                    "values": ["Submitted", "Waiting", "Running"],
                },
            ],
            "sort": [{"parameter": "Created", "direction": "desc"}],
        },
    },
}


@router.post("/submissions/search")
async def search_submissions(
    director_db: DirectorSubmissionsDB,
    check_permissions: CheckDirectorPolicyCallable,
    response: Response,
    user_info: Annotated[AuthorizedUserInfo, Depends(verify_dirac_access_token)],
    page: Annotated[int, Query(ge=1)] = 1,
    per_page: Annotated[int, Query(ge=1, le=query_bl.MAX_PER_PAGE)] = 100,
    body: Annotated[
        SearchParams | None, Body(openapi_examples=EXAMPLE_SEARCHES)  # type: ignore
    ] = None,
) -> list[dict[str, Any]]:
    """Search the director's submissions: pilots and pushed jobs at the CEs.

    Each submission shows its CE handle's key (``HandleKey``), never the
    stored handle. ``Handle`` and ``SecretHash`` cannot be returned, filtered
    or sorted on (400). Paging works as in ``/api/jobs/search`` (206 with a
    ``Content-Range`` header for a partial page, 416 past the end).

    \f

    Args:
        director_db: The director's database.
        check_permissions: Access-policy dependency.
        response: Response used to set range headers and status codes.
        user_info: Authenticated identity, used to scope results by VO.
        page: One-based page number.
        per_page: Rows per page.
        body: Columns, conditions, sort order and distinct flag.

    Returns:
        The matching submissions.
    """
    await check_permissions(action=ActionType.READ)
    total, rows = await query_bl.search(
        director_db,
        _vo_constraint_for(user_info),
        page=page,
        per_page=per_page,
        body=body,
    )
    if len(rows) == 0 and total > 0:
        response.headers["Content-Range"] = f"submissions */{total}"
        response.status_code = HTTPStatus.REQUESTED_RANGE_NOT_SATISFIABLE
    elif len(rows) < total:
        first = per_page * (page - 1)
        last = min(first + len(rows), total) - 1
        response.headers["Content-Range"] = f"submissions {first}-{last}/{total}"
        response.status_code = HTTPStatus.PARTIAL_CONTENT
    return rows


EXAMPLE_SUMMARY = {
    "By queue and status": {
        "summary": "By queue and status",
        "description": "How many submissions each queue has in each status.",
        "value": {"grouping": ["Queue", "Status"]},
    },
}


@router.post("/submissions/summary")
async def summarize_submissions(
    director_db: DirectorSubmissionsDB,
    user_info: Annotated[AuthorizedUserInfo, Depends(verify_dirac_access_token)],
    check_permissions: CheckDirectorPolicyCallable,
    body: Annotated[
        SummaryParams, Body(openapi_examples=EXAMPLE_SUMMARY)  # type: ignore
    ],
) -> list[dict[str, Any]]:
    """Count the director's submissions, grouped by the requested columns.

    \f

    Args:
        director_db: The director's database.
        user_info: Authenticated identity, used to scope results by VO.
        check_permissions: Access-policy dependency.
        body: Grouping columns and conditions.

    Returns:
        One row per group, with its ``count``.
    """
    await check_permissions(action=ActionType.READ)
    return await query_bl.summary(director_db, body, _vo_constraint_for(user_info))
