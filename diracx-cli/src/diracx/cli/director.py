"""CLI commands showing the director: its queues and its submissions at the CEs."""

from __future__ import annotations

__all__ = ["app"]

import json
from io import BytesIO
from typing import Annotated, Any, cast

from rich.console import Console
from rich.table import Table
from typer import Option

from diracx.client.aio import AsyncDiracClient
from diracx.core.models import ScalarSearchOperator
from diracx.core.preferences import OutputFormats, get_diracx_preferences

from .jobs import ContentRange, available_operators, display, parse_condition
from .utils import AsyncTyper

app = AsyncTyper()


def json_body(body: dict[str, Any]) -> BytesIO:
    """Encode a request body: the generated operations expect bytes (see the pilots patch)."""
    return BytesIO(json.dumps(body).encode("utf-8"))


@app.async_command()
async def queues():
    """Show the director's queues: where they send, their limits, back-off and counts."""
    async with AsyncDiracClient() as api:
        found = await api.director.queues()
    rows = [q.as_dict() for q in found]
    if get_diracx_preferences().output_format != OutputFormats.RICH:
        print(json.dumps(rows, indent=2, default=str))
        return
    if not rows:
        print("No queues found")
        return
    table = Table(
        "Queue", "VO", "Group", "Site", "CE", "Modes", "Limits", "Back-off", "Counts"
    )
    for q in rows:
        limits = q["limits"]
        backoff = (
            f"{q['backoff_remaining']} cycle(s): {q.get('last_error') or ''}"
            if q["backed_off"]
            else ("dry run" if q["dry_run"] else "-")
        )
        table.add_row(
            q["name"],
            q["vo"],
            q["group"],
            q["site"],
            f"{q['ce']} ({q['backend_kind']})",
            ",".join(q["modes"]),
            f"{limits['max_total']}/{limits['max_waiting']}/{limits['max_per_cycle']}",
            backoff,
            " ".join(f"{s}={n}" for s, n in sorted(q["counts"].items())) or "-",
        )
    Console().print(table, "Limits: max total / max waiting / max per cycle")


@app.async_command()
async def submissions(
    queue: Annotated[str | None, Option(help="Only this queue")] = None,
    mode: Annotated[str | None, Option(help="pilot or push")] = None,
    condition: Annotated[
        list[str], Option(help=f'Example: "Status eq Running". {available_operators}')
    ] = [],
    parameter: list[str] = [
        "Kind",
        "Queue",
        "JobID",
        "PilotStamp",
        "HandleKey",
        "Status",
        "StatusSince",
        "Reason",
    ],
    all: bool = False,
    page: int = 1,
    per_page: int = 20,
):
    """Show the director's submissions: each pilot or pushed job, its CE handle and status.

    Args:
        queue: Only the submissions of this queue.
        mode: Only pilots (``pilot``) or pushed jobs (``push``).
        condition: Further conditions, as for ``dirac jobs search``.
        parameter: The columns to show; ``--all`` shows every column.
        all: Show every column.
        page: Page number (1-based).
        per_page: Rows per page.
    """
    search = [parse_condition(c) for c in condition]
    if queue:
        search.append(
            {
                "parameter": "Queue",
                "operator": ScalarSearchOperator.EQUAL,
                "value": queue,
            }
        )
    if mode:
        search.append(
            {"parameter": "Kind", "operator": ScalarSearchOperator.EQUAL, "value": mode}
        )
    body: dict[str, Any] = {
        "search": search,
        "sort": [{"parameter": "Created", "direction": "desc"}],
    }
    if not all:
        body["parameters"] = parameter
    async with AsyncDiracClient() as api:
        rows, content_range = await api.director.search_submissions(
            json_body(body),
            page=page,
            per_page=per_page,
            cls=lambda _, rows, headers: (
                rows,
                ContentRange(headers.get("Content-Range", "submissions")),
            ),
        )
    display(rows, cast(ContentRange, content_range))


@app.async_command()
async def summary(
    group_by: list[str] = ["Queue", "Kind", "Status"],
    condition: Annotated[
        list[str], Option(help=f'Example: "Purged eq False". {available_operators}')
    ] = [],
):
    """Count the director's submissions, grouped by the given columns.

    Args:
        group_by: The columns to group by.
        condition: Conditions to apply first, as for ``dirac jobs search``.
    """
    body = {"grouping": group_by, "search": [parse_condition(c) for c in condition]}
    async with AsyncDiracClient() as api:
        rows = await api.director.summarize_submissions(json_body(body))
    display(rows, ContentRange("groups"))
