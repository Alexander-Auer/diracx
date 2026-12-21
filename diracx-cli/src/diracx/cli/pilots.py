"""CLI commands searching and counting pilots."""

from __future__ import annotations

__all__ = ["app"]

from typing import Annotated, cast

from typer import Option

from diracx.client.aio import AsyncDiracClient

from .jobs import ContentRange, available_operators, display, parse_condition
from .utils import AsyncTyper

app = AsyncTyper()


@app.async_command()
async def search(
    parameter: list[str] = [
        "PilotID",
        "PilotStamp",
        "Status",
        "GridSite",
        "DestinationSite",
        "GridType",
        "SubmissionTime",
        "LastUpdateTime",
    ],
    condition: Annotated[
        list[str], Option(help=f'Example: "Status eq Running". {available_operators}')
    ] = [],
    all: bool = False,
    page: int = 1,
    per_page: int = 20,
):
    """Search for pilots and display them.

    Args:
        parameter: The columns to show; ``--all`` shows every column.
        condition: Conditions, as for ``dirac jobs search``.
        all: Show every column.
        page: Page number (1-based).
        per_page: Rows per page.
    """
    search_specs = [parse_condition(c) for c in condition]
    async with AsyncDiracClient() as api:
        pilots, content_range = await api.pilots.search(
            parameters=None if all else parameter,
            search=search_specs or None,
            page=page,
            per_page=per_page,
            cls=lambda _, pilots, headers: (
                pilots,
                ContentRange(headers.get("Content-Range", "pilots")),
            ),
        )
    display(pilots, cast(ContentRange, content_range))


@app.async_command()
async def summary(
    group_by: list[str] = ["GridSite", "Status"],
    condition: Annotated[
        list[str],
        Option(help=f'Example: "GridType eq htcondor-ce". {available_operators}'),
    ] = [],
):
    """Count pilots, grouped by the given columns.

    Args:
        group_by: The columns to group by.
        condition: Conditions to apply first, as for ``dirac jobs search``.
    """
    async with AsyncDiracClient() as api:
        rows = await api.pilots.summary(
            grouping=group_by, search=[parse_condition(c) for c in condition]
        )
    display(rows, ContentRange("groups"))
