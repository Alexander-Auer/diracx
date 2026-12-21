"""The director against the interCEde integration stacks (HTCondor-CE and Slurm over SSH).

These tests reach real CEs: start the stacks (see director-queues.example.yaml)
and run them with ``DIRACX_DIRECTOR_STACKS=1``. They use the example queue
file with a quick placeholder pilot, sqlite databases, and the real adapter.
A real CE takes real time, so they poll it until a deadline: the one place
the director's tests wait for the clock. Every CE job they create is purged,
whatever the outcome.
"""

from __future__ import annotations

import asyncio
import os
import time
from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml

from diracx.core.models import JobStatus, UserInfo
from diracx.core.models.director import SubmissionStatus
from diracx.core.settings import DirectorSettings
from diracx.logic.compute import StoredHandle, connect
from diracx.logic.director import (
    PilotSource,
    PushSource,
    parse_queues,
    run_queue_cycle,
)
from diracx.logic.jobs.submission import submit_jdl_jobs

pytestmark = [
    pytest.mark.director_stack,
    pytest.mark.skipif(
        os.environ.get("DIRACX_DIRECTOR_STACKS") != "1",
        reason="needs the interCEde integration stacks: set DIRACX_DIRECTOR_STACKS=1",
    ),
]

EXAMPLE = Path(__file__).parents[2] / "director-queues.example.yaml"
VO = "lhcb"
USER = UserInfo(
    sub="b824d4dc-1f9d-4ee8-8df5-c0ae55d46041",
    preferred_username="chaen",
    dirac_group="lhcb_user",
    vo=VO,
)
DEADLINE_S = int(os.environ.get("DIRACX_DIRECTOR_STACK_DEADLINE", "240"))


@pytest.fixture(scope="module")
def queues_file():
    """The example queue file, for the test VO, with a pilot that sleeps 2 s."""
    data = yaml.safe_load(EXAMPLE.read_text())
    data["pilot_bundles"] = {
        "quick": {
            "script": "builtin:placeholder",
            "environment": {"PILOT_SLEEP": "2", "PILOT_OFFLINE": "1"},
        }
    }
    for queue in data["queues"]:
        queue["vo"] = VO
        queue["pilot_bundle"] = "quick"
    return parse_queues(data, EXAMPLE.parent)


@pytest.fixture(params=["htcondor-test", "slurm-test"])
async def stack(request, queues_file, dbs, job_parameters_db, config):
    """One queue of the stacks, and a way to run its cycles; purges at the end."""
    queue = queues_file.queue(request.param)
    settings = DirectorSettings(failed_queue_cycles=1)

    async def cycle():
        sources = [
            PushSource(
                config=config,
                job_db=dbs["job_db"],
                job_logging_db=dbs["job_logging_db"],
                task_queue_db=dbs["task_queue_db"],
                job_parameters_db=job_parameters_db,
            ),
            PilotSource(job_db=dbs["job_db"], pilot_db=dbs["pilot_db"]),
        ]
        return await run_queue_cycle(
            queue,
            queues_file=queues_file,
            settings=settings,
            director_db=dbs["director_db"],
            sources=sources,
            now=datetime.now(UTC),
        )

    yield queue, cycle

    # Purge every CE job the test made, finished or not
    async with dbs["director_db"] as db:
        _, rows = await db.search(None, [], [])
    # Every row, purged or not: purging twice does no harm, and a director
    # that only thought it purged must not leave jobs behind
    handles = [
        StoredHandle(key=r["HandleKey"], data=r["Handle"]) for r in rows if r["Handle"]
    ]
    if handles:
        async with connect(queue.backend, queue.credential) as ce:
            await ce.kill(handles)
            await ce.purge(handles)


async def submit(dbs, config, *, site="ANY", executable="/bin/echo", arguments=""):
    jdl = f'Executable = "{executable}"; Arguments = "{arguments}"; Site = "{site}";'
    async with dbs["job_db"] as job_db, dbs["job_logging_db"] as job_logging_db:
        [job] = await submit_jdl_jobs([jdl], job_db, job_logging_db, USER, config)
    return job.job_id


async def rows_of(dbs, kind):
    async with dbs["director_db"] as db:
        _, rows = await db.search(
            None, [{"parameter": "Kind", "operator": "eq", "value": kind}], []
        )
    return rows


async def job_status(dbs, job_id):
    async with dbs["job_db"] as db:
        _, [found] = await db.search(
            ["Status", "MinorStatus"],
            [{"parameter": "JobID", "operator": "eq", "value": job_id}],
            [],
        )
    return found["Status"], found["MinorStatus"]


async def until(cycle, check, what):
    """Run cycles until ``check()`` is true, or fail at the deadline."""
    end = time.monotonic() + DEADLINE_S
    while time.monotonic() < end:
        await cycle()
        if await check():
            return
        await asyncio.sleep(3)
    pytest.fail(f"{what} did not happen within {DEADLINE_S} s")


async def test_a_pilot_is_submitted_runs_and_is_purged(stack, dbs, config, tmp_path):
    queue, cycle = stack
    await submit(dbs, config)
    report = await cycle()
    assert report.error is None
    assert report.submitted == {"pilot": 1}
    [first] = await rows_of(dbs, "pilot")
    seen = set()

    async def finished():
        # The job still waits (no matcher), so later cycles send more pilots:
        # follow the first one
        [row] = [
            r
            for r in await rows_of(dbs, "pilot")
            if r["SubmissionID"] == first["SubmissionID"]
        ]
        seen.add(row["Status"])
        return row["Purged"] is True

    await until(cycle, finished, "the pilot finishing and being purged")
    assert seen & {SubmissionStatus.DONE}
    async with dbs["pilot_db"] as db:
        _, pilots = await db.search(None, [], [])
    [pilot] = [p for p in pilots if p["PilotStamp"] == first["PilotStamp"]]
    assert pilot["Status"] == "Done"
    assert pilot["GridSite"] == queue.site
    # Gone from the CE, not only marked purged in the table. Its status may
    # still read Done (CEs answer from their history), but its files are gone
    async with connect(queue.backend, queue.credential) as ce:
        handle = StoredHandle(key=first["HandleKey"], data=first["Handle"])
        outputs = await ce.get_output([handle], tmp_path)
    assert not outputs[first["HandleKey"]].ok
    assert seen <= {
        SubmissionStatus.SUBMITTED,
        SubmissionStatus.WAITING,
        SubmissionStatus.RUNNING,
        SubmissionStatus.DONE,
    }


async def test_a_pushed_job_runs_and_its_output_comes_back(
    stack, dbs, config, job_parameters_db
):
    queue, cycle = stack
    job_id = await submit(dbs, config, site=queue.site, arguments="hello from the CE")
    report = await cycle()
    assert report.submitted == {"push": 1}
    assert await job_status(dbs, job_id) == (JobStatus.MATCHED, "Submitted to CE")

    async def done():
        return (await job_status(dbs, job_id))[0] == JobStatus.DONE

    await until(cycle, done, "the pushed job finishing")
    assert await job_status(dbs, job_id) == (JobStatus.DONE, "Execution Complete")
    [found] = await job_parameters_db.search(
        None, [{"parameter": "JobID", "operator": "eq", "value": job_id}], []
    )
    assert found["StandardOutput"].strip() == "hello from the CE"
    assert found["GridCE"] == queue.ce
    [row] = await rows_of(dbs, "push")
    assert row["Purged"] is True


async def test_a_failing_payload_fails_the_job(stack, dbs, config):
    queue, cycle = stack
    job_id = await submit(dbs, config, site=queue.site, executable="/bin/false")
    await cycle()

    async def ended():
        return (await job_status(dbs, job_id))[0] in (JobStatus.FAILED, JobStatus.DONE)

    await until(cycle, ended, "the failing job ending")
    assert await job_status(dbs, job_id) == (JobStatus.FAILED, "Payload failed at CE")
