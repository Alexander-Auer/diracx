"""The director's engine in push mode: jobs sent to a CE directly, without a pilot.

A pushed job follows DiracX's job state machine: claimed (Received -> Waiting
-> Matched), "Submitted to CE", Running, Completing, then Done or Failed. A
job the CE loses goes back to DiracX to be pushed again.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from intercede import JobHandle
from intercede import JobStatus as CEStatus

from diracx.core.models import JobStatus
from diracx.core.models.director import SubmissionStatus
from diracx.logic.director.engine import run_queue_cycle
from diracx.logic.director.sources import PilotSource, PushSource, wrapper_script

SITE = "LCG.Test.nl"


@pytest.fixture
def queues(queues_factory):
    return queues_factory(modes=["push"])


@pytest.fixture
def cycle(
    queues,
    settings,
    config,
    director_db,
    job_db,
    job_logging_db,
    task_queue_db,
    pilot_db,
    job_parameters_db,
):
    """Run one cycle of the queue, a minute after the previous one."""
    clock = [datetime.now(UTC)]

    async def run(*, queues_file=None, queue_index=0, settings_=None):
        queues_file = queues_file or queues
        queue = queues_file.queues[queue_index]
        clock[0] += timedelta(minutes=1)
        sources = []
        if "push" in queue.modes:
            sources.append(
                PushSource(
                    config=config,
                    job_db=job_db,
                    job_logging_db=job_logging_db,
                    task_queue_db=task_queue_db,
                    job_parameters_db=job_parameters_db,
                )
            )
        if "pilot" in queue.modes:
            sources.append(PilotSource(job_db=job_db, pilot_db=pilot_db))
        return await run_queue_cycle(
            queue,
            queues_file=queues_file,
            settings=settings_ or settings,
            director_db=director_db,
            sources=sources,
            now=clock[0],
        )

    return run


async def job(job_db, job_id) -> dict:
    async with job_db as db:
        _, [found] = await db.search(
            ["JobID", "Status", "MinorStatus", "RescheduleCounter"],
            [{"parameter": "JobID", "operator": "eq", "value": job_id}],
            [],
        )
    return found


async def history(job_logging_db, job_id) -> list[tuple[str, str]]:
    async with job_logging_db as db:
        records = (await db.get_records([job_id]))[job_id]
    return [(r.status, r.minor_status) for r in records]


async def rows(director_db) -> list[dict]:
    async with director_db as db:
        _, found = await db.search(
            None, [], [{"parameter": "SubmissionID", "direction": "asc"}]
        )
    return found


def handle(row) -> JobHandle:
    return JobHandle.model_validate_json(row["Handle"])


async def parameters(job_parameters_db, job_id) -> dict:
    found = await job_parameters_db.search(
        parameters=None,
        search=[{"parameter": "JobID", "operator": "eq", "value": job_id}],
        sorts=[],
    )
    return found[0] if found else {}


async def test_a_pushed_job_goes_matched_running_done_with_its_output(
    cycle, jobs, fake_ce, job_db, job_logging_db, director_db, job_parameters_db
):
    [job_id] = await jobs(site=SITE, executable="/bin/echo", arguments="hello world")

    report = await cycle()
    assert report.submitted == {"push": 1}
    assert (await job(job_db, job_id)).items() >= {
        "Status": JobStatus.MATCHED,
        "MinorStatus": "Submitted to CE",
    }.items()
    [ce_job] = fake_ce._jobs.values()
    assert ce_job.environment["DIRACX_JOB_ID"] == str(job_id)
    assert (await parameters(job_parameters_db, job_id))["GridCE"] == "ce.test:9619"

    [row] = await rows(director_db)
    fake_ce.finish(handle(row), status=CEStatus.RUNNING)
    await cycle()
    assert (await job(job_db, job_id))["Status"] == JobStatus.RUNNING

    fake_ce.finish(handle(row), status=CEStatus.DONE, stdout="hello world\n")
    await cycle()
    assert (await job(job_db, job_id)).items() >= {
        "Status": JobStatus.DONE,
        "MinorStatus": "Execution Complete",
    }.items()
    assert (await parameters(job_parameters_db, job_id))[
        "StandardOutput"
    ] == "hello world\n"
    assert await history(job_logging_db, job_id) == [
        (JobStatus.RECEIVED, "Job accepted"),
        (JobStatus.WAITING, "Claimed by the director for q1"),
        (JobStatus.MATCHED, "Claimed by the director for q1"),
        (JobStatus.MATCHED, "Submitted to CE"),
        (JobStatus.RUNNING, "Running at CE"),
        (JobStatus.COMPLETING, "Finished at CE"),
        (JobStatus.DONE, "Execution Complete"),
    ]
    [row] = await rows(director_db)
    assert row["Status"] == SubmissionStatus.DONE
    assert row["Purged"] is True
    assert fake_ce._jobs == {}


async def test_a_short_job_seen_only_when_done_still_ran(
    cycle, jobs, fake_ce, job_db, job_logging_db, director_db
):
    [job_id] = await jobs(site=SITE)
    await cycle()
    [row] = await rows(director_db)
    fake_ce.finish(handle(row), status=CEStatus.DONE, stdout="ok")
    await cycle()
    statuses = [s for s, _ in await history(job_logging_db, job_id)]
    assert statuses[-3:] == [JobStatus.RUNNING, JobStatus.COMPLETING, JobStatus.DONE]
    assert (await job(job_db, job_id))["Status"] == JobStatus.DONE


async def test_a_failed_payload_fails_the_job_and_keeps_its_output(
    cycle, jobs, fake_ce, job_db, director_db, job_parameters_db
):
    [job_id] = await jobs(site=SITE, executable="/bin/false")
    await cycle()
    [row] = await rows(director_db)
    fake_ce.finish(handle(row), status=CEStatus.FAILED, stdout="it broke")
    await cycle()
    assert (await job(job_db, job_id)).items() >= {
        "Status": JobStatus.FAILED,
        "MinorStatus": "Payload failed at CE",
    }.items()
    assert (await parameters(job_parameters_db, job_id))["StandardOutput"] == "it broke"
    [row] = await rows(director_db)
    assert row["Purged"] is True


async def test_a_job_lost_by_the_ce_goes_back_to_diracx_and_is_pushed_again(
    cycle, jobs, fake_ce, job_db, director_db
):
    [job_id] = await jobs(site=SITE)
    await cycle()
    [first] = await rows(director_db)
    fake_ce.finish(handle(first), status=CEStatus.ABORTED)
    await cycle()
    # Given back, then pushed again in the same cycle under a new claim
    found = await job(job_db, job_id)
    assert found["RescheduleCounter"] == 1
    assert found["Status"] == JobStatus.MATCHED
    first, second = await rows(director_db)
    assert first["Status"] == SubmissionStatus.ABORTED
    assert first["ClaimKey"] is None
    assert second["ClaimKey"] == f"job:{job_id}:1"
    assert second["Status"] == SubmissionStatus.SUBMITTED


async def test_a_push_the_ce_refuses_goes_back_to_diracx(
    cycle, jobs, fake_ce, job_db, director_db
):
    [job_id] = await jobs(site=SITE)
    fake_ce.refuse_copies = {0}
    report = await cycle()
    assert report.refused == {"push": 1}
    found = await job(job_db, job_id)
    assert found["Status"] == JobStatus.RECEIVED
    assert found["RescheduleCounter"] == 1
    [row] = await rows(director_db)
    assert row["Status"] == SubmissionStatus.FAILED
    assert row["ClaimKey"] is None


async def test_a_ce_that_cannot_be_reached_gives_the_job_back(
    cycle, jobs, fake_ce, job_db, director_db
):
    [job_id] = await jobs(site=SITE)
    fake_ce.unavailable = True
    report = await cycle()
    assert report.error
    assert (await job(job_db, job_id))["Status"] == JobStatus.RECEIVED
    fake_ce.unavailable = False
    # The queue backs off for failed_queue_cycles (2), then pushes the job again
    await cycle()
    await cycle()
    assert (await cycle()).submitted == {"push": 1}
    assert (await job(job_db, job_id))["Status"] == JobStatus.MATCHED


async def test_a_job_claimed_by_another_cycle_is_not_pushed(
    cycle, jobs, fake_ce, director_db
):
    [job_id] = await jobs(site=SITE)
    # Another worker's cycle claimed the job and has not moved it on yet
    other = {
        "SubmissionID": "0" * 36,
        "Kind": "push",
        "JobID": job_id,
        "ClaimKey": f"job:{job_id}:0",
        "VO": "lhcb",
        "Site": SITE,
        "Queue": "q-elsewhere",
        "DirectorGroup": "g",
    }
    async with director_db as db:
        assert await db.try_claim(other, datetime.now(UTC))
    report = await cycle()
    assert report.submitted == {}
    assert fake_ce._jobs == {}


async def test_a_job_killed_while_it_is_claimed_is_released(
    cycle, jobs, fake_ce, job_db, director_db, monkeypatch
):
    [job_id] = await jobs(site=SITE)
    try_claim = director_db.try_claim

    async def claim_then_kill(row, now):
        # The user kills the job just after the cycle claimed it
        claimed = await try_claim(row, now)
        async with job_db as db:
            await db.set_job_attributes({job_id: {"Status": JobStatus.KILLED}})
        return claimed

    monkeypatch.setattr(director_db, "try_claim", claim_then_kill)
    report = await cycle()
    monkeypatch.undo()
    assert report.submitted == {}
    assert fake_ce._jobs == {}
    assert (await job(job_db, job_id))["Status"] == JobStatus.KILLED
    [row] = await rows(director_db)
    assert row["Status"] == SubmissionStatus.FAILED
    assert row["Reason"] == "job changed before it was pushed"
    assert row["ClaimKey"] is None


async def test_a_dry_run_claims_nothing(cycle, jobs, fake_ce, job_db, settings):
    [job_id] = await jobs(site=SITE)
    report = await cycle(settings_=settings.model_copy(update={"dry_run": True}))
    assert report.would_submit == {"push": 1}
    assert (await job(job_db, job_id))["Status"] == JobStatus.RECEIVED
    assert fake_ce._jobs == {}


async def test_push_comes_before_pilots_and_pilots_take_the_rest(
    cycle, jobs, fake_ce, queues_factory, job_db
):
    pinned = await jobs(2, site=SITE)
    anywhere = await jobs(3)
    queues = queues_factory(
        modes=["pilot", "push"],
        limits={"max_total": 10, "max_waiting": 10, "max_per_cycle": 4},
    )
    report = await cycle(queues_file=queues)
    # Two pushed (pinned to the site), two pilots for the jobs that can run anywhere
    assert report.submitted == {"push": 2, "pilot": 2}
    for job_id in pinned:
        assert (await job(job_db, job_id))["Status"] == JobStatus.MATCHED
    for job_id in anywhere:
        assert (await job(job_db, job_id))["Status"] == JobStatus.RECEIVED


async def test_the_limits_count_pushed_jobs(cycle, jobs, fake_ce):
    await jobs(5, site=SITE)
    assert (await cycle()).submitted == {"push": 2}
    assert (await cycle()).submitted == {"push": 1}  # max_waiting is 3
    assert (await cycle()).submitted == {}


def test_the_wrapper_runs_the_jdl_executable_with_its_arguments_quoted(tmp_path):
    import subprocess

    script = tmp_path / "job.sh"
    script.write_text(wrapper_script(7, "/bin/echo", """'a  b' "it's" $HOME ';id'"""))
    script.chmod(0o755)
    result = subprocess.run([script], capture_output=True, text=True, check=True)
    # Arguments are split as the JDL gives them, and nothing is expanded
    assert result.stdout.strip() == "a  b it's $HOME ;id"


async def test_a_job_whose_arguments_cannot_be_split_fails_with_the_reason(
    cycle, jobs, fake_ce, job_db, director_db
):
    [job_id] = await jobs(site=SITE, arguments="it's")
    report = await cycle()
    assert report.submitted == {}
    assert fake_ce._jobs == {}
    found = await job(job_db, job_id)
    assert found["Status"] == JobStatus.FAILED
    assert found["MinorStatus"] == "cannot push: No closing quotation"
    [row] = await rows(director_db)
    assert row["Status"] == SubmissionStatus.FAILED
    assert row["ClaimKey"] is None


async def test_status_steps_keep_their_order_when_the_clock_does_not_move(
    cycle, jobs, fake_ce, job_db, job_logging_db, monkeypatch
):
    import diracx.logic.director.engine as engine

    [job_id] = await jobs(site=SITE)
    # Late in a millisecond: JobLoggingDB rounds to the millisecond, so a
    # step 1 µs later would round to a time after the step that follows it
    frozen = (datetime.now(UTC) + timedelta(seconds=2)).replace(microsecond=999_700)

    class FrozenClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return frozen

    # A fast cycle: claim and submit happen within one millisecond, and
    # JobLoggingDB orders status records to the millisecond
    monkeypatch.setattr(engine, "datetime", FrozenClock)
    await cycle()
    assert (await job(job_db, job_id)).items() >= {
        "Status": JobStatus.MATCHED,
        "MinorStatus": "Submitted to CE",
    }.items()
