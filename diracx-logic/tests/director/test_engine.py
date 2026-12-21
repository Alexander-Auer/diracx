"""The director's engine in pilot mode, through ``run_queue_cycle``.

Every cycle builds a new backend, as a real one would; the tests' backend
factory returns one shared in-memory CE, so jobs survive between cycles.
"""

from __future__ import annotations

import hashlib
from collections import Counter
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta

import pytest
from intercede import JobHandle, JobStatus
from sqlalchemy import select

from diracx.core.models.director import DirectorMode, SubmissionStatus
from diracx.db.sql.director.schema import DirectorSubmissions
from diracx.logic.director.engine import NullObserver, run_queue_cycle
from diracx.logic.director.sources import PilotSource

VO = "lhcb"
SITE = "LCG.Test.nl"


def now() -> datetime:
    return datetime.now(UTC)


class RecordingObserver(NullObserver):
    def __init__(self):
        self.counts: Counter = Counter()
        self.calls: list[str] = []

    @contextmanager
    def ce_call(self, operation, handles):
        self.calls.append(operation)
        yield

    def submissions(self, mode, outcome, count):
        self.counts[("submissions", mode, outcome)] += count

    def status_changes(self, mode, status, count):
        self.counts[("status", mode, status)] += count

    def unknown_aborted(self, mode, count):
        self.counts[("unknown_aborted", mode)] += count

    def purged(self, mode, count):
        self.counts[("purged", mode)] += count


@pytest.fixture
def queues(queues_factory):
    return queues_factory()


@pytest.fixture
def cycle(queues, settings, director_db, job_db, pilot_db):
    """Run one cycle of the queue at a given time."""

    async def run(at=None, *, observer=None, queues_file=None, settings_=None):
        queues_file = queues_file or queues
        return await run_queue_cycle(
            queues_file.queues[0],
            queues_file=queues_file,
            settings=settings_ or settings,
            director_db=director_db,
            sources=[PilotSource(job_db=job_db, pilot_db=pilot_db)],
            now=at or now(),
            observer=observer,
        )

    return run


async def rows(director_db) -> list[dict]:
    async with director_db as db:
        _, found = await db.search(
            None, [], [{"parameter": "SubmissionID", "direction": "asc"}]
        )
    return found


async def pilots(pilot_db) -> dict[str, dict]:
    async with pilot_db as db:
        _, found = await db.search(None, [], [])
    return {p["PilotStamp"]: p for p in found}


def handle(row) -> JobHandle:
    return JobHandle.model_validate_json(row["Handle"])


@pytest.fixture
async def waiting_jobs(jobs):
    return await jobs(3)


async def test_a_cycle_submits_pilots_for_waiting_jobs(
    cycle, waiting_jobs, director_db, pilot_db, fake_ce
):
    observer = RecordingObserver()
    report = await cycle(observer=observer)

    # 3 waiting jobs, but at most 2 per cycle
    assert report.submitted == {"pilot": 2}
    assert observer.counts[("submissions", DirectorMode.PILOT, "submitted")] == 2
    submitted = await rows(director_db)
    assert [r["Status"] for r in submitted] == ["Submitted", "Submitted"]
    registered = await pilots(pilot_db)
    assert set(registered) == {r["PilotStamp"] for r in submitted}
    for row in submitted:
        pilot = registered[row["PilotStamp"]]
        assert pilot["Status"] == "Submitted"
        assert pilot["PilotJobReference"] == row["HandleKey"]
        assert (pilot["VO"], pilot["GridSite"], pilot["Queue"]) == (VO, SITE, "q1")
        assert pilot["DestinationSite"] == "ce.test:9619"

        # Each copy has its own stamp and its own secret; only the secret's
        # hash is stored
        job = fake_ce._jobs[handle(row).id]
        assert job.environment["DIRACX_PILOT_STAMP"] == row["PilotStamp"]
        assert job.environment["DIRACX_QUEUE"] == "q1"
        assert job.environment["DIRACX_URL"] == "https://diracx.test"
        secret = job.secrets["pilot.secret"]
        assert len(secret) == 32
        assert row["SecretHash"] == hashlib.sha256(secret).hexdigest()
        assert secret.hex() not in str(row)
    secrets_ = [fake_ce._jobs[handle(r).id].secrets["pilot.secret"] for r in submitted]
    assert secrets_[0] != secrets_[1]

    # The next cycle sends one more: 3 jobs, 2 pilots already waiting
    report = await cycle()
    assert report.submitted == {"pilot": 1}
    # And then none: as many pilots waiting as jobs
    report = await cycle()
    assert report.submitted == {}


async def test_pilots_go_submitted_running_done_and_are_purged(
    cycle, waiting_jobs, director_db, pilot_db, fake_ce
):
    await cycle()
    first, second = await rows(director_db)

    fake_ce.finish(handle(first), status=JobStatus.RUNNING)
    observer = RecordingObserver()
    report = await cycle(observer=observer)
    assert report.changed == 1
    assert (
        observer.counts[("status", DirectorMode.PILOT, SubmissionStatus.RUNNING)] == 1
    )
    assert (await pilots(pilot_db))[first["PilotStamp"]]["Status"] == "Running"

    fake_ce.finish(handle(first), status=JobStatus.DONE)
    observer = RecordingObserver()
    report = await cycle(observer=observer)
    assert report.purged == 1
    assert observer.counts[("purged", DirectorMode.PILOT)] == 1
    by_stamp = {r["PilotStamp"]: r for r in await rows(director_db)}
    assert by_stamp[first["PilotStamp"]]["Status"] == "Done"
    assert by_stamp[first["PilotStamp"]]["Purged"] is True
    assert by_stamp[second["PilotStamp"]]["Purged"] is False
    assert (await pilots(pilot_db))[first["PilotStamp"]]["Status"] == "Done"
    # Purged at the CE, once
    assert handle(first).id not in fake_ce._jobs
    observer = RecordingObserver()
    await cycle(observer=observer)
    assert observer.counts[("purged", DirectorMode.PILOT)] == 0


async def test_failed_pilots_are_failed(
    cycle, waiting_jobs, director_db, pilot_db, fake_ce
):
    await cycle()
    first, _ = await rows(director_db)
    fake_ce.finish(handle(first), status=JobStatus.FAILED)
    await cycle()
    assert (await pilots(pilot_db))[first["PilotStamp"]]["Status"] == "Failed"


async def test_refused_copies_are_closed_and_not_registered(
    cycle, waiting_jobs, director_db, pilot_db, fake_ce
):
    fake_ce.refuse_copies = {1}
    observer = RecordingObserver()
    report = await cycle(observer=observer)
    assert report.submitted == {"pilot": 1}
    assert report.refused == {"pilot": 1}
    assert observer.counts[("submissions", DirectorMode.PILOT, "refused")] == 1
    accepted, refused = await rows(director_db)
    assert accepted["Status"] == "Submitted"
    assert (refused["Status"], refused["Reason"]) == (
        "Failed",
        "refused by the fake backend",
    )
    assert refused["HandleKey"] is None
    assert set(await pilots(pilot_db)) == {accepted["PilotStamp"]}


async def test_a_whole_call_failure_backs_the_queue_off(
    cycle, waiting_jobs, director_db, settings, fake_ce
):
    fake_ce.unavailable = True
    observer = RecordingObserver()
    report = await cycle(observer=observer)
    assert report.error is not None
    assert "ResourceUnavailableError" in report.error
    assert observer.counts[("submissions", DirectorMode.PILOT, "error")] == 2
    # The copies never reached the CE: their rows are closed
    assert {r["Status"] for r in await rows(director_db)} == {"Failed"}

    # Skipped for failed_queue_cycles (2) cycles, even though the CE is back
    fake_ce.unavailable = False
    assert settings.failed_queue_cycles == 2
    skipped = [await cycle() for _ in range(2)]
    assert [r.backed_off for r in skipped] == [True, True]
    assert [r.backoff_remaining for r in skipped] == [1, 0]
    assert fake_ce._jobs == {}
    async with director_db as db:
        state = (await db.queue_states(["q1"]))["q1"]
    assert state["ConsecutiveFailures"] == 1

    report = await cycle()
    assert not report.backed_off
    assert report.submitted == {"pilot": 2}


async def test_a_failing_status_call_also_backs_off(cycle, waiting_jobs, fake_ce):
    await cycle()
    fake_ce.unavailable = True
    report = await cycle()
    assert "get_status failed" in report.error
    assert (await cycle()).backed_off


async def test_unknown_past_the_grace_period_is_aborted(
    cycle, waiting_jobs, director_db, pilot_db, settings, fake_ce
):
    t0 = now()
    await cycle(t0)
    first, _ = await rows(director_db)
    # The CE forgets the job
    del fake_ce._jobs[handle(first).id]

    await cycle(t0 + timedelta(seconds=10))
    assert (await rows(director_db))[0]["Status"] == "Unknown"
    # The pilot keeps its status while Unknown
    assert (await pilots(pilot_db))[first["PilotStamp"]]["Status"] == "Submitted"

    grace = settings.unknown_grace_seconds
    await cycle(t0 + timedelta(seconds=10 + grace - 1))
    assert (await rows(director_db))[0]["Status"] == "Unknown"

    observer = RecordingObserver()
    report = await cycle(t0 + timedelta(seconds=10 + grace + 1), observer=observer)
    assert report.unknown_aborted == 1
    assert observer.counts[("unknown_aborted", DirectorMode.PILOT)] == 1
    aborted = (await rows(director_db))[0]
    assert aborted["Status"] == "Aborted"
    assert "Unknown at the CE" in aborted["Reason"]
    pilot = (await pilots(pilot_db))[first["PilotStamp"]]
    assert pilot["Status"] == "Aborted"
    assert "Unknown at the CE" in pilot["StatusReason"]


async def test_reserved_rows_are_committed_before_the_ce_is_called(
    cycle, waiting_jobs, director_db, fake_ce
):
    seen_at_submit = []
    original = fake_ce.submit

    async def submit(spec, copies=1):
        # A new connection sees only what was committed
        async with director_db.engine.connect() as conn:
            statuses = (
                await conn.execute(select(DirectorSubmissions.status))
            ).scalars()
            seen_at_submit.append(sorted(statuses))
        return await original(spec, copies)

    fake_ce.submit = submit
    await cycle()
    assert seen_at_submit == [["Reserved", "Reserved"]]


async def test_a_dry_run_submits_nothing(
    cycle, waiting_jobs, director_db, settings, fake_ce
):
    dry = settings.model_copy(update={"dry_run": True})
    report = await cycle(settings_=dry)
    assert report.would_submit == {"pilot": 2}
    assert report.submitted == {}
    assert fake_ce._jobs == {}
    assert await rows(director_db) == []


async def test_a_queue_in_dry_run_submits_nothing(
    queues_factory, cycle, waiting_jobs, director_db, fake_ce
):
    report = await cycle(queues_file=queues_factory(dry_run=True))
    assert report.would_submit == {"pilot": 2}
    assert fake_ce._jobs == {}


async def test_no_waiting_jobs_no_pilots(cycle, fake_ce):
    report = await cycle()
    assert report.submitted == {}
    assert fake_ce._jobs == {}


async def test_jobs_for_other_sites_do_not_count(cycle, jobs, fake_ce):
    await jobs(2, site="LCG.Elsewhere.org")
    report = await cycle()
    assert report.submitted == {}


async def test_the_limits_hold_over_cycles(
    queues_factory, cycle, jobs, director_db, fake_ce
):
    await jobs(20)
    queues_file = queues_factory(
        limits={"max_total": 4, "max_waiting": 3, "max_per_cycle": 2}
    )
    for _ in range(4):
        await cycle(queues_file=queues_file)
    # Never more than max_waiting not yet running
    assert len(fake_ce._jobs) == 3
    # Two start running: room for more waiting ones, up to max_total
    for row in (await rows(director_db))[:2]:
        fake_ce.finish(handle(row), status=JobStatus.RUNNING)
    for _ in range(3):
        await cycle(queues_file=queues_file)
    assert len(fake_ce._jobs) == 4


async def test_stale_reservations_are_closed(cycle, director_db, settings):
    t0 = now()
    async with director_db as db:
        await db.reserve(
            [
                {
                    "SubmissionID": "stale-1",
                    "Kind": "pilot",
                    "VO": VO,
                    "Site": SITE,
                    "Queue": "q1",
                    "DirectorGroup": "g",
                    "PilotStamp": "s" * 32,
                }
            ],
            t0,
        )
    report = await cycle(t0 + timedelta(seconds=settings.stale_reserved_seconds - 1))
    assert report.stale_closed == 0
    report = await cycle(t0 + timedelta(seconds=settings.stale_reserved_seconds + 1))
    assert report.stale_closed == 1
    [row] = await rows(director_db)
    assert row["Status"] == "Aborted"
    assert "interrupted cycle" in row["Reason"]


async def test_monitoring_uses_one_status_call_for_all_submissions(
    cycle, waiting_jobs, fake_ce
):
    await cycle()
    observer = RecordingObserver()
    await cycle(observer=observer)
    assert observer.calls.count("get_status") == 1


async def test_no_secret_is_logged(cycle, waiting_jobs, director_db, fake_ce, caplog):
    caplog.set_level("DEBUG")
    await cycle()
    fake_ce.refuse_copies = {0}
    await cycle()
    secrets_ = [job.secrets["pilot.secret"] for job in fake_ce._jobs.values()]
    assert secrets_
    logged = caplog.text + " ".join(
        repr(r.args) + repr(r.__dict__) for r in caplog.records
    )
    for secret in secrets_:
        assert secret.hex() not in logged
        assert repr(secret) not in logged
        assert secret.decode(errors="replace") not in logged
