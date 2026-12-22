"""The director's tasks: fan-out, locks, serialisation, and one cycle with test databases."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys

import fakeredis
import fakeredis.aioredis
import msgpack
import pytest
import yaml

# interCEde has no public test double yet (proposed: intercede.testing.FakeBackend);
# only tests import its private in-memory fake
from intercede._backends.fake import FakeBackend

from diracx.core.models import UserInfo
from diracx.core.settings import DirectorSettings
from diracx.logic.compute import set_backend_factory
from diracx.logic.jobs.submission import submit_jdl_jobs
from diracx.tasks.director import (
    DirectorGroupCycleTask,
    DirectorQueueCycleTask,
    DirectorTickTask,
    telemetry,
)
from diracx.tasks.plumbing.locks import MutexLock
from diracx.testing.otel import (
    SPAN_EXPORTER,
    install_otel_providers,
    metric_points,
    metric_value,
)

VO = "lhcb"
USER = UserInfo(
    sub="b824d4dc-1f9d-4ee8-8df5-c0ae55d46041",
    preferred_username="chaen",
    dirac_group="lhcb_user",
    vo=VO,
)


@pytest.fixture
def fake_ce():
    fake = FakeBackend(resource="fake://ce.test")
    previous = set_backend_factory(lambda config, credentials: fake)
    yield fake
    set_backend_factory(previous)


@pytest.fixture
def queues_file(tmp_path):
    queue = {
        "site": "LCG.Test.nl",
        "vo": VO,
        "modes": ["pilot"],
        "limits": {"max_total": 4, "max_waiting": 2, "max_per_cycle": 2},
        "backend": {"kind": "htcondor-ce", "endpoint": "ce.test:9619"},
        "credential": {"type": "none"},
    }
    path = tmp_path / "queues.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "groups": {"campus": {}, "hpc": {}, "gridpp-only": {}},
                "queues": [
                    queue | {"name": "q1", "group": "campus"},
                    queue | {"name": "q2", "group": "campus"},
                    queue | {"name": "q3", "group": "hpc"},
                    queue
                    | {"name": "other-vo", "group": "gridpp-only", "vo": "gridpp"},
                ],
            }
        )
    )
    return path


@pytest.fixture
def settings(queues_file):
    return DirectorSettings(enabled=True, interval_seconds=60, queues_file=queues_file)


@pytest.fixture
def scheduled(monkeypatch):
    """Capture the tasks spawned, instead of sending them to a broker."""
    spawned = []

    async def fake_schedule(self, *, at_time=None, labels=None):
        spawned.append(self)
        return "task-id"

    monkeypatch.setattr(DirectorGroupCycleTask, "schedule", fake_schedule)
    monkeypatch.setattr(DirectorQueueCycleTask, "schedule", fake_schedule)
    return spawned


# ---------------------------------------------------------------------------
# Locks and serialisation
# ---------------------------------------------------------------------------


def test_two_cycles_of_one_queue_share_a_lock_and_two_queues_do_not():
    [a] = DirectorQueueCycleTask(vo=VO, group="campus", queue="q1").execution_locks
    [b] = DirectorQueueCycleTask(vo=VO, group="campus", queue="q1").execution_locks
    [c] = DirectorQueueCycleTask(vo=VO, group="campus", queue="q2").execution_locks
    assert isinstance(a, MutexLock)
    assert a.redis_key == b.redis_key == "lock:mutex:director_queue:q1"
    assert c.redis_key != a.redis_key


async def test_the_queue_mutex_is_held_by_one_cycle_at_a_time():
    redis = fakeredis.aioredis.FakeRedis(server=fakeredis.FakeServer())
    [first] = DirectorQueueCycleTask(vo=VO, group="campus", queue="q1").execution_locks
    [second] = DirectorQueueCycleTask(vo=VO, group="hpc", queue="q1").execution_locks
    [other] = DirectorQueueCycleTask(vo=VO, group="campus", queue="q2").execution_locks
    # Two workers race for the same queue: one wins
    won = await asyncio.gather(first.acquire(redis), second.acquire(redis))
    assert sorted(won) == [False, True]
    # Another queue is not held up
    assert await other.acquire(redis)
    # (Release runs a Lua script, which fakeredis cannot run without lupa.)


@pytest.mark.parametrize(
    "task",
    [
        DirectorTickTask(vo=VO),
        DirectorGroupCycleTask(vo=VO, group="campus"),
        DirectorQueueCycleTask(vo=VO, group="campus", queue="q1"),
    ],
)
def test_tasks_survive_serialisation(task):
    args = msgpack.unpackb(msgpack.packb(task.serialize()))
    assert type(task)(*args) == task


def test_the_tick_is_scheduled_only_when_enabled():
    script = (
        "import json\n"
        "from diracx.tasks.director import DirectorTickTask as T\n"
        "print(json.dumps([T._enabled, T.default_schedule.seconds]))\n"
    )

    def state(env):
        clean = {
            k: v for k, v in os.environ.items() if not k.startswith("DIRACX_DIRECTOR_")
        }
        result = subprocess.run(
            [sys.executable, "-c", script],
            env=clean | env,
            capture_output=True,
            text=True,
            check=True,
        )
        return json.loads(result.stdout)

    assert state({}) == [False, 60]
    assert state(
        {"DIRACX_DIRECTOR_ENABLED": "true", "DIRACX_DIRECTOR_INTERVAL_SECONDS": "15"}
    ) == [True, 15]


# ---------------------------------------------------------------------------
# Fan-out
# ---------------------------------------------------------------------------


async def test_the_tick_spawns_one_cycle_per_group_of_the_vo(
    settings, dbs, scheduled, fake_ce
):
    assert await DirectorTickTask(vo=VO).execute(settings, dbs["director_db"]) == 2
    assert scheduled == [
        DirectorGroupCycleTask(vo=VO, group="campus"),
        DirectorGroupCycleTask(vo=VO, group="hpc"),
    ]


async def test_a_group_cycle_spawns_one_cycle_per_queue(settings, scheduled, fake_ce):
    assert await DirectorGroupCycleTask(vo=VO, group="campus").execute(settings) == 2
    assert await DirectorGroupCycleTask(vo=VO, group="hpc").execute(settings) == 1
    assert scheduled == [
        DirectorQueueCycleTask(vo=VO, group="campus", queue="q1"),
        DirectorQueueCycleTask(vo=VO, group="campus", queue="q2"),
        DirectorQueueCycleTask(vo=VO, group="hpc", queue="q3"),
    ]


async def test_a_broken_queue_file_stops_nothing_but_the_director(
    tmp_path, dbs, scheduled
):
    broken = tmp_path / "broken.yaml"
    broken.write_text("queues: [{name: x}]\n")
    settings = DirectorSettings(enabled=True, queues_file=broken)
    assert await DirectorTickTask(vo=VO).execute(settings, dbs["director_db"]) == 0
    assert scheduled == []


# ---------------------------------------------------------------------------
# One queue cycle, with test databases
# ---------------------------------------------------------------------------


async def run_cycle(task, settings, config, dbs):
    return await task.execute(settings, config, **dbs, job_parameters_db=None)


async def test_a_queue_cycle_submits_and_reports(settings, config, dbs, fake_ce):
    install_otel_providers()
    async with dbs["job_db"] as job_db, dbs["job_logging_db"] as job_logging_db:
        await submit_jdl_jobs(
            ['Executable = "x"; Site = "ANY";'] * 3,
            job_db,
            job_logging_db,
            USER,
            config,
        )
    before = metric_value(
        "director_submissions_total", queue="q1", mode="pilot", outcome="submitted"
    )
    SPAN_EXPORTER.clear()

    task = DirectorQueueCycleTask(vo=VO, group="campus", queue="q1")
    summary = await run_cycle(task, settings, config, dbs)

    assert summary["submitted"] == {"pilot": 2}
    # The time the cycle held the queue's lock, which the scaling check reads
    assert 0 <= summary["duration_s"] < 60
    assert len(fake_ce._jobs) == 2
    after = metric_value(
        "director_submissions_total", queue="q1", mode="pilot", outcome="submitted"
    )
    assert after - before == 2
    names = [span.name for span in SPAN_EXPORTER.get_finished_spans()]
    assert {
        "director.queue_cycle",
        "director.monitor",
        "director.submit",
        "intercede.submit",
    } <= set(names)
    [cycle] = [
        s
        for s in SPAN_EXPORTER.get_finished_spans()
        if s.name == "director.queue_cycle"
    ]
    assert cycle.attributes["diracx.director.queue"] == "q1"
    assert cycle.attributes["diracx.director.submitted"] == 2

    # A cycle that waited for the mutex while this one ran does not run again
    assert (await run_cycle(task, settings, config, dbs)) == {"skipped": "ran recently"}


async def test_a_failing_ce_is_counted_by_error_class(
    settings, config, dbs, fake_ce, scheduled
):
    install_otel_providers()
    async with dbs["job_db"] as job_db, dbs["job_logging_db"] as job_logging_db:
        await submit_jdl_jobs(
            ['Executable = "x"; Site = "ANY";'], job_db, job_logging_db, USER, config
        )
    fake_ce.unavailable = True
    before = metric_value(
        "director_ce_call_failures_total",
        queue="q2",
        operation="submit",
        error="ResourceUnavailableError",
    )
    summary = await run_cycle(
        DirectorQueueCycleTask(vo=VO, group="campus", queue="q2"), settings, config, dbs
    )
    assert "ResourceUnavailableError" in summary["error"]
    after = metric_value(
        "director_ce_call_failures_total",
        queue="q2",
        operation="submit",
        error="ResourceUnavailableError",
    )
    assert after - before == 1

    # The tick reports the queue as backed off
    await DirectorTickTask(vo=VO).execute(settings, dbs["director_db"])
    backoff = {(r["queue"], r["backed_off"]) for r in telemetry._snapshot["backoff"]}
    assert ("q2", True) in backoff
    assert ("q1", False) in backoff


async def test_a_removed_queue_or_unknown_vo_is_skipped(settings, config, dbs, fake_ce):
    gone = DirectorQueueCycleTask(vo=VO, group="campus", queue="gone")
    assert await run_cycle(gone, settings, config, dbs) == {"skipped": "queue removed"}
    other = DirectorQueueCycleTask(vo="gridpp", group="gridpp-only", queue="other-vo")
    assert await run_cycle(other, settings, config, dbs) == {"skipped": "unknown VO"}


async def test_the_gauges_report_the_table_while_their_snapshot_is_fresh(
    settings, config, dbs, fake_ce, scheduled, monkeypatch
):
    install_otel_providers()
    async with dbs["job_db"] as job_db, dbs["job_logging_db"] as job_logging_db:
        await submit_jdl_jobs(
            ['Executable = "x"; Site = "ANY";'] * 3,
            job_db,
            job_logging_db,
            USER,
            config,
        )
    await run_cycle(
        DirectorQueueCycleTask(vo=VO, group="campus", queue="q1"), settings, config, dbs
    )
    await DirectorTickTask(vo=VO).execute(settings, dbs["director_db"])
    active = dict(vo=VO, group="campus", queue="q1", mode="pilot", status="Submitted")
    assert metric_value("director_active", **active) == 2
    assert metric_value("director_queue_backoff", queue="q1") == 0

    # A worker whose snapshot is older than two intervals stops reporting it
    later = telemetry.time.monotonic() + 3 * settings.interval_seconds
    monkeypatch.setattr(telemetry.time, "monotonic", lambda: later)
    assert metric_value("director_active", **active) == 0


async def test_no_director_metric_names_a_job_a_pilot_or_a_handle(
    settings, config, dbs, fake_ce, scheduled
):
    install_otel_providers()
    # One JDL per call: DiracX loses or refuses a Site in mixed batches
    for jdl in ['Executable = "x"; Site = "LCG.Test.nl";', 'Executable = "y";']:
        async with dbs["job_db"] as job_db, dbs["job_logging_db"] as job_logging_db:
            await submit_jdl_jobs([jdl], job_db, job_logging_db, USER, config)
    data = yaml.safe_load(settings.queues_file.read_text())
    for queue in data["queues"]:
        queue["modes"] = ["pilot", "push"]
    settings.queues_file.write_text(yaml.safe_dump(data))
    task = DirectorQueueCycleTask(vo=VO, group="campus", queue="q2")
    await run_cycle(task, settings, config, dbs)
    for handle in list(fake_ce._jobs):
        fake_ce._jobs[handle].status = fake_ce._jobs[handle].status.__class__.DONE
    await run_cycle(
        task, settings.model_copy(update={"interval_seconds": 0}), config, dbs
    )
    await DirectorTickTask(vo=VO).execute(settings, dbs["director_db"])

    points = metric_points("director_")
    assert {
        "director_submissions_total",
        "director_status_changes_total",
        "director_purged_total",
        "director_active",
    } <= set(points)
    allowed = {
        "vo",
        "group",
        "queue",
        "site",
        "mode",
        "outcome",
        "status",
        "operation",
        "error",
    }
    for name, attributes in points.items():
        for point in attributes:
            assert set(point) <= allowed, (name, point)
