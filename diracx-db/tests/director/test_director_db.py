"""Queries of the director's database."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy.exc import IntegrityError
from uuid_utils import uuid7

from diracx.core.models.director import SubmissionStatus
from diracx.core.models.search import ScalarSearchOperator, ScalarSearchSpec
from diracx.db.sql import DirectorSubmissionsDB

T0 = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)


@pytest.fixture
async def director_db(sql_db_url):
    db = DirectorSubmissionsDB(sql_db_url)
    async with db.engine_context():
        async with db.engine.begin() as conn:
            await conn.run_sync(db.metadata.create_all)
        yield db


def row(queue="q1", kind="pilot", **extra) -> dict:
    return {
        "SubmissionID": str(uuid7()),
        "Kind": kind,
        "VO": "vo1",
        "Site": "LCG.Test.nl",
        "Queue": queue,
        "DirectorGroup": "g",
    } | extra


async def reserve(db: DirectorSubmissionsDB, *rows: dict, now=T0) -> list[str]:
    async with db as conn:
        await conn.reserve(list(rows), now)
    return [r["SubmissionID"] for r in rows]


async def test_reserved_then_submitted_then_final(director_db):
    a, b, c = await reserve(
        director_db, row(PilotStamp="s1"), row(PilotStamp="s2"), row(PilotStamp="s3")
    )
    async with director_db as db:
        # Reserved rows have no handle yet: nothing to ask the CE about
        assert await db.submitted_active("q1") == []
        assert await db.count_active("q1") == {SubmissionStatus.RESERVED: 3}
        assert (
            await db.record_submitted({a: ("k:a", '{"id":"a"}'), b: ("k:b", "{}")}, T0)
            == 2
        )
        # A second answer for the same copy changes nothing
        assert await db.record_submitted({a: ("k:other", "{}")}, T0) == 0
        await db.close_unsent({c: "refused by the CE"}, T0)

    async with director_db as db:
        active = await db.submitted_active("q1")
        assert [r["SubmissionID"] for r in active] == [a, b]
        assert active[0]["HandleKey"] == "k:a"
        assert active[0]["Handle"] == '{"id":"a"}'
        assert active[0]["Status"] == SubmissionStatus.SUBMITTED
        assert await db.count_active("q1") == {SubmissionStatus.SUBMITTED: 2}
        # The refused copy is final, and there is nothing to purge for it
        assert await db.final_unpurged("q1") == []

        later = T0 + timedelta(minutes=1)
        await db.set_statuses(
            {a: (SubmissionStatus.RUNNING, None), b: (SubmissionStatus.DONE, "exit 0")},
            later,
        )
    async with director_db as db:
        assert await db.count_active("q1") == {SubmissionStatus.RUNNING: 1}
        [done] = await db.final_unpurged("q1")
        assert (done["SubmissionID"], done["Reason"]) == (b, "exit 0")
        assert done["StatusSince"].replace(tzinfo=UTC) == T0 + timedelta(minutes=1)
        await db.mark_purged([b])
    async with director_db as db:
        assert await db.final_unpurged("q1") == []


async def test_handle_keys_are_unique(director_db):
    a, b = await reserve(director_db, row(), row())
    async with director_db as db:
        await db.record_submitted({a: ("same-key", "{}")}, T0)
    with pytest.raises(IntegrityError):
        async with director_db as db:
            await db.record_submitted({b: ("same-key", "{}")}, T0)


async def test_a_claim_key_is_taken_once_until_released(director_db):
    async with director_db as db:
        assert await db.try_claim(row(kind="push", JobID=7, ClaimKey="job:7:0"), T0)
    async with director_db as db:
        # Another queue, another worker: same job attempt, refused
        assert not await db.try_claim(
            row(queue="q2", kind="push", JobID=7, ClaimKey="job:7:0"), T0
        )
        # The job's next attempt is another key
        assert await db.try_claim(row(kind="push", JobID=7, ClaimKey="job:7:1"), T0)
    with pytest.raises(IntegrityError):
        async with director_db as db:
            await db.reserve([row(kind="push", ClaimKey="job:7:0")], T0)

    async with director_db as db:
        _, [first] = await db.search(
            ["SubmissionID"],
            [
                ScalarSearchSpec(
                    parameter="ClaimKey",
                    operator=ScalarSearchOperator.EQUAL,
                    value="job:7:0",
                )
            ],
            [],
        )
        await db.close_unsent({first["SubmissionID"]: "refused"}, T0)
    async with director_db as db:
        assert await db.try_claim(row(kind="push", JobID=7, ClaimKey="job:7:0"), T0)


async def test_purging_releases_a_claim(director_db):
    [a] = await reserve(director_db, row(kind="push", JobID=1, ClaimKey="job:1:0"))
    async with director_db as db:
        await db.record_submitted({a: ("k", "{}")}, T0)
        await db.set_statuses({a: (SubmissionStatus.ABORTED, None)}, T0)
        await db.mark_purged([a])
    async with director_db as db:
        assert await db.try_claim(row(kind="push", JobID=1, ClaimKey="job:1:0"), T0)


async def test_counts_per_queue_and_status(director_db):
    ids = await reserve(
        director_db, row(), row(), row(), row(queue="q2", kind="push"), row(queue="q3")
    )
    async with director_db as db:
        await db.record_submitted({ids[0]: ("k0", "{}"), ids[1]: ("k1", "{}")}, T0)
        await db.set_statuses({ids[1]: (SubmissionStatus.RUNNING, None)}, T0)
        await db.set_statuses({ids[4]: (SubmissionStatus.DONE, None)}, T0)
    async with director_db as db:
        assert await db.count_active("q1") == {
            SubmissionStatus.RESERVED: 1,
            SubmissionStatus.SUBMITTED: 1,
            SubmissionStatus.RUNNING: 1,
        }
        # Final rows do not count against the limits...
        assert await db.count_active("q3") == {}
        # ...but are shown until purged
        assert await db.counts_by_queue(["q1", "q3", "empty"]) == {
            "q1": {"Reserved": 1, "Submitted": 1, "Running": 1},
            "q3": {"Done": 1},
            "empty": {},
        }
        by_queue = {
            (r["Queue"], r["Kind"], r["Status"]): r["count"]
            for r in await db.active_by_queue()
        }
        assert by_queue == {
            ("q1", "pilot", "Reserved"): 1,
            ("q1", "pilot", "Submitted"): 1,
            ("q1", "pilot", "Running"): 1,
            ("q2", "push", "Reserved"): 1,
        }
        summary = await db.summary(["Queue", "Status"], [])
        assert {(r["Queue"], r["Status"], r["count"]) for r in summary} >= {
            ("q1", "Reserved", 1),
            ("q3", "Done", 1),
        }


async def test_stale_reservations_are_found_and_closed(director_db):
    [old] = await reserve(director_db, row(ClaimKey="job:3:0"), now=T0)
    [new] = await reserve(director_db, row(), now=T0 + timedelta(minutes=30))
    async with director_db as db:
        stale = await db.stale_reserved("q1", T0 + timedelta(minutes=10))
        assert [r["SubmissionID"] for r in stale] == [old]
        await db.close_unsent({old: "left behind"}, T0, status=SubmissionStatus.ABORTED)
    async with director_db as db:
        assert await db.count_active("q1") == {SubmissionStatus.RESERVED: 1}
        _, [closed] = await db.search(
            None,
            [
                ScalarSearchSpec(
                    parameter="SubmissionID",
                    operator=ScalarSearchOperator.EQUAL,
                    value=old,
                )
            ],
            [],
        )
        assert closed["Status"] == "Aborted"
        assert closed["ClaimKey"] is None
        assert closed["Purged"] is True


async def test_backoff_is_counted_down_and_reset(director_db):
    async with director_db as db:
        assert await db.take_backoff("q1", "g", "vo1", T0) == 0
        await db.record_outcome("q1", "submit failed: ResourceUnavailableError", 2, T0)
    remaining = []
    for _ in range(3):
        async with director_db as db:
            remaining.append(await db.take_backoff("q1", "g", "vo1", T0))
    assert remaining == [2, 1, 0]
    async with director_db as db:
        state = (await db.queue_states(["q1"]))["q1"]
        assert state["ConsecutiveFailures"] == 1
        assert state["LastError"].startswith("submit failed")
        await db.record_outcome("q1", "again", 2, T0)
        await db.record_outcome("q1", None, 2, T0)
    async with director_db as db:
        state = (await db.queue_states())["q1"]
        assert (state["ConsecutiveFailures"], state["BackoffRemaining"]) == (0, 0)
        assert state["LastError"] is None
        await db.forget_queues(keep=[])
    async with director_db as db:
        assert await db.queue_states() == {}
