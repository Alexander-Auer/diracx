"""The director's read-only routes: /api/director/queues and /submissions/*.

The test settings (diracx.testing's test_director_settings) name a queue
file with "lhcb-queue" (VO lhcb) and "other-queue" (VO gridpp). The tests'
users are in VO lhcb.
"""

from __future__ import annotations

import contextlib
from datetime import UTC, datetime, timedelta

import pytest
from uuid_utils import uuid7

from diracx.core.properties import NORMAL_USER, SERVICE_ADMINISTRATOR
from diracx.db.sql import DirectorSubmissionsDB

pytestmark = pytest.mark.enabled_dependencies(
    [
        "AuthSettings",
        "ConfigSource",
        "DevelopmentSettings",
        "DirectorSettings",
        "DirectorSubmissionsDB",
        "DirectorAccessPolicy",
    ]
)


@contextlib.contextmanager
def user_with(client_factory, properties):
    """A client whose token carries the given properties, in VO lhcb."""
    from diracx.logic.auth.token import _sign_token_payload
    from diracx.testing.utils import ISSUER

    with client_factory.unauthenticated() as client:
        payload = {
            "sub": "testingVO:yellow-sub",
            "exp": datetime.now(tz=UTC) + timedelta(minutes=10),
            "iss": ISSUER,
            "dirac_properties": properties,
            "jti": str(uuid7()),
            "preferred_username": "preferred_username",
            "dirac_group": "test_group",
            "vo": "lhcb",
        }
        token = _sign_token_payload(payload, client_factory.test_auth_settings)
        client.headers["Authorization"] = f"Bearer {token}"
        yield client


@pytest.fixture
def user(client_factory):
    with user_with(client_factory, [NORMAL_USER]) as client:
        yield client


@pytest.fixture
def service_admin(client_factory):
    with user_with(client_factory, [SERVICE_ADMINISTRATOR]) as client:
        yield client


async def seed(client):
    """Two lhcb submissions on lhcb-queue, one gridpp on other-queue; lhcb-queue backed off."""
    db = client.app.dependency_overrides[DirectorSubmissionsDB.transaction].args[0]
    now = datetime.now(UTC)
    rows = [
        ("lhcb", "lhcb-queue", "pilot", None),
        ("lhcb", "lhcb-queue", "push", 42),
        ("gridpp", "other-queue", "pilot", None),
    ]
    ids = [str(uuid7()) for _ in rows]
    async with db:
        await db.reserve(
            [
                {
                    "SubmissionID": sid,
                    "Kind": kind,
                    "VO": vo,
                    "Site": "LCG.Test.nl",
                    "Queue": queue,
                    "DirectorGroup": "campus",
                    "JobID": job_id,
                    "PilotStamp": None if job_id else f"stamp{i}",
                    "SecretHash": None if job_id else "f" * 64,
                }
                for i, (sid, (vo, queue, kind, job_id)) in enumerate(zip(ids, rows))
            ],
            now,
        )
        await db.record_submitted(
            {
                sid: (f"htcondor-ce:ce.test%3A9619:{i}.0", '{"secret": "routing"}')
                for i, sid in enumerate(ids)
            },
            now,
        )
        await db.take_backoff("lhcb-queue", "campus", "lhcb", now)
        await db.record_outcome("lhcb-queue", "ResourceUnavailableError: down", 2, now)
    return ids


async def test_users_see_their_vos_queues_without_credentials(user):
    await seed(user)
    r = user.get("/api/director/queues")
    assert r.status_code == 200, r.json()
    [queue] = r.json()
    assert queue["name"] == "lhcb-queue"
    assert queue["backend_kind"] == "htcondor-ce"
    assert queue["ce"] == "ce.test:9619"
    assert queue["counts"] == {"Submitted": 2}
    assert queue["backed_off"] is True
    assert queue["backoff_remaining"] == 2
    assert queue["last_error"] == "ResourceUnavailableError: down"
    assert "credential" not in queue
    assert "backend" not in queue


async def test_service_administrators_see_every_vos_queues(service_admin):
    await seed(service_admin)
    r = service_admin.get("/api/director/queues")
    assert r.status_code == 200, r.json()
    assert sorted(q["name"] for q in r.json()) == ["lhcb-queue", "other-queue"]


async def test_submissions_show_the_handle_key_and_never_the_handle(user):
    await seed(user)
    r = user.post("/api/director/submissions/search", json={})
    assert r.status_code == 200, r.json()
    rows = r.json()
    assert len(rows) == 2
    assert {row["VO"] for row in rows} == {"lhcb"}
    assert {row["HandleKey"] for row in rows} == {
        "htcondor-ce:ce.test%3A9619:0.0",
        "htcondor-ce:ce.test%3A9619:1.0",
    }
    for row in rows:
        assert "Handle" not in row
        assert "SecretHash" not in row
    assert "routing" not in r.text
    assert "f" * 64 not in r.text


async def test_service_administrators_search_every_vo(service_admin):
    await seed(service_admin)
    r = service_admin.post("/api/director/submissions/search", json={})
    assert {row["VO"] for row in r.json()} == {"lhcb", "gridpp"}


@pytest.mark.parametrize(
    "body",
    [
        {"parameters": ["SubmissionID", "Handle"]},
        {"parameters": ["SecretHash"]},
        {"search": [{"parameter": "SecretHash", "operator": "eq", "value": "f"}]},
        {"sort": [{"parameter": "Handle", "direction": "asc"}]},
    ],
)
async def test_hidden_columns_cannot_be_used(user, body):
    await seed(user)
    r = user.post("/api/director/submissions/search", json=body)
    assert r.status_code == 400, r.json()


async def test_a_search_by_mode_and_a_partial_page(user):
    await seed(user)
    r = user.post(
        "/api/director/submissions/search",
        json={"search": [{"parameter": "Kind", "operator": "eq", "value": "push"}]},
    )
    [row] = r.json()
    assert row["JobID"] == 42
    r = user.post("/api/director/submissions/search?per_page=1", json={})
    assert r.status_code == 206
    assert r.headers["Content-Range"] == "submissions 0-0/2"


async def test_the_summary_counts_the_callers_vo(user):
    await seed(user)
    r = user.post(
        "/api/director/submissions/summary", json={"grouping": ["Queue", "Kind"]}
    )
    assert r.status_code == 200, r.json()
    assert sorted((row["Queue"], row["Kind"], row["count"]) for row in r.json()) == [
        ("lhcb-queue", "pilot", 1),
        ("lhcb-queue", "push", 1),
    ]
    r = user.post(
        "/api/director/submissions/summary", json={"grouping": ["SecretHash"]}
    )
    assert r.status_code == 400


def test_an_anonymous_caller_is_refused(client_factory):
    with client_factory.unauthenticated() as client:
        assert client.get("/api/director/queues").status_code == 401
