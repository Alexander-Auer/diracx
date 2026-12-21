"""Shared fixtures for the director's logic tests."""

from __future__ import annotations

import pytest

# interCEde has no public test double yet: its in-memory fake is private, and
# its registry builds a new, empty one at every call. Tests share one instance
# through the adapter's backend factory until interCEde offers one publicly
# (proposed as intercede.testing.FakeBackend). Only tests may import it.
from intercede._backends.fake import FakeBackend

from diracx.logic.compute import set_backend_factory


@pytest.fixture
def fake_ce():
    """One in-memory CE, shared by every backend the director builds in the test."""
    fake = FakeBackend(resource="fake://ce.test")
    previous = set_backend_factory(lambda config, credentials: fake)
    yield fake
    set_backend_factory(previous)


# ---------------------------------------------------------------------------
# Databases, configuration and helpers for the engine's tests
# ---------------------------------------------------------------------------

from datetime import UTC, datetime  # noqa: E402

from diracx.core.config import ConfigSource  # noqa: E402
from diracx.core.models import UserInfo  # noqa: E402
from diracx.core.settings import DirectorSettings  # noqa: E402
from diracx.db.sql import (  # noqa: E402
    DirectorSubmissionsDB,
    JobDB,
    JobLoggingDB,
    PilotAgentsDB,
    TaskQueueDB,
)
from diracx.logic.director import parse_queues  # noqa: E402
from diracx.logic.jobs.submission import submit_jdl_jobs  # noqa: E402
from diracx.testing.time import install_sqlite_time_mock  # noqa: E402

VO = "lhcb"
SITE = "LCG.Test.nl"
USER = UserInfo(
    sub="b824d4dc-1f9d-4ee8-8df5-c0ae55d46041",
    preferred_username="chaen",
    dirac_group="lhcb_user",
    vo=VO,
)


async def _sql_db(cls):
    db = cls("sqlite+aiosqlite:///:memory:")
    async with db.engine_context():
        install_sqlite_time_mock(db.engine)
        async with db.engine.begin() as conn:
            await conn.run_sync(db.metadata.create_all)
        yield db


@pytest.fixture
async def director_db():
    async for db in _sql_db(DirectorSubmissionsDB):
        yield db


@pytest.fixture
async def job_db():
    async for db in _sql_db(JobDB):
        yield db


@pytest.fixture
async def job_logging_db():
    async for db in _sql_db(JobLoggingDB):
        yield db


@pytest.fixture
async def task_queue_db():
    async for db in _sql_db(TaskQueueDB):
        yield db


@pytest.fixture
async def pilot_db():
    async for db in _sql_db(PilotAgentsDB):
        yield db


@pytest.fixture(scope="session")
def config(with_config_repo):
    return ConfigSource.create_from_url(
        backend_url=f"git+file://{with_config_repo}"
    ).read()


@pytest.fixture
def settings() -> DirectorSettings:
    return DirectorSettings(
        unknown_grace_seconds=600,
        failed_queue_cycles=2,
        stale_reserved_seconds=300,
        diracx_url="https://diracx.test",
    )


def make_queues(tmp_path, **queue_overrides):
    """A queue file with one queue on the (faked) CE."""
    queue = {
        "name": "q1",
        "site": SITE,
        "group": "g",
        "vo": VO,
        "modes": ["pilot"],
        "limits": {"max_total": 10, "max_waiting": 3, "max_per_cycle": 2},
        "backend": {"kind": "htcondor-ce", "endpoint": "ce.test:9619"},
        "credential": {"type": "none"},
    } | queue_overrides
    return parse_queues({"groups": {"g": {}}, "queues": [queue]}, tmp_path)


async def submit_jobs(
    job_db,
    job_logging_db,
    config,
    n=1,
    site="ANY",
    executable="/bin/echo",
    arguments="hello",
):
    """Submit ``n`` JDL jobs as a user would, and return their IDs."""
    jdl = f"""
        Executable = "{executable}";
        Arguments = "{arguments}";
        JobName = "director-test";
        Site = "{site}";
    """
    async with job_db as jdb, job_logging_db as jldb:
        inserted = await submit_jdl_jobs([jdl] * n, jdb, jldb, USER, config)
    return [job.job_id for job in inserted]


def now() -> datetime:
    return datetime.now(UTC)


@pytest.fixture
def queues_factory(tmp_path, fake_ce):
    """Build a queue file with one queue on the shared fake CE."""
    return lambda **overrides: make_queues(tmp_path, **overrides)


@pytest.fixture
def jobs(job_db, job_logging_db, config):
    """Return a coroutine that submits n JDL jobs as a user would, pinned to a site if given."""

    async def submit(n=1, **kwargs):
        return await submit_jobs(job_db, job_logging_db, config, n, **kwargs)

    return submit


@pytest.fixture
async def job_parameters_db():
    """JobParametersDB on sqlite, as DiracX's own logic tests build it."""
    from diracx.db.os.job_parameters import JobParametersDB
    from diracx.testing.mock_osdb import MockOSDBMixin

    class _JobParametersDB(MockOSDBMixin, JobParametersDB):
        def __init__(self):  # type: ignore[override]
            super().__init__({"sqlalchemy_dsn": "sqlite+aiosqlite:///:memory:"})

        def upsert(self, vo, doc_id, document):
            document["JobID"] = doc_id
            return super().upsert(vo, doc_id, document)

    db = _JobParametersDB()
    async with db.client_context():
        await db.create_index_template()
        yield db
