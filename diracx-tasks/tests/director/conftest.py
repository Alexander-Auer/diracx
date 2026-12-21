"""Databases and configuration shared by the director's task tests."""

from __future__ import annotations

import pytest

from diracx.core.config import ConfigSource
from diracx.db.sql import (
    DirectorSubmissionsDB,
    JobDB,
    JobLoggingDB,
    PilotAgentsDB,
    TaskQueueDB,
)


async def _sql_db(cls):
    db = cls("sqlite+aiosqlite:///:memory:")
    async with db.engine_context():
        async with db.engine.begin() as conn:
            await conn.run_sync(db.metadata.create_all)
        yield db


@pytest.fixture
async def dbs():
    """The SQL databases a queue cycle uses, on sqlite, by parameter name."""
    gens = [
        _sql_db(cls)
        for cls in (
            DirectorSubmissionsDB,
            JobDB,
            JobLoggingDB,
            TaskQueueDB,
            PilotAgentsDB,
        )
    ]
    opened = [await gen.__anext__() for gen in gens]
    yield dict(
        zip(
            ["director_db", "job_db", "job_logging_db", "task_queue_db", "pilot_db"],
            opened,
        )
    )
    for gen in gens:
        await gen.aclose()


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


@pytest.fixture(scope="session")
def config(with_config_repo):
    return ConfigSource.create_from_url(
        backend_url=f"git+file://{with_config_repo}"
    ).read()
