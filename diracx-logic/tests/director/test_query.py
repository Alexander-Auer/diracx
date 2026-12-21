"""The director's read side: queues without a file, or with a broken one."""

from __future__ import annotations

import pytest

from diracx.core.settings import DirectorSettings
from diracx.logic.director import QueueConfigError
from diracx.logic.director.query import list_queues


async def test_no_queue_file_lists_no_queue(director_db):
    async with director_db as db:
        assert await list_queues(db, DirectorSettings(), None) == []


async def test_a_broken_queue_file_is_reported(director_db, tmp_path):
    broken = tmp_path / "queues.yaml"
    broken.write_text("queues: [{name: q1}]\n")
    async with director_db as db:
        with pytest.raises(QueueConfigError, match="queues.0.site: Field required"):
            await list_queues(db, DirectorSettings(queues_file=broken), None)
