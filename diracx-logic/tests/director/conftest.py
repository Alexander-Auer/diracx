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
