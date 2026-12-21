"""The director's read-only API: its queues and its submissions."""

from __future__ import annotations

__all__ = [
    "DirectorAccessPolicy",
    "router",
]

from ..fastapi_classes import DiracxRouter
from .access_policies import DirectorAccessPolicy
from .query import router as query_router

router = DiracxRouter()
router.include_router(query_router)
