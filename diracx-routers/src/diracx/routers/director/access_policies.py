"""Who may read the director's queues and submissions."""

from __future__ import annotations

from collections.abc import Callable
from enum import StrEnum, auto
from http import HTTPStatus
from typing import Annotated

from fastapi import Depends, HTTPException

from diracx.core.properties import GENERIC_PILOT
from diracx.routers.access_policies import BaseAccessPolicy
from diracx.routers.utils.users import AuthorizedUserInfo


class ActionType(StrEnum):
    """Operations protected by the director's access policy."""

    # Read queues and submissions. Users read their own VO's; a
    # SERVICE_ADMINISTRATOR reads every VO's (the routes scope the query).
    READ = auto()


class DirectorAccessPolicy(BaseAccessPolicy):
    """Authorize reads of the director's queues and submissions.

    Every user may read their own VO's queues and submissions; service
    administrators read across VOs. Pilots may not: a pilot has no business
    reading where other pilots run.
    """

    @staticmethod
    async def policy(
        policy_name: str,
        user_info: AuthorizedUserInfo,
        /,
        *,
        action: ActionType | None = None,
    ):
        """Check whether the caller may read the director's state.

        Args:
            policy_name: Name of the access policy being evaluated.
            user_info: Authenticated identity and security properties.
            action: Operation to authorize.

        Raises:
            ValueError: If the action is not provided.
            HTTPException: If the caller is a pilot (403).
        """
        if action is None:
            raise ValueError("action is a mandatory parameter")
        if GENERIC_PILOT in user_info.properties:
            raise HTTPException(
                status_code=HTTPStatus.FORBIDDEN,
                detail="Pilots cannot read the director's state.",
            )


CheckDirectorPolicyCallable = Annotated[Callable, Depends(DirectorAccessPolicy.check)]
