"""`DirectorAccessPolicy`, called directly.

The router test harness replaces every policy with one that allows all, so
the policy is tested on its own, as DiracX's other policies are.
"""

from __future__ import annotations

from uuid import uuid4

import pytest
from fastapi import HTTPException

from diracx.core.properties import (
    GENERIC_PILOT,
    JOB_ADMINISTRATOR,
    NORMAL_USER,
    SERVICE_ADMINISTRATOR,
)
from diracx.routers.director.access_policies import ActionType, DirectorAccessPolicy
from diracx.routers.utils.users import AuthorizedUserInfo


def _user(*properties) -> AuthorizedUserInfo:
    return AuthorizedUserInfo(
        bearer_token="",
        token_id=str(uuid4()),
        properties=list(properties),
        sub="testingVO:sub",
        preferred_username="test-user",
        dirac_group="test_group",
        vo="lhcb",
        policies={},
    )


@pytest.mark.parametrize(
    "properties", [[NORMAL_USER], [SERVICE_ADMINISTRATOR], [JOB_ADMINISTRATOR]]
)
async def test_users_and_administrators_may_read(properties):
    await DirectorAccessPolicy.policy(
        "DirectorAccessPolicy", _user(*properties), action=ActionType.READ
    )


async def test_pilots_may_not_read():
    with pytest.raises(HTTPException) as exc_info:
        await DirectorAccessPolicy.policy(
            "DirectorAccessPolicy", _user(GENERIC_PILOT), action=ActionType.READ
        )
    assert exc_info.value.status_code == 403


async def test_an_action_is_required():
    with pytest.raises(ValueError):
        await DirectorAccessPolicy.policy("DirectorAccessPolicy", _user(NORMAL_USER))
