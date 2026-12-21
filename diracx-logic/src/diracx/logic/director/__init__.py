"""The director: submits pilots and push jobs to Computing Elements, and follows them.

It does what DIRAC's SiteDirector and PushJobAgent do together: one engine per
queue, two work sources. See docs/dev/explanations/director.md.
"""

from __future__ import annotations

__all__ = [
    "QueueConfigError",
    "builtin_script",
    "bundle_script",
    "groups_of_vo",
    "load_queues",
    "parse_queues",
    "queues_of_group",
]

from .queues import (
    QueueConfigError,
    builtin_script,
    bundle_script,
    groups_of_vo,
    load_queues,
    parse_queues,
    queues_of_group,
)
