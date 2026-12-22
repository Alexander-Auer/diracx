"""The director's tasks: submit pilots and push jobs to CEs, and follow them.

The work fans out in three steps, so it spreads over every worker and a slow
CE delays only its own queue:

* :class:`DirectorTickTask`, periodic and per VO, refreshes the director's
  gauges and spawns one :class:`DirectorGroupCycleTask` per director group;
* :class:`DirectorGroupCycleTask` spawns one :class:`DirectorQueueCycleTask`
  per queue of its group;
* :class:`DirectorQueueCycleTask` runs one cycle of one queue
  (``diracx.logic.director.run_queue_cycle``) holding a mutex on the queue: a
  queue is never handled by two cycles at once, whichever workers run them.

The queue file is read at every tick, so an edited file is used from the next
cycle on. Groups are logical (configuration, locks, logs and metrics): any
worker runs any group, as DiracX does not route tasks to workers yet.
"""

from __future__ import annotations

import dataclasses
import logging
import time
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any

from diracx.core.models.director import DirectorMode
from diracx.core.settings import DirectorSettings
from diracx.db.os import JobParametersDB
from diracx.db.sql import (
    DirectorSubmissionsDB,
    JobDB,
    JobLoggingDB,
    PilotAgentsDB,
    TaskQueueDB,
)
from diracx.logic.director import (
    PilotSource,
    PushSource,
    QueueConfigError,
    WorkSource,
    groups_of_vo,
    load_queues,
    queues_of_group,
    run_queue_cycle,
)
from diracx.tasks.plumbing.base_task import BaseTask, PeriodicVoAwareBaseTask
from diracx.tasks.plumbing.depends import Config, NoTransaction
from diracx.tasks.plumbing.enums import Priority, Size
from diracx.tasks.plumbing.lock_registry import DIRECTOR_QUEUE
from diracx.tasks.plumbing.locks import BaseLock, MutexLock
from diracx.tasks.plumbing.retry_policies import NoRetry
from diracx.tasks.plumbing.schedules import IntervalSeconds

from .telemetry import OtelObserver, update_snapshot

logger = logging.getLogger(__name__)

_settings = DirectorSettings()


def _queues(settings: DirectorSettings):
    """Load the queue file, or None (logged) when the director cannot run."""
    if settings.queues_file is None:
        logger.warning(
            "The director is enabled but DIRACX_DIRECTOR_QUEUES_FILE is not set"
        )
        return None
    try:
        return load_queues(settings.queues_file)
    except QueueConfigError as exc:
        logger.error("The director's queue file cannot be used: %s", exc)
        return None


@dataclasses.dataclass
class DirectorTickTask(PeriodicVoAwareBaseTask):
    """Start a director cycle for every director group serving the VO.

    Scheduled every ``interval_seconds`` when ``DIRACX_DIRECTOR_ENABLED`` is set.
    """

    vo: str

    priority = Priority.NORMAL
    size = Size.SMALL
    _enabled = _settings.enabled
    default_schedule = IntervalSeconds(_settings.interval_seconds)

    async def execute(  # type: ignore[override]
        self,
        settings: DirectorSettings,
        director_db: Annotated[DirectorSubmissionsDB, NoTransaction()],
        **kwargs: Any,
    ) -> int:
        """Refresh the gauges and spawn one group cycle per director group of the VO.

        Args:
            settings: The director's settings.
            director_db: The director's database, for the gauges.
            **kwargs: Unused.

        Returns:
            The number of group cycles spawned.
        """
        queues_file = _queues(settings)
        if queues_file is None:
            return 0
        async with director_db as db:
            active = await db.active_by_queue()
            states = await db.queue_states([q.name for q in queues_file.queues])
        update_snapshot(
            active,
            [
                {
                    "group": q.group,
                    "queue": q.name,
                    "backed_off": states.get(q.name, {}).get("BackoffRemaining", 0) > 0,
                }
                for q in queues_file.queues
            ],
            max_age=2.5 * settings.interval_seconds,
        )
        groups = groups_of_vo(queues_file, self.vo)
        for group in groups:
            await DirectorGroupCycleTask(vo=self.vo, group=group).schedule()
        logger.info("VO %s: started director cycles for groups %s", self.vo, groups)
        return len(groups)


@dataclasses.dataclass
class DirectorGroupCycleTask(BaseTask):
    """Spawn one queue cycle per queue of a director group."""

    vo: str
    group: str

    priority = Priority.NORMAL
    size = Size.SMALL
    retry_policy = NoRetry()

    async def execute(  # type: ignore[override]
        self, settings: DirectorSettings, **kwargs: Any
    ) -> int:
        """Spawn one queue cycle per queue of the group serving the VO.

        Args:
            settings: The director's settings.
            **kwargs: Unused.

        Returns:
            The number of queue cycles spawned.
        """
        queues_file = _queues(settings)
        if queues_file is None:
            return 0
        queues = queues_of_group(queues_file, self.group, self.vo)
        for queue in queues:
            await DirectorQueueCycleTask(
                vo=self.vo, group=self.group, queue=queue.name
            ).schedule()
        return len(queues)


@dataclasses.dataclass
class DirectorQueueCycleTask(BaseTask):
    """Run one director cycle of one queue, holding the queue's mutex."""

    vo: str
    group: str
    queue: str

    priority = Priority.NORMAL
    size = Size.SMALL
    # The next tick runs the queue again: a retry would only crowd it
    retry_policy = NoRetry()

    @property
    def execution_locks(self) -> list[BaseLock]:
        """Return a mutex on the queue: never two cycles of one queue at once.

        Returns:
            The queue's mutex.
        """
        return [MutexLock(DIRECTOR_QUEUE, self.queue)]

    async def execute(  # type: ignore[override]
        self,
        settings: DirectorSettings,
        config: Config,
        director_db: Annotated[DirectorSubmissionsDB, NoTransaction()],
        job_db: Annotated[JobDB, NoTransaction()],
        job_logging_db: Annotated[JobLoggingDB, NoTransaction()],
        task_queue_db: Annotated[TaskQueueDB, NoTransaction()],
        pilot_db: Annotated[PilotAgentsDB, NoTransaction()],
        job_parameters_db: JobParametersDB,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Run one cycle of the queue.

        Args:
            settings: The director's settings.
            config: The DiracX configuration.
            director_db: The director's database; each step commits on its own.
            job_db: The job database.
            job_logging_db: The job logging database.
            task_queue_db: The task queue database.
            pilot_db: The pilot database.
            job_parameters_db: The job parameters database.
            **kwargs: Unused.

        Returns:
            A summary of what the cycle did, with its duration: the cycle holds
            the queue's lock from ``duration_s`` before it logs the summary.
        """
        started = time.monotonic()
        queues_file = _queues(settings)
        if queues_file is None:
            return {"skipped": "no usable queue file"}
        try:
            queue = queues_file.queue(self.queue)
        except KeyError:
            logger.warning("Queue %s is no longer in the queue file", self.queue)
            return {"skipped": "queue removed"}
        if queue.vo not in config.registry:
            logger.error(
                "Queue %s: VO %s is not in the configuration", queue.name, queue.vo
            )
            return {"skipped": "unknown VO"}

        now = datetime.now(UTC)
        async with director_db as db:
            state = (await db.queue_states([queue.name])).get(queue.name)
        last: datetime | None = state["LastCycle"] if state else None
        if last is not None:
            last = last if last.tzinfo else last.replace(tzinfo=UTC)
            if now - last < timedelta(seconds=settings.interval_seconds / 2):
                # A cycle that waited for the mutex while another ran: the
                # queue was just handled, so do not run it twice in a row
                return {"skipped": "ran recently"}

        sources: list[WorkSource] = []
        if DirectorMode.PUSH in queue.modes:
            sources.append(
                PushSource(
                    config=config,
                    job_db=job_db,
                    job_logging_db=job_logging_db,
                    task_queue_db=task_queue_db,
                    job_parameters_db=job_parameters_db,
                )
            )
        if DirectorMode.PILOT in queue.modes:
            sources.append(PilotSource(job_db=job_db, pilot_db=pilot_db))

        observer = OtelObserver(queue)
        with observer.cycle() as span:
            report = await run_queue_cycle(
                queue,
                queues_file=queues_file,
                settings=settings,
                director_db=director_db,
                sources=sources,
                now=now,
                observer=observer,
            )
            span.set_attributes(report.as_attributes())
            if report.error:
                span.set_attribute("diracx.director.error", report.error[:255])
        summary = {
            "queue": queue.name,
            "backed_off": report.backed_off,
            "submitted": {str(m): n for m, n in report.submitted.items()},
            "refused": {str(m): n for m, n in report.refused.items()},
            "would_submit": {str(m): n for m, n in report.would_submit.items()},
            "changed": report.changed,
            "purged": report.purged,
            "error": report.error,
            "duration_s": round(time.monotonic() - started, 3),
        }
        logger.info(
            "Director cycle of %s: %s",
            queue.name,
            summary,
            extra={
                "diracx.director.queue": queue.name,
                "diracx.director.group": queue.group,
            },
        )
        return summary
