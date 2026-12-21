"""The director's two work sources: pilots (SiteDirector) and push jobs (PushJobAgent).

A work source answers what the engine cannot know: how much there is to send
to a queue, what each copy is, and what to do in DiracX when a copy is
submitted, changes status or finishes.

Interim choices, until DiracX has what they stand in for:

* **Matching**: DiracX has no matcher, so "jobs that could run at a queue" are
  the queue's VO's jobs waiting for a site, whose ``Site`` is the queue's site
  or ``ANY``. A pushed job must name the queue's site.
* **Optimizers**: DiracX has none yet, so submitted jobs stay ``Received``;
  both ``Received`` and ``Waiting`` jobs count as waiting, and a pushed job is
  moved through ``Waiting`` to ``Matched`` by the director.
* **Pilot secrets**: generated and shipped (a file only the pilot's copy gets),
  never checked: DiracX has no endpoint for a pilot to present one yet. Only a
  hash is stored.
"""

from __future__ import annotations

import hashlib
import logging
import secrets
import shlex
from collections.abc import Iterable
from typing import Any

from DIRACCommon.Core.Utilities.ClassAd.ClassAdLight import ClassAd
from DIRACCommon.WorkloadManagementSystem.DB.JobDBUtils import extractJDL
from uuid_utils import uuid7

from diracx.core.config import Config
from diracx.core.exceptions import PilotNotFoundError
from diracx.core.models import JobMetaData, JobStatus, JobStatusUpdate
from diracx.core.models.director import DirectorMode, SubmissionStatus
from diracx.core.models.pilot import PilotMetadata, PilotStatus
from diracx.core.models.search import (
    ScalarSearchOperator,
    ScalarSearchSpec,
    SortDirection,
    VectorSearchOperator,
    VectorSearchSpec,
)
from diracx.db.os.job_parameters import JobParametersDB
from diracx.db.sql import JobDB, JobLoggingDB, PilotAgentsDB, TaskQueueDB

from ..compute import (
    CEConnection,
    CopyRequest,
    StoredHandle,
    WorkRequest,
    job_status_for,
    pilot_status_for,
)
from ..jobs.status import (
    remove_jobs_from_task_queue,
    reschedule_jobs,
    set_job_parameters_or_attributes,
    set_job_statuses,
)
from ..pilots.management import update_pilots_metadata
from ..pilots.query import get_pilots_by_stamp
from .engine import CycleContext, PlannedCopy, PlannedSubmission, StatusChange
from .queues import bundle_script

logger = logging.getLogger(__name__)

SOURCE = "Director"
PILOT_SECRET_FILE = "pilot.secret"  # noqa: S105 (a file name, not a secret)
PILOT_SECRET_BYTES = 32
# Statuses of a job waiting for a site; DiracX has no optimizers yet, so
# submitted jobs stay Received (see the module docstring)
WAITING_JOB_STATUSES = [JobStatus.RECEIVED, JobStatus.WAITING]
_WAITING_SUBMISSIONS = {
    SubmissionStatus.RESERVED,
    SubmissionStatus.SUBMITTED,
    SubmissionStatus.WAITING,
    SubmissionStatus.UNKNOWN,
}


def _waiting_jobs_search(vo: str, sites: list[str]) -> list:
    return [
        ScalarSearchSpec(parameter="VO", operator=ScalarSearchOperator.EQUAL, value=vo),
        VectorSearchSpec(
            parameter="Status",
            operator=VectorSearchOperator.IN,
            values=[str(s) for s in WAITING_JOB_STATUSES],
        ),
        VectorSearchSpec(
            parameter="Site", operator=VectorSearchOperator.IN, values=sites
        ),
    ]


# ---------------------------------------------------------------------------
# Pilots
# ---------------------------------------------------------------------------


class PilotSource:
    """Send pilots, the same script for every copy, each with its own stamp and secret."""

    mode = DirectorMode.PILOT

    def __init__(self, *, job_db: JobDB, pilot_db: PilotAgentsDB) -> None:
        # Both outside any transaction: each step opens its own
        self.job_db = job_db
        self.pilot_db = pilot_db

    async def how_many(self, ctx: CycleContext, room: int) -> int:
        """Return waiting jobs that could run at the queue, minus pilots already waiting there.

        Args:
            ctx: The cycle.
            room: The most the engine would send.

        Returns:
            How many pilots to send.
        """
        async with self.job_db as job_db:
            waiting_jobs, _ = await job_db.search(
                ["JobID"],
                _waiting_jobs_search(ctx.queue.vo, [ctx.queue.site, "ANY"]),
                [],
                per_page=1,
                page=1,
            )
        async with ctx.director_db as db:
            counts = await db.count_active(ctx.queue.name, kind=self.mode)
        waiting_pilots = sum(n for s, n in counts.items() if s in _WAITING_SUBMISSIONS)
        return max(0, min(room, waiting_jobs - waiting_pilots))

    async def plan(self, ctx: CycleContext, count: int) -> list[PlannedSubmission]:
        """Build one submission of ``count`` pilots.

        Args:
            ctx: The cycle.
            count: How many pilots.

        Returns:
            The submission: the bundle's script, with a stamp and a secret per copy.
        """
        queue = ctx.queue
        bundle, script = bundle_script(ctx.queues_file, queue)
        # The pilot contract (docs/dev/explanations/director.md)
        environment = dict(bundle.environment) | {
            "DIRACX_VO": queue.vo,
            "DIRACX_SITE": queue.site,
            "DIRACX_CE": queue.ce,
            "DIRACX_QUEUE": queue.name,
        }
        if ctx.settings.diracx_url:
            environment["DIRACX_URL"] = ctx.settings.diracx_url
        if queue.resources.wall_time_s:
            environment["DIRACX_PILOT_WALLTIME"] = str(queue.resources.wall_time_s)

        copies = []
        for _ in range(count):
            stamp = secrets.token_hex(16)
            secret = secrets.token_bytes(PILOT_SECRET_BYTES)
            copies.append(
                PlannedCopy(
                    row={
                        "SubmissionID": str(uuid7()),
                        "Kind": self.mode,
                        "PilotStamp": stamp,
                        "SecretHash": hashlib.sha256(secret).hexdigest(),
                    },
                    copy=CopyRequest(
                        environment={"DIRACX_PILOT_STAMP": stamp},
                        secrets={PILOT_SECRET_FILE: secret},
                    ),
                )
            )
        work = WorkRequest(
            executable=str(script),
            arguments=list(bundle.arguments),
            environment=environment,
            cpus=queue.resources.cpus,
            memory_mb=queue.resources.memory_mb,
            wall_time_s=queue.resources.wall_time_s,
            tag=f"pilot:{queue.name}",
        )
        return [PlannedSubmission(work=work, copies=copies)]

    async def submitted(
        self, ctx: CycleContext, copies: list[tuple[PlannedCopy, StoredHandle]]
    ) -> None:
        """Register the accepted pilots in the PilotAgentsDB, ``Submitted``.

        Args:
            ctx: The cycle.
            copies: The accepted copies and their handles.
        """
        queue = ctx.queue
        stamps = [copy.row["PilotStamp"] for copy, _ in copies]
        async with self.pilot_db as pilot_db:
            await pilot_db.register_pilots(
                pilot_stamps=stamps,
                vo=queue.vo,
                grid_type=str(queue.backend["kind"])[:32],
                grid_site=queue.site,
                destination_site=queue.ce,
                pilot_references={
                    copy.row["PilotStamp"]: handle.key for copy, handle in copies
                },
                status=PilotStatus.SUBMITTED,
            )
            await update_pilots_metadata(
                pilot_db,
                {stamp: PilotMetadata(queue=queue.name) for stamp in stamps},
            )

    async def not_sent(
        self, ctx: CycleContext, rows: list[dict[str, Any]], reason: str
    ) -> None:
        """Nothing to release: a pilot is registered only once the CE accepted it."""

    async def status_changed(
        self, ctx: CycleContext, changes: list[StatusChange]
    ) -> None:
        """Set each pilot's status to its submission's.

        Args:
            ctx: The cycle.
            changes: The status changes.
        """
        updates = {}
        for change in changes:
            status = pilot_status_for(change.status)
            if status is None:
                continue
            updates[change.row["PilotStamp"]] = PilotMetadata(
                status=status,
                status_reason=(change.reason or f"{status} at the CE")[:255],
            )
        if not updates:
            return
        async with self.pilot_db as pilot_db:
            try:
                await update_pilots_metadata(pilot_db, updates)
            except PilotNotFoundError:
                # A pilot whose registration failed: update the others
                known = {
                    p["PilotStamp"]
                    for p in await get_pilots_by_stamp(
                        pilot_db, list(updates), ["PilotStamp"]
                    )
                }
                logger.warning(
                    "Queue %s: %d pilot(s) not registered, status not updated",
                    ctx.queue.name,
                    len(updates) - len(known),
                )
                await update_pilots_metadata(
                    pilot_db, {s: m for s, m in updates.items() if s in known}
                )

    async def finished(
        self, ctx: CycleContext, rows: list[dict[str, Any]], ce: CEConnection
    ) -> None:
        """Nothing yet: pilot logs could be collected here, where the CE keeps them."""


# ---------------------------------------------------------------------------
# Push jobs
# ---------------------------------------------------------------------------


def wrapper_script(job_id: int, executable: str, arguments: str) -> str:
    """Return the script that runs a job's executable and arguments at the CE.

    The job's own ``Executable`` is not submitted directly: a path that exists
    on the machine running the director (``/bin/echo``) would be shipped with
    the job, so that machine's binary would run at the CE. The wrapper is what
    is shipped; it runs the executable found where it lands. Its exit code is
    the job's.

    Args:
        job_id: The job, named in a comment.
        executable: The JDL's ``Executable``.
        arguments: The JDL's ``Arguments``, split as a shell would.

    Returns:
        The script.
    """
    command = " ".join(
        shlex.quote(part) for part in [executable, *shlex.split(arguments)]
    )
    return (
        "#!/bin/sh\n"
        f"# DiracX job {int(job_id)}, pushed by the director: runs the job's "
        "executable and arguments\n"
        f"exec {command}\n"
    )


class PushSource:
    """Send DiracX jobs pinned to the queue's site, one submission per job."""

    mode = DirectorMode.PUSH

    def __init__(
        self,
        *,
        config: Config,
        job_db: JobDB,
        job_logging_db: JobLoggingDB,
        task_queue_db: TaskQueueDB,
        job_parameters_db: JobParametersDB | None = None,
    ) -> None:
        # The SQL databases outside any transaction: each step opens its own.
        # The job parameters database already entered, if given.
        self.config = config
        self.job_db = job_db
        self.job_logging_db = job_logging_db
        self.task_queue_db = task_queue_db
        self.job_parameters_db = job_parameters_db

    # -- helpers ------------------------------------------------------------

    async def _candidates(self, ctx: CycleContext, limit: int) -> list[dict[str, Any]]:
        async with self.job_db as job_db:
            _, jobs = await job_db.search(
                ["JobID", "Status", "RescheduleCounter"],
                _waiting_jobs_search(ctx.queue.vo, [ctx.queue.site]),
                [{"parameter": "JobID", "direction": SortDirection.ASC}],
                per_page=limit,
                page=1,
            )
        return jobs

    async def _statuses(self, job_ids: Iterable[int]) -> dict[int, str]:
        ids = list(job_ids)
        if not ids:
            return {}
        async with self.job_db as job_db:
            _, jobs = await job_db.search(
                ["JobID", "Status"],
                [
                    VectorSearchSpec(
                        parameter="JobID", operator=VectorSearchOperator.IN, values=ids
                    )
                ],
                [],
            )
        return {int(job["JobID"]): job["Status"] for job in jobs}

    async def _set_statuses(
        self, ctx: CycleContext, changes: dict[int, list[tuple[JobStatus, str]]]
    ) -> None:
        """Apply status paths: each step in order, a microsecond apart."""
        if not changes:
            return
        updates = {
            job_id: {
                ctx.stamp(): JobStatusUpdate(
                    Status=status, MinorStatus=minor, Source=SOURCE
                )
                for status, minor in path
            }
            for job_id, path in changes.items()
        }
        async with self.job_db as job_db, self.job_logging_db as job_logging_db:
            async with self.task_queue_db as task_queue_db:
                await set_job_statuses(
                    updates,
                    self.config,
                    job_db,
                    job_logging_db,
                    task_queue_db,
                )

    async def _reschedule(
        self, ctx: CycleContext, job_ids: list[int], minor: str
    ) -> None:
        """Give jobs the CE dropped back to DiracX, to be pushed or matched again."""
        current = await self._statuses(job_ids)
        movable = [
            j
            for j in job_ids
            if current.get(j) in (JobStatus.MATCHED, JobStatus.RUNNING)
        ]
        if not movable:
            return
        await self._set_statuses(
            ctx, {j: [(JobStatus.RESCHEDULED, minor)] for j in movable}
        )
        async with self.job_db as job_db, self.job_logging_db as job_logging_db:
            async with self.task_queue_db as task_queue_db:
                result = await reschedule_jobs(
                    movable, self.config, job_db, job_logging_db, task_queue_db
                )
        if result["failed"]:
            logger.warning(
                "Queue %s: could not reschedule jobs %s: %s",
                ctx.queue.name,
                sorted(result["failed"]),
                list(result["failed"].values())[:3],
            )

    async def _set_parameters(self, parameters: dict[int, dict[str, Any]]) -> None:
        if self.job_parameters_db is None or not parameters:
            return
        try:
            # The job parameters DB is given entered, as tasks inject it
            async with self.job_db as job_db:
                await set_job_parameters_or_attributes(
                    {j: JobMetaData.model_validate(p) for j, p in parameters.items()},
                    job_db,
                    self.job_parameters_db,
                )
        except Exception as exc:
            # Job parameters are informative: never fail a cycle over them
            logger.warning(
                "Could not set the parameters of %d job(s): %s",
                len(parameters),
                type(exc).__name__,
            )
            logger.debug("Job parameters error", exc_info=True)

    # -- the work source ----------------------------------------------------

    async def how_many(self, ctx: CycleContext, room: int) -> int:
        """Return how many jobs pinned to the queue's site are waiting.

        Args:
            ctx: The cycle.
            room: The most the engine would send.

        Returns:
            How many to try to claim.
        """
        return len(await self._candidates(ctx, room))

    async def plan(self, ctx: CycleContext, count: int) -> list[PlannedSubmission]:
        """Claim up to ``count`` jobs, move them to ``Matched``, and build their submissions.

        Each job is claimed under a unique key (its ID and attempt), in a
        transaction of its own, so of two cycles racing for it, on any worker,
        one gets it. Its status is then checked: a job that changed meanwhile
        (killed, matched elsewhere) is released.

        Args:
            ctx: The cycle.
            count: How many jobs at most.

        Returns:
            One single-copy submission per claimed job.
        """
        claimed: dict[int, dict[str, Any]] = {}
        for job in await self._candidates(ctx, count * 2):
            if len(claimed) >= count:
                break
            job_id = int(job["JobID"])
            row = {
                "SubmissionID": str(uuid7()),
                "Kind": self.mode,
                "JobID": job_id,
                "ClaimKey": f"job:{job_id}:{int(job['RescheduleCounter'] or 0)}",
            }
            if await ctx.claim(row):
                claimed[job_id] = row | {"_status": job["Status"]}
        if not claimed:
            return []

        minor = f"Claimed by the director for {ctx.queue.name}"
        await self._set_statuses(
            ctx,
            {
                job_id: (
                    [(JobStatus.WAITING, minor)]
                    if row["_status"] == JobStatus.RECEIVED
                    else []
                )
                + [(JobStatus.MATCHED, minor)]
                for job_id, row in claimed.items()
            },
        )
        current = await self._statuses(claimed)
        lost = {j: r for j, r in claimed.items() if current.get(j) != JobStatus.MATCHED}
        if lost:
            async with ctx.director_db as db:
                await db.close_unsent(
                    {
                        r["SubmissionID"]: "job changed before it was pushed"
                        for r in lost.values()
                    },
                    ctx.now,
                )
        matched = [j for j in claimed if j not in lost]
        if not matched:
            return []
        async with self.task_queue_db as task_queue_db:
            await remove_jobs_from_task_queue(matched, self.config, task_queue_db)
        async with self.job_db as job_db:
            jdls = await job_db.get_job_jdls(matched)

        planned = []
        unusable: dict[int, str] = {}
        for job_id in matched:
            row = {k: v for k, v in claimed[job_id].items() if not k.startswith("_")}
            try:
                ad = ClassAd(_bracketed(extractJDL(jdls[job_id])))
                executable = ad.getAttributeString("Executable")
                if not executable:
                    raise ValueError("the JDL has no Executable")
                arguments = ad.getAttributeString("Arguments") or ""
                script = ctx.workdir / f"job-{job_id}.sh"
                script.write_text(wrapper_script(job_id, executable, arguments))
                script.chmod(0o755)
            except Exception as exc:
                unusable[job_id] = f"cannot push: {exc}"
                continue
            planned.append(
                PlannedSubmission(
                    work=WorkRequest(
                        executable=str(script),
                        environment={"DIRACX_JOB_ID": str(job_id)},
                        cpus=ctx.queue.resources.cpus,
                        memory_mb=ctx.queue.resources.memory_mb,
                        wall_time_s=ctx.queue.resources.wall_time_s,
                        tag=f"job:{job_id}",
                    ),
                    copies=[PlannedCopy(row=row, copy=CopyRequest(), reserved=True)],
                )
            )
        if unusable:
            await self._set_statuses(
                ctx,
                {
                    j: [(JobStatus.FAILED, reason[:255])]
                    for j, reason in unusable.items()
                },
            )
            async with ctx.director_db as db:
                await db.close_unsent(
                    {claimed[j]["SubmissionID"]: r for j, r in unusable.items()},
                    ctx.now,
                )
        return planned

    async def submitted(
        self, ctx: CycleContext, copies: list[tuple[PlannedCopy, StoredHandle]]
    ) -> None:
        """Record where the jobs went.

        Args:
            ctx: The cycle.
            copies: The accepted copies and their handles.
        """
        job_ids = [copy.row["JobID"] for copy, _ in copies]
        await self._set_statuses(
            ctx, {j: [(JobStatus.MATCHED, "Submitted to CE")] for j in job_ids}
        )
        await self._set_parameters(
            {j: {"GridCE": ctx.queue.ce, "CEQueue": ctx.queue.name} for j in job_ids}
        )

    async def not_sent(
        self, ctx: CycleContext, rows: list[dict[str, Any]], reason: str
    ) -> None:
        """Give jobs that never reached the CE back to DiracX.

        Args:
            ctx: The cycle.
            rows: The submissions of those jobs.
            reason: Why they were not sent.
        """
        job_ids = [row["JobID"] for row in rows if row.get("JobID") is not None]
        if job_ids:
            await self._reschedule(ctx, job_ids, "Not accepted by the CE")

    async def status_changed(
        self, ctx: CycleContext, changes: list[StatusChange]
    ) -> None:
        """Reflect the CE's status of each job into DiracX.

        Args:
            ctx: The cycle.
            changes: The status changes.
        """
        current = await self._statuses(c.row["JobID"] for c in changes)
        paths: dict[int, list[tuple[JobStatus, str]]] = {}
        rescheduled: list[int] = []
        for change in changes:
            job_id = change.row["JobID"]
            mapped = job_status_for(change.status)
            if mapped is None:
                continue
            status, minor = mapped
            if change.reason:
                minor = (
                    "Lost by CE" if status == JobStatus.RESCHEDULED else change.reason
                )
            if status == JobStatus.RESCHEDULED:
                rescheduled.append(job_id)
                continue
            path: list[tuple[JobStatus, str]] = [(status, minor)]
            if (
                status == JobStatus.COMPLETING
                and current.get(job_id) == JobStatus.MATCHED
            ):
                # A short job can finish between two cycles: it ran
                path.insert(0, (JobStatus.RUNNING, "Running at CE"))
            paths[job_id] = path
        await self._set_statuses(ctx, paths)
        if rescheduled:
            await self._reschedule(ctx, rescheduled, "Aborted by CE")

    async def finished(
        self, ctx: CycleContext, rows: list[dict[str, Any]], ce: CEConnection
    ) -> None:
        """Collect finished jobs' output, and end the ones that succeeded ``Done``.

        Args:
            ctx: The cycle.
            rows: The finished submissions.
            ce: The queue's CE.
        """
        collect = [
            r
            for r in rows
            if r["Status"] in (SubmissionStatus.DONE, SubmissionStatus.FAILED)
        ]
        if not collect:
            return
        outputs = await ce.get_output(
            [StoredHandle(key=r["HandleKey"], data=r["Handle"]) for r in collect],
            ctx.workdir / "output",
        )
        done: dict[int, list[tuple[JobStatus, str]]] = {}
        parameters: dict[int, dict[str, Any]] = {}
        for row in collect:
            output = outputs.get(row["HandleKey"])
            job_id = row["JobID"]
            if output is not None and output.ok:
                parameters[job_id] = {"StandardOutput": (output.stdout or "")[-1024:]}
            if row["Status"] == SubmissionStatus.DONE:
                minor = (
                    "Execution Complete"
                    if output is not None and output.ok
                    else f"Done at CE, output not retrieved: {output.reason if output else 'no answer'}"
                )
                done[job_id] = [(JobStatus.DONE, minor[:255])]
        await self._set_statuses(ctx, done)
        await self._set_parameters(parameters)


def _bracketed(jdl: str) -> str:
    jdl = jdl.strip()
    return jdl if jdl.startswith("[") else f"[{jdl}]"
