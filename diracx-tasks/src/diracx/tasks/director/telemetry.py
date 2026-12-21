"""Spans and metrics of the director.

The engine (``diracx.logic.director``) does not depend on OpenTelemetry: it
reports through a ``CycleObserver``, implemented here. Every label is
low-cardinality (VO, group, queue, site, mode, outcome, status, operation,
error class): never a stamp, a job ID, a handle or anything secret.

The two observable gauges, ``director_active`` and ``director_queue_backoff``,
report a global state read from the database. The periodic
``DirectorTickTask`` refreshes it in whichever worker runs it, and a worker
reports it only while its copy is fresh (two intervals), so stale copies stop
being reported. Several workers can hold a fresh copy at once: aggregate the
gauges with ``max``, not ``sum``. (DiracX's rule is to report a global state
from one process only, the scheduler; the scheduler has no hook for
extensions' gauges yet.)
"""

from __future__ import annotations

import time
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from typing import Any

from opentelemetry import metrics, trace
from opentelemetry.trace import Status, StatusCode

from diracx.core.models.director import DirectorMode, DirectorQueue, SubmissionStatus

tracer = trace.get_tracer(__name__)
_meter = metrics.get_meter(__name__)

# The same buckets as the task durations: CE calls take from milliseconds to minutes
_DURATION_BUCKETS_SECONDS = [
    0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 1800, 3600,
]  # fmt: skip

_submissions = _meter.create_counter(
    "director_submissions_total",
    description="Copies the director tried to submit, by outcome (submitted, refused, error)",
)
_status_changes = _meter.create_counter(
    "director_status_changes_total",
    description="Status changes of submissions recorded by the director",
)
_cycle_duration = _meter.create_histogram(
    "director_cycle_duration_seconds",
    description="Duration of one director queue cycle",
    unit="s",
    explicit_bucket_boundaries_advisory=_DURATION_BUCKETS_SECONDS,
)
_ce_call_duration = _meter.create_histogram(
    "director_ce_call_duration_seconds",
    description="Duration of the director's calls to CEs through interCEde",
    unit="s",
    explicit_bucket_boundaries_advisory=_DURATION_BUCKETS_SECONDS,
)
_ce_call_failures = _meter.create_counter(
    "director_ce_call_failures_total",
    description="interCEde calls of the director that failed as a whole, by error class",
)
_unknown_aborted = _meter.create_counter(
    "director_unknown_aborted_total",
    description="Submissions aborted after staying Unknown at their CE past the grace period",
)
_purged = _meter.create_counter(
    "director_purged_total",
    description="Finished submissions purged at their CE",
)


# ---------------------------------------------------------------------------
# The gauges, from a snapshot of the database
# ---------------------------------------------------------------------------

_snapshot: dict[str, Any] = {"at": None, "max_age": 0.0, "active": [], "backoff": []}


def update_snapshot(
    active: list[dict[str, Any]], backoff: list[dict[str, Any]], max_age: float
) -> None:
    """Replace the state the gauges report.

    Args:
        active: Rows of ``DirectorSubmissionsDB.active_by_queue``.
        backoff: One mapping per queue, with ``group``, ``queue`` and ``backed_off``.
        max_age: Seconds after which the snapshot is no longer reported.
    """
    _snapshot.update(
        at=time.monotonic(), max_age=max_age, active=list(active), backoff=list(backoff)
    )


def _fresh() -> bool:
    at = _snapshot["at"]
    return at is not None and time.monotonic() - at <= _snapshot["max_age"]


def _observe_active(options: metrics.CallbackOptions) -> Iterable[metrics.Observation]:
    if not _fresh():
        return
    for row in _snapshot["active"]:
        yield metrics.Observation(
            row["count"],
            {
                "vo": row["VO"],
                "group": row["DirectorGroup"],
                "queue": row["Queue"],
                "mode": row["Kind"],
                "status": row["Status"],
            },
        )


def _observe_backoff(options: metrics.CallbackOptions) -> Iterable[metrics.Observation]:
    if not _fresh():
        return
    for row in _snapshot["backoff"]:
        yield metrics.Observation(
            int(row["backed_off"]), {"group": row["group"], "queue": row["queue"]}
        )


_meter.create_observable_gauge(
    "director_active",
    callbacks=[_observe_active],
    description="Submissions not yet final, per queue, mode and status (aggregate with max)",
)
_meter.create_observable_gauge(
    "director_queue_backoff",
    callbacks=[_observe_backoff],
    description="1 while a director queue is skipped after a CE failure (aggregate with max)",
)


# ---------------------------------------------------------------------------
# The observer of one cycle
# ---------------------------------------------------------------------------


class OtelObserver:
    """Turn what a queue cycle reports into spans and metrics."""

    def __init__(self, queue: DirectorQueue) -> None:
        self.queue = queue
        self._base = {"vo": queue.vo, "group": queue.group, "queue": queue.name}

    @contextmanager
    def cycle(self) -> Iterator[trace.Span]:
        """Wrap the whole cycle in the ``director.queue_cycle`` span, and time it.

        Yields:
            The span, to add the cycle's outcome to.
        """
        start = time.perf_counter()
        with tracer.start_as_current_span(
            "director.queue_cycle",
            attributes={
                "diracx.director.queue": self.queue.name,
                "diracx.director.group": self.queue.group,
                "diracx.director.site": self.queue.site,
                "diracx.director.modes": [str(m) for m in self.queue.modes],
                "diracx.vo": self.queue.vo,
            },
        ) as span:
            try:
                yield span
            finally:
                _cycle_duration.record(
                    time.perf_counter() - start,
                    {"group": self.queue.group, "queue": self.queue.name},
                )

    @contextmanager
    def phase(self, name: str) -> Iterator[None]:
        """Wrap one phase of the cycle in a ``director.<name>`` span."""
        with tracer.start_as_current_span(f"director.{name}"):
            yield

    @contextmanager
    def ce_call(self, operation: str, handles: int) -> Iterator[None]:
        """Time one CE call in an ``intercede.<operation>`` span; count its failure."""
        attributes = {"queue": self.queue.name, "operation": operation}
        start = time.perf_counter()
        with tracer.start_as_current_span(
            f"intercede.{operation}",
            attributes={
                "diracx.director.queue": self.queue.name,
                "diracx.director.handles": handles,
            },
            record_exception=False,
            set_status_on_exception=False,
        ) as span:
            try:
                yield
            except Exception as exc:
                error = getattr(exc, "error", type(exc).__name__)
                _ce_call_failures.add(1, attributes | {"error": error})
                # The message names what failed; interCEde never puts a secret in it
                span.set_status(Status(StatusCode.ERROR, f"{error}"))
                span.set_attribute("error.type", error)
                raise
            finally:
                _ce_call_duration.record(time.perf_counter() - start, attributes)

    def submissions(self, mode: DirectorMode, outcome: str, count: int) -> None:
        """Count submissions by mode and outcome."""
        if count:
            _submissions.add(
                count, self._base | {"mode": str(mode), "outcome": outcome}
            )

    def status_changes(
        self, mode: DirectorMode, status: SubmissionStatus, count: int
    ) -> None:
        """Count status changes by mode and new status."""
        if count:
            _status_changes.add(
                count, self._base | {"mode": str(mode), "status": str(status)}
            )

    def unknown_aborted(self, mode: DirectorMode, count: int) -> None:
        """Count submissions aborted after staying Unknown too long."""
        if count:
            _unknown_aborted.add(count, {"queue": self.queue.name, "mode": str(mode)})

    def purged(self, mode: DirectorMode, count: int) -> None:
        """Count submissions purged at the CE."""
        if count:
            _purged.add(count, {"queue": self.queue.name, "mode": str(mode)})
