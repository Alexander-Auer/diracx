"""Load and check the director's queue file.

Until the ``Resources`` section of the CS is modelled (diracx issue #1005), the
queues the director serves are listed in a YAML file (schema:
``diracx.core.models.director.QueuesFile``). Loading it checks everything that
can be checked without contacting a CE: the schema, the names, and each
queue's ``backend`` section, which is built with interCEde's registry (no I/O),
so a typo fails at load and not at the first submission.

Relative paths (credentials, pilot scripts) are relative to the file.
"""

from __future__ import annotations

from importlib.resources import as_file, files
from pathlib import Path

import yaml
from pydantic import ValidationError

from diracx.core.models.director import (
    DirectorMode,
    DirectorQueue,
    PilotBundle,
    QueuesFile,
)

from ..compute import CEConfigError, check_backend

BUILTIN_PREFIX = "builtin:"
_BUILTIN_SCRIPTS = {"placeholder": "placeholder-pilot.sh"}


class QueueConfigError(ValueError):
    """The queue file cannot be used. The message lists every problem."""


def builtin_script(name: str) -> Path:
    """Return the path of a script shipped with DiracX.

    Args:
        name: The script's name, e.g. ``placeholder``.

    Returns:
        Its path on this machine.

    Raises:
        QueueConfigError: No built-in script has that name.
    """
    if name not in _BUILTIN_SCRIPTS:
        raise QueueConfigError(
            f"no built-in pilot script {name!r} (known: {', '.join(_BUILTIN_SCRIPTS)})"
        )
    resource = files("diracx.logic.director").joinpath(_BUILTIN_SCRIPTS[name])
    # The package is installed as files (editable or wheel), so the path is
    # stable for the life of the process
    with as_file(resource) as path:
        return Path(path)


def _resolve(path: Path, base: Path) -> Path:
    return path if path.is_absolute() else (base / path).resolve()


def _describe(exc: ValidationError) -> str:
    """List validation problems by location, without repeating any value.

    Args:
        exc: What validating the file raised.

    Returns:
        One problem per line.
    """
    lines = []
    for error in exc.errors(include_input=False, include_url=False):
        location = ".".join(str(part) for part in error["loc"]) or "<file>"
        lines.append(f"{location}: {error['msg']}")
    return "\n".join(lines)


def parse_queues(data: object, base: Path) -> QueuesFile:
    """Check a parsed queue file and resolve its relative paths.

    Args:
        data: The file's content, as parsed from YAML.
        base: The folder relative paths are relative to.

    Returns:
        The checked queue list, every path absolute.

    Raises:
        QueueConfigError: Something is wrong with it; every problem is listed.
    """
    try:
        queues_file = QueuesFile.model_validate(data or {})
    except ValidationError as exc:
        raise QueueConfigError(_describe(exc)) from None

    problems: list[str] = []
    bundles: dict[str, PilotBundle] = {}
    for name, bundle in queues_file.pilot_bundles.items():
        script = bundle.script
        if not script.startswith(BUILTIN_PREFIX):
            path = _resolve(Path(script), base)
            if not path.is_file():
                problems.append(f"pilot bundle {name!r}: script {path} does not exist")
            script = str(path)
        bundles[name] = bundle.model_copy(update={"script": script})

    queues: list[DirectorQueue] = []
    for queue in queues_file.queues:
        credential = queue.credential
        if credential.path is not None:
            credential = credential.model_copy(
                update={"path": _resolve(credential.path, base)}
            )
        queue = queue.model_copy(update={"credential": credential})
        try:
            check_backend(
                queue.backend,
                credential,
                needs_output=DirectorMode.PUSH in queue.modes,
            )
        except CEConfigError as exc:
            problems.append(f"queue {queue.name!r}: backend: {exc}")
        queues.append(queue)

    if problems:
        raise QueueConfigError("\n".join(problems))
    return queues_file.model_copy(update={"queues": queues, "pilot_bundles": bundles})


def load_queues(path: Path) -> QueuesFile:
    """Read and check the queue file.

    It is read at every call: the director reads it at every cycle, so an
    edited file is used from the next cycle on.

    Args:
        path: The queue file.

    Returns:
        The checked queue list, every path absolute.

    Raises:
        QueueConfigError: The file cannot be read, is not YAML, or is wrong.
    """
    try:
        text = path.read_text()
    except OSError as exc:
        raise QueueConfigError(
            f"cannot read the queue file {path}: {exc.strerror}"
        ) from None
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise QueueConfigError(f"{path} is not valid YAML: {exc}") from None
    try:
        return parse_queues(data, path.parent)
    except QueueConfigError as exc:
        raise QueueConfigError(f"{path}:\n{exc}") from None


def bundle_script(
    queues_file: QueuesFile, queue: DirectorQueue
) -> tuple[PilotBundle, Path]:
    """Return a queue's pilot bundle and the local path of its script.

    Args:
        queues_file: The loaded queue file.
        queue: A queue with ``pilot`` among its modes.

    Returns:
        The bundle, and the script every copy runs.
    """
    bundle = queues_file.bundle(queue.pilot_bundle)
    if bundle.script.startswith(BUILTIN_PREFIX):
        return bundle, builtin_script(bundle.script.removeprefix(BUILTIN_PREFIX))
    return bundle, Path(bundle.script)


def queues_of_group(
    queues_file: QueuesFile, group: str, vo: str
) -> list[DirectorQueue]:
    """Return the queues of one director group serving one VO.

    Args:
        queues_file: The loaded queue file.
        group: The director group.
        vo: The VO.

    Returns:
        The group's queues for the VO, in file order.
    """
    return [q for q in queues_file.queues if q.group == group and q.vo == vo]


def groups_of_vo(queues_file: QueuesFile, vo: str) -> list[str]:
    """Return the director groups that have a queue for a VO.

    Args:
        queues_file: The loaded queue file.
        vo: The VO.

    Returns:
        The groups, in the order they are first used.
    """
    return list(dict.fromkeys(q.group for q in queues_file.queues if q.vo == vo))
