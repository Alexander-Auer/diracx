"""Loading and checking the director's queue file."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from diracx.core.models.director import DirectorMode
from diracx.logic.director import QueueConfigError, bundle_script, load_queues

REPO = Path(__file__).resolve().parents[3]
EXAMPLE = REPO / "diracx-tasks" / "director-queues.example.yaml"

HTCONDOR = {
    "kind": "htcondor-ce",
    "endpoint": "127.0.0.1:9619",
    "schedd": "htcondor-ce@backend",
}
CLOUD = {
    "kind": "cloud",
    "endpoint": "http://127.0.0.1:2633/RPC2",
    "driver": "opennebula",
    "vm_image": "name:alma9",
    "vm_flavor": "name:small",
}


def queue(**overrides) -> dict:
    return {
        "name": "q1",
        "site": "LCG.Test.nl",
        "group": "g",
        "vo": "vo1",
        "modes": ["pilot"],
        "backend": HTCONDOR,
        "credential": {"type": "token", "path": "creds/token"},
    } | overrides


def write(tmp_path: Path, *queues: dict, **extra) -> Path:
    path = tmp_path / "queues.yaml"
    path.write_text(
        yaml.safe_dump({"groups": {"g": {"sites": []}}, "queues": list(queues)} | extra)
    )
    return path


def test_a_valid_file_loads_with_paths_resolved(tmp_path):
    path = write(tmp_path, queue(), queue(name="q2", modes=["push", "pilot"]))
    queues_file = load_queues(path)
    assert [q.name for q in queues_file.queues] == ["q1", "q2"]
    first = queues_file.queues[0]
    # Relative to the file, not to where DiracX runs
    assert first.credential.path == tmp_path / "creds" / "token"
    assert queues_file.queues[1].modes == [DirectorMode.PUSH, DirectorMode.PILOT]
    # The placeholder pilot is built in, and shipped with DiracX
    bundle, script = bundle_script(queues_file, first)
    assert script.is_file()
    assert "pilot.secret" in script.read_text()
    assert bundle.environment["PILOT_OFFLINE"] == "1"


def test_the_example_file_loads():
    queues_file = load_queues(EXAMPLE)
    assert {q.name for q in queues_file.queues} == {"htcondor-test", "slurm-test"}
    assert {q.group for q in queues_file.queues} == {"campus", "hpc"}


def test_a_bad_backend_section_is_refused_with_the_queue_named(tmp_path):
    bad = {"kind": "htcondor-ce", "endpoint": "127.0.0.1:9619", "shedd": "typo"}
    path = write(tmp_path, queue(name="typo-queue", backend=bad))
    with pytest.raises(QueueConfigError) as excinfo:
        load_queues(path)
    message = str(excinfo.value)
    assert "typo-queue" in message
    assert "shedd" in message


def test_an_unknown_backend_kind_is_refused(tmp_path):
    path = write(tmp_path, queue(backend={"kind": "condor-g"}))
    with pytest.raises(QueueConfigError, match="'q1': backend"):
        load_queues(path)


def test_a_duplicate_queue_name_is_refused(tmp_path):
    path = write(tmp_path, queue(), queue(site="Other.Site.nl"))
    with pytest.raises(QueueConfigError, match="'q1' is defined more than once"):
        load_queues(path)


def test_a_push_queue_needs_a_backend_that_collects_output(tmp_path):
    cloud_credential = {"type": "api-key", "path": "creds"}
    # A cloud backend runs VMs and keeps no output: fine for pilots...
    load_queues(write(tmp_path, queue(backend=CLOUD, credential=cloud_credential)))
    # ...but push jobs need their output back
    path = write(
        tmp_path, queue(backend=CLOUD, credential=cloud_credential, modes=["push"])
    )
    with pytest.raises(QueueConfigError, match="cannot collect output"):
        load_queues(path)


def test_an_unknown_credential_type_is_refused(tmp_path):
    path = write(tmp_path, queue(credential={"type": "x509", "path": "proxy"}))
    with pytest.raises(QueueConfigError, match="credential.type"):
        load_queues(path)


def test_a_credential_needs_a_path(tmp_path):
    path = write(tmp_path, queue(credential={"type": "token"}))
    with pytest.raises(QueueConfigError, match="needs a path"):
        load_queues(path)


def test_a_queue_must_belong_to_a_listed_group_and_site(tmp_path):
    path = write(tmp_path, queue(group="nowhere"))
    with pytest.raises(QueueConfigError, match="group 'nowhere' is not in groups"):
        load_queues(path)
    path.write_text(
        yaml.safe_dump({"groups": {"g": {"sites": ["A.B.c"]}}, "queues": [queue()]})
    )
    with pytest.raises(QueueConfigError, match="'LCG.Test.nl' is not one of"):
        load_queues(path)


def test_a_missing_pilot_bundle_or_script_is_refused(tmp_path):
    path = write(tmp_path, queue(pilot_bundle="real-pilot"))
    with pytest.raises(QueueConfigError, match="'real-pilot' is not defined"):
        load_queues(path)
    path = write(
        tmp_path,
        queue(pilot_bundle="real-pilot"),
        pilot_bundles={"real-pilot": {"script": "pilots/real.sh"}},
    )
    with pytest.raises(QueueConfigError, match="real.sh does not exist"):
        load_queues(path)


def test_limits_are_checked(tmp_path):
    path = write(tmp_path, queue(limits={"max_total": 2, "max_waiting": 3}))
    with pytest.raises(QueueConfigError, match="max_waiting cannot be larger"):
        load_queues(path)


def test_errors_never_repeat_a_value(tmp_path):
    """A secret put in the file by mistake is not echoed back in the error."""
    path = write(
        tmp_path, queue(credential={"type": "token", "path": "x", "value": "s3cret"})
    )
    with pytest.raises(QueueConfigError) as excinfo:
        load_queues(path)
    assert "credential.value" in str(excinfo.value)
    assert "s3cret" not in str(excinfo.value)


def test_a_missing_or_broken_file_is_a_queue_config_error(tmp_path):
    with pytest.raises(QueueConfigError, match="cannot read"):
        load_queues(tmp_path / "nope.yaml")
    (tmp_path / "bad.yaml").write_text("queues: [\n")
    with pytest.raises(QueueConfigError, match="not valid YAML"):
        load_queues(tmp_path / "bad.yaml")
