"""The interCEde adapter, through its public functions."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest
from intercede import JobHandle, JobStatus
from intercede.auth import BearerToken, CredentialRequirements, SSHPrivateKey
from intercede.exceptions import CredentialUnavailableError

from diracx.core.models import JobStatus as DiracXJobStatus
from diracx.core.models.director import CredentialRef, SubmissionStatus
from diracx.core.models.pilot import PilotStatus
from diracx.logic.compute import (
    CEError,
    CopyRequest,
    FileCredentialProvider,
    WorkRequest,
    connect,
    job_status_for,
    pilot_status_for,
)

NO_CREDENTIAL = CredentialRef(type="none")
BACKEND = {"kind": "htcondor-ce", "endpoint": "ce.test:9619"}


@pytest.fixture
def script(tmp_path: Path) -> str:
    path = tmp_path / "job.sh"
    path.write_text("#!/bin/sh\necho hi\n")
    return str(path)


def handle_of(stored) -> JobHandle:
    return JobHandle.model_validate_json(stored.data)


async def test_submit_two_copies_finish_one_and_read_statuses_back(fake_ce, script):
    async with connect(BACKEND, NO_CREDENTIAL) as ce:
        result = await ce.submit(
            WorkRequest(executable=script, environment={"SHARED": "1"}),
            [
                CopyRequest(environment={"STAMP": "a"}, secrets={"s": b"one"}),
                CopyRequest(environment={"STAMP": "b"}, secrets={"s": b"two"}),
            ],
        )
    assert sorted(result.handles) == [0, 1]
    assert result.failures == {}
    first, second = result.handles[0], result.handles[1]
    # The whole handle is stored, and read back to the same handle
    assert handle_of(first).key == first.key
    assert first.key != second.key

    # Another cycle, another connection: the shared fake still knows the jobs
    fake_ce.finish(handle_of(first), stdout="done\n")
    async with connect(BACKEND, NO_CREDENTIAL) as ce:
        statuses = await ce.get_status([first, second])
        output = await ce.get_output([first], Path(script).parent / "out")
    assert statuses == {
        first.key: SubmissionStatus.DONE,
        second.key: SubmissionStatus.SUBMITTED,
    }
    assert output[first.key].ok
    assert output[first.key].stdout == "done\n"


async def test_each_copy_gets_its_own_environment_and_secret(fake_ce, script):
    async with connect(BACKEND, NO_CREDENTIAL) as ce:
        result = await ce.submit(
            WorkRequest(executable=script, environment={"SHARED": "1"}),
            [
                CopyRequest(environment={"STAMP": "a"}, secrets={"s": b"one"}),
                CopyRequest(environment={"STAMP": "b"}, secrets={"s": b"two"}),
            ],
        )
    jobs = [fake_ce._jobs[handle_of(result.handles[i]).id] for i in (0, 1)]
    assert [job.environment for job in jobs] == [
        {"SHARED": "1", "STAMP": "a"},
        {"SHARED": "1", "STAMP": "b"},
    ]
    assert [job.secrets for job in jobs] == [{"s": b"one"}, {"s": b"two"}]


async def test_refused_copies_are_reported_by_index(fake_ce, script):
    fake_ce.refuse_copies = {1}
    async with connect(BACKEND, NO_CREDENTIAL) as ce:
        result = await ce.submit(
            WorkRequest(executable=script),
            [CopyRequest(), CopyRequest(), CopyRequest()],
        )
    assert sorted(result.handles) == [0, 2]
    assert list(result.failures) == [1]


async def test_a_whole_call_failure_is_a_ce_error(fake_ce, script):
    fake_ce.unavailable = True
    async with connect(BACKEND, NO_CREDENTIAL) as ce:
        with pytest.raises(CEError) as excinfo:
            await ce.submit(WorkRequest(executable=script), [CopyRequest()])
    assert excinfo.value.operation == "submit"
    assert excinfo.value.error == "ResourceUnavailableError"


async def test_a_job_the_ce_forgot_is_unknown_and_purge_is_per_job(fake_ce, script):
    async with connect(BACKEND, NO_CREDENTIAL) as ce:
        [stored] = (
            await ce.submit(WorkRequest(executable=script), [CopyRequest()])
        ).handles.values()
        assert (await ce.purge([stored]))[stored.key].ok
        assert await ce.get_status([stored]) == {stored.key: SubmissionStatus.UNKNOWN}
        # Purging again fails for that job only, the call itself does not
        assert not (await ce.purge([stored]))[stored.key].ok


@pytest.mark.parametrize("status", list(JobStatus))
def test_every_intercede_status_maps_to_a_pilot_status(status):
    submission = SubmissionStatus(status.value)
    pilot = pilot_status_for(submission)
    if status is JobStatus.UNKNOWN:
        assert pilot is None
    else:
        assert pilot == PilotStatus(status.value)


@pytest.mark.parametrize(
    "status, expected",
    [
        (SubmissionStatus.SUBMITTED, DiracXJobStatus.MATCHED),
        (SubmissionStatus.WAITING, DiracXJobStatus.MATCHED),
        (SubmissionStatus.RUNNING, DiracXJobStatus.RUNNING),
        (SubmissionStatus.DONE, DiracXJobStatus.COMPLETING),
        (SubmissionStatus.FAILED, DiracXJobStatus.FAILED),
        (SubmissionStatus.ABORTED, DiracXJobStatus.RESCHEDULED),
        (SubmissionStatus.UNKNOWN, None),
        (SubmissionStatus.RESERVED, None),
    ],
)
def test_job_status_map(status, expected):
    mapped = job_status_for(status)
    assert (mapped[0] if mapped else None) == expected


# ---------------------------------------------------------------------------
# The credential provider
# ---------------------------------------------------------------------------


def requirements(kind) -> CredentialRequirements:
    return CredentialRequirements(resource="ce.test:9619", kind=kind)


async def test_the_provider_reads_the_token_again_at_every_call(tmp_path: Path):
    (tmp_path / "token").write_text("first-token\n")
    provider = FileCredentialProvider(CredentialRef(type="token", path=tmp_path))
    first = await provider.get(requirements(BearerToken))
    assert first.value.get_secret_value() == "first-token"
    # The stack restarted and minted a new one
    (tmp_path / "token").write_text("second-token\n")
    second = await provider.get(requirements(BearerToken))
    assert second.value.get_secret_value() == "second-token"


async def test_the_provider_accepts_a_token_file(tmp_path: Path):
    path = tmp_path / "my.token"
    path.write_text("abc")
    provider = FileCredentialProvider(CredentialRef(type="token", path=path))
    token = await provider.get(requirements(BearerToken))
    assert token.value.get_secret_value() == "abc"


async def test_a_missing_file_names_the_file_and_not_its_content(tmp_path: Path):
    secret = "do-not-print-this-key"
    provider = FileCredentialProvider(CredentialRef(type="ssh-key", path=tmp_path))
    with pytest.raises(CredentialUnavailableError) as excinfo:
        await provider.get(requirements(SSHPrivateKey))
    assert str(tmp_path / "id_ed25519") in str(excinfo.value)

    # A readable key never shows up in an error either
    (tmp_path / "id_ed25519").write_text(secret)
    with pytest.raises(CredentialUnavailableError) as excinfo:
        await provider.get(requirements(BearerToken))
    assert secret not in str(excinfo.value)
    assert "SSHPrivateKey" not in str(excinfo.value)
    key = await provider.get(requirements(SSHPrivateKey))
    assert secret not in repr(key)


async def test_ssh_host_keys_are_read_at_every_connection(fake_ce, tmp_path: Path):
    seen = []
    from diracx.logic.compute import set_backend_factory

    previous = set_backend_factory(lambda config, cred: seen.append(config) or fake_ce)
    try:
        (tmp_path / "known_hosts").write_text("host-key-1")
        backend = {"kind": "batch", "transport": "ssh", "scheduler": "slurm"}
        ref = CredentialRef(type="ssh-key", path=tmp_path)
        async with connect(backend, ref):
            pass
        (tmp_path / "known_hosts").write_text("host-key-2")
        async with connect(backend, ref):
            pass
    finally:
        set_backend_factory(previous)
    assert [c["known_hosts"] for c in seen] == ["host-key-1", "host-key-2"]


# ---------------------------------------------------------------------------
# The boundary
# ---------------------------------------------------------------------------


def _imports_intercede(path: Path) -> bool:
    tree = ast.parse(path.read_text(), filename=str(path))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom) and node.level == 0:
            names = [node.module or ""]
        else:
            continue
        if any(name == "intercede" or name.startswith("intercede.") for name in names):
            return True
    return False


def test_only_the_adapter_imports_intercede():
    """InterCEde's API may change: when it does, only diracx.logic.compute changes."""
    repo = Path(__file__).resolve().parents[3]
    adapter = repo / "diracx-logic" / "src" / "diracx" / "logic" / "compute"
    sources = [
        path for package in repo.glob("diracx-*/src") for path in package.rglob("*.py")
    ] + list((repo / "extensions").glob("*/*/src/**/*.py"))
    assert len(sources) > 100, "the source tree was not found"
    offenders = [
        str(path.relative_to(repo))
        for path in sources
        if not path.is_relative_to(adapter) and _imports_intercede(path)
    ]
    assert offenders == []
    assert _imports_intercede(adapter / "adapter.py")
