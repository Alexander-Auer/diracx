"""A credential provider that reads each queue's credential from disk, at every call.

interCEde asks its provider for a credential at the start of every operation
and keeps nothing (``intercede.auth.CredentialProvider``). Reading the file
each time is what lets a credential renewed on disk, such as the token an
integration stack mints when it restarts, be used without restarting DiracX.

Nothing read here is logged, stored or put in an exception message: errors name
the file, never its content.
"""

from __future__ import annotations

from pathlib import Path
from types import TracebackType
from typing import Self

from intercede.auth import (
    APIKey,
    BearerToken,
    Credential,
    CredentialRequirements,
    SSHPrivateKey,
)
from intercede.exceptions import CredentialUnavailableError

from diracx.core.models.director import CredentialRef

# The file names the interCEde integration stacks write their credentials to
TOKEN_FILE = "token"  # noqa: S105 (a file name, not a secret)
SSH_KEY_FILE = "id_ed25519"
KNOWN_HOSTS_FILE = "known_hosts"
API_KEY_FILE = "key"
API_SECRET_FILE = "secret"  # noqa: S105 (a file name, not a secret)

_KINDS: dict[str, type[Credential]] = {
    "token": BearerToken,
    "ssh-key": SSHPrivateKey,
    "api-key": APIKey,
}


def _read(path: Path) -> bytes:
    """Read a credential file, failing with an error that names only the file.

    Args:
        path: The file to read.

    Returns:
        Its content.

    Raises:
        CredentialUnavailableError: The file cannot be read.
    """
    try:
        return path.read_bytes()
    except OSError as exc:
        # The OSError's message names the file and the reason, never content
        raise CredentialUnavailableError(
            f"cannot read the credential file {path}: {exc.strerror or type(exc).__name__}"
        ) from None


def known_hosts_for(ref: CredentialRef) -> str | None:
    """Return the host keys stored with an SSH key, read now.

    The interCEde stacks create a new host key at every start and write it
    next to the client key, so it is read at every connection too.

    Args:
        ref: The queue's credential reference.

    Returns:
        The ``known_hosts`` content, or None when the credential is not an
        SSH key or has no ``known_hosts`` file next to it.
    """
    if ref.type != "ssh-key" or ref.path is None:
        return None
    path = ref.path / KNOWN_HOSTS_FILE
    if not path.is_file():
        return None
    return _read(path).decode()


class FileCredentialProvider:
    """Give interCEde the credential a queue names, read from disk at every call.

    One provider serves one queue, so it holds at most one credential kind;
    the backend asking for another kind is a configuration error, reported as
    a ``CredentialUnavailableError``.
    """

    def __init__(self, ref: CredentialRef) -> None:
        self.ref = ref

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        return None

    async def get(self, requirements: CredentialRequirements) -> Credential:
        """Read and return the queue's credential.

        Args:
            requirements: What the backend asks for; only its ``kind`` is
                checked, since the file holds exactly one credential.

        Returns:
            The credential, read from disk now.

        Raises:
            CredentialUnavailableError: The queue has no credential of the
                kind asked for, or its file cannot be read.
        """
        produced = _KINDS.get(self.ref.type)
        if produced is None or self.ref.path is None:
            raise CredentialUnavailableError(
                f"{requirements.resource} asks for a {requirements.kind.__name__}, "
                "but the queue has no credential"
            )
        if requirements.kind is not produced:
            raise CredentialUnavailableError(
                f"{requirements.resource} asks for a {requirements.kind.__name__}, "
                f"but the queue's credential is of type {self.ref.type!r}"
            )
        path = self.ref.path
        if self.ref.type == "token":
            token_file = path / TOKEN_FILE if path.is_dir() else path
            return BearerToken(value=_read(token_file).decode().strip())
        if self.ref.type == "ssh-key":
            return SSHPrivateKey(pem=_read(path / SSH_KEY_FILE))
        return APIKey(
            key=_read(path / API_KEY_FILE).decode().strip(),
            secret=_read(path / API_SECRET_FILE).decode().strip(),
        )
