"""Error lines shared by every command."""

from typing import NoReturn

from arcus.exceptions import (
    ArcusClientError,
    ArcusConnectionError,
    ArcusError,
    ArcusServerError,
)


class Redirected(Exception):
    """
    The node did not process the request and sent it to another node.

    Not an ArcusError: the cluster must catch it and follow the redirect.
    """

    def __init__(self, address: str | None) -> None:
        super().__init__(address)
        # The new master named in the reply, or None if the reply names none.
        self.address = address


def raise_unexpected(line: bytes) -> NoReturn:
    """Raise the error for a line the command did not expect."""
    status, _, address = line.partition(b" ")
    if status in (b"SWITCHOVER", b"REPL_SLAVE"):
        raise Redirected(address.decode() or None)

    message = line.decode("utf-8", "replace")
    if line.startswith(b"CLIENT_ERROR"):
        raise ArcusClientError(message)
    if line.startswith(b"SERVER_ERROR"):
        raise ArcusServerError(message)
    if line.startswith(b"ERROR"):
        raise ArcusError(message)
    raise ArcusConnectionError(f"Unexpected response: {message}")
