"""Item attribute command requests and response parsing."""

from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Final

from arcus._protocol.framing import CRLF
from arcus._protocol.request import Exchange, ReadLine, Write
from arcus._protocol.status import raise_unexpected
from arcus.exceptions import ArcusConnectionError

# The reply lines of a getattr without names, in the order the server writes them.
_ITEM_NAMES: Final = (b"type", b"flags", b"expiretime")
_COLLECTION_NAMES: Final = (b"count", b"maxcount", b"overflowaction", b"readable")
_BTREE_NAMES: Final = (b"maxbkeyrange", b"minbkey", b"maxbkey", b"trimmed")


@dataclass(frozen=True, slots=True, kw_only=True)
class ItemAttributes:
    """
    The attributes of an item, returned by ``Arcus.get_attr``.

    ``expiretime`` is the seconds left before the item expires. 0 means the
    item never expires. -1 means the item is sticky.

    The collection fields are None for a kv item, and the b+tree fields are
    None for an item that is not a b+tree. A bkey is an int, or bytes for a
    byte array bkey. ``minbkey`` and ``maxbkey`` are None for an empty b+tree.
    """

    type: str
    flags: int
    expiretime: int
    count: int | None = None
    maxcount: int | None = None
    overflowaction: str | None = None
    readable: bool | None = None
    maxbkeyrange: int | bytes | None = None
    minbkey: int | bytes | None = None
    maxbkey: int | bytes | None = None
    trimmed: bool | None = None


def _expected_names(item_type: bytes | None) -> tuple[bytes, ...]:
    names = _ITEM_NAMES
    if item_type != b"kv":
        names += _COLLECTION_NAMES
    if item_type == b"b+tree":
        names += _BTREE_NAMES
    return names


def _bkey(value: bytes) -> int | bytes:
    if value.startswith(b"0x"):
        return bytes.fromhex(value[2:].decode("ascii"))
    return int(value)


def _edge_bkey(value: bytes) -> int | bytes | None:
    """Parse ``minbkey`` or ``maxbkey``, which is -1 for an empty b+tree."""
    return None if value == b"-1" else _bkey(value)


def _attributes(values: dict[bytes, bytes]) -> ItemAttributes:
    attributes = ItemAttributes(
        type=values[b"type"].decode(),
        flags=int(values[b"flags"]),
        expiretime=int(values[b"expiretime"]),
    )
    if b"count" in values:
        attributes = replace(
            attributes,
            count=int(values[b"count"]),
            maxcount=int(values[b"maxcount"]),
            overflowaction=values[b"overflowaction"].decode(),
            readable=values[b"readable"] == b"on",
        )
    if b"trimmed" in values:
        attributes = replace(
            attributes,
            maxbkeyrange=_bkey(values[b"maxbkeyrange"]),
            minbkey=_edge_bkey(values[b"minbkey"]),
            maxbkey=_edge_bkey(values[b"maxbkey"]),
            trimmed=values[b"trimmed"] == b"1",
        )
    return attributes


def _get_attr(request: bytes) -> Exchange[ItemAttributes | None]:
    yield Write(request)

    line = yield ReadLine()
    if line == b"NOT_FOUND":
        return None

    pairs = []
    while line != b"END":
        if not line.startswith(b"ATTR "):
            raise_unexpected(line)
        name, sep, value = line.removeprefix(b"ATTR ").partition(b"=")
        if not sep:
            raise ArcusConnectionError(f"Invalid ATTR line: {line!r}")
        pairs.append((name, value))
        line = yield ReadLine()

    values = dict(pairs)
    if tuple(name for name, _ in pairs) != _expected_names(values.get(b"type")):
        raise ArcusConnectionError(f"Invalid getattr reply: {pairs!r}")
    try:
        return _attributes(values)
    except ValueError as error:
        raise ArcusConnectionError(f"Invalid getattr reply: {pairs!r}") from error


def prepare_get_attr(key: bytes) -> Callable[[], Exchange[ItemAttributes | None]]:
    request = b"getattr " + key + CRLF
    return lambda: _get_attr(request)
