"""The synchronous Arcus client."""

from collections.abc import Sequence
from types import TracebackType
from typing import Any, Final, Self

from arcus._command.attr import ItemAttributes, prepare_get_attr
from arcus._command.flush import prepare_flush
from arcus._command.kv import prepare_get, prepare_set
from arcus._command.vector import (
    SearchResult,
    Vector,
    VectorOptions,
    prepare_vop_create,
    prepare_vop_delete,
    prepare_vop_drop,
    prepare_vop_search,
    prepare_vop_upsert,
)
from arcus._config import (
    DEFAULT_CONNECT_TIMEOUT,
    DEFAULT_MAX_CONNECTIONS_PER_NODE,
    DEFAULT_POOL_TIMEOUT,
    DEFAULT_SOCKET_TIMEOUT,
    DEFAULT_ZK_TIMEOUT,
    ClientConfig,
)
from arcus._transport.sync.cluster import SyncCluster
from arcus._validation import validate_key, validate_prefix
from arcus.transcoder import ArcusTranscoder

# The transcoder keeps no state, so every client shares one.
_TRANSCODER: Final = ArcusTranscoder()


# TODO: Should key validation and encoding be shared with the async client?
def _encode_key(key: str) -> bytes:
    validate_key(key)
    return key.encode()


class Arcus:
    """
    A blocking Arcus client that can be shared between threads.

    Nothing connects until the first command runs.
    """

    def __init__(
        self,
        zk_hosts: str,
        service_code: str,
        *,
        max_connections_per_node: int = DEFAULT_MAX_CONNECTIONS_PER_NODE,
        connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
        socket_timeout: float = DEFAULT_SOCKET_TIMEOUT,
        pool_timeout: float = DEFAULT_POOL_TIMEOUT,
        zk_timeout: float = DEFAULT_ZK_TIMEOUT,
    ) -> None:
        config = ClientConfig(
            zk_hosts=zk_hosts,
            service_code=service_code,
            max_connections_per_node=max_connections_per_node,
            connect_timeout=connect_timeout,
            socket_timeout=socket_timeout,
            pool_timeout=pool_timeout,
            zk_timeout=zk_timeout,
        )
        self._cluster = SyncCluster(config)

    def get(self, key: str) -> Any | None:
        """Return the cached value, or None on a cache miss."""
        key_bytes = _encode_key(key)
        create_exchange = prepare_get(key_bytes, _TRANSCODER)
        return self._cluster.execute(key_bytes, create_exchange)

    def set(self, key: str, value: Any, *, exptime: int = 0) -> bool:
        """Store the value in the cache and return whether it was stored."""
        key_bytes = _encode_key(key)
        create_exchange = prepare_set(key_bytes, value, exptime, _TRANSCODER)
        return self._cluster.execute(key_bytes, create_exchange)

    def get_attr(self, key: str) -> ItemAttributes | None:
        """Return the attributes of a kv or collection item, or None on a cache miss."""
        key_bytes = _encode_key(key)
        create_exchange = prepare_get_attr(key_bytes)
        return self._cluster.execute(key_bytes, create_exchange)

    def flush(self, prefix: str | None = None, *, delay: int = 0) -> bool:
        """Flush every node, or only the prefix; False if no node holds the prefix."""
        prefix_bytes = None
        if prefix is not None:
            validate_prefix(prefix)
            prefix_bytes = prefix.encode()
        create_exchange = prepare_flush(prefix_bytes, delay)
        return any(self._cluster.execute_all(create_exchange))

    def vop_create(
        self,
        index: str,
        options: VectorOptions,
    ) -> Vector | None:
        """Create a vector index and return its handle, or None if the key is taken."""
        index_bytes = _encode_key(index)
        create_exchange = prepare_vop_create(index_bytes, options)
        if not self._cluster.execute(index_bytes, create_exchange):
            return None
        return Vector(self, index)

    def vop_upsert(
        self,
        index: str,
        vkey: str,
        vector: Sequence[float] | bytes,
        *,
        meta: dict[str, Any] | None = None,
    ) -> bool:
        """Store the vector under the key; False if the index is missing or full."""
        index_bytes = _encode_key(index)
        create_exchange = prepare_vop_upsert(index_bytes, vkey, vector, meta)
        return self._cluster.execute(index_bytes, create_exchange)

    def vop_search(
        self,
        index: str,
        query: Sequence[float] | bytes | str,
        count: int,
        *,
        filter: str | None = None,
        with_meta: bool = False,
    ) -> list[SearchResult] | None:
        """Return the count nearest elements; None if the index or vkey is missing."""
        index_bytes = _encode_key(index)
        create_exchange = prepare_vop_search(
            index_bytes, query, count, filter, with_meta
        )
        return self._cluster.execute(index_bytes, create_exchange)

    def vop_delete(self, index: str, vkey: str) -> bool:
        """Delete the element; False if the index or the element is missing."""
        index_bytes = _encode_key(index)
        create_exchange = prepare_vop_delete(index_bytes, vkey)
        return self._cluster.execute(index_bytes, create_exchange)

    def vop_drop(self, index: str) -> bool:
        """Drop the index with its elements; False if the index is missing."""
        index_bytes = _encode_key(index)
        create_exchange = prepare_vop_drop(index_bytes)
        return self._cluster.execute(index_bytes, create_exchange)

    def get_node_from_key(self, key: str) -> str:
        """
        Return the ``ip:port`` of the master of the group that owns the key.

        Sends nothing to the cache nodes. The address comes from the routing
        at the moment of the call, so it changes when nodes join or leave.
        After a switchover, it names the old master until ZooKeeper updates
        the cache list, though requests already follow the redirect.
        """
        return self._cluster.master_address(_encode_key(key))

    def close(self) -> None:
        """Abort running requests and release every resource; safe to repeat."""
        self._cluster.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()
