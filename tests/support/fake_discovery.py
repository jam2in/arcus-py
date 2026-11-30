"""A discovery the tests control instead of ZooKeeper."""

import threading
from collections.abc import Callable

from arcus._cluster.shard import CacheList, Shard


def cache_list_of(addresses: list[str]) -> CacheList:
    """Return the cache list of nodes without replication at these addresses."""
    return CacheList({address: Shard(address, address) for address in addresses})


def _as_cache_list(nodes: list[str] | CacheList) -> CacheList:
    return nodes if isinstance(nodes, CacheList) else cache_list_of(nodes)


class FakeDiscovery:
    def __init__(
        self,
        nodes: list[str] | CacheList | None,
        *,
        error: BaseException | None = None,
        block: bool = False,
    ) -> None:
        # None delivers no list, as when the first list cannot be applied.
        self.nodes = nodes
        self.error = error
        self.entered = threading.Event()
        self.proceed = threading.Event()
        if not block:
            self.proceed.set()
        self.stopped = False
        self._on_change: Callable[[CacheList], None] | None = None

    def start(self, on_change: Callable[[CacheList], None]) -> None:
        self._on_change = on_change
        self.entered.set()
        self.proceed.wait()

        if self.error is not None:
            raise self.error
        # Like ChildrenWatch, deliver the first list before returning.
        if self.nodes is not None:
            on_change(_as_cache_list(self.nodes))

    def stop(self) -> None:
        self.stopped = True

    def change(self, nodes: list[str] | CacheList) -> None:
        """Deliver a node list change the way the ZooKeeper watch would."""
        assert self._on_change is not None
        self._on_change(_as_cache_list(nodes))
