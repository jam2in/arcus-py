from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Generic, TypeVar

from arcus._cluster.locator import ArcusLocator
from arcus._cluster.shard import CacheList, Shard

P = TypeVar("P")


@dataclass(frozen=True, slots=True)
class Destination(Generic[P]):
    """Where one request goes, and where a redirect from there leads."""

    shard: Shard
    pools: Mapping[str, P]

    @property
    def address(self) -> str:
        return self.shard.master

    @property
    def pool(self) -> P:
        return self.pools[self.shard.master]

    def redirect(self, address: str | None) -> P | None:
        """
        Return the pool of the slave the redirect names, or None if it is not one.

        After a switchover a slave of this shard is the master. A reply without
        an address means the first slave, as in the Java client.
        """
        slaves = self.shard.slaves
        if address is None:
            address = slaves[0] if slaves else None
        return self.pools[address] if address in slaves else None


@dataclass(frozen=True, slots=True)
class Routing(Generic[P]):
    """Which pool serves each key; replaced as a whole when the shards change."""

    locator: ArcusLocator = field(default_factory=lambda: ArcusLocator([]))
    shards: dict[str, Shard] = field(default_factory=dict)
    pools: dict[str, P] = field(default_factory=dict)

    def with_shards(
        self,
        cache_list: CacheList,
        create_pool: Callable[[str], P],
    ) -> "Routing[P]":
        """
        Return the routing for the cache list; a node that stays keeps its pool.

        An invalid group keeps its previous shard. The group may be in the middle
        of a switchover, and dropping it would move its keys to other shards.
        """
        kept_invalid = {
            name: self.shards[name]
            for name in cache_list.invalid
            if name in self.shards
        }
        shards = cache_list.shards | kept_invalid
        # Slaves get a pool too, so a redirect can be followed at once.
        addresses = {
            address
            for shard in shards.values()
            for address in (shard.master, *shard.slaves)
        }
        pools: dict[str, P] = {}
        for address in sorted(addresses):
            pools[address] = self.pools.get(address) or create_pool(address)
        return Routing(ArcusLocator(list(shards)), shards, pools)

    def pools_missing_from(self, other: "Routing[P]") -> list[P]:
        """Return the pools of nodes that other no longer has."""
        return [
            pool for address, pool in self.pools.items() if address not in other.pools
        ]

    def destination_for(self, key: bytes) -> Destination[P]:
        shard = self.shards[self.locator.get_node(key)]
        return Destination(shard, self.pools)

    def master_destinations(self) -> list[Destination[P]]:
        """Return one destination per shard, in master address order."""
        shards = sorted(self.shards.values(), key=lambda shard: shard.master)
        return [Destination(shard, self.pools) for shard in shards]
