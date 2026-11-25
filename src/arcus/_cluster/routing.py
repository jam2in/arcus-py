from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Generic, TypeVar

from arcus._cluster.group import CacheList, Group
from arcus._cluster.locator import ArcusLocator

P = TypeVar("P")


@dataclass(frozen=True, slots=True)
class Routing(Generic[P]):
    """Which pool serves each key; replaced as a whole when the groups change."""

    locator: ArcusLocator = field(default_factory=lambda: ArcusLocator([]))
    groups: dict[str, Group] = field(default_factory=dict)
    pools: dict[str, P] = field(default_factory=dict)

    def with_groups(
        self,
        cache_list: CacheList,
        create_pool: Callable[[str], P],
    ) -> "Routing[P]":
        """
        Return the routing for the cache list; a master that stays keeps its pool.

        An invalid group keeps its previous master and slaves. The group may be in
        the middle of a switchover, and dropping it would move its keys to other
        groups.
        """
        kept_invalid = {
            name: self.groups[name]
            for name in cache_list.invalid
            if name in self.groups
        }
        groups = cache_list.groups | kept_invalid
        pools: dict[str, P] = {}
        for address in sorted({group.master for group in groups.values()}):
            pools[address] = self.pools.get(address) or create_pool(address)
        return Routing(ArcusLocator(list(groups)), groups, pools)

    def pools_missing_from(self, other: "Routing[P]") -> list[P]:
        """Return the pools of nodes that other no longer has."""
        return [
            pool for address, pool in self.pools.items() if address not in other.pools
        ]

    def pool_for(self, key: bytes) -> P:
        group = self.groups[self.locator.get_node(key)]
        return self.pools[group.master]
