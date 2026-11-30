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
        Return the routing for the cache list; a node that stays keeps its pool.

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
        # Slaves get a pool too, so a redirect can be followed at once.
        addresses = {
            address
            for group in groups.values()
            for address in (group.master, *group.slaves)
        }
        pools: dict[str, P] = {}
        for address in addresses:
            pools[address] = self.pools.get(address) or create_pool(address)
        return Routing(ArcusLocator(list(groups)), groups, pools)

    def pools_missing_from(self, other: "Routing[P]") -> list[P]:
        """Return the pools of nodes that other no longer has."""
        return [
            pool for address, pool in self.pools.items() if address not in other.pools
        ]

    def group_for(self, key: bytes) -> Group:
        return self.groups[self.locator.get_node(key)]

    def master_groups(self) -> list[Group]:
        """Return every group, in master address order."""
        return sorted(self.groups.values(), key=lambda group: group.master)

    def redirect(self, group: Group, address: str | None) -> P | None:
        """
        Return the pool of the slave the redirect names, or None if it is not one.

        After a switchover a slave of the group is the master. A reply without
        an address means the first slave, as in the Java client.
        """
        slaves = group.slaves
        if address is None:
            address = slaves[0] if slaves else None
        return self.pools[address] if address in slaves else None
