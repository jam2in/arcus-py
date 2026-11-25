from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Group:
    """
    One place on the hash ring: a master and the slaves that copy it.

    Without replication, each cache node is a group of its own, named by its
    address, with no slaves.
    """

    name: str
    master: str
    # TODO: Use the slaves to find the new master on a SWITCHOVER or REPL_SLAVE reply.
    slaves: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class CacheList:
    """
    The groups read from one cache list.

    ``invalid`` names the groups that failed validation. Such a group may be
    in the middle of a switchover, so the routing keeps its previous group.
    """

    groups: dict[str, Group]
    invalid: frozenset[str] = frozenset()
