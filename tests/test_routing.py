from arcus._cluster.group import CacheList, Group
from arcus._cluster.locator import ArcusLocator
from arcus._cluster.routing import Routing

NODE_A = "127.0.0.1:11211"
NODE_B = "127.0.0.1:11212"
KEY = b"user:1"


def test_pool_for_hashes_group_name_and_uses_its_master() -> None:
    # Given: Groups whose names and masters give the key different owners.
    groups = {"g0": Group("g0", NODE_B), "g1": Group("g1", NODE_A)}

    # When: The routing for those groups picks the pool for a key.
    routing = Routing[str]().with_groups(CacheList(groups), lambda address: address)
    result = routing.pool_for(KEY)

    # Then: The ring hashes group names, and the owner's master serves the key.
    owner = ArcusLocator(["g0", "g1"]).get_node(KEY)
    assert result == groups[owner].master


def test_invalid_group_keeps_previous_master_and_pool() -> None:
    # Given: A routing where g0 has a master, and a list where g0 lost it.
    previous = Routing[object]().with_groups(
        CacheList({"g0": Group("g0", NODE_A, (NODE_B,))}), lambda _: object()
    )
    cache_list = CacheList({}, frozenset({"g0"}))

    # When: The routing is rebuilt from the new list.
    routing = previous.with_groups(cache_list, lambda _: object())

    # Then: g0 keeps its previous master and pool, so its keys stay.
    assert routing.groups == previous.groups
    assert routing.pools[NODE_A] is previous.pools[NODE_A]
    assert previous.pools_missing_from(routing) == []


def test_new_invalid_group_is_not_added() -> None:
    # Given: An empty routing and a list whose only group is invalid.
    cache_list = CacheList({}, frozenset({"g0"}))

    # When: The routing is built from the list.
    routing = Routing[object]().with_groups(cache_list, lambda _: object())

    # Then: The group is not routed and has no pool.
    assert routing.groups == {}
    assert routing.pools == {}
