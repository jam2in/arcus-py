from arcus._cluster.locator import ArcusLocator
from arcus._cluster.routing import Routing
from arcus._cluster.shard import CacheList, Shard

NODE_A = "127.0.0.1:11211"
NODE_B = "127.0.0.1:11212"
KEY = b"user:1"


def test_pool_for_hashes_shard_name_and_uses_its_master() -> None:
    # Given: Shards whose names and masters give the key different owners.
    shards = {"g0": Shard("g0", NODE_B), "g1": Shard("g1", NODE_A)}

    # When: The routing for those shards picks the pool for a key.
    routing = Routing[str]().with_shards(CacheList(shards), lambda address: address)
    result = routing.pool_for(KEY)

    # Then: The ring hashes shard names, and the owner's master serves the key.
    owner = ArcusLocator(["g0", "g1"]).get_node(KEY)
    assert result == shards[owner].master


def test_invalid_group_keeps_previous_shard_and_pool() -> None:
    # Given: A routing where g0 has a master, and a list where g0 lost it.
    previous = Routing[object]().with_shards(
        CacheList({"g0": Shard("g0", NODE_A, (NODE_B,))}), lambda _: object()
    )
    cache_list = CacheList({}, frozenset({"g0"}))

    # When: The routing is rebuilt from the new list.
    routing = previous.with_shards(cache_list, lambda _: object())

    # Then: g0 keeps its shard and pool, so its keys and pool stay.
    assert routing.shards == previous.shards
    assert routing.pools[NODE_A] is previous.pools[NODE_A]
    assert previous.pools_missing_from(routing) == []


def test_new_invalid_group_is_not_added() -> None:
    # Given: An empty routing and a list whose only group is invalid.
    cache_list = CacheList({}, frozenset({"g0"}))

    # When: The routing is built from the list.
    routing = Routing[object]().with_shards(cache_list, lambda _: object())

    # Then: The group has no shard and no pool.
    assert routing.shards == {}
    assert routing.pools == {}
