import pytest

from arcus._cluster.locator import ArcusLocator
from arcus._cluster.routing import Destination, Routing
from arcus._cluster.shard import CacheList, Shard

NODE_A = "127.0.0.1:11211"
NODE_B = "127.0.0.1:11212"
NODE_C = "127.0.0.1:11213"
NODE_D = "127.0.0.1:11214"
KEY = b"user:1"


def test_destination_hashes_shard_name_and_uses_its_master() -> None:
    # Given: Shards whose names and masters give the key different owners.
    shards = {"g0": Shard("g0", NODE_B), "g1": Shard("g1", NODE_A)}

    # When: The routing for those shards picks the pool for a key.
    routing = Routing[str]().with_shards(CacheList(shards), lambda address: address)
    result = routing.destination_for(KEY).pool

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


def _routing_of_two_groups() -> Routing[str]:
    shards = {
        "g0": Shard("g0", NODE_A, (NODE_B,)),
        "g1": Shard("g1", NODE_C, (NODE_D,)),
    }
    return Routing[str]().with_shards(CacheList(shards), lambda address: address)


def test_slaves_get_pools_but_only_masters_serve_requests() -> None:
    # Given / When: A routing for two groups of a master and a slave.
    routing = _routing_of_two_groups()

    # Then: Every node has a pool, but keys and broadcasts go to the masters.
    assert set(routing.pools) == {NODE_A, NODE_B, NODE_C, NODE_D}
    assert routing.destination_for(KEY).pool in (NODE_A, NODE_C)
    assert [d.pool for d in routing.master_destinations()] == [NODE_A, NODE_C]


def test_removed_slave_pool_is_missing_from_next_routing() -> None:
    # Given: A routing where g0 has a slave, and a list where the slave left.
    previous = _routing_of_two_groups()
    cache_list = CacheList(
        {"g0": Shard("g0", NODE_A), "g1": Shard("g1", NODE_C, (NODE_D,))}
    )

    # When: The routing is rebuilt.
    routing = previous.with_shards(cache_list, lambda address: address)

    # Then: Only the slave's pool is left to close.
    assert previous.pools_missing_from(routing) == [NODE_B]


@pytest.mark.parametrize(
    ("address", "expected"),
    [
        pytest.param(NODE_B, NODE_B, id="named-slave"),
        pytest.param(None, NODE_B, id="no-address-means-first-slave"),
        pytest.param(NODE_D, None, id="slave-of-another-group"),
        pytest.param(NODE_A, None, id="its-own-master"),
    ],
)
def test_redirect_goes_to_a_slave_of_the_same_shard(
    address: str | None,
    expected: str | None,
) -> None:
    # Given: The destination of a key in g0, of a master and a slave.
    routing = _routing_of_two_groups()
    destination = Destination(routing.shards["g0"], routing.pools)

    # When: g0's master redirects the request.
    result = destination.redirect(address)

    # Then: Only g0's slave can take it.
    assert result == expected


def test_redirect_without_a_slave() -> None:
    # Given: The destination of a group of a master and no slave.
    destination = Destination(Shard("g0", NODE_A), {NODE_A: NODE_A})

    # When / Then: There is no slave to follow the redirect to.
    assert destination.redirect(None) is None
