import pytest

from arcus._cluster.group import CacheList, Group
from arcus._cluster.locator import ArcusLocator
from arcus._cluster.routing import Routing

NODE_A = "127.0.0.1:11211"
NODE_B = "127.0.0.1:11212"
NODE_C = "127.0.0.1:11213"
NODE_D = "127.0.0.1:11214"
KEY = b"user:1"


def test_routing_hashes_group_name_and_uses_its_master() -> None:
    # Given: Groups whose names and masters give the key different owners.
    groups = {"g0": Group("g0", NODE_B), "g1": Group("g1", NODE_A)}

    # When: The routing for those groups picks the pool for a key.
    routing = Routing[str]().with_groups(CacheList(groups), lambda address: address)
    result = routing.group_for(KEY).master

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


def _routing_of_two_groups() -> Routing[str]:
    groups = {
        "g0": Group("g0", NODE_A, (NODE_B,)),
        "g1": Group("g1", NODE_C, (NODE_D,)),
    }
    return Routing[str]().with_groups(CacheList(groups), lambda address: address)


def test_slaves_get_pools_but_only_masters_serve_requests() -> None:
    # Given / When: A routing for two groups of a master and a slave.
    routing = _routing_of_two_groups()

    # Then: Every node has a pool, but keys and broadcasts go to the masters.
    assert set(routing.pools) == {NODE_A, NODE_B, NODE_C, NODE_D}
    assert routing.group_for(KEY).master in (NODE_A, NODE_C)
    assert [g.master for g in routing.master_groups()] == [NODE_A, NODE_C]


def test_removed_slave_pool_is_missing_from_next_routing() -> None:
    # Given: A routing where g0 has a slave, and a list where the slave left.
    previous = _routing_of_two_groups()
    cache_list = CacheList(
        {"g0": Group("g0", NODE_A), "g1": Group("g1", NODE_C, (NODE_D,))}
    )

    # When: The routing is rebuilt.
    routing = previous.with_groups(cache_list, lambda address: address)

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
def test_redirect_goes_to_a_slave_of_the_same_group(
    address: str | None,
    expected: str | None,
) -> None:
    # Given: A routing where g0 has a master and a slave.
    routing = _routing_of_two_groups()

    # When: g0's master redirects the request.
    result = routing.redirect(routing.groups["g0"], address)

    # Then: Only g0's slave can take it.
    assert result == expected


def test_redirect_without_a_slave() -> None:
    # Given: A routing where g0 has a master and no slave.
    group = Group("g0", NODE_A)
    routing = Routing[str]().with_groups(
        CacheList({"g0": group}), lambda address: address
    )

    # When / Then: There is no slave to follow the redirect to.
    assert routing.redirect(group, None) is None
