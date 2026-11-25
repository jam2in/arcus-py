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
