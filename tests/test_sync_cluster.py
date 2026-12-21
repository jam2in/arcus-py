import os
import socket
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import MagicMock, Mock

import pytest
from pytest_mock import MockerFixture, MockType
from support.fake_discovery import FakeDiscovery, cache_list_of

from arcus import (
    ArcusConnectionError,
    ArcusError,
    ArcusErrorGroup,
    ArcusOperationTimeoutError,
)
from arcus._cluster.group import CacheList, Group
from arcus._cluster.locator import ArcusLocator
from arcus._cluster.routing import Routing
from arcus._config import ClientConfig
from arcus._protocol.request import Exchange, ReadLine, Write
from arcus._protocol.status import raise_unexpected
from arcus._transport.sync.cluster import SyncCluster
from arcus._transport.sync.connection import SyncConnection

NODE_A = "127.0.0.1:11211"
NODE_B = "127.0.0.1:11212"
NODE_C = "127.0.0.1:11213"
NODE_D = "127.0.0.1:11214"
CONFIG = ClientConfig("127.0.0.1:2181", "test")
# Long enough for a waiting thread to block before the main thread acts.
SETTLE = 0.05

MakeCluster = Callable[..., tuple[SyncCluster, MagicMock]]


def ping() -> Exchange[bytes]:
    yield Write(b"ping\r\n")
    line = yield ReadLine()
    return line


@pytest.fixture
def opened() -> list[SyncConnection]:
    return []


@pytest.fixture
def replies() -> dict[str, Callable[[], bytes]]:
    """What each node sends back instead of PONG, by address."""
    return {}


@pytest.fixture
def connect(
    mocker: MockerFixture,
    opened: list[SyncConnection],
    replies: dict[str, Callable[[], bytes]],
) -> MockType:
    def open_connection(address: str, **_: float) -> SyncConnection:
        sock = mocker.Mock(spec=socket.socket)
        reply = replies.get(address, lambda: b"PONG\r\n")
        sock.recv.side_effect = lambda _: reply()
        connection = SyncConnection(address, sock)
        opened.append(connection)
        return connection

    return mocker.patch.object(SyncConnection, "open", side_effect=open_connection)


@pytest.fixture
def make_cluster(
    mocker: MockerFixture,
    connect: MockType,
) -> MakeCluster:
    def make(*discoveries: FakeDiscovery) -> tuple[SyncCluster, MockType]:
        create_discovery = mocker.patch(
            "arcus._transport.sync.cluster.ArcusDiscovery",
            side_effect=list(discoveries),
        )
        cluster = SyncCluster(CONFIG)
        return cluster, create_discovery

    return make


def test_creation_starts_nothing(
    connect: MockType,
    make_cluster: MakeCluster,
) -> None:
    # Given / When: A cluster is created.
    _, create_discovery = make_cluster(FakeDiscovery([NODE_A]))

    # Then: Neither discovery nor a connection is started.
    create_discovery.assert_not_called()
    connect.assert_not_called()


def test_execute_routes_to_key_owner_and_reuses_connection(
    connect: MockType,
    make_cluster: MakeCluster,
) -> None:
    # Given: A cluster with two cache nodes.
    cluster, create_discovery = make_cluster(FakeDiscovery([NODE_A, NODE_B]))
    owner = ArcusLocator([NODE_A, NODE_B]).get_node(b"k")

    # When: Two requests for the same key are executed.
    first = cluster.execute(b"k", ping)
    second = cluster.execute(b"k", ping)

    # Then: Discovery starts once and one connection to the owner is reused.
    assert first == second == b"PONG"
    create_discovery.assert_called_once()
    connect.assert_called_once_with(
        owner,
        connection_timeout=CONFIG.connect_timeout,
        socket_timeout=CONFIG.socket_timeout,
    )


def test_empty_node_list_fails_requests_without_reinitializing(
    connect: MockType,
    make_cluster: MakeCluster,
) -> None:
    # Given: A service with no cache nodes.
    cluster, create_discovery = make_cluster(FakeDiscovery([]))

    # When / Then: Every request fails, but initialization succeeded once.
    for _ in range(2):
        with pytest.raises(ArcusConnectionError, match="no cache nodes"):
            cluster.execute(b"k", ping)
    create_discovery.assert_called_once()
    connect.assert_not_called()


def test_missing_cache_list_fails_and_stops_discovery(
    connect: MockType,
    make_cluster: MakeCluster,
) -> None:
    # Given: Discovery starts but delivers no cache list.
    discovery = FakeDiscovery(None)
    cluster, _ = make_cluster(discovery, FakeDiscovery([NODE_A]))

    # When / Then: The request fails and the discovery is stopped.
    with pytest.raises(ArcusConnectionError, match="Failed to load the cache list"):
        cluster.execute(b"k", ping)
    assert discovery.stopped
    connect.assert_not_called()

    # And: The next request initializes again.
    assert cluster.execute(b"k", ping) == b"PONG"


def test_concurrent_first_requests_share_initialization(
    make_cluster: MakeCluster,
) -> None:
    # Given: Initialization that blocks until the test lets it proceed.
    discovery = FakeDiscovery([NODE_A], block=True)
    cluster, create_discovery = make_cluster(discovery)

    with ThreadPoolExecutor(2) as executor:
        first = executor.submit(cluster.execute, b"k", ping)
        assert discovery.entered.wait(timeout=1)
        second = executor.submit(cluster.execute, b"k", ping)
        time.sleep(SETTLE)

        # When: Initialization completes.
        discovery.proceed.set()

        # Then: Both requests succeed with a single discovery.
        assert first.result(timeout=1) == b"PONG"
        assert second.result(timeout=1) == b"PONG"
    create_discovery.assert_called_once()


def test_failed_initialization_is_shared_then_retried(
    make_cluster: MakeCluster,
) -> None:
    # Given: A first initialization that fails while another request waits.
    error = ArcusConnectionError("ZooKeeper discovery startup failed")
    failing = FakeDiscovery([NODE_A], error=error, block=True)
    cluster, create_discovery = make_cluster(failing, FakeDiscovery([NODE_A]))

    with ThreadPoolExecutor(2) as executor:
        first = executor.submit(cluster.execute, b"k", ping)
        assert failing.entered.wait(timeout=1)
        second = executor.submit(cluster.execute, b"k", ping)
        time.sleep(SETTLE)

        # When: The initialization fails.
        failing.proceed.set()

        # Then: The initializer gets the error, and the waiter gets a copy of it.
        with pytest.raises(ArcusConnectionError) as first_error:
            first.result(timeout=1)
        with pytest.raises(ArcusConnectionError) as second_error:
            second.result(timeout=1)
    assert first_error.value is error
    assert second_error.value is not error
    assert second_error.value.__cause__ is error

    # And: A later request starts a new discovery and succeeds.
    assert cluster.execute(b"k", ping) == b"PONG"
    assert create_discovery.call_count == 2


def test_interrupted_initialization_is_retried_by_waiter(
    make_cluster: MakeCluster,
) -> None:
    # Given: A first initialization that is interrupted while another request waits.
    interrupted = FakeDiscovery([NODE_A], error=KeyboardInterrupt(), block=True)
    cluster, create_discovery = make_cluster(interrupted, FakeDiscovery([NODE_A]))

    with ThreadPoolExecutor(2) as executor:
        first = executor.submit(cluster.execute, b"k", ping)
        assert interrupted.entered.wait(timeout=1)
        second = executor.submit(cluster.execute, b"k", ping)
        time.sleep(SETTLE)

        # When: The initialization is interrupted.
        interrupted.proceed.set()

        # Then: Only the initializer sees the interruption; the waiter starts again.
        with pytest.raises(KeyboardInterrupt):
            first.result(timeout=1)
        assert second.result(timeout=1) == b"PONG"
    assert create_discovery.call_count == 2


def test_broken_connection_is_replaced(
    connect: MockType,
    make_cluster: MakeCluster,
    opened: list[SyncConnection],
) -> None:
    # Given: A connection that breaks while reading the response.
    cluster, _ = make_cluster(FakeDiscovery([NODE_A]))
    cluster.execute(b"k", ping)
    sock = opened[0]._socket
    assert isinstance(sock, Mock)
    sock.recv.side_effect = ConnectionResetError()

    # When: A request fails on it, and another request follows.
    with pytest.raises(ArcusConnectionError):
        cluster.execute(b"k", ping)
    result = cluster.execute(b"k", ping)

    # Then: The broken connection is discarded and a new one is opened.
    assert result == b"PONG"
    assert connect.call_count == 2
    assert opened[0].broken


def key_owned_by(node: str, nodes: list[str]) -> bytes:
    locator = ArcusLocator(nodes)
    return next(
        key
        for key in (f"key-{i}".encode() for i in range(1000))
        if locator.get_node(key) == node
    )


def test_execute_all_runs_a_new_exchange_on_every_node(
    connect: MockType,
    make_cluster: MakeCluster,
) -> None:
    # Given: A cluster with two cache nodes.
    cluster, _ = make_cluster(FakeDiscovery([NODE_B, NODE_A]))

    # When: An exchange is run on every node.
    results = cluster.execute_all(ping)

    # Then: Each node runs its own exchange, in address order.
    assert results == [b"PONG", b"PONG"]
    assert [call.args for call in connect.call_args_list] == [(NODE_A,), (NODE_B,)]


def test_execute_all_runs_past_a_failing_node_and_groups_errors(
    connect: MockType,
    make_cluster: MakeCluster,
    opened: list[SyncConnection],
) -> None:
    # Given: A cluster whose first node breaks its connection.
    cluster, _ = make_cluster(FakeDiscovery([NODE_A, NODE_B]))
    cluster.execute(key_owned_by(NODE_A, [NODE_A, NODE_B]), ping)
    sock = opened[0]._socket
    assert isinstance(sock, Mock)
    sock.recv.side_effect = ConnectionResetError()

    # When: An exchange is run on every node.
    with pytest.raises(ArcusErrorGroup, match="1 of 2") as exc_info:
        cluster.execute_all(ping)

    # Then: The second node still runs, and the error names the first node.
    assert [call.args for call in connect.call_args_list] == [(NODE_A,), (NODE_B,)]
    (error,) = exc_info.value.exceptions
    assert isinstance(error, ArcusConnectionError)
    assert error.__notes__ == [f"Cache node: {NODE_A}"]


def test_execute_all_groups_a_timeout_after_sending(
    make_cluster: MakeCluster,
    opened: list[SyncConnection],
) -> None:
    # Given: A cluster whose second node never answers.
    cluster, _ = make_cluster(FakeDiscovery([NODE_A, NODE_B]))
    cluster.execute(key_owned_by(NODE_B, [NODE_A, NODE_B]), ping)
    sock = opened[0]._socket
    assert isinstance(sock, Mock)
    sock.recv.side_effect = TimeoutError()

    # When: An exchange is run on every node.
    with pytest.raises(ArcusErrorGroup) as exc_info:
        cluster.execute_all(ping)

    # Then: The request was sent, and its unknown outcome is reported as a timeout.
    sock.sendall.assert_called_with(b"ping\r\n")
    (error,) = exc_info.value.exceptions
    assert isinstance(error, ArcusOperationTimeoutError)
    assert error.__notes__ == [f"Cache node: {NODE_B}"]


def test_execute_all_without_nodes_fails(
    connect: MockType,
    make_cluster: MakeCluster,
) -> None:
    # Given: A cluster whose cache list is empty.
    cluster, _ = make_cluster(FakeDiscovery([]))

    # When / Then: Running on every node fails like a single-key request.
    with pytest.raises(ArcusConnectionError, match="no cache nodes"):
        cluster.execute_all(ping)
    connect.assert_not_called()


def test_added_node_receives_its_keys(
    connect: MockType,
    make_cluster: MakeCluster,
) -> None:
    # Given: A cluster that started with one node.
    discovery = FakeDiscovery([NODE_A])
    cluster, _ = make_cluster(discovery)
    key = key_owned_by(NODE_B, [NODE_A, NODE_B])
    cluster.execute(key, ping)

    # When: A second node is added.
    discovery.change([NODE_A, NODE_B])
    cluster.execute(key, ping)

    # Then: The key moves to the node that now owns it.
    assert [call.args for call in connect.call_args_list] == [(NODE_A,), (NODE_B,)]


def test_removed_node_closes_idle_connections(
    connect: MockType,
    make_cluster: MakeCluster,
    opened: list[SyncConnection],
) -> None:
    # Given: An idle connection to a node.
    discovery = FakeDiscovery([NODE_A, NODE_B])
    cluster, _ = make_cluster(discovery)
    key = key_owned_by(NODE_B, [NODE_A, NODE_B])
    cluster.execute(key, ping)

    # When: The node is removed.
    discovery.change([NODE_A])

    # Then: Its idle connection is closed and the key moves to the remaining node.
    assert opened[0].broken
    cluster.execute(key, ping)
    assert [call.args for call in connect.call_args_list] == [(NODE_B,), (NODE_A,)]


def test_readded_node_gets_new_pool(
    connect: MockType,
    make_cluster: MakeCluster,
) -> None:
    # Given: A node that was used, then removed.
    discovery = FakeDiscovery([NODE_A, NODE_B])
    cluster, _ = make_cluster(discovery)
    key = key_owned_by(NODE_B, [NODE_A, NODE_B])
    cluster.execute(key, ping)
    discovery.change([NODE_A])

    # When: The node is added back.
    discovery.change([NODE_A, NODE_B])
    cluster.execute(key, ping)

    # Then: A new connection is opened instead of failing on the closed pool.
    assert [call.args for call in connect.call_args_list] == [(NODE_B,), (NODE_B,)]


def test_master_address_is_the_key_owner_without_connecting(
    connect: MockType,
    make_cluster: MakeCluster,
) -> None:
    # Given: A cluster with two cache nodes that has not started yet.
    cluster, create_discovery = make_cluster(FakeDiscovery([NODE_A, NODE_B]))
    key = key_owned_by(NODE_B, [NODE_A, NODE_B])

    # When: The address of the key is asked for.
    address = cluster.master_address(key)

    # Then: Discovery starts, the owner is named, and no connection opens.
    assert address == NODE_B
    create_discovery.assert_called_once()
    connect.assert_not_called()


def test_master_address_is_the_master_of_a_replication_group(
    connect: MockType,
    make_cluster: MakeCluster,
) -> None:
    # Given: Two groups, each with a master and a slave.
    cluster, _ = make_cluster(FakeDiscovery(two_groups()))
    key_of_g0 = key_owned_by("g0", ["g0", "g1"])
    key_of_g1 = key_owned_by("g1", ["g0", "g1"])

    # When / Then: Each key names the master of its group, never a slave.
    assert cluster.master_address(key_of_g0) == NODE_A
    assert cluster.master_address(key_of_g1) == NODE_C
    connect.assert_not_called()


def test_master_address_follows_the_new_routing(
    make_cluster: MakeCluster,
) -> None:
    # Given: A cluster that started with one node.
    discovery = FakeDiscovery([NODE_A])
    cluster, _ = make_cluster(discovery)
    key = key_owned_by(NODE_B, [NODE_A, NODE_B])
    assert cluster.master_address(key) == NODE_A

    # When: A second node is added, and then removed again.
    discovery.change([NODE_A, NODE_B])
    after_add = cluster.master_address(key)
    discovery.change([NODE_A])
    after_removal = cluster.master_address(key)

    # Then: Each answer comes from the routing at that moment.
    assert after_add == NODE_B
    assert after_removal == NODE_A


def test_master_address_follows_a_switchover_in_the_cache_list(
    make_cluster: MakeCluster,
) -> None:
    # Given: A group whose master is NODE_A.
    discovery = FakeDiscovery(one_group())
    cluster, _ = make_cluster(discovery)
    assert cluster.master_address(b"k") == NODE_A

    # When: The cache list names the slave as the master.
    discovery.change(CacheList({"g0": Group("g0", NODE_B, (NODE_A,))}))

    # Then: The new master is returned.
    assert cluster.master_address(b"k") == NODE_B


def test_master_address_without_nodes_fails(
    connect: MockType,
    make_cluster: MakeCluster,
) -> None:
    # Given: A cluster whose cache list is empty.
    cluster, _ = make_cluster(FakeDiscovery([]))

    # When / Then: It fails like a request for the key.
    with pytest.raises(ArcusConnectionError, match="no cache nodes"):
        cluster.master_address(b"k")
    connect.assert_not_called()


def test_master_address_of_a_closed_cluster_fails_like_execute(
    make_cluster: MakeCluster,
) -> None:
    # Given: A closed cluster that ran a request.
    cluster, create_discovery = make_cluster(FakeDiscovery([NODE_A]))
    cluster.execute(b"k", ping)
    cluster.close()

    # When / Then: It fails with the error of a request, and starts nothing.
    with pytest.raises(ArcusError, match="client is closed"):
        cluster.master_address(b"k")
    with pytest.raises(ArcusError, match="client is closed"):
        cluster.execute(b"k", ping)
    create_discovery.assert_called_once()


def test_master_address_of_a_cluster_closed_before_use_fails(
    make_cluster: MakeCluster,
) -> None:
    # Given: A cluster closed before it ran anything.
    cluster, create_discovery = make_cluster(FakeDiscovery([NODE_A]))
    cluster.close()

    # When / Then: It fails, and discovery never starts.
    with pytest.raises(ArcusError, match="client is closed"):
        cluster.master_address(b"k")
    create_discovery.assert_not_called()


def socket_connect(peers: list[socket.socket]) -> Callable[..., SyncConnection]:
    """Open real socket pairs whose peers stay silent unless the test writes."""

    def open_connection(address: str, **_: float) -> SyncConnection:
        client, peer = socket.socketpair()
        client.settimeout(5)
        peers.append(peer)
        return SyncConnection(address, client)

    return open_connection


def test_close_of_unused_cluster_starts_nothing(
    connect: MockType,
    make_cluster: MakeCluster,
) -> None:
    # Given: A cluster that never ran a request.
    cluster, create_discovery = make_cluster(FakeDiscovery([NODE_A]))

    # When: It is closed twice.
    cluster.close()
    cluster.close()

    # Then: Nothing was started.
    create_discovery.assert_not_called()
    connect.assert_not_called()


def test_close_stops_discovery_and_rejects_requests(
    make_cluster: MakeCluster,
    opened: list[SyncConnection],
) -> None:
    # Given: A cluster with an idle connection.
    discovery = FakeDiscovery([NODE_A])
    cluster, create_discovery = make_cluster(discovery)
    cluster.execute(b"k", ping)

    # When: The cluster is closed.
    cluster.close()

    # Then: Discovery stops, the idle connection is closed and requests fail.
    assert discovery.stopped
    assert opened[0].broken
    with pytest.raises(ArcusError, match="client is closed"):
        cluster.execute(b"k", ping)
    create_discovery.assert_called_once()


def test_close_aborts_in_flight_request(mocker: MockerFixture) -> None:
    # Given: A request waiting for a response that never comes.
    peers: list[socket.socket] = []
    discovery = FakeDiscovery([NODE_A, NODE_B])
    mocker.patch(
        "arcus._transport.sync.cluster.ArcusDiscovery",
        return_value=discovery,
    )
    mocker.patch.object(SyncConnection, "open", side_effect=socket_connect(peers))
    cluster = SyncCluster(CONFIG)
    key = key_owned_by(NODE_B, [NODE_A, NODE_B])

    try:
        with ThreadPoolExecutor(1) as executor:
            request = executor.submit(cluster.execute, key, ping)
            while not peers:
                time.sleep(0.01)
            assert peers[0].recv(64) == b"ping\r\n"

            # When: The cluster is closed.
            cluster.close()

            # Then: The request fails at once instead of waiting for the timeout.
            with pytest.raises(ArcusError, match="client is closed") as exc_info:
                request.result(timeout=1)
        assert isinstance(exc_info.value.__cause__, ArcusConnectionError)
    finally:
        for peer in peers:
            peer.close()


def test_removing_node_aborts_in_flight_request(mocker: MockerFixture) -> None:
    # Given: A request waiting for a response that never comes.
    peers: list[socket.socket] = []
    discovery = FakeDiscovery([NODE_A, NODE_B])
    mocker.patch(
        "arcus._transport.sync.cluster.ArcusDiscovery",
        return_value=discovery,
    )
    mocker.patch.object(SyncConnection, "open", side_effect=socket_connect(peers))
    cluster = SyncCluster(CONFIG)
    key = key_owned_by(NODE_B, [NODE_A, NODE_B])

    try:
        with ThreadPoolExecutor(1) as executor:
            request = executor.submit(cluster.execute, key, ping)
            while not peers:
                time.sleep(0.01)
            assert peers[0].recv(64) == b"ping\r\n"

            # When: The node leaves the cache list.
            discovery.change([NODE_A])

            # Then: The request fails at once instead of waiting for the timeout.
            with pytest.raises(ArcusConnectionError):
                request.result(timeout=1)
        assert cluster._routing is not None
        assert cluster._routing.pools.keys() == {NODE_A}
    finally:
        for peer in peers:
            peer.close()


def test_close_during_initialization_waits_and_stops_discovery(
    make_cluster: MakeCluster,
) -> None:
    # Given: An initialization in progress.
    discovery = FakeDiscovery([], block=True)
    cluster, _ = make_cluster(discovery)

    with ThreadPoolExecutor(2) as executor:
        first = executor.submit(cluster.execute, b"k", ping)
        assert discovery.entered.wait(timeout=1)

        # When: The cluster is closed.
        closing = executor.submit(cluster.close)
        time.sleep(SETTLE)

        # Then: Close waits until the initialization finishes.
        assert not closing.done()
        discovery.proceed.set()
        with pytest.raises(ArcusConnectionError, match="no cache nodes"):
            first.result(timeout=1)
        closing.result(timeout=1)

    # And: It stops the discovery the initialization started.
    assert discovery.stopped
    with pytest.raises(ArcusError, match="client is closed"):
        cluster.execute(b"k", ping)


def test_change_after_close_registers_nothing(
    connect: MockType,
    make_cluster: MakeCluster,
) -> None:
    # Given: A closed cluster.
    discovery = FakeDiscovery([NODE_A])
    cluster, _ = make_cluster(discovery)
    cluster.execute(b"k", ping)
    cluster.close()

    # When: A late watch callback delivers a change.
    discovery.change([NODE_A, NODE_B])

    # Then: No pool is created again.
    assert cluster._routing is None
    assert [call.args for call in connect.call_args_list] == [(NODE_A,)]


def test_routing_published_after_close_is_not_used(
    connect: MockType,
    make_cluster: MakeCluster,
) -> None:
    # Given: A late watch published routing after the cluster was closed.
    cluster, _ = make_cluster(FakeDiscovery([NODE_A]))
    cluster.execute(b"k", ping)
    cluster.close()
    cluster._routing = Routing().with_groups(
        cache_list_of([NODE_B]), cluster._create_pool
    )

    # When / Then: Requests are rejected without connecting.
    with pytest.raises(ArcusError, match="client is closed"):
        cluster.execute(b"k", ping)
    assert [call.args for call in connect.call_args_list] == [(NODE_A,)]


def simulate_fork(mocker: MockerFixture) -> None:
    """Make os.getpid() report another process, as it does in a forked child."""
    mocker.patch("os.getpid", return_value=os.getpid() + 1)


def test_cluster_unused_before_fork_initializes_in_child(
    mocker: MockerFixture,
    connect: MockType,
    make_cluster: MakeCluster,
) -> None:
    # Given: A cluster that was never used before fork.
    cluster, create_discovery = make_cluster(FakeDiscovery([NODE_A]))
    simulate_fork(mocker)

    # When: The child runs a request.
    result = cluster.execute(b"k", ping)

    # Then: The child initializes the cluster for itself.
    assert result == b"PONG"
    create_discovery.assert_called_once()
    assert [call.args for call in connect.call_args_list] == [(NODE_A,)]


def test_cluster_used_before_fork_reinitializes_in_child(
    mocker: MockerFixture,
    connect: MockType,
    opened: list[SyncConnection],
    make_cluster: MakeCluster,
) -> None:
    # Given: A cluster used before fork, with its lock held by a thread
    # that a real fork would not copy into the child.
    parent_discovery = FakeDiscovery([NODE_A])
    cluster, create_discovery = make_cluster(parent_discovery, FakeDiscovery([NODE_A]))
    cluster.execute(b"k", ping)
    parent_sock = opened[0]._socket
    assert isinstance(parent_sock, Mock)

    held = threading.Event()
    release = threading.Event()
    parent_lock = cluster._init_lock

    def hold_lock() -> None:
        with parent_lock:
            held.set()
            release.wait()

    holder = threading.Thread(target=hold_lock)
    holder.start()
    assert held.wait(timeout=1)
    simulate_fork(mocker)

    try:
        # When: The child runs a request.
        result = cluster.execute(b"k", ping)
    finally:
        release.set()
        holder.join()

    # Then: The child starts its own discovery and connection,
    # and leaves the parent's alone.
    assert result == b"PONG"
    assert create_discovery.call_count == 2
    assert [call.args for call in connect.call_args_list] == [(NODE_A,), (NODE_A,)]
    parent_sock.shutdown.assert_not_called()
    parent_sock.close.assert_not_called()
    assert not parent_discovery.stopped


def test_concurrent_requests_in_child_reset_once(
    mocker: MockerFixture,
    make_cluster: MakeCluster,
) -> None:
    # Given: A cluster used before fork.
    cluster, create_discovery = make_cluster(
        FakeDiscovery([NODE_A]), FakeDiscovery([NODE_A])
    )
    cluster.execute(b"k", ping)
    simulate_fork(mocker)

    # When: Several threads of the child run their first requests together.
    with ThreadPoolExecutor(4) as executor:
        results = list(executor.map(lambda _: cluster.execute(b"k", ping), range(4)))

    # Then: The child initializes only once.
    assert results == [b"PONG"] * 4
    assert create_discovery.call_count == 2


def test_close_in_child_leaves_parent_resources(
    mocker: MockerFixture,
    opened: list[SyncConnection],
    make_cluster: MakeCluster,
) -> None:
    # Given: A cluster used before fork, with its lock held by a thread
    # that a real fork would not copy into the child.
    discovery = FakeDiscovery([NODE_A])
    cluster, _ = make_cluster(discovery)
    cluster.execute(b"k", ping)
    sock = opened[0]._socket
    assert isinstance(sock, Mock)

    held = threading.Event()
    release = threading.Event()

    def hold_lock() -> None:
        with cluster._init_lock:
            held.set()
            release.wait()

    holder = threading.Thread(target=hold_lock)
    holder.start()
    assert held.wait(timeout=1)
    simulate_fork(mocker)

    try:
        # When: The child closes the client.
        cluster.close()
    finally:
        release.set()
        holder.join()

    # Then: It returns without the lock and leaves the parent's resources alone.
    sock.shutdown.assert_not_called()
    sock.close.assert_not_called()
    assert not discovery.stopped
    with pytest.raises(ArcusError, match="client is closed"):
        cluster.execute(b"k", ping)


def test_cluster_unused_before_fork_ignores_lock_held_in_parent(
    mocker: MockerFixture,
    make_cluster: MakeCluster,
) -> None:
    # Given: A cluster never used before fork, with its lock held by a thread
    # that a real fork would not copy into the child.
    cluster, create_discovery = make_cluster(FakeDiscovery([NODE_A]))
    held = threading.Event()
    release = threading.Event()
    parent_lock = cluster._init_lock

    def hold_lock() -> None:
        with parent_lock:
            held.set()
            release.wait()

    holder = threading.Thread(target=hold_lock)
    holder.start()
    assert held.wait(timeout=1)
    simulate_fork(mocker)

    try:
        # When: The child runs a request.
        result = cluster.execute(b"k", ping)
    finally:
        release.set()
        holder.join()

    # Then: The child initializes the cluster with its own lock.
    assert result == b"PONG"
    create_discovery.assert_called_once()


def write() -> Exchange[bytes]:
    """Like a write command: any reply but PONG goes to raise_unexpected."""
    yield Write(b"write\r\n")
    line = yield ReadLine()
    if line != b"PONG":
        raise_unexpected(line)
    return line


def one_group() -> CacheList:
    return CacheList({"g0": Group("g0", NODE_A, (NODE_B,))})


def two_groups() -> CacheList:
    return CacheList(
        {"g0": Group("g0", NODE_A, (NODE_B,)), "g1": Group("g1", NODE_C, (NODE_D,))}
    )


@pytest.mark.parametrize(
    "reply",
    [
        pytest.param(f"REPL_SLAVE {NODE_B}", id="repl-slave"),
        pytest.param(f"SWITCHOVER {NODE_B}", id="switchover"),
        pytest.param("SWITCHOVER", id="switchover-without-address"),
    ],
)
def test_switchover_reply_is_followed_to_the_slave(
    connect: MockType,
    make_cluster: MakeCluster,
    opened: list[SyncConnection],
    replies: dict[str, Callable[[], bytes]],
    reply: str,
) -> None:
    # Given: A group whose master has handed over to its slave.
    replies[NODE_A] = lambda: f"{reply}\r\n".encode()
    cluster, _ = make_cluster(FakeDiscovery(one_group()))

    # When: A request goes to the old master.
    result = cluster.execute(b"k", write)

    # Then: It is sent once more to the slave, and the old connection is dropped.
    assert result == b"PONG"
    assert [call.args for call in connect.call_args_list] == [(NODE_A,), (NODE_B,)]
    assert opened[0].broken


def test_unknown_new_master_fails(
    connect: MockType,
    make_cluster: MakeCluster,
    replies: dict[str, Callable[[], bytes]],
) -> None:
    # Given: A master that names a node outside its group.
    replies[NODE_A] = lambda: f"REPL_SLAVE {NODE_C}\r\n".encode()
    cluster, _ = make_cluster(FakeDiscovery(one_group()))

    # When / Then: The request fails without being sent again, as in Java.
    with pytest.raises(ArcusConnectionError, match="Cannot follow the redirect"):
        cluster.execute(b"k", write)
    assert [call.args for call in connect.call_args_list] == [(NODE_A,)]


def test_second_redirect_fails(
    connect: MockType,
    make_cluster: MakeCluster,
    replies: dict[str, Callable[[], bytes]],
) -> None:
    # Given: A new master that also replies the master changed.
    replies[NODE_A] = lambda: f"REPL_SLAVE {NODE_B}\r\n".encode()
    replies[NODE_B] = lambda: f"REPL_SLAVE {NODE_A}\r\n".encode()
    cluster, _ = make_cluster(FakeDiscovery(one_group()))

    # When / Then: The request is sent again only once.
    with pytest.raises(ArcusConnectionError, match="second redirect"):
        cluster.execute(b"k", write)
    assert [call.args for call in connect.call_args_list] == [(NODE_A,), (NODE_B,)]


def test_execute_all_runs_on_masters_and_follows_a_switchover(
    connect: MockType,
    make_cluster: MakeCluster,
    replies: dict[str, Callable[[], bytes]],
) -> None:
    # Given: Two groups, and g0's master has handed over to its slave.
    replies[NODE_A] = lambda: f"REPL_SLAVE {NODE_B}\r\n".encode()
    cluster, _ = make_cluster(FakeDiscovery(two_groups()))

    # When: An exchange is run on every node.
    results = cluster.execute_all(write)

    # Then: g0 runs on its new master, g1 on its master, and g1's slave not at all.
    assert results == [b"PONG", b"PONG"]
    assert [call.args for call in connect.call_args_list] == [
        (NODE_A,),
        (NODE_B,),
        (NODE_C,),
    ]


def test_new_master_removed_before_the_retry_fails(
    connect: MockType,
    make_cluster: MakeCluster,
    replies: dict[str, Callable[[], bytes]],
) -> None:
    # Given: The slave leaves the cache list while the old master answers.
    discovery = FakeDiscovery(one_group())

    def slave_leaves() -> bytes:
        discovery.change(CacheList({"g0": Group("g0", NODE_A)}))
        return f"REPL_SLAVE {NODE_B}\r\n".encode()

    replies[NODE_A] = slave_leaves
    cluster, _ = make_cluster(discovery)

    # When / Then: The retry finds the slave's pool closed.
    with pytest.raises(ArcusConnectionError, match="removed"):
        cluster.execute(b"k", write)
    assert [call.args for call in connect.call_args_list] == [(NODE_A,)]


def test_close_before_the_retry_fails_as_closed(
    connect: MockType,
    make_cluster: MakeCluster,
    replies: dict[str, Callable[[], bytes]],
) -> None:
    # Given: The client is closed while the old master answers.
    cluster, _ = make_cluster(FakeDiscovery(one_group()))

    def client_closes() -> bytes:
        cluster.close()
        return f"REPL_SLAVE {NODE_B}\r\n".encode()

    replies[NODE_A] = client_closes

    # When / Then: The retry is not sent, and the error says the client is closed.
    with pytest.raises(ArcusError, match="client is closed"):
        cluster.execute(b"k", write)
    assert [call.args for call in connect.call_args_list] == [(NODE_A,)]
