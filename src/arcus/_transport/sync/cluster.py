import copy
import os
from collections.abc import Callable
from threading import Lock
from typing import TypeVar

from arcus._cluster.discovery import ArcusDiscovery
from arcus._cluster.group import CacheList, Group
from arcus._cluster.routing import Routing
from arcus._config import ClientConfig
from arcus._protocol.request import Exchange
from arcus._protocol.status import Redirected
from arcus._transport.sync.connection import SyncConnection
from arcus._transport.sync.pool import SyncConnectionPool
from arcus.exceptions import (
    ArcusConnectionError,
    ArcusError,
    ArcusErrorGroup,
    ArcusOperationTimeoutError,
)

T = TypeVar("T")


class SyncCluster:
    """Discover cache nodes and run each exchange on the node owning its key."""

    def __init__(self, config: ClientConfig) -> None:
        self._config = config

        # Process that owns the state below; see _reset_after_fork().
        self._pid = os.getpid()
        self._fork_lock = Lock()

        # Lets one thread initialize at a time; close() waits for it too.
        self._init_lock = Lock()
        self._init_error: Exception | None = None
        self._discovery: ArcusDiscovery | None = None

        # Replaced as a whole by the watch; requests read it without a lock.
        self._routing: Routing[SyncConnectionPool] | None = None
        self._closed = False

    def execute(self, key: bytes, create_exchange: Callable[[], Exchange[T]]) -> T:
        """Run a new exchange on a connection to the node that owns the key."""
        routing = self._current_routing()
        group = routing.group_for(key)
        return self._run_following_redirect(routing, group, create_exchange)

    def master_address(self, key: bytes) -> str:
        """Return the address of the master of the group that owns the key."""
        return self._current_routing().group_for(key).master

    def execute_all(self, create_exchange: Callable[[], Exchange[T]]) -> list[T]:
        """
        Run a new exchange on the master of every group, one at a time.

        A failing node does not stop the run. Once every node has run,
        the errors are raised together, each noted with its node.
        """
        routing = self._current_routing()
        groups = routing.master_groups()
        if not groups:
            raise ArcusConnectionError("no cache nodes available")

        results: list[T] = []
        errors: list[ArcusError] = []
        for group in groups:
            try:
                results.append(
                    self._run_following_redirect(routing, group, create_exchange)
                )
            except ArcusError as error:
                error.add_note(f"Cache node: {group.master}")
                errors.append(error)

        if errors:
            raise ArcusErrorGroup(
                f"Failed on {len(errors)} of {len(groups)} cache nodes", errors
            )
        return results

    def _current_routing(self) -> Routing[SyncConnectionPool]:
        """Return the routing for a new request, initializing if needed."""
        if self._is_forked():
            self._reset_after_fork()
        routing = self._routing
        # Checked after reading routing, so a routing that a late watch
        # published after close() is never used.
        self._raise_if_closed()
        if routing is None:
            routing = self._initialize()
        return routing

    def _run_following_redirect(
        self,
        routing: Routing[SyncConnectionPool],
        group: Group,
        create_exchange: Callable[[], Exchange[T]],
    ) -> T:
        """
        Run a new exchange on the group's master, and follow one redirect if needed.

        A node that redirects did not process the request,
        so sending it again is safe.
        """
        try:
            return self._run(routing.pools[group.master], create_exchange)
        except Redirected as redirect:
            target = routing.redirect(group, redirect.address)
            if target is None:
                raise ArcusConnectionError(
                    f"Cannot follow the redirect from {group.master}"
                ) from redirect

        try:
            return self._run(target, create_exchange)
        except Redirected as redirect:
            raise ArcusConnectionError(
                f"Cannot follow the second redirect from {group.master}"
            ) from redirect

    def _run(
        self,
        pool: SyncConnectionPool,
        create_exchange: Callable[[], Exchange[T]],
    ) -> T:
        """Run a new exchange on a connection from the pool."""
        connection = pool.acquire()
        try:
            return connection.execute(create_exchange())
        except (ArcusConnectionError, ArcusOperationTimeoutError) as error:
            if self._closed:
                raise ArcusError("client is closed") from error
            raise
        finally:
            pool.release(connection)

    def close(self) -> None:
        """Reject new requests, abort running ones and stop discovery."""
        if self._is_forked():
            # The parent still uses these sockets and the ZooKeeper session,
            # so drop them without shutdown or stop.
            self._closed = True
            self._discovery = None
            self._routing = None
            return

        # Waits for an initialization in progress.
        with self._init_lock:
            if self._closed:
                return
            self._closed = True
            discovery, routing = self._discovery, self._routing
            self._discovery = None
            self._routing = None

        if routing is not None:
            reason = ArcusError("client is closed")
            for pool in routing.pools.values():
                pool.close(reason, abort_in_use=True)

        if discovery is not None:
            discovery.stop()

    def _initialize(self) -> Routing[SyncConnectionPool]:
        """Return the routing, starting discovery if no thread has yet."""
        # Read before waiting for the lock,
        # so a failure while waiting can be told apart.
        error_before_lock = self._init_error
        with self._init_lock:
            self._raise_if_closed()
            if self._routing is not None:
                return self._routing

            failure = self._failure_while_waiting(error_before_lock)
            if failure is not None:
                raise copy.copy(failure) from failure

            try:
                routing = self._start_discovery_locked()
            except Exception as caught:
                self._init_error = caught
                raise
            else:
                self._init_error = None
                return routing

    def _failure_while_waiting(
        self, error_before_lock: Exception | None
    ) -> Exception | None:
        """Return a failure recorded after error_before_lock, while holding lock."""
        error = self._init_error
        return error if error is not error_before_lock else None

    def _start_discovery_locked(self) -> Routing[SyncConnectionPool]:
        """Start discovery and return the routing of its initial node list."""
        discovery = ArcusDiscovery(
            zk_hosts=self._config.zk_hosts,
            service_code=self._config.service_code,
            timeout=self._config.zk_timeout,
        )
        # start() cleans up its own ZooKeeper client when it fails.
        discovery.start(self._on_nodes_changed)

        # The watch has passed the first list to _on_nodes_changed by now,
        # unless the list could not be loaded.
        routing = self._routing
        if routing is None:
            discovery.stop()
            raise ArcusConnectionError(
                f"Failed to load the cache list of {self._config.service_code}"
            )
        self._discovery = discovery
        return routing

    def _on_nodes_changed(self, cache_list: CacheList) -> None:
        """
        Publish routing for the cache list and close the pools of removed nodes.

        Only the ZooKeeper watch calls this, one call at a time.
        """
        if self._closed:
            return

        current = self._routing or Routing()
        routing = current.with_groups(cache_list, self._create_pool)
        self._routing = routing

        for pool in current.pools_missing_from(routing):
            # A node that left the cache list may not answer, so requests
            # still waiting on it fail at once instead of at their timeout.
            pool.close(
                ArcusConnectionError(f"Cache node removed: {pool.address}"),
                abort_in_use=True,
            )

    def _create_pool(self, address: str) -> SyncConnectionPool:
        return SyncConnectionPool(
            address,
            max_size=self._config.max_connections_per_node,
            pool_timeout=self._config.pool_timeout,
            connect=self._open_connection,
        )

    def _open_connection(self, address: str) -> SyncConnection:
        return SyncConnection.open(
            address,
            connection_timeout=self._config.connect_timeout,
            socket_timeout=self._config.socket_timeout,
        )

    def _reset_after_fork(self) -> None:
        """
        Drop the parent's discovery and connections without closing them.

        The parent still uses its ZooKeeper session and sockets, and a lock
        held by a thread lost in fork never unlocks, so nothing here touches
        the old state. The next request initializes the cluster again.
        """
        if not self._fork_lock.acquire(timeout=5):
            raise ArcusError("Timed out resetting the client after fork")
        try:
            if not self._is_forked():
                return
            self._init_lock = Lock()
            self._discovery = None
            self._routing = None
            self._init_error = None
            # Last, so that other threads still wait for the lock until now.
            self._pid = os.getpid()
        finally:
            self._fork_lock.release()

    def _is_forked(self) -> bool:
        """Read without the lock: a thread lost in fork may still hold it."""
        return self._pid != os.getpid()

    def _raise_if_closed(self) -> None:
        """Raise if close() was called."""
        if self._closed:
            raise ArcusError("client is closed")
