"""Shared fixtures for integration tests against a real Cassandra container."""

from __future__ import annotations

import socket
import time
from collections.abc import Iterator

import pytest
from cassandra.cluster import Cluster

try:
    from testcontainers.cassandra import CassandraContainer  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover - testcontainers extra not installed
    CassandraContainer = None  # type: ignore[assignment, misc]


def _docker_available() -> bool:
    try:
        with socket.create_connection(("127.0.0.1", 2375), timeout=0.2):
            return True
    except OSError:
        pass
    import os
    return os.path.exists("/var/run/docker.sock")


pytestmark = pytest.mark.integration


@pytest.fixture(scope="session")
def cassandra_container() -> Iterator[tuple[str, int]]:
    if CassandraContainer is None:
        pytest.skip("testcontainers[cassandra] not installed")
    if not _docker_available():
        pytest.skip("Docker not available on this runner")

    container = CassandraContainer("cassandra:4.1")
    container.start()
    try:
        host = container.get_container_host_ip()
        port = int(container.get_exposed_port(9042))
        # Cassandra needs a moment to accept driver connections after docker reports ready.
        deadline = time.time() + 60
        while time.time() < deadline:
            try:
                c = Cluster([host], port=port)
                s = c.connect()
                s.execute("SELECT release_version FROM system.local")
                c.shutdown()
                break
            except Exception:
                time.sleep(1)
        else:
            raise RuntimeError("Cassandra container never became ready")
        yield host, port
    finally:
        container.stop()


@pytest.fixture(scope="session")
def cluster(cassandra_container: tuple[str, int]) -> Iterator[Cluster]:
    host, port = cassandra_container
    c = Cluster([host], port=port)
    yield c
    c.shutdown()


@pytest.fixture()
def session(cluster: Cluster):
    s = cluster.connect()
    yield s
    s.shutdown()
