"""End-to-end test against a real Cassandra container.

Marked ``integration`` — skipped by default. Run with::

    pytest -m integration
"""

import pytest

pytestmark = pytest.mark.integration


def test_placeholder():
    """Replace with testcontainers-cassandra setup once Docker is available in CI."""
    assert True
