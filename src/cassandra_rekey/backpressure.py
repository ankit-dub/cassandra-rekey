"""Backpressure monitor — throttles rekey workers when Cassandra read latency spikes.

Strategy: an EWMA over recent read durations, sampled by the executor itself.
The monitor exposes a ``permits()`` count that the executor uses to size its
semaphore each tick. The math is intentionally simple — production deployments
should swap in driver-level metrics (e.g. ``cassandra.metrics.Metrics``) or a
sidecar that scrapes ``nodetool tpstats``.
"""

import asyncio
import logging
from dataclasses import dataclass, field

log = logging.getLogger(__name__)


@dataclass
class BackpressureMonitor:
    """Tracks observed read latency and converts that into a worker permit budget.

    The permit count clamps in ``[min_permits, max_permits]``. When the EWMA
    crosses ``threshold_ms`` the budget halves; when it falls below half the
    threshold the budget steps back up. Hysteresis prevents oscillation.
    """

    max_permits: int
    threshold_ms: float
    min_permits: int = 1
    ewma_alpha: float = 0.2
    _ewma_ms: float = field(default=0.0, init=False)
    _samples: int = field(default=0, init=False)
    _current_permits: int = field(default=0, init=False)
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock, init=False)

    def __post_init__(self) -> None:
        if self.max_permits < 1:
            raise ValueError("max_permits must be >= 1")
        if self.min_permits < 1 or self.min_permits > self.max_permits:
            raise ValueError("min_permits must be in [1, max_permits]")
        self._current_permits = self.max_permits

    def record(self, latency_ms: float) -> None:
        """Record a single read latency observation."""
        if self._samples == 0:
            self._ewma_ms = latency_ms
        else:
            self._ewma_ms = self.ewma_alpha * latency_ms + (1 - self.ewma_alpha) * self._ewma_ms
        self._samples += 1
        self._recompute_permits()

    @property
    def latency_ms(self) -> float:
        return self._ewma_ms

    def permits(self) -> int:
        return self._current_permits

    def _recompute_permits(self) -> None:
        if self._ewma_ms >= self.threshold_ms:
            new = max(self.min_permits, self._current_permits // 2)
        elif self._ewma_ms <= self.threshold_ms / 2:
            new = min(self.max_permits, self._current_permits + 1)
        else:
            new = self._current_permits
        if new != self._current_permits:
            log.info(
                "backpressure: permits %d -> %d (ewma=%.1fms threshold=%.1fms)",
                self._current_permits,
                new,
                self._ewma_ms,
                self.threshold_ms,
            )
        self._current_permits = new
