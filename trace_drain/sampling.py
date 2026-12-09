"""Sticky, trace-level sampling policy management.

A trace pins the policy version that was current when its first span arrived.
A later strategy switch therefore affects only traces that have not started,
never a chain already in flight.  Final selection is made after the complete
parent/child graph is available.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Dict, Optional

from .models import SpanStatus


@dataclass(frozen=True)
class SamplingPolicy:
    version: int
    name: str
    sample_rate: float = 0.0
    select_errors: bool = True
    seed: str = "trace-drain"

    def __post_init__(self) -> None:
        if self.version <= 0:
            raise ValueError("policy version must be positive")
        if not 0.0 <= self.sample_rate <= 1.0:
            raise ValueError("sample_rate must be in [0, 1]")

    def deterministic_bucket(self, trace_id: str) -> float:
        material = "{}:{}:{}".format(self.seed, self.version, trace_id).encode("utf-8")
        digest = hashlib.sha256(material).digest()
        return int.from_bytes(digest[:8], "big") / float(1 << 64)

    def select(self, trace_id: str, has_error: bool):
        """Return ``(selected, reason)`` for a finalized trace."""
        if has_error and self.select_errors:
            return True, "error-tail-sampled"
        if self.sample_rate <= 0.0:
            return False, "policy-rate-zero"
        if self.sample_rate >= 1.0:
            return True, "policy-full-rate"
        if self.deterministic_bucket(trace_id) < self.sample_rate:
            return True, "deterministic-sample"
        return False, "deterministic-unsample"


@dataclass(frozen=True)
class TraceSamplingDecision:
    trace_id: str
    selected: bool
    policy_version: int
    reason: str
    has_error: bool


class SamplingManager:
    def __init__(self, initial_policy: SamplingPolicy) -> None:
        self._policies: Dict[int, SamplingPolicy] = {initial_policy.version: initial_policy}
        self.current_version = initial_policy.version
        self._pins: Dict[str, int] = {}

    def switch(self, policy: SamplingPolicy) -> SamplingPolicy:
        self._policies[policy.version] = policy
        self.current_version = policy.version
        return policy

    def pin(self, trace_id: str) -> SamplingPolicy:
        if trace_id not in self._pins:
            self._pins[trace_id] = self.current_version
        return self.policy_for(self._pins[trace_id])

    def pinned_version(self, trace_id: str) -> Optional[int]:
        return self._pins.get(trace_id)

    def policy_for(self, version: int) -> SamplingPolicy:
        if version in self._policies:
            return self._policies[version]
        return self._policies[self.current_version]

    def decide(self, trace_id: str, has_error: bool) -> TraceSamplingDecision:
        version = self._pins.get(trace_id, self.current_version)
        policy = self.policy_for(version)
        selected, reason = policy.select(trace_id, has_error)
        return TraceSamplingDecision(
            trace_id=trace_id,
            selected=selected,
            policy_version=version,
            reason=reason,
            has_error=has_error,
        )
