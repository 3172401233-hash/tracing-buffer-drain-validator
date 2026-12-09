"""In-memory downstream transport used by deterministic scenarios."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

from .models import TraceBatch


class TransportError(RuntimeError):
    pass


@dataclass(frozen=True)
class SubmissionReceipt:
    batch_id: str
    accepted: bool
    duplicate: bool
    committed_keys: Tuple[Tuple[str, str], ...]
    wire_bytes: int


class InMemoryDownstream:
    """Idempotent fake downstream with optional one-shot connection failures."""

    def __init__(self, fail_first_attempt_for: Optional[Set[str]] = None) -> None:
        self.fail_first_attempt_for = set(fail_first_attempt_for or set())
        self.attempts: Dict[str, int] = {}
        self.accepted_batches: Dict[str, TraceBatch] = {}
        self.committed_span_keys: Set[Tuple[str, str]] = set()
        self.submission_log: List[Dict[str, object]] = []
        self.duplicate_wire_submissions = 0
        self.total_wire_bytes = 0
        self.submit_latency_ns: List[int] = []

    @staticmethod
    def encode_batch(batch: TraceBatch) -> bytes:
        payload = {
            "batch_id": batch.batch_id,
            "trace_id": batch.trace_id,
            "generation": batch.generation,
            "policy_version": batch.policy_version,
            "spans": [span.to_dict() for span in batch.spans],
        }
        return json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")

    def submit(self, batch: TraceBatch, now_ms: float = 0.0) -> SubmissionReceipt:
        started = time.perf_counter_ns()
        attempt = self.attempts.get(batch.batch_id, 0) + 1
        self.attempts[batch.batch_id] = attempt
        wire = self.encode_batch(batch)
        self.total_wire_bytes += len(wire)

        if batch.batch_id in self.accepted_batches:
            self.duplicate_wire_submissions += 1
            self.submit_latency_ns.append(time.perf_counter_ns() - started)
            return SubmissionReceipt(
                batch.batch_id,
                accepted=True,
                duplicate=True,
                committed_keys=tuple(batch.span_keys),
                wire_bytes=len(wire),
            )

        if batch.batch_id in self.fail_first_attempt_for and attempt == 1:
            self.submission_log.append(
                {"batch_id": batch.batch_id, "attempt": attempt, "at_ms": now_ms, "outcome": "error"}
            )
            raise TransportError("simulated connection reset for {}".format(batch.batch_id))

        self.accepted_batches[batch.batch_id] = batch
        new_keys: List[Tuple[str, str]] = []
        for key in batch.span_keys:
            if key not in self.committed_span_keys:
                self.committed_span_keys.add(key)
                new_keys.append(key)
        self.submission_log.append(
            {
                "batch_id": batch.batch_id,
                "attempt": attempt,
                "at_ms": now_ms,
                "outcome": "accepted",
                "span_count": len(batch.spans),
            }
        )
        self.submit_latency_ns.append(time.perf_counter_ns() - started)
        return SubmissionReceipt(
            batch.batch_id,
            accepted=True,
            duplicate=False,
            committed_keys=tuple(new_keys),
            wire_bytes=len(wire),
        )
