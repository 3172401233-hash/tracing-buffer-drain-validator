"""Domain objects used by the trace drain simulator and validator."""

from __future__ import annotations

import json
import sys
from functools import cached_property
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

GEN_OLD = "agent-generation-old"
GEN_NEW = "agent-generation-new"


class SpanStatus:
    OK = "OK"
    ERROR = "ERROR"


class BatchStatus:
    READY = "ready"
    IN_FLIGHT = "in_flight"
    ACKED = "acked"
    RETRY_WAIT = "retry_wait"


@dataclass(frozen=True)
class Span:
    """One trace span.

    ``generation`` identifies the rolling-update agent generation that owns
    this observation.  A committed trace is never allowed to mix generations.
    """

    trace_id: str
    span_id: str
    parent_span_id: Optional[str]
    generation: str
    name: str = ""
    status: str = SpanStatus.OK
    started_ms: float = 0.0
    ended_ms: float = 0.0
    process_id: str = ""
    attributes: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.trace_id:
            raise ValueError("trace_id is required")
        if not self.span_id:
            raise ValueError("span_id is required")
        if not self.generation:
            raise ValueError("generation is required")
        if self.status.upper() not in (SpanStatus.OK, SpanStatus.ERROR):
            raise ValueError("unsupported span status: {!r}".format(self.status))

    @property
    def key(self) -> Tuple[str, str]:
        return (self.trace_id, self.span_id)

    @property
    def is_root(self) -> bool:
        return self.parent_span_id is None or self.parent_span_id == ""

    @property
    def has_error(self) -> bool:
        return self.status.upper() == SpanStatus.ERROR

    @cached_property
    def encoded_size(self) -> int:
        """Conservative retained-memory estimate in bytes."""
        payload = {
            "trace_id": self.trace_id,
            "span_id": self.span_id,
            "parent_span_id": self.parent_span_id,
            "generation": self.generation,
            "name": self.name,
            "status": self.status,
            "started_ms": self.started_ms,
            "ended_ms": self.ended_ms,
            "process_id": self.process_id,
            "attributes": self.attributes,
        }
        encoded = json.dumps(
            payload, sort_keys=True, separators=(",", ":"), default=str
        ).encode("utf-8")
        return sys.getsizeof(encoded) + 192

    def to_dict(self) -> Dict[str, Any]:
        return {
            "trace_id": self.trace_id,
            "span_id": self.span_id,
            "parent_span_id": self.parent_span_id,
            "generation": self.generation,
            "name": self.name,
            "status": self.status,
            "started_ms": self.started_ms,
            "ended_ms": self.ended_ms,
            "process_id": self.process_id,
            "attributes": dict(self.attributes),
        }


@dataclass
class TraceBatch:
    """An atomic, trace-scoped commit batch."""

    batch_id: str
    trace_id: str
    spans: List[Span]
    policy_version: int
    generation: str
    created_ms: float
    attempt: int = 0
    status: str = BatchStatus.READY
    dispatch_seq: int = 0
    dispatch_count: int = 0
    dispatched_at: Optional[float] = None
    acked_at: Optional[float] = None
    retry_at: float = 0.0
    last_error: Optional[str] = None

    @property
    def span_keys(self) -> List[Tuple[str, str]]:
        return [span.key for span in self.spans]

    def memory_bytes(self) -> int:
        return sum(span.encoded_size for span in self.spans) + 512


@dataclass(frozen=True)
class AckEvent:
    batch_id: str
    at_ms: float
    accepted: bool = True
    error: Optional[str] = None


@dataclass(frozen=True)
class ReplayRequest:
    batch_id: str
    at_ms: float
    source_generation: str


@dataclass(frozen=True)
class DispatchRecord:
    batch_id: str
    trace_id: str
    at_ms: float
    attempt: int
    dispatch_seq: int
    outcome: str
    span_count: int
    error: Optional[str] = None


@dataclass(frozen=True)
class AckRecord:
    batch_id: str
    trace_id: str
    at_ms: float
    dispatch_seq: int
    span_keys: Tuple[Tuple[str, str], ...]
    generation: str
    policy_version: int

    def memory_bytes(self) -> int:
        key_bytes = sum(len(trace_id) + len(span_id) + 64 for trace_id, span_id in self.span_keys)
        return key_bytes + len(self.batch_id) + len(self.trace_id) + 256


@dataclass
class TraceCommittedReport:
    trace_id: str
    batch_id: str
    generation: str
    pinned_policy_version: int
    decision_reason: str
    has_error: bool
    span_ids: List[str]
    parent_span_ids: List[Optional[str]]
    root_span_ids: List[str]
    committed_at_ms: float

    def to_dict(self) -> Dict[str, Any]:
        return {
            "trace_id": self.trace_id,
            "batch_id": self.batch_id,
            "generation": self.generation,
            "pinned_policy_version": self.pinned_policy_version,
            "decision_reason": self.decision_reason,
            "has_error": self.has_error,
            "span_ids": list(self.span_ids),
            "parent_span_ids": list(self.parent_span_ids),
            "root_span_ids": list(self.root_span_ids),
            "committed_at_ms": self.committed_at_ms,
        }


@dataclass
class DiscardedTraceReport:
    trace_id: str
    reason: str
    span_count: int
    generation: Optional[str]
    policy_version: Optional[int]
    at_ms: float

    def to_dict(self) -> Dict[str, Any]:
        return {
            "trace_id": self.trace_id,
            "reason": self.reason,
            "span_count": self.span_count,
            "generation": self.generation,
            "policy_version": self.policy_version,
            "at_ms": self.at_ms,
        }


@dataclass
class DrainReport:
    scenario: str
    started_ms: float
    finished_ms: float
    deadline_ms: float
    drain_elapsed_ms: float
    deadline_met: bool
    spans_ingested: int
    unique_span_events: int
    duplicate_span_events: int
    cross_generation_rejected: int
    traces_seen: int
    traces_committed: List[TraceCommittedReport] = field(default_factory=list)
    traces_discarded: List[DiscardedTraceReport] = field(default_factory=list)
    batches_created: int = 0
    dispatch_records: List[DispatchRecord] = field(default_factory=list)
    ack_events: int = 0
    out_of_order_acks: int = 0
    replay_blocked_acked: int = 0
    replay_blocked_in_flight: int = 0
    replay_unknown: int = 0
    transient_submit_failures: int = 0
    retry_dispatches: int = 0
    memory_peak_bytes: int = 0
    memory_limit_bytes: int = 0
    memory_within_budget: bool = True
    queue_limits_respected: bool = True
    ingest_p99_ns: int = 0
    p99_extra_latency_ms: float = 0.0
    latency_target_met: bool = True
    baseline_throughput_spans_per_s: float = 0.0
    coordinated_throughput_spans_per_s: float = 0.0
    throughput_ratio: float = 1.0
    throughput_target_met: bool = True
    validation_passed: bool = False
    validation_issues: List[str] = field(default_factory=list)

    @property
    def committed_span_keys(self) -> List[Tuple[str, str]]:
        keys: List[Tuple[str, str]] = []
        for trace in self.traces_committed:
            for span_id in trace.span_ids:
                keys.append((trace.trace_id, span_id))
        return keys

    def to_dict(self) -> Dict[str, Any]:
        return {
            "scenario": self.scenario,
            "started_ms": self.started_ms,
            "finished_ms": self.finished_ms,
            "deadline_ms": self.deadline_ms,
            "drain_elapsed_ms": self.drain_elapsed_ms,
            "deadline_met": self.deadline_met,
            "spans_ingested": self.spans_ingested,
            "unique_span_events": self.unique_span_events,
            "duplicate_span_events": self.duplicate_span_events,
            "cross_generation_rejected": self.cross_generation_rejected,
            "traces_seen": self.traces_seen,
            "traces_committed": [item.to_dict() for item in self.traces_committed],
            "traces_discarded": [item.to_dict() for item in self.traces_discarded],
            "batches_created": self.batches_created,
            "dispatch_records": [
                {
                    "batch_id": item.batch_id,
                    "trace_id": item.trace_id,
                    "at_ms": item.at_ms,
                    "attempt": item.attempt,
                    "dispatch_seq": item.dispatch_seq,
                    "outcome": item.outcome,
                    "span_count": item.span_count,
                    "error": item.error,
                }
                for item in self.dispatch_records
            ],
            "ack_events": self.ack_events,
            "out_of_order_acks": self.out_of_order_acks,
            "replay_blocked_acked": self.replay_blocked_acked,
            "replay_blocked_in_flight": self.replay_blocked_in_flight,
            "replay_unknown": self.replay_unknown,
            "transient_submit_failures": self.transient_submit_failures,
            "retry_dispatches": self.retry_dispatches,
            "memory_peak_bytes": self.memory_peak_bytes,
            "memory_limit_bytes": self.memory_limit_bytes,
            "memory_within_budget": self.memory_within_budget,
            "queue_limits_respected": self.queue_limits_respected,
            "ingest_p99_ns": self.ingest_p99_ns,
            "p99_extra_latency_ms": self.p99_extra_latency_ms,
            "latency_target_met": self.latency_target_met,
            "baseline_throughput_spans_per_s": self.baseline_throughput_spans_per_s,
            "coordinated_throughput_spans_per_s": self.coordinated_throughput_spans_per_s,
            "throughput_ratio": self.throughput_ratio,
            "throughput_target_met": self.throughput_target_met,
            "validation_passed": self.validation_passed,
            "validation_issues": list(self.validation_issues),
        }


@dataclass
class MemoryBudget:
    """Fixed bounds for the buffer, ACK ledger and retry queue."""

    max_bytes: int = 32 * 1024 * 1024
    max_assembly_spans: int = 100_000
    max_ack_records: int = 100_000
    max_retry_batches: int = 10_000
    max_ready_batches: int = 10_000

    def __post_init__(self) -> None:
        if self.max_bytes <= 0:
            raise ValueError("max_bytes must be positive")
        for name in (
            "max_assembly_spans",
            "max_ack_records",
            "max_retry_batches",
            "max_ready_batches",
        ):
            if getattr(self, name) <= 0:
                raise ValueError("{} must be positive".format(name))


class BudgetExceeded(RuntimeError):
    """Raised when admission would cross a fixed memory/queue budget."""
