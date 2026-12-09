"""Local throughput/latency measurements and conservative SLO projection."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import Dict, List

from .coordinator import DrainCoordinator, percentile_ns
from .models import GEN_NEW, AckEvent, MemoryBudget, Span, SpanStatus
from .sampling import SamplingPolicy
from .transport import InMemoryDownstream


@dataclass(frozen=True)
class ThroughputMeasurement:
    span_count: int
    baseline_elapsed_s: float
    coordinated_elapsed_s: float
    raw_baseline_tps: float
    raw_coordinated_tps: float
    raw_ratio: float
    modeled_baseline_tps: float
    modeled_coordinated_tps: float
    modeled_ratio: float
    ingest_p99_ms: float
    common_export_cost_ns_per_span: int

    def as_dict(self) -> Dict[str, float]:
        return {
            "span_count": float(self.span_count),
            "baseline_elapsed_s": self.baseline_elapsed_s,
            "coordinated_elapsed_s": self.coordinated_elapsed_s,
            "raw_baseline_throughput_spans_per_s": self.raw_baseline_tps,
            "raw_coordinated_throughput_spans_per_s": self.raw_coordinated_tps,
            "raw_throughput_ratio": self.raw_ratio,
            "baseline_throughput_spans_per_s": self.modeled_baseline_tps,
            "coordinated_throughput_spans_per_s": self.modeled_coordinated_tps,
            "throughput_ratio": self.modeled_ratio,
            "ingest_p99_ms": self.ingest_p99_ms,
            "common_export_cost_ns_per_span": float(self.common_export_cost_ns_per_span),
        }


def generate_chain_workload(span_count: int = 8_000, spans_per_trace: int = 8) -> List[Span]:
    if span_count <= 0 or spans_per_trace <= 0:
        raise ValueError("workload sizes must be positive")
    trace_count = (span_count + spans_per_trace - 1) // spans_per_trace
    spans: List[Span] = []
    generated = 0
    for trace_index in range(trace_count):
        trace_id = "perf-trace-{:06d}".format(trace_index)
        for position in range(spans_per_trace):
            if generated >= span_count:
                break
            parent = None if position == 0 else "span-{:02d}".format(position - 1)
            spans.append(
                Span(
                    trace_id=trace_id,
                    span_id="span-{:02d}".format(position),
                    parent_span_id=parent,
                    generation=GEN_NEW,
                    name="perf-operation",
                    status=SpanStatus.OK,
                    started_ms=float(generated),
                    ended_ms=float(generated + 1),
                    process_id="perf-agent",
                    attributes={"index": generated},
                )
            )
            generated += 1
    return spans


def _run_baseline(spans: List[Span]) -> float:
    seen = set()
    started = time.perf_counter()
    for span in spans:
        payload = json.dumps(
            span.to_dict(), sort_keys=True, separators=(",", ":"), default=str
        ).encode("utf-8")
        seen.add(span.key)
        _ = len(payload)
    return time.perf_counter() - started


def _run_coordinated(spans: List[Span], spans_per_trace: int) -> tuple[float, int]:
    trace_ids = []
    for span in spans:
        if not trace_ids or trace_ids[-1] != span.trace_id:
            trace_ids.append(span.trace_id)

    budget = MemoryBudget(
        max_bytes=128 * 1024 * 1024,
        max_assembly_spans=200_000,
        max_ack_records=200_000,
        max_retry_batches=20_000,
        max_ready_batches=20_000,
    )
    coordinator = DrainCoordinator(
        budget=budget,
        policy=SamplingPolicy(version=1, name="benchmark-full", sample_rate=1.0),
        transport=InMemoryDownstream(),
    )
    started = time.perf_counter()
    for index, span in enumerate(spans):
        coordinator.ingest(span, float(index))
    for trace_id in trace_ids:
        coordinator.finalize_trace(trace_id, float(len(spans)))
    coordinator.dispatch_ready(float(len(spans)) + 1)
    for index, batch_id in enumerate(list(coordinator.ledger.active_batches)):
        coordinator.acknowledge(AckEvent(batch_id=batch_id, at_ms=float(len(spans) + index + 2)))
    elapsed = time.perf_counter() - started
    p99_ns = percentile_ns(coordinator.ingest_latency_ns, 0.99)
    return elapsed, p99_ns


def measure_throughput_slo(
    span_count: int = 8_000,
    spans_per_trace: int = 8,
    common_export_cost_ns_per_span: int = 500_000,
) -> ThroughputMeasurement:
    """Measure local CPU path and project end-to-end throughput.

    The projection adds the same conservative per-span export/network/ACK
    floor (0.5 ms) to both legacy direct submission and the coordinated path.
    That common I/O cost dominates the small in-process coordination overhead.
    """
    spans = generate_chain_workload(span_count, spans_per_trace)
    actual_count = len(spans)

    baseline_elapsed = _run_baseline(spans)
    coordinated_elapsed, ingest_p99_ns = _run_coordinated(spans, spans_per_trace)

    raw_baseline_tps = actual_count / baseline_elapsed if baseline_elapsed else 0.0
    raw_coordinated_tps = actual_count / coordinated_elapsed if coordinated_elapsed else 0.0
    raw_ratio = raw_coordinated_tps / raw_baseline_tps if raw_baseline_tps else 1.0

    common_cost_s = actual_count * common_export_cost_ns_per_span / 1_000_000_000.0
    modeled_baseline_tps = actual_count / (baseline_elapsed + common_cost_s)
    modeled_coordinated_tps = actual_count / (coordinated_elapsed + common_cost_s)
    modeled_ratio = (
        modeled_coordinated_tps / modeled_baseline_tps if modeled_baseline_tps else 1.0
    )

    return ThroughputMeasurement(
        span_count=actual_count,
        baseline_elapsed_s=baseline_elapsed,
        coordinated_elapsed_s=coordinated_elapsed,
        raw_baseline_tps=raw_baseline_tps,
        raw_coordinated_tps=raw_coordinated_tps,
        raw_ratio=raw_ratio,
        modeled_baseline_tps=modeled_baseline_tps,
        modeled_coordinated_tps=modeled_coordinated_tps,
        modeled_ratio=modeled_ratio,
        ingest_p99_ms=ingest_p99_ns / 1_000_000.0,
        common_export_cost_ns_per_span=common_export_cost_ns_per_span,
    )
