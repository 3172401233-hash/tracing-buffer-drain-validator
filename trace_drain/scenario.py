"""Deterministic reproduction of the rolling-update drain incident."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Optional, Sequence

from .coordinator import DrainCoordinator
from .models import (
    GEN_NEW,
    GEN_OLD,
    AckEvent,
    MemoryBudget,
    ReplayRequest,
    Span,
    SpanStatus,
    TraceBatch,
    DrainReport,
)
from .performance import measure_throughput_slo
from .sampling import SamplingPolicy
from .transport import InMemoryDownstream
from .validator import DrainValidator, ValidationResult


EXPECTED_SELECTED_ERROR_TRACES = [
    "trace-error-complete",
    "trace-error-acked-replay",
    "trace-late-ack",
    "trace-retry-transient",
]

EXPECTED_DISCARDED_TRACES = [
    "trace-ok-after-switch",
    "trace-cross-generation",
    "trace-child-only-lost-root",
    "trace-root-only-unsampled",
]


@dataclass
class ChaosRun:
    coordinator: DrainCoordinator
    report: DrainReport
    validation: ValidationResult
    batches_by_trace: Dict[str, TraceBatch]
    performance: Optional[dict]


def make_span(
    trace_id: str,
    span_id: str,
    parent_span_id: Optional[str],
    generation: str,
    at_ms: float,
    status: str = SpanStatus.OK,
    name: str = "operation",
) -> Span:
    return Span(
        trace_id=trace_id,
        span_id=span_id,
        parent_span_id=parent_span_id,
        generation=generation,
        name=name,
        status=status,
        started_ms=at_ms,
        ended_ms=at_ms + 1.0,
        process_id="agent-" + generation.rsplit("-", 1)[-1],
    )


def build_chaos_coordinator() -> DrainCoordinator:
    budget = MemoryBudget(
        max_bytes=256 * 1024,
        max_assembly_spans=64,
        max_ack_records=32,
        max_retry_batches=8,
        max_ready_batches=32,
    )
    coordinator = DrainCoordinator(
        budget=budget,
        policy=SamplingPolicy(
            version=1,
            name="pre-switch-full",
            sample_rate=1.0,
            select_errors=True,
            seed="rolling-update-chaos",
        ),
        transport=InMemoryDownstream(),
        drain_deadline_ms=10_000.0,
    )
    coordinator.scenario_name = "rolling-update-chaos"
    return coordinator


def run_chaos(include_performance: bool = True) -> ChaosRun:
    coordinator = build_chaos_coordinator()

    def add(
        trace_id: str,
        span_id: str,
        parent: Optional[str],
        generation: str,
        at_ms: float,
        status: str = SpanStatus.OK,
        name: str = "operation",
    ) -> None:
        result = coordinator.ingest(
            make_span(trace_id, span_id, parent, generation, at_ms, status, name), at_ms
        )
        if not result.accepted and result.status not in ("duplicate", "cross_generation"):
            raise RuntimeError("unexpected ingest rejection: {}".format(result))

    add("trace-error-complete", "err-root", None, GEN_OLD, 10.0, SpanStatus.ERROR, "root")
    add("trace-error-complete", "err-parent", "err-root", GEN_OLD, 20.0, SpanStatus.ERROR, "parent")
    add("trace-error-complete", "err-child", "err-parent", GEN_OLD, 30.0, SpanStatus.ERROR, "child")
    coordinator.ingest(
        make_span("trace-error-complete", "err-root", None, GEN_OLD, 10.0, SpanStatus.ERROR, "root"),
        35.0,
    )
    coordinator.close_trace("trace-error-complete")

    add("trace-mid-switch", "mid-root", None, GEN_OLD, 50.0, SpanStatus.OK, "root")
    coordinator.switch_sampler(
        SamplingPolicy(
            version=2,
            name="post-switch-error-tail-only",
            sample_rate=0.0,
            select_errors=True,
            seed="rolling-update-chaos",
        )
    )
    add("trace-mid-switch", "mid-child", "mid-root", GEN_OLD, 70.0, SpanStatus.OK, "child")
    add("trace-mid-switch", "mid-grandchild", "mid-child", GEN_OLD, 80.0, SpanStatus.OK, "grandchild")
    coordinator.close_trace("trace-mid-switch")

    add("trace-ok-after-switch", "ok-root", None, GEN_NEW, 100.0)
    add("trace-ok-after-switch", "ok-child", "ok-root", GEN_NEW, 110.0)
    coordinator.close_trace("trace-ok-after-switch")

    add("trace-cross-generation", "cross-parent", None, GEN_OLD, 130.0, SpanStatus.ERROR, "old-parent")
    add("trace-cross-generation", "cross-child", "cross-parent", GEN_NEW, 140.0, SpanStatus.ERROR, "new-child")
    coordinator.close_trace("trace-cross-generation")

    add(
        "trace-child-only-lost-root",
        "lost-child",
        "lost-root-span",
        GEN_NEW,
        160.0,
        SpanStatus.ERROR,
        "orphan-child",
    )
    coordinator.close_trace("trace-child-only-lost-root")

    add("trace-root-only-unsampled", "half-root", None, GEN_NEW, 180.0)
    coordinator.close_trace("trace-root-only-unsampled")

    add("trace-error-acked-replay", "ack-root", None, GEN_NEW, 200.0, SpanStatus.ERROR)
    add("trace-error-acked-replay", "ack-child", "ack-root", GEN_NEW, 210.0, SpanStatus.ERROR)
    coordinator.close_trace("trace-error-acked-replay")

    add("trace-late-ack", "late-root", None, GEN_OLD, 230.0, SpanStatus.ERROR)
    add("trace-late-ack", "late-child", "late-root", GEN_OLD, 240.0, SpanStatus.ERROR)
    coordinator.close_trace("trace-late-ack")

    add("trace-retry-transient", "retry-root", None, GEN_NEW, 260.0, SpanStatus.ERROR)
    add("trace-retry-transient", "retry-child", "retry-root", GEN_NEW, 270.0, SpanStatus.ERROR)
    coordinator.close_trace("trace-retry-transient")

    batches = coordinator.finalize_all(300.0)
    batches_by_trace = {batch.trace_id: batch for batch in batches}
    retry_batch = batches_by_trace["trace-retry-transient"]
    coordinator.transport.fail_first_attempt_for.add(retry_batch.batch_id)

    coordinator.dispatch_ready(310.0)
    complete_batch = batches_by_trace["trace-error-complete"]
    mid_batch = batches_by_trace["trace-mid-switch"]
    ack_replay_batch = batches_by_trace["trace-error-acked-replay"]
    late_ack_batch = batches_by_trace["trace-late-ack"]

    coordinator.acknowledge(AckEvent(late_ack_batch.batch_id, 330.0))
    coordinator.replay(ReplayRequest(late_ack_batch.batch_id, 340.0, GEN_OLD))

    coordinator.acknowledge(AckEvent(ack_replay_batch.batch_id, 350.0))
    coordinator.replay(ReplayRequest(ack_replay_batch.batch_id, 360.0, GEN_NEW))

    coordinator.replay(ReplayRequest(complete_batch.batch_id, 370.0, GEN_OLD))

    coordinator.acknowledge(AckEvent(mid_batch.batch_id, 380.0))
    coordinator.acknowledge(AckEvent(complete_batch.batch_id, 390.0))
    coordinator.replay(ReplayRequest(complete_batch.batch_id, 400.0, GEN_OLD))

    coordinator.dispatch_due_retries(560.0)
    coordinator.acknowledge(AckEvent(retry_batch.batch_id, 600.0))
    coordinator.tick(700.0)

    performance = None
    throughput = None
    if include_performance:
        measurement = measure_throughput_slo(span_count=6_000, spans_per_trace=8)
        performance = measurement.as_dict()
        throughput = performance

    report = coordinator.build_report(
        scenario="rolling-update-chaos",
        finished_ms=700.0,
        throughput=throughput,
    )
    validator = DrainValidator()
    validation = validator.validate_run(
        coordinator,
        report,
        expected_selected_error_traces=EXPECTED_SELECTED_ERROR_TRACES,
        expected_discarded_traces=EXPECTED_DISCARDED_TRACES,
    )
    report.validation_passed = validation.passed
    report.validation_issues = [issue.message for issue in validation.issues]

    return ChaosRun(
        coordinator=coordinator,
        report=report,
        validation=validation,
        batches_by_trace=batches_by_trace,
        performance=performance,
    )
