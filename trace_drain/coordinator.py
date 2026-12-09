"""Deterministic trace drain coordinator.

The coordinator is a synchronous state machine so chaos scenarios are
reproducible.  Wall-clock timers are used only for the optional local latency
benchmark; logical ``now_ms`` values drive scheduling and the 10 second drain
budget.
"""

from __future__ import annotations

import math
import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Deque, Dict, List, Optional, Tuple

from .assembler import (
    INGEST_ACCEPTED,
    INGEST_CROSS_GENERATION,
    INGEST_DUPLICATE,
    TraceAssembler,
)
from .budgets import MemoryAccountant
from .ledger import BatchLedger
from .models import (
    AckEvent,
    BatchStatus,
    DiscardedTraceReport,
    DrainReport,
    MemoryBudget,
    ReplayRequest,
    Span,
    TraceBatch,
    TraceCommittedReport,
)
from .sampling import SamplingManager, SamplingPolicy
from .transport import InMemoryDownstream, TransportError


@dataclass(frozen=True)
class IngestResult:
    accepted: bool
    status: str
    trace_id: str
    latency_ns: int
    memory_used_bytes: int
    reason: str = ""


def percentile_ns(values: List[int], percentile: float) -> int:
    if not values:
        return 0
    ordered = sorted(values)
    rank = int(math.ceil(percentile * len(ordered)))
    return ordered[min(len(ordered), max(1, rank)) - 1]


class DrainCoordinator:
    def __init__(
        self,
        budget: Optional[MemoryBudget] = None,
        policy: Optional[SamplingPolicy] = None,
        transport: Optional[InMemoryDownstream] = None,
        latency_limit_ms: float = 2.0,
        throughput_ratio_limit: float = 0.85,
        drain_deadline_ms: float = 10_000.0,
    ) -> None:
        self.budget = budget or MemoryBudget()
        self.accountant = MemoryAccountant(self.budget)
        self.sampling = SamplingManager(policy or SamplingPolicy(1, "default", 1.0))
        self.assembler = TraceAssembler(self.sampling)
        self.ledger = BatchLedger()
        self.transport = transport or InMemoryDownstream()

        self.latency_limit_ms = latency_limit_ms
        self.throughput_ratio_limit = throughput_ratio_limit
        self.drain_deadline_ms = drain_deadline_ms

        self.ready_queue: Deque[str] = deque()
        self.retry_queue: Deque[str] = deque()
        self.discarded: List[DiscardedTraceReport] = []
        self.committed_reports: List[TraceCommittedReport] = []
        self.committed_report_by_batch: Dict[str, TraceCommittedReport] = {}
        self.dispatch_records: List[Any] = []
        self.replay_log: List[Dict[str, Any]] = []
        self.ack_log: List[AckEvent] = []
        self.ingest_latency_ns: List[int] = []

        self.started_ms: Optional[float] = None
        self.finished_ms: Optional[float] = None
        self.scenario_name = "custom"
        self.spans_ingested = 0
        self.batches_created = 0
        self.transient_submit_failures = 0
        self.retry_dispatches = 0
        self.peak_ready_queue = 0
        self.peak_retry_queue = 0
        self.peak_ack_records = 0
        self.peak_assembly_spans = 0
        self._batch_counter = 0

    def switch_sampler(self, policy: SamplingPolicy) -> SamplingPolicy:
        return self.sampling.switch(policy)

    def ingest(self, span: Span, now_ms: float = 0.0) -> IngestResult:
        started = time.perf_counter_ns()
        if self.started_ms is None or now_ms < self.started_ms:
            self.started_ms = now_ms
        self.spans_ingested += 1

        live_spans = self.accountant.category_counts.get("assembly", 0)
        size = span.encoded_size
        if live_spans >= self.budget.max_assembly_spans:
            latency = time.perf_counter_ns() - started
            self.ingest_latency_ns.append(latency)
            return IngestResult(
                False,
                "budget",
                span.trace_id,
                latency,
                self.accountant.used_bytes,
                "assembly span count budget",
            )
        if self.accountant.used_bytes + size > self.budget.max_bytes:
            latency = time.perf_counter_ns() - started
            self.ingest_latency_ns.append(latency)
            return IngestResult(
                False,
                "budget",
                span.trace_id,
                latency,
                self.accountant.used_bytes,
                "memory byte budget",
            )

        status, _assembly = self.assembler.ingest(span, now_ms)
        reason = ""
        accepted = status == INGEST_ACCEPTED
        if accepted:
            self.accountant.reserve("assembly", size)
            self.peak_assembly_spans = max(
                self.peak_assembly_spans,
                self.accountant.category_counts["assembly"],
            )
        elif status == INGEST_CROSS_GENERATION:
            reason = "cross-generation fragment fenced"
        elif status == INGEST_DUPLICATE:
            reason = "duplicate span event ignored"

        latency = time.perf_counter_ns() - started
        self.ingest_latency_ns.append(latency)
        return IngestResult(
            accepted,
            status,
            span.trace_id,
            latency,
            self.accountant.used_bytes,
            reason,
        )

    def close_trace(self, trace_id: str) -> None:
        self.assembler.close(trace_id)

    def finalize_trace(self, trace_id: str, now_ms: float) -> Optional[TraceBatch]:
        assembly = self.assembler.assemblies.get(trace_id)
        if assembly is None:
            return None

        issue = assembly.completeness_issue()
        decision = self.sampling.decide(trace_id, any(span.has_error for span in assembly.spans.values()))
        assembly_size = assembly.memory_bytes()
        assembly_count = len(assembly.spans)

        if issue is not None or not decision.selected:
            reason = issue if issue is not None else "sampling-discarded:{}".format(decision.reason)
            self.accountant.release("assembly", assembly_size, assembly_count)
            self.discarded.append(
                DiscardedTraceReport(
                    trace_id=trace_id,
                    reason=reason,
                    span_count=assembly_count,
                    generation=assembly.authoritative_generation,
                    policy_version=decision.policy_version,
                    at_ms=now_ms,
                )
            )
            self.assembler.discard(trace_id)
            return None

        ordered_spans = assembly.ordered_spans()
        self._batch_counter += 1
        batch_id = "batch-{:06d}-{}".format(self._batch_counter, trace_id)
        batch = TraceBatch(
            batch_id=batch_id,
            trace_id=trace_id,
            spans=ordered_spans,
            policy_version=decision.policy_version,
            generation=assembly.authoritative_generation or ordered_spans[0].generation,
            created_ms=now_ms,
        )

        self.accountant.release("assembly", assembly_size, assembly_count)
        self.accountant.reserve("ready", batch.memory_bytes())
        if len(self.ready_queue) >= self.budget.max_ready_batches:
            raise RuntimeError("ready batch queue budget exceeded")
        self.ledger.register(batch)
        self.ready_queue.append(batch.batch_id)
        self.peak_ready_queue = max(self.peak_ready_queue, len(self.ready_queue))
        self.batches_created += 1

        roots = [span.span_id for span in ordered_spans if span.is_root]
        self.committed_reports.append(
            TraceCommittedReport(
                trace_id=trace_id,
                batch_id=batch.batch_id,
                generation=batch.generation,
                pinned_policy_version=decision.policy_version,
                decision_reason=decision.reason,
                has_error=any(span.has_error for span in ordered_spans),
                span_ids=[span.span_id for span in ordered_spans],
                parent_span_ids=[span.parent_span_id for span in ordered_spans],
                root_span_ids=roots,
                committed_at_ms=now_ms,
            )
        )
        self.committed_report_by_batch[batch.batch_id] = self.committed_reports[-1]
        self.assembler.discard(trace_id)
        return batch

    def finalize_all(self, now_ms: float) -> List[TraceBatch]:
        batches: List[TraceBatch] = []
        for trace_id in list(self.assembler.assemblies.keys()):
            batch = self.finalize_trace(trace_id, now_ms)
            if batch is not None:
                batches.append(batch)
        return batches

    def dispatch_ready(self, now_ms: float, limit: Optional[int] = None) -> List[Any]:
        records: List[Any] = []
        dispatched = 0
        while self.ready_queue and (limit is None or dispatched < limit):
            batch_id = self.ready_queue.popleft()
            batch = self.ledger.active_batches.get(batch_id)
            if batch is None or batch.status != BatchStatus.READY:
                continue
            record = self._dispatch(batch, now_ms)
            records.append(record)
            dispatched += 1
        return records

    def dispatch_due_retries(self, now_ms: float) -> List[Any]:
        due: List[str] = []
        waiting: Deque[str] = deque()
        while self.retry_queue:
            batch_id = self.retry_queue.popleft()
            batch = self.ledger.active_batches.get(batch_id)
            if (
                batch is not None
                and batch.status == BatchStatus.RETRY_WAIT
                and batch.retry_at <= now_ms
            ):
                due.append(batch_id)
            elif batch is not None and batch.status == BatchStatus.RETRY_WAIT:
                waiting.append(batch_id)
        self.retry_queue = waiting

        records: List[Any] = []
        for batch_id in due:
            batch = self.ledger.active_batches.get(batch_id)
            if batch is not None:
                records.append(self._dispatch(batch, now_ms))
        return records

    def tick(self, now_ms: float) -> List[Any]:
        return self.dispatch_ready(now_ms) + self.dispatch_due_retries(now_ms)

    def _dispatch(self, batch: TraceBatch, now_ms: float) -> Any:
        size = batch.memory_bytes()
        if batch.status == BatchStatus.READY:
            self.accountant.move("ready", "inflight", size)
        elif batch.status == BatchStatus.RETRY_WAIT:
            self.accountant.move("retry", "inflight", size)
        else:
            raise RuntimeError("cannot dispatch batch in status {}".format(batch.status))

        self.ledger.mark_dispatched(batch.batch_id, now_ms)
        if batch.attempt > 1:
            self.retry_dispatches += 1

        try:
            receipt = self.transport.submit(batch, now_ms)
        except TransportError as exc:
            self.transient_submit_failures += 1
            from .models import DispatchRecord

            record = DispatchRecord(
                batch_id=batch.batch_id,
                trace_id=batch.trace_id,
                at_ms=now_ms,
                attempt=batch.attempt,
                dispatch_seq=batch.dispatch_seq,
                outcome="transport_error",
                span_count=len(batch.spans),
                error=str(exc),
            )
            self.dispatch_records.append(record)
            delay = min(250.0 * (2 ** min(batch.attempt - 1, 3)), 1000.0)
            retry_at = now_ms + delay
            self.ledger.mark_retry_wait(batch.batch_id, now_ms, str(exc), retry_at)
            self.accountant.move("inflight", "retry", size)
            if len(self.retry_queue) >= self.budget.max_retry_batches:
                raise RuntimeError("retry queue budget exceeded")
            self.retry_queue.append(batch.batch_id)
            self.peak_retry_queue = max(self.peak_retry_queue, len(self.retry_queue))
            return record

        from .models import DispatchRecord

        record = DispatchRecord(
            batch_id=batch.batch_id,
            trace_id=batch.trace_id,
            at_ms=now_ms,
            attempt=batch.attempt,
            dispatch_seq=batch.dispatch_seq,
            outcome="accepted_duplicate_wire" if receipt.duplicate else "sent",
            span_count=len(batch.spans),
        )
        self.dispatch_records.append(record)
        return record

    def acknowledge(self, event: AckEvent) -> Any:
        batch = self.ledger.active_batches.get(event.batch_id)
        payload_size = batch.memory_bytes() if batch is not None else 0
        payload_category = "inflight" if batch is not None and batch.status == BatchStatus.IN_FLIGHT else "retry"
        result = self.ledger.acknowledge(event)
        self.ack_log.append(event)

        if result.status == BatchStatus.ACKED and result.message != "duplicate-ack":
            record = self.ledger.acked_records[event.batch_id]
            self.accountant.release(payload_category, payload_size)
            self.accountant.reserve("ack", record.memory_bytes())
            self.peak_ack_records = max(self.peak_ack_records, len(self.ledger.acked_records))
            committed_report = self.committed_report_by_batch.get(event.batch_id)
            if committed_report is not None:
                committed_report.committed_at_ms = event.at_ms
            if event.batch_id in self.retry_queue:
                self.retry_queue = deque(
                    batch_id for batch_id in self.retry_queue if batch_id != event.batch_id
                )
        elif result.status == BatchStatus.RETRY_WAIT and batch is not None:
            self.accountant.move("inflight", "retry", payload_size)
            if event.batch_id not in self.retry_queue:
                self.retry_queue.append(event.batch_id)
            self.peak_retry_queue = max(self.peak_retry_queue, len(self.retry_queue))
        return result

    def replay(self, request: ReplayRequest) -> Dict[str, Any]:
        status, _batch, ack_record = self.ledger.inspect_replay(request.batch_id)
        entry = {
            "batch_id": request.batch_id,
            "at_ms": request.at_ms,
            "source_generation": request.source_generation,
            "decision_status": status,
            "blocked": status in ("acked", "in_flight"),
        }
        if ack_record is not None:
            entry["acked_at_ms"] = ack_record.at_ms
        self.replay_log.append(entry)
        return entry

    def quiescent(self) -> bool:
        return (
            not self.assembler.assemblies
            and not self.ledger.active_batches
            and not self.ready_queue
            and not self.retry_queue
        )

    def build_report(
        self,
        scenario: str,
        finished_ms: float,
        throughput: Optional[Dict[str, float]] = None,
        validation_issues: Optional[List[str]] = None,
        validation_passed: bool = False,
    ) -> DrainReport:
        p99_ns = percentile_ns(self.ingest_latency_ns, 0.99)
        throughput = throughput or {}
        baseline_tps = float(throughput.get("baseline_throughput_spans_per_s", 0.0))
        coordinated_tps = float(throughput.get("coordinated_throughput_spans_per_s", 0.0))
        ratio = float(throughput.get("throughput_ratio", 1.0 if baseline_tps == 0 else coordinated_tps / baseline_tps))
        p99_ms = p99_ns / 1_000_000.0

        queue_limits = (
            self.peak_ready_queue <= self.budget.max_ready_batches
            and self.peak_retry_queue <= self.budget.max_retry_batches
            and self.peak_ack_records <= self.budget.max_ack_records
            and self.peak_assembly_spans <= self.budget.max_assembly_spans
        )
        memory_ok = self.accountant.peak_bytes <= self.budget.max_bytes
        deadline_elapsed = finished_ms - (self.started_ms if self.started_ms is not None else 0.0)

        return DrainReport(
            scenario=scenario,
            started_ms=self.started_ms or 0.0,
            finished_ms=finished_ms,
            deadline_ms=self.drain_deadline_ms,
            drain_elapsed_ms=deadline_elapsed,
            deadline_met=deadline_elapsed <= self.drain_deadline_ms,
            spans_ingested=self.spans_ingested,
            unique_span_events=self.assembler.accepted_span_events,
            duplicate_span_events=self.assembler.duplicate_span_events,
            cross_generation_rejected=self.assembler.cross_generation_events,
            traces_seen=len(self.assembler.trace_order),
            traces_committed=list(self.committed_reports),
            traces_discarded=list(self.discarded),
            batches_created=self.batches_created,
            dispatch_records=list(self.dispatch_records),
            ack_events=len(self.ack_log),
            out_of_order_acks=self.ledger.out_of_order_acks,
            replay_blocked_acked=self.ledger.replay_blocked_acked,
            replay_blocked_in_flight=self.ledger.replay_blocked_in_flight,
            replay_unknown=self.ledger.unknown_replays,
            transient_submit_failures=self.transient_submit_failures,
            retry_dispatches=self.retry_dispatches,
            memory_peak_bytes=self.accountant.peak_bytes,
            memory_limit_bytes=self.budget.max_bytes,
            memory_within_budget=memory_ok,
            queue_limits_respected=queue_limits,
            ingest_p99_ns=p99_ns,
            p99_extra_latency_ms=p99_ms,
            latency_target_met=p99_ms <= self.latency_limit_ms,
            baseline_throughput_spans_per_s=baseline_tps,
            coordinated_throughput_spans_per_s=coordinated_tps,
            throughput_ratio=ratio,
            throughput_target_met=ratio >= self.throughput_ratio_limit,
            validation_passed=validation_passed,
            validation_issues=list(validation_issues or []),
        )
