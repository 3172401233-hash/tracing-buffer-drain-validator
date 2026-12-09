import unittest

from trace_drain.coordinator import DrainCoordinator
from trace_drain.models import (
    GEN_NEW,
    GEN_OLD,
    AckEvent,
    MemoryBudget,
    ReplayRequest,
    Span,
    SpanStatus,
)
from trace_drain.sampling import SamplingPolicy
from trace_drain.transport import InMemoryDownstream, TransportError


def span(trace_id, span_id, parent=None, generation=GEN_NEW, status=SpanStatus.OK, at=0.0):
    return Span(
        trace_id=trace_id,
        span_id=span_id,
        parent_span_id=parent,
        generation=generation,
        status=status,
        started_ms=at,
        ended_ms=at + 1,
    )


def two_span_trace(coordinator, trace_id="trace-a", generation=GEN_NEW, status=SpanStatus.OK):
    coordinator.ingest(span(trace_id, "root", None, generation, status, 0), 0.0)
    coordinator.ingest(span(trace_id, "child", "root", generation, status, 1), 1.0)
    return coordinator.finalize_trace(trace_id, 2.0)


class ExactlyOnceAndRetryTest(unittest.TestCase):
    def test_transient_failure_retries_same_batch_without_duplicate_commit(self) -> None:
        transport = InMemoryDownstream()
        coordinator = DrainCoordinator(
            transport=transport,
            policy=SamplingPolicy(1, "all", sample_rate=1.0),
        )
        batch = two_span_trace(coordinator)
        transport.fail_first_attempt_for.add(batch.batch_id)

        coordinator.dispatch_ready(10.0)
        self.assertEqual(batch.status, "retry_wait")
        self.assertEqual(coordinator.transient_submit_failures, 1)
        self.assertEqual(transport.attempts[batch.batch_id], 1)

        coordinator.dispatch_due_retries(260.0)
        self.assertEqual(transport.attempts[batch.batch_id], 2)
        self.assertEqual(coordinator.retry_dispatches, 1)
        coordinator.acknowledge(AckEvent(batch.batch_id, 300.0))

        self.assertTrue(coordinator.quiescent())
        self.assertEqual(len(transport.accepted_batches), 1)
        self.assertEqual(
            transport.committed_span_keys,
            {("trace-a", "root"), ("trace-a", "child")},
        )
        successful = [r for r in coordinator.dispatch_records if r.outcome != "transport_error"]
        self.assertEqual(len(successful), 1)

    def test_acknowledged_batch_replay_is_blocked(self) -> None:
        coordinator = DrainCoordinator(policy=SamplingPolicy(1, "all", 1.0))
        batch = two_span_trace(coordinator)
        coordinator.dispatch_ready(1.0)
        coordinator.acknowledge(AckEvent(batch.batch_id, 2.0))

        entry = coordinator.replay(ReplayRequest(batch.batch_id, 3.0, GEN_OLD))
        self.assertEqual(entry["decision_status"], "acked")
        self.assertTrue(entry["blocked"])
        self.assertEqual(coordinator.ledger.replay_blocked_acked, 1)
        self.assertEqual(len(coordinator.dispatch_records), 1)
        self.assertEqual(len(coordinator.transport.accepted_batches), 1)

    def test_in_flight_replay_is_blocked(self) -> None:
        coordinator = DrainCoordinator(policy=SamplingPolicy(1, "all", 1.0))
        batch = two_span_trace(coordinator)
        coordinator.dispatch_ready(1.0)
        entry = coordinator.replay(ReplayRequest(batch.batch_id, 2.0, GEN_OLD))
        self.assertEqual(entry["decision_status"], "in_flight")
        self.assertEqual(coordinator.ledger.replay_blocked_in_flight, 1)
        coordinator.acknowledge(AckEvent(batch.batch_id, 3.0))
        self.assertTrue(coordinator.quiescent())

    def test_out_of_order_acks_are_recorded_and_all_batches_commit(self) -> None:
        coordinator = DrainCoordinator(policy=SamplingPolicy(1, "all", 1.0))
        first = two_span_trace(coordinator, "trace-first")
        second = two_span_trace(coordinator, "trace-second")
        coordinator.dispatch_ready(1.0)
        coordinator.acknowledge(AckEvent(second.batch_id, 2.0))
        coordinator.acknowledge(AckEvent(first.batch_id, 3.0))
        self.assertEqual(coordinator.ledger.out_of_order_acks, 1)
        self.assertTrue(coordinator.quiescent())
        self.assertEqual(len(coordinator.transport.committed_span_keys), 4)

    def test_positive_ack_after_negative_ack_clears_retry_accounting(self) -> None:
        coordinator = DrainCoordinator(policy=SamplingPolicy(1, "all", 1.0))
        batch = two_span_trace(coordinator)
        coordinator.dispatch_ready(1.0)
        coordinator.acknowledge(AckEvent(batch.batch_id, 2.0, accepted=False, error="nack"))
        self.assertEqual(batch.status, "retry_wait")
        self.assertIn(batch.batch_id, coordinator.retry_queue)

        coordinator.acknowledge(AckEvent(batch.batch_id, 3.0))
        self.assertTrue(coordinator.quiescent())
        self.assertEqual(coordinator.accountant.category_bytes.get("inflight", 0), 0)
        self.assertEqual(coordinator.accountant.category_bytes.get("retry", 0), 0)
        self.assertGreater(coordinator.accountant.category_bytes.get("ack", 0), 0)


class TraceAtomicityAndFencingTest(unittest.TestCase):
    def test_unsampled_complete_trace_is_discarded_whole(self) -> None:
        coordinator = DrainCoordinator(
            policy=SamplingPolicy(1, "drop-all", sample_rate=0.0, select_errors=False)
        )
        batch = two_span_trace(coordinator)
        self.assertIsNone(batch)
        self.assertEqual(len(coordinator.discarded), 1)
        self.assertIn("policy-rate-zero", coordinator.discarded[0].reason)
        self.assertEqual(coordinator.committed_reports, [])
        self.assertEqual(coordinator.accountant.category_counts.get("assembly", 0), 0)

    def test_cross_generation_fragments_are_not_stitched(self) -> None:
        coordinator = DrainCoordinator(policy=SamplingPolicy(1, "all", 1.0))
        coordinator.ingest(span("trace-cross", "parent", None, GEN_OLD, at=0), 0.0)
        result = coordinator.ingest(span("trace-cross", "child", "parent", GEN_NEW, at=1), 1.0)
        self.assertEqual(result.status, "cross_generation")
        batch = coordinator.finalize_trace("trace-cross", 2.0)
        self.assertIsNone(batch)
        self.assertTrue(coordinator.discarded[0].reason.startswith("cross-generation"))
        self.assertEqual(coordinator.transport.committed_span_keys, set())

    def test_missing_root_parent_is_discarded_without_orphan_commit(self) -> None:
        coordinator = DrainCoordinator(policy=SamplingPolicy(1, "all", 1.0))
        coordinator.ingest(span("trace-orphan", "child", "missing-root", GEN_NEW), 0.0)
        batch = coordinator.finalize_trace("trace-orphan", 1.0)
        self.assertIsNone(batch)
        self.assertIn("missing-parent", coordinator.discarded[0].reason)
        self.assertEqual(coordinator.transport.committed_span_keys, set())

    def test_duplicate_identical_span_is_ignored(self) -> None:
        coordinator = DrainCoordinator(policy=SamplingPolicy(1, "all", 1.0))
        original = span("trace-dup", "root", None, GEN_NEW)
        first = coordinator.ingest(original, 0.0)
        second = coordinator.ingest(original, 1.0)
        self.assertEqual(first.status, "accepted")
        self.assertEqual(second.status, "duplicate")
        self.assertEqual(coordinator.assembler.duplicate_span_events, 1)
        batch = coordinator.finalize_trace("trace-dup", 2.0)
        self.assertEqual(len(batch.spans), 1)

    def test_memory_budget_rejects_admission_without_exceeding_limit(self) -> None:
        budget = MemoryBudget(max_bytes=1_200, max_assembly_spans=100)
        coordinator = DrainCoordinator(budget=budget, policy=SamplingPolicy(1, "all", 1.0))
        statuses = []
        for index in range(10):
            result = coordinator.ingest(
                span("trace-budget", "span-{:02d}".format(index), None, GEN_NEW, at=float(index)),
                float(index),
            )
            statuses.append(result.status)
        self.assertIn("budget", statuses)
        self.assertLessEqual(coordinator.accountant.peak_bytes, budget.max_bytes)


if __name__ == "__main__":
    unittest.main()
