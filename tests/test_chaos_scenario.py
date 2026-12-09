import unittest

from trace_drain.scenario import (
    EXPECTED_DISCARDED_TRACES,
    EXPECTED_SELECTED_ERROR_TRACES,
    run_chaos,
)
from trace_drain.validator import DrainValidator


COMMITTED_TRACES = {
    "trace-error-complete",
    "trace-mid-switch",
    *EXPECTED_SELECTED_ERROR_TRACES,
}


class ChaosScenarioTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.chaos_run = run_chaos(include_performance=True)
        cls.report = cls.chaos_run.report

    def test_validation_passes(self) -> None:
        self.assertTrue(
            self.chaos_run.validation.passed,
            msg="\n".join(issue.message for issue in self.chaos_run.validation.issues),
        )
        revalidated = DrainValidator().validate_report(self.report)
        self.assertTrue(revalidated.passed, msg=revalidated.issues)

    def test_exact_trace_disposition(self) -> None:
        committed_ids = {trace.trace_id for trace in self.report.traces_committed}
        discarded_ids = {item.trace_id for item in self.report.traces_discarded}
        self.assertEqual(committed_ids, COMMITTED_TRACES)
        self.assertEqual(discarded_ids, set(EXPECTED_DISCARDED_TRACES))
        self.assertFalse(committed_ids & discarded_ids)

    def test_each_span_committed_once_and_matches_downstream(self) -> None:
        keys = self.report.committed_span_keys
        self.assertEqual(len(keys), 12)
        self.assertEqual(len(keys), len(set(keys)))
        self.assertEqual(
            set(keys),
            self.chaos_run.coordinator.ledger.committed_span_keys,
        )
        self.assertEqual(
            set(keys),
            self.chaos_run.coordinator.transport.committed_span_keys,
        )
        self.assertEqual(self.chaos_run.coordinator.transport.duplicate_wire_submissions, 0)

    def test_committed_chains_are_complete_and_generation_consistent(self) -> None:
        for trace in self.report.traces_committed:
            self.assertEqual(len(trace.root_span_ids), 1, trace.trace_id)
            ids = set(trace.span_ids)
            self.assertEqual(len(ids), len(trace.span_ids))
            self.assertIn(trace.root_span_ids[0], ids)
            for span_id, parent in zip(trace.span_ids, trace.parent_span_ids):
                if parent:
                    self.assertIn(parent, ids, (trace.trace_id, span_id, parent))
                    self.assertLess(trace.span_ids.index(parent), trace.span_ids.index(span_id))
            self.assertTrue(trace.generation)

    def test_sampling_switch_does_not_split_in_flight_trace(self) -> None:
        mid = next(
            trace for trace in self.report.traces_committed if trace.trace_id == "trace-mid-switch"
        )
        self.assertEqual(mid.pinned_policy_version, 1)
        self.assertEqual(mid.decision_reason, "policy-full-rate")
        self.assertEqual(mid.span_ids, ["mid-root", "mid-child", "mid-grandchild"])

    def test_failed_selected_traces_are_complete(self) -> None:
        by_id = {trace.trace_id: trace for trace in self.report.traces_committed}
        for trace_id in EXPECTED_SELECTED_ERROR_TRACES:
            trace = by_id[trace_id]
            self.assertTrue(trace.has_error)
            self.assertEqual(len(trace.root_span_ids), 1)
            self.assertGreaterEqual(len(trace.span_ids), 2)

    def test_cross_generation_and_orphan_fragments_are_discarded(self) -> None:
        discarded = {item.trace_id: item for item in self.report.traces_discarded}
        self.assertTrue(
            discarded["trace-cross-generation"].reason.startswith("cross-generation")
        )
        self.assertEqual(
            discarded["trace-child-only-lost-root"].reason,
            "missing-parent:lost-child->lost-root-span",
        )
        all_committed = set(self.report.committed_span_keys)
        self.assertNotIn(("trace-cross-generation", "cross-child"), all_committed)
        self.assertNotIn(("trace-child-only-lost-root", "lost-child"), all_committed)
        self.assertEqual(self.report.cross_generation_rejected, 1)

    def test_chaos_lifecycle_counters(self) -> None:
        self.assertEqual(self.report.spans_ingested, 19)
        self.assertEqual(self.report.duplicate_span_events, 1)
        self.assertEqual(self.report.ack_events, 5)
        self.assertEqual(self.report.out_of_order_acks, 3)
        self.assertGreaterEqual(self.report.replay_blocked_acked, 3)
        self.assertGreaterEqual(self.report.replay_blocked_in_flight, 1)
        self.assertEqual(self.report.transient_submit_failures, 1)
        self.assertEqual(self.report.retry_dispatches, 1)
        self.assertTrue(self.chaos_run.coordinator.quiescent())

    def test_slo_and_budget_limits(self) -> None:
        self.assertTrue(self.report.deadline_met)
        self.assertLessEqual(self.report.drain_elapsed_ms, 10_000.0)
        self.assertTrue(self.report.memory_within_budget)
        self.assertLessEqual(self.report.memory_peak_bytes, self.report.memory_limit_bytes)
        self.assertTrue(self.report.queue_limits_respected)
        self.assertLessEqual(self.report.p99_extra_latency_ms, 2.0)
        self.assertGreaterEqual(self.report.throughput_ratio, 0.85)
        self.assertTrue(self.report.throughput_target_met)


if __name__ == "__main__":
    unittest.main()
