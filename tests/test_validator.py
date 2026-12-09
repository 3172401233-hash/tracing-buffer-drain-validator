import unittest

from trace_drain.models import DrainReport, TraceCommittedReport
from trace_drain.validator import DrainValidator
from trace_drain.cli import main as cli_main
from trace_drain.scenario import run_chaos


def good_report() -> DrainReport:
    report = DrainReport(
        scenario="unit",
        started_ms=0.0,
        finished_ms=100.0,
        deadline_ms=10_000.0,
        drain_elapsed_ms=100.0,
        deadline_met=True,
        spans_ingested=2,
        unique_span_events=2,
        duplicate_span_events=0,
        cross_generation_rejected=0,
        traces_seen=1,
        memory_peak_bytes=100,
        memory_limit_bytes=1_000,
        p99_extra_latency_ms=0.1,
        throughput_ratio=0.95,
        throughput_target_met=True,
    )
    report.traces_committed.append(
        TraceCommittedReport(
            trace_id="trace-good",
            batch_id="batch-good",
            generation="gen-new",
            pinned_policy_version=1,
            decision_reason="policy-full-rate",
            has_error=False,
            span_ids=["root", "child"],
            parent_span_ids=[None, "root"],
            root_span_ids=["root"],
            committed_at_ms=90.0,
        )
    )
    return report


class ValidatorReportTest(unittest.TestCase):
    def test_good_report_passes(self) -> None:
        result = DrainValidator().validate_report(good_report())
        self.assertTrue(result.passed, [issue.message for issue in result.issues])

    def test_duplicate_commit_is_rejected(self) -> None:
        report = good_report()
        duplicate = TraceCommittedReport(
            trace_id="trace-good",
            batch_id="batch-duplicate",
            generation="gen-new",
            pinned_policy_version=1,
            decision_reason="policy-full-rate",
            has_error=False,
            span_ids=["root", "child"],
            parent_span_ids=[None, "root"],
            root_span_ids=["root"],
            committed_at_ms=91.0,
        )
        report.traces_committed.append(duplicate)
        result = DrainValidator().validate_report(report)
        self.assertFalse(result.passed)
        codes = {issue.code for issue in result.issues}
        self.assertIn("DUPLICATE_SPAN_COMMIT", codes)

    def test_orphan_span_is_rejected(self) -> None:
        report = good_report()
        report.traces_committed[0].span_ids = ["child"]
        report.traces_committed[0].parent_span_ids = ["missing-root"]
        report.traces_committed[0].root_span_ids = []
        result = DrainValidator().validate_report(report)
        self.assertFalse(result.passed)
        codes = {issue.code for issue in result.issues}
        self.assertIn("ORPHAN_SPAN", codes)

    def test_deadline_memory_and_throughput_violations(self) -> None:
        report = good_report()
        report.drain_elapsed_ms = 12_000.0
        report.deadline_met = False
        report.memory_peak_bytes = 2_000
        report.memory_within_budget = False
        report.throughput_ratio = 0.5
        report.throughput_target_met = False
        report.baseline_throughput_spans_per_s = 1_000.0
        report.coordinated_throughput_spans_per_s = 500.0
        report.p99_extra_latency_ms = 3.0
        report.latency_target_met = False
        result = DrainValidator().validate_report(report)
        codes = {issue.code for issue in result.issues}
        self.assertIn("DRAIN_DEADLINE", codes)
        self.assertIn("MEMORY_BUDGET", codes)
        self.assertIn("THROUGHPUT_SLO", codes)
        self.assertIn("LATENCY_SLO", codes)

    def test_cli_chaos_without_performance_returns_zero(self) -> None:
        exit_code = cli_main(["chaos", "--no-performance", "--no-output"])
        self.assertEqual(exit_code, 0)

    def test_full_chaos_run_object_is_valid(self) -> None:
        run = run_chaos(include_performance=False)
        self.assertTrue(run.validation.passed, [i.message for i in run.validation.issues])


if __name__ == "__main__":
    unittest.main()
