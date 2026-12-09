"""Independent invariant validator for a drain run/report."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Tuple

from .coordinator import DrainCoordinator
from .models import DrainReport


@dataclass(frozen=True)
class ValidationIssue:
    code: str
    message: str
    severity: str = "error"

    def to_dict(self) -> Dict[str, str]:
        return {"code": self.code, "message": self.message, "severity": self.severity}


@dataclass
class ValidationResult:
    passed: bool
    issues: List[ValidationIssue] = field(default_factory=list)
    checks: Dict[str, bool] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "passed": self.passed,
            "checks": dict(self.checks),
            "issues": [issue.to_dict() for issue in self.issues],
        }

    def raise_if_failed(self) -> None:
        if not self.passed:
            messages = "; ".join(issue.message for issue in self.issues)
            raise AssertionError("trace drain validation failed: {}".format(messages))


class DrainValidator:
    """Validate the output contract required by the rolling-update drain."""

    def __init__(
        self,
        deadline_ms: float = 10_000.0,
        min_throughput_ratio: float = 0.85,
        max_p99_extra_latency_ms: float = 2.0,
    ) -> None:
        self.deadline_ms = deadline_ms
        self.min_throughput_ratio = min_throughput_ratio
        self.max_p99_extra_latency_ms = max_p99_extra_latency_ms

    def validate_report(
        self,
        report: DrainReport,
        expected_selected_error_traces: Optional[Sequence[str]] = None,
        expected_discarded_traces: Optional[Sequence[str]] = None,
    ) -> ValidationResult:
        issues: List[ValidationIssue] = []
        checks: Dict[str, bool] = {}

        checks["deadline"] = self._check_deadline(report, issues)
        checks["unique_span_commit"] = self._check_unique_commits(report, issues)
        checks["complete_parent_child_chain"] = self._check_chains(report, issues)
        checks["no_orphan_or_cross_generation"] = self._check_graph_boundaries(report, issues)
        checks["trace_sampling_atomicity"] = self._check_sampling_atomicity(report, issues)
        checks["acked_batch_no_replay"] = self._check_replay_and_dispatch(report, issues)
        checks["memory_budget"] = self._check_memory_budget(report, issues)
        checks["throughput_slo"] = self._check_throughput(report, issues)
        checks["latency_slo"] = self._check_latency(report, issues)
        checks["no_pending_work_reported"] = (
            report.traces_seen
            == len(report.traces_committed) + len(report.traces_discarded)
        )
        if not checks["no_pending_work_reported"]:
            issues.append(
                ValidationIssue(
                    "PENDING_TRACE",
                    "trace accounting does not close every observed trace: seen={} committed={} discarded={}".format(
                        report.traces_seen,
                        len(report.traces_committed),
                        len(report.traces_discarded),
                    ),
                )
            )

        self._check_expected_trace_sets(
            report,
            expected_selected_error_traces or [],
            expected_discarded_traces or [],
            issues,
            checks,
        )

        return ValidationResult(not issues, issues, checks)

    def validate_run(
        self,
        coordinator: DrainCoordinator,
        report: DrainReport,
        expected_selected_error_traces: Optional[Sequence[str]] = None,
        expected_discarded_traces: Optional[Sequence[str]] = None,
    ) -> ValidationResult:
        result = self.validate_report(
            report, expected_selected_error_traces, expected_discarded_traces
        )

        if not coordinator.quiescent():
            result.passed = False
            result.checks["coordinator_quiescent"] = False
            result.issues.append(
                ValidationIssue(
                    "LIVE_PENDING",
                    "coordinator still has assemblies={} active_batches={} ready={} retry={}".format(
                        len(coordinator.assembler.assemblies),
                        len(coordinator.ledger.active_batches),
                        len(coordinator.ready_queue),
                        len(coordinator.retry_queue),
                    ),
                )
            )
        else:
            result.checks["coordinator_quiescent"] = True

        report_keys = set(report.committed_span_keys)
        ledger_keys = set(coordinator.ledger.committed_span_keys)
        downstream_keys = set(coordinator.transport.committed_span_keys)
        if report_keys != ledger_keys or ledger_keys != downstream_keys:
            result.passed = False
            result.checks["commit_ledger_matches_downstream"] = False
            result.issues.append(
                ValidationIssue(
                    "COMMIT_STATE_MISMATCH",
                    "report={} ledger={} downstream={} unique keys".format(
                        len(report_keys), len(ledger_keys), len(downstream_keys)
                    ),
                )
            )
        else:
            result.checks["commit_ledger_matches_downstream"] = True

        if coordinator.transport.duplicate_wire_submissions:
            result.passed = False
            result.checks["no_duplicate_wire_acceptance"] = False
            result.issues.append(
                ValidationIssue(
                    "DUPLICATE_WIRE",
                    "downstream accepted a duplicate batch wire submission {} times".format(
                        coordinator.transport.duplicate_wire_submissions
                    ),
                )
            )
        else:
            result.checks["no_duplicate_wire_acceptance"] = True

        return result

    @staticmethod
    def _check_deadline(report: DrainReport, issues: List[ValidationIssue]) -> bool:
        ok = report.deadline_met and report.drain_elapsed_ms <= 10_000.0
        if not ok:
            issues.append(
                ValidationIssue(
                    "DRAIN_DEADLINE",
                    "drain took {} ms, limit {} ms".format(
                        report.drain_elapsed_ms, report.deadline_ms
                    ),
                )
            )
        return ok

    @staticmethod
    def _check_unique_commits(report: DrainReport, issues: List[ValidationIssue]) -> bool:
        keys = report.committed_span_keys
        duplicates = sorted({key for key in keys if keys.count(key) > 1})
        if duplicates:
            issues.append(
                ValidationIssue(
                    "DUPLICATE_SPAN_COMMIT",
                    "span keys committed more than once: {}".format(duplicates[:10]),
                )
            )
            return False
        batch_success: Dict[str, int] = {}
        for record in report.dispatch_records:
            if record.outcome != "transport_error":
                batch_success[record.batch_id] = batch_success.get(record.batch_id, 0) + 1
        repeated = {batch_id: count for batch_id, count in batch_success.items() if count > 1}
        if repeated:
            issues.append(
                ValidationIssue(
                    "DUPLICATE_BATCH_DISPATCH",
                    "batch had multiple successful dispatches: {}".format(sorted(repeated)[:10]),
                )
            )
            return False
        return True

    @staticmethod
    def _check_chains(report: DrainReport, issues: List[ValidationIssue]) -> bool:
        ok = True
        for trace in report.traces_committed:
            ids = list(trace.span_ids)
            id_set = set(ids)
            if len(ids) != len(id_set):
                ok = False
                issues.append(ValidationIssue("TRACE_SPAN_DUPLICATE", trace.trace_id))
            if len(trace.root_span_ids) != 1:
                ok = False
                issues.append(
                    ValidationIssue(
                        "ROOT_COUNT",
                        "trace {} has {} roots".format(trace.trace_id, len(trace.root_span_ids)),
                    )
                )
            index_by_id = {span_id: index for index, span_id in enumerate(ids)}
            for span_id, parent in zip(ids, trace.parent_span_ids):
                if parent is None or parent == "":
                    continue
                if parent not in id_set:
                    ok = False
                    issues.append(
                        ValidationIssue(
                            "ORPHAN_SPAN",
                            "trace {} span {} references missing parent {}".format(
                                trace.trace_id, span_id, parent
                            ),
                        )
                    )
                elif index_by_id[parent] >= index_by_id[span_id]:
                    ok = False
                    issues.append(
                        ValidationIssue(
                            "CHAIN_ORDER",
                            "trace {} parent {} is not before child {}".format(
                                trace.trace_id, parent, span_id
                            ),
                        )
                    )
        return ok

    @staticmethod
    def _check_graph_boundaries(report: DrainReport, issues: List[ValidationIssue]) -> bool:
        ok = True
        committed_trace_ids = {trace.trace_id for trace in report.traces_committed}
        discarded_ids = {item.trace_id for item in report.traces_discarded}
        overlap = committed_trace_ids & discarded_ids
        if overlap:
            ok = False
            issues.append(
                ValidationIssue("TRACE_DOUBLE_DISPOSITION", "traces both committed and discarded: {}".format(sorted(overlap)))
            )

        for item in report.traces_discarded:
            if item.trace_id in committed_trace_ids:
                ok = False
        for trace in report.traces_committed:
            if not trace.generation:
                ok = False
                issues.append(ValidationIssue("MISSING_GENERATION", trace.trace_id))
            if trace.pinned_policy_version <= 0:
                ok = False
                issues.append(ValidationIssue("MISSING_POLICY_PIN", trace.trace_id))

        cross_discarded = [
            item.trace_id for item in report.traces_discarded if item.reason.startswith("cross-generation")
        ]
        if report.cross_generation_rejected < len(cross_discarded):
            ok = False
            issues.append(
                ValidationIssue(
                    "CROSS_GENERATION_COUNT",
                    "cross-generation discarded traces exceed rejected event count",
                )
            )
        return ok

    @staticmethod
    def _check_sampling_atomicity(report: DrainReport, issues: List[ValidationIssue]) -> bool:
        ok = True
        drop_reasons = {"policy-rate-zero", "deterministic-unsample"}
        for trace in report.traces_committed:
            if trace.decision_reason in drop_reasons:
                ok = False
                issues.append(
                    ValidationIssue(
                        "SAMPLED_DROPPED_TRACE_COMMITTED",
                        "trace {} has drop reason {}".format(trace.trace_id, trace.decision_reason),
                    )
                )
            if trace.has_error and trace.decision_reason not in {
                "error-tail-sampled",
                "policy-full-rate",
                "deterministic-sample",
            }:
                ok = False
                issues.append(
                    ValidationIssue(
                        "ERROR_TRACE_NOT_SELECTED",
                        "failed trace {} was committed with reason {}".format(
                            trace.trace_id, trace.decision_reason
                        ),
                    )
                )
        for item in report.traces_discarded:
            if item.reason.startswith("sampling-discarded:") and item.span_count == 0:
                ok = False
                issues.append(ValidationIssue("EMPTY_SAMPLED_DISCARD", item.trace_id))
        return ok

    @staticmethod
    def _check_replay_and_dispatch(report: DrainReport, issues: List[ValidationIssue]) -> bool:
        ok = True
        committed_at = {trace.batch_id: trace.committed_at_ms for trace in report.traces_committed}
        for record in report.dispatch_records:
            ack_at = committed_at.get(record.batch_id)
            if ack_at is not None and record.at_ms > ack_at + 1e-9:
                ok = False
                issues.append(
                    ValidationIssue(
                        "DISPATCH_AFTER_ACK",
                        "batch {} dispatched at {} after ACK at {}".format(
                            record.batch_id, record.at_ms, ack_at
                        ),
                    )
                )
        if report.replay_blocked_acked < 0 or report.replay_blocked_in_flight < 0:
            ok = False
            issues.append(ValidationIssue("REPLAY_COUNTER", "negative replay counter"))
        return ok

    @staticmethod
    def _check_memory_budget(report: DrainReport, issues: List[ValidationIssue]) -> bool:
        ok = report.memory_within_budget and report.memory_peak_bytes <= report.memory_limit_bytes
        ok = ok and report.queue_limits_respected
        if not ok:
            issues.append(
                ValidationIssue(
                    "MEMORY_BUDGET",
                    "peak={} limit={} queue_limits={}".format(
                        report.memory_peak_bytes,
                        report.memory_limit_bytes,
                        report.queue_limits_respected,
                    ),
                )
            )
        return ok

    def _check_throughput(self, report: DrainReport, issues: List[ValidationIssue]) -> bool:
        if report.baseline_throughput_spans_per_s <= 0:
            return True
        ok = report.throughput_ratio + 1e-9 >= self.min_throughput_ratio and report.throughput_target_met
        if not ok:
            issues.append(
                ValidationIssue(
                    "THROUGHPUT_SLO",
                    "ratio={:.4f} below {:.2f}".format(
                        report.throughput_ratio, self.min_throughput_ratio
                    ),
                )
            )
        return ok

    def _check_latency(self, report: DrainReport, issues: List[ValidationIssue]) -> bool:
        ok = report.p99_extra_latency_ms <= self.max_p99_extra_latency_ms and report.latency_target_met
        if not ok:
            issues.append(
                ValidationIssue(
                    "LATENCY_SLO",
                    "P99 extra ingest latency={:.6f} ms above {} ms".format(
                        report.p99_extra_latency_ms, self.max_p99_extra_latency_ms
                    ),
                )
            )
        return ok

    @staticmethod
    def _check_expected_trace_sets(
        report: DrainReport,
        selected_errors: Sequence[str],
        discarded: Sequence[str],
        issues: List[ValidationIssue],
        checks: Dict[str, bool],
    ) -> None:
        committed_ids = {trace.trace_id for trace in report.traces_committed}
        discarded_ids = {item.trace_id for item in report.traces_discarded}
        missing_selected = [trace_id for trace_id in selected_errors if trace_id not in committed_ids]
        if missing_selected:
            checks["expected_error_traces_committed"] = False
            issues.append(
                ValidationIssue(
                    "MISSING_SELECTED_FAILURE_TRACE",
                    "selected failed traces missing from output: {}".format(missing_selected),
                )
            )
        else:
            checks["expected_error_traces_committed"] = True

        missing_discarded = [trace_id for trace_id in discarded if trace_id not in discarded_ids]
        if missing_discarded:
            checks["expected_untraced_traces_discarded"] = False
            issues.append(
                ValidationIssue(
                    "EXPECTED_DISCARD_MISSING",
                    "traces expected to be discarded were not disposed: {}".format(missing_discarded),
                )
            )
        else:
            checks["expected_untraced_traces_discarded"] = True
