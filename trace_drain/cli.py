"""Command line entry point for the trace drain validator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Optional, Sequence

from .performance import measure_throughput_slo
from .scenario import run_chaos


def _write_json(path: Optional[str], payload: dict) -> Optional[Path]:
    if not path:
        return None
    output = Path(path)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return output


def _print_chaos_summary(run) -> None:
    report = run.report
    print("Trace drain chaos scenario: {}".format(report.scenario))
    print(
        "  drain elapsed: {:.1f} ms (limit {:.0f} ms) -> {}".format(
            report.drain_elapsed_ms, report.deadline_ms, "PASS" if report.deadline_met else "FAIL"
        )
    )
    print(
        "  spans ingested={} accepted={} duplicate={} cross-generation={}".format(
            report.spans_ingested,
            report.unique_span_events,
            report.duplicate_span_events,
            report.cross_generation_rejected,
        )
    )
    print(
        "  committed traces={} spans={} batches={}".format(
            len(report.traces_committed),
            len(report.committed_span_keys),
            report.batches_created,
        )
    )
    print("  discarded traces={}".format(len(report.traces_discarded)))
    for item in report.traces_discarded:
        print("    - {}: {}".format(item.trace_id, item.reason))
    print(
        "  ACKs={} out-of-order={} replay blocked acked/in-flight={}/{}".format(
            report.ack_events,
            report.out_of_order_acks,
            report.replay_blocked_acked,
            report.replay_blocked_in_flight,
        )
    )
    print(
        "  memory peak={} bytes / limit={} -> {}".format(
            report.memory_peak_bytes,
            report.memory_limit_bytes,
            "PASS" if report.memory_within_budget else "FAIL",
        )
    )
    print(
        "  P99 ingest extra={:.6f} ms (limit 2.0 ms) -> {}".format(
            report.p99_extra_latency_ms,
            "PASS" if report.latency_target_met else "FAIL",
        )
    )
    print(
        "  modeled throughput ratio={:.4f} (limit 0.85) -> {}".format(
            report.throughput_ratio,
            "PASS" if report.throughput_target_met else "FAIL",
        )
    )
    print("  validation: {}".format("PASS" if run.validation.passed else "FAIL"))
    for issue in run.validation.issues:
        print("    [{}] {}".format(issue.code, issue.message))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m trace_drain",
        description="Validate trace buffer drain during rolling updates.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    chaos = subparsers.add_parser("chaos", help="run the deterministic incident scenario")
    chaos.add_argument("--output", default="artifacts/trace-drain-report.json", help="write JSON report")
    chaos.add_argument("--no-performance", action="store_true", help="skip throughput benchmark")
    chaos.add_argument("--no-output", action="store_true", help="do not write a JSON report")

    benchmark = subparsers.add_parser("benchmark", help="measure local processing and modeled SLO")
    benchmark.add_argument("--spans", type=int, default=8_000)
    benchmark.add_argument("--spans-per-trace", type=int, default=8)
    benchmark.add_argument("--export-cost-ns", type=int, default=500_000)
    benchmark.add_argument("--output", default=None)

    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "chaos":
        run = run_chaos(include_performance=not args.no_performance)
        _print_chaos_summary(run)
        if not args.no_output:
            payload = {
                "report": run.report.to_dict(),
                "validation": run.validation.to_dict(),
                "performance": run.performance,
            }
            output = _write_json(args.output, payload)
            if output is not None:
                print("  report written: {}".format(output))
        return 0 if run.validation.passed else 1

    if args.command == "benchmark":
        measurement = measure_throughput_slo(
            span_count=args.spans,
            spans_per_trace=args.spans_per_trace,
            common_export_cost_ns_per_span=args.export_cost_ns,
        )
        data = measurement.as_dict()
        print(json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True))
        if args.output:
            _write_json(args.output, data)
        return 0 if measurement.modeled_ratio >= 0.85 and measurement.ingest_p99_ms <= 2.0 else 1

    parser.error("unknown command")
    return 2


if __name__ == "__main__":
    sys.exit(main())
