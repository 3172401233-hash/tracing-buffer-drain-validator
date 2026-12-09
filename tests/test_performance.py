import unittest

from trace_drain.performance import generate_chain_workload, measure_throughput_slo


class PerformanceModelTest(unittest.TestCase):
    def test_workload_is_chain_shaped(self) -> None:
        spans = generate_chain_workload(span_count=17, spans_per_trace=5)
        self.assertEqual(len(spans), 17)
        by_trace = {}
        for span in spans:
            by_trace.setdefault(span.trace_id, []).append(span)
        self.assertEqual(len(by_trace), 4)
        first_trace = next(iter(by_trace.values()))
        self.assertIsNone(first_trace[0].parent_span_id)
        self.assertEqual(first_trace[1].parent_span_id, first_trace[0].span_id)

    def test_modeled_slo_meets_target(self) -> None:
        measurement = measure_throughput_slo(
            span_count=1_600,
            spans_per_trace=4,
        )
        self.assertGreaterEqual(measurement.modeled_ratio, 0.85)
        self.assertLessEqual(measurement.ingest_p99_ms, 2.0)


if __name__ == "__main__":
    unittest.main()
