import unittest

from runners.cluster.stage_metrics import summarize


def series(count, elapsed, started=1):
    prefix = "hetero_gateway_stage_duration_seconds_"
    return {
        "process_start_time_seconds": started,
        prefix + 'count{stage="route"}': count,
        prefix + 'sum{stage="route"}': elapsed,
        prefix + 'bucket{stage="route",le="0.01"}': count,
        prefix + 'bucket{stage="route",le="+Inf"}': count,
    }


class StageMetricsTest(unittest.TestCase):
    def test_aggregate_deltas_by_request_count(self):
        first = {"pods": {"a": series(5, .01), "b": series(0, 0)}}
        last = {"pods": {"a": series(6, .014), "b": series(3, .003)}}
        stats = summarize(first, last)["gateway.route"]
        self.assertEqual(stats["n"], 4)
        self.assertAlmostEqual(stats["mean_ms"], 1.75)
        self.assertEqual(stats["p95_upper_ms"], 10)

    def test_reject_invalid_intervals(self):
        first = {"pods": {"a": series(1, .001)}}
        for pods in ({}, {"a": series(0, 0)}, {"a": series(2, .002, started=2)}):
            with self.assertRaises(ValueError):
                summarize(first, {"pods": pods})
