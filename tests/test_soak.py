"""Acceptance rules for recorder lifecycle observations, without market fixtures."""

import argparse
import unittest

from deploy.soak import (
    HistogramError, IntervalHistogram, LatencyChecks, failures, latency_options, sample,
    sample_integrity, sample_outliers, sample_skew, sample_workload,
)


class RecorderChecks(unittest.TestCase):
    active = {"id": "binance-futures-SOLUSDT-agg_trades", "state": "live"}

    def setUp(self):
        self.report = dict(service={}, streams={}, ready=0, not_ready=0, readiness_unsupported=0,
                           uptime_drops=0, instance_changes=0, missing_instance_polls=0,
                           pressure_suspensions=0, pressure_reasons={}, expected_polls=2,
                           successful_polls=2, failed_polls=0,
                           latency=dict(passed=True, freshness_passed=True))

    def observe(self, uptime, instance=None, ready=True, suspended=False):
        status = dict(uptime_ms=uptime, subscriptions=[self.active],
                      storage_pressure=dict(suspended=suspended, reason="disk_reserve"))
        if instance is not None:
            status["instance_id"] = instance
        sample(self.report, status, None if ready is None else dict(ready=ready))

    def test_restart_between_polls_with_increasing_uptime(self):
        self.observe(50, "a" * 32)
        self.observe(400, "b" * 32)
        self.assertEqual(self.report["uptime_drops"], 0)
        self.assertEqual(failures(self.report, True), ["recorder restarted"])
        self.assertFalse(failures(self.report, False))

    def test_legacy_uptime_and_current_identity(self):
        self.observe(1000)
        self.observe(2000)
        self.assertFalse(failures(self.report, True))
        self.observe(500)
        self.assertIn("recorder restarted", failures(self.report, True))

    def test_identity_cannot_silently_disappear(self):
        self.observe(1000, "c" * 32)
        self.observe(2000)
        self.assertIn("recorder identity disappeared", failures(self.report, True))

    def test_unready_or_unavailable_readiness_fails_strict_checks(self):
        for ready in (False, None):
            with self.subTest(ready=ready):
                self.report.update(not_ready=0, readiness_unsupported=0)
                self.observe(1000, ready=ready)
                self.assertTrue(failures(self.report, True))
                self.assertFalse(failures(self.report, False))

    def test_strict_workload_detects_pause_and_disappearance_even_after_resume(self):
        self.observe(1)
        sample_workload(self.report, [dict(self.active, state="paused")])
        sample_workload(self.report, [])
        self.observe(3)
        self.assertEqual(self.report["workload_changed_polls"], 2)
        self.assertEqual(self.report["first_workload_change"]["missing"], [self.active["id"]])
        self.assertEqual(failures(self.report, True), ["active workload changed"])
        self.assertFalse(failures(self.report, False))

    def test_strict_workload_checks_both_endpoints_and_new_streams(self):
        sample_workload(self.report, [self.active], {"streams": []})
        sample_workload(self.report, [self.active, {"id": "okx-spot-BTCUSDT-trades"}])
        self.assertEqual(self.report["workload_changed_polls"], 2)
        self.assertIn("active workload changed", failures(self.report, True))

    def test_paused_streams_excluded_and_empty_workload_rejected(self):
        sample_workload(self.report, [dict(self.active, state="paused")])
        self.assertIn("no active workload at startup", failures(self.report, True))
        self.assertFalse(failures(self.report, False))

    def test_clock_skew_counter_does_not_count_repeated_polls(self):
        state = {}
        for count in [0, 1, 1, 1, 1]:
            sample_skew(state, {"clock_skew_rows_total": count})
        self.assertEqual(state["new_clock_skew_rows"], 1)
        sample_skew(state, {"clock_skew_rows_total": 0})
        self.assertEqual(state["clock_skew_counter_resets"], 1)
        self.assertEqual(state["new_clock_skew_rows"], 1)

    def test_workload_pins_revision_and_monotonic_count_for_same_id(self):
        sample_workload(self.report, [dict(self.active, config_version="a" * 64, received=500)])
        sample_workload(self.report, [dict(self.active, config_version="b" * 64, received=15)])
        change = self.report["first_workload_change"]
        self.assertEqual(change["reconfigured"], [self.active["id"]])
        self.assertEqual(change["counter_resets"], [self.active["id"]])
        self.assertEqual(failures(self.report, True), ["active workload changed"])

    def test_bad_workload_tag_never_enters_report(self):
        with self.assertRaisesRegex(ValueError, "configuration version"):
            sample_workload(self.report, [dict(self.active, config_version="invalid tag")])
        self.assertFalse(self.report["expected_config_versions"])

    def test_pressure_and_incomplete_polling(self):
        self.observe(1000, suspended=True)
        self.assertIn("storage suspended", failures(self.report, True))
        self.assertFalse(failures(self.report, False))
        self.report["successful_polls"] -= 1
        for strict in (True, False):
            self.assertIn("incomplete polling", failures(self.report, strict))

    def test_integrity_uses_poll_deltas_and_preserves_repaired_gaps(self):
        self.active = dict(self.active, late_rows=4, integrity=dict(quarantined_windows=2))
        self.observe(1)
        self.observe(2)
        self.assertFalse(failures(self.report, True))
        self.active.update(late_rows=0, gaps=2)
        self.observe(3)
        self.active.update(late_rows=1, gaps=0, integrity=dict(quarantined_windows=3))
        self.observe(4)
        self.observe(5)
        issues = self.report["streams"][self.active["id"]]["integrity"]["issues"]
        self.assertEqual(issues, dict(gaps=2, late_rows=1, quarantined_windows=1))
        self.assertEqual(failures(self.report, True), ["stream integrity"])
        self.assertFalse(failures(self.report, False))

    def test_pending_verification_may_finish_but_suspension_is_retained(self):
        self.active = dict(self.active, pending_checks=1)
        self.observe(1)
        self.assertIn("stream integrity", failures(self.report, True))
        del self.active["pending_checks"]
        self.observe(2)
        self.assertFalse(failures(self.report, True))
        self.active.update(state="suspended")
        self.observe(3)
        self.active.update(state="live")
        self.observe(4)
        self.assertIn("stream integrity", failures(self.report, True))

    def test_settling_candles_do_not_mask_older_gaps_or_fail_strict(self):
        summary = {}

        def observe(total, pending, overdue):
            sample_integrity(summary, dict(state="live", kline_coverage=dict(
                missing_intervals=total, pending_intervals=pending, overdue_intervals=overdue)))

        observe(1, 1, 0)
        observe(0, 0, 0)
        self.assertEqual(summary["pending_candle_polls"], 1)
        self.assertFalse(summary["issues"])
        observe(2, 1, 1)
        observe(0, 0, 0)
        self.assertEqual(summary["issues"], {"missing_intervals": 1})
        with self.assertRaises(ValueError):
            observe(2, 0, 0)

    def test_reconciliation_outcome_survives_expiry_after_pending_clears(self):
        for outcome in ("verified", "recovered", "partial", "unrecoverable"):
            with self.subTest(outcome=outcome):
                self.setUp()
                self.active = dict(id="bybit-futures-BTCUSDT-trades", state="live", pending_checks=1)
                self.observe(1)
                del self.active["pending_checks"]
                self.active["reconciliation"] = outcome
                self.observe(2)
                expected = ["stream integrity"] if outcome in ("partial", "unrecoverable") else []
                self.assertEqual(failures(self.report, True), expected)
                del self.active["reconciliation"]
                self.observe(3)
                self.assertEqual(failures(self.report, True), expected)
                self.assertFalse(failures(self.report, False))

    def test_first_poll_and_capacity_keep_known_incomplete_reconciliations(self):
        for fresh in (False, True):
            summary = {}
            sample_integrity(summary, dict(reconciliation="partial"), fresh_process=fresh)
            self.assertEqual(summary["issues"], {"reconciliation_partial_polls": 1})
            with self.assertRaises(ValueError):
                sample_integrity(summary, dict(reconciliation="unknown"))

    def test_book_delivery_quarantine_and_candle_checks(self):
        data = dict(book_sync=dict(sequence_gaps=1, checksum_errors=2),
                    live_delivery=dict(lag_resets=3), admitted_delivery=dict(lag_resets=4),
                    integrity=dict(quarantined_journals=5, check_errors=7, deferred_revisions=8),
                    kline_coverage=dict(missing_intervals=6))
        summary = {}
        sample_integrity(summary, dict(data, state="paused"), fresh_process=True)
        self.assertFalse(summary)
        sample_integrity(summary, data, fresh_process=True)
        expected = dict(sequence_gaps=1, checksum_errors=2, lag_resets=3, admitted_lag_resets=4,
                        quarantined_journals=5, missing_intervals=6, check_errors=7)
        self.assertEqual(summary["issues"], expected)
        self.active = dict(self.active, book_sync=dict(sequence_gaps=0, checksum_errors=0),
                           live_delivery=dict(lag_resets=0), admitted_delivery=dict(lag_resets=0),
                           integrity=dict(quarantined_journals=0, check_errors=0))
        self.observe(1)
        self.active.update(data)
        self.observe(2)
        self.assertEqual(self.report["streams"][self.active["id"]]["integrity"]["issues"], expected)
        self.assertIn("stream integrity", failures(self.report, True))

    def test_outlier_stage_vectors_are_bounded_and_keep_the_same_row(self):
        summary = {}
        for total, admission, count in [(5, 1, 1), (3, 2, 2), (3, 2, 2)]:
            row = dict(total_ms=total, admission_ms=admission, ignored="do not copy")
            sample_outliers(summary, dict(receive_outliers=dict(rows_total=count, latest=row, worst=row)))
        self.assertEqual(summary["receive_outlier_rows_total"]["last"], 2)
        self.assertEqual(summary["worst_receive_outlier"], dict(total_ms=5, admission_ms=1))
        self.assertEqual(summary["latest_receive_outlier"], dict(total_ms=3, admission_ms=2))


class LatencyPolicyChecks(unittest.TestCase):
    def checks(self, *args):
        parser = argparse.ArgumentParser()
        latency_options(parser, "1m")
        return LatencyChecks(parser, parser.parse_args(["--strict", *args]))

    def test_existing_samples_cannot_certify_a_short_poll(self):
        for window in ("1m", "total"):
            checks = self.checks("--receive-window", window)
            stream = dict(id="binance-spot-BTCUSDT-trades", receive_p999_ms=1.0,
                          timing={"receive_windows": {"1m": dict(samples=1100, p999_ms=1.0)}})
            def observe(received):
                histogram = dict(epoch="a" * 32, bins=[[1.0, received]])
                checks.observe(dict(stream, received=received, receive_histogram=histogram))

            for received in (2000, 2001, 2999):
                observe(received)
                self.assertFalse(checks.report()["passed"])
            observe(3000)
            self.assertEqual(checks.report()["passed"], window == "total")
            observe(3100)
            self.assertTrue(checks.report()["passed"])
            fresh = self.checks("--receive-window", window)
            fresh.observe(dict(stream, received=1100), fresh_process=True)
            self.assertTrue(fresh.report()["passed"])

    def test_total_removes_historical_samples_and_applies_nearest_rank(self):
        checks = self.checks("--receive-window", "total")
        label = "binance-spot-BTCUSDT-trades"

        def observe(bins):
            checks.observe(dict(id=label, received=sum(n for _, n in bins), receive_p999_ms=0.01,
                                receive_histogram=dict(epoch="a" * 32, bins=bins)))
            return checks.report()["streams"][label]

        observe([[0.01, 1_000_000], [14.5, 10]])
        # A single slow observation at the 1,000-row mark is outside p99.9.
        row = observe([[0.01, 1_000_000], [1.999, 999], [2, 1], [14.5, 10]])
        self.assertEqual(row["max_samples"], 1000)
        self.assertEqual(row["last_p999_ms"], 1.999)
        self.assertTrue(checks.report()["passed"])
        # A second slow observation crosses the threshold despite fast history.
        row = observe([[0.01, 1_000_000], [1.999, 999], [2, 2], [14.5, 10]])
        self.assertEqual(row["peak_p999_ms"], 2)
        self.assertFalse(checks.report()["passed"])
        row = observe([[0.01, 1_000_999], [1.999, 999], [2, 2], [14.5, 10]])
        self.assertEqual(row["last_p999_ms"], 1.999)
        self.assertFalse(checks.report()["passed"])
        self.assertNotIn("bins", row)

    def test_total_detects_stream_replacement_and_counter_regression(self):
        label = "binance-spot-BTCUSDT-trades"
        for epoch, bins in [("b", [[1, 4000]]), ("a", [[1, 2500], [2, 1500]])]:
            checks = self.checks("--receive-window", "total")
            for identifier, pairs in [("a", [[1, 2000]]), ("a", [[1, 3000]]), (epoch, bins)]:
                checks.observe(dict(id=label, received=sum(n for _, n in pairs),
                                    receive_histogram=dict(epoch=identifier * 32, bins=pairs)))
            report = checks.report()
            self.assertEqual(report["histogram_reset_streams"], [label])
            self.assertFalse(report["passed"])
            self.assertEqual(report["streams"][label]["new_samples"], 0)

    def test_total_rejects_missing_bad_or_inconsistent_histograms(self):
        hist = IntervalHistogram()
        self.assertEqual(hist.measure(dict(epoch="a" * 32, bins=[]), 0), (0, None))
        with self.assertRaises(HistogramError):
            hist.measure(None, 0)
        for bins in ([[0, 1]], [[1, 1], [1, 1]], [[2, 1], [0, 1]], [[1, 0], [2, 2]],
                     [[float("nan"), 2]], [[1]], [[-1, 2]], [[0, 1.5], [1, 0.5]]):
            with self.assertRaises(HistogramError):
                hist.measure(dict(epoch="a" * 32, bins=bins), 2)
        self.assertEqual(hist.measure(dict(epoch="a" * 32, bins=[[0, 2]]), 2), (2, 0))

    def test_total_process_measurement_excludes_old_receipts(self):
        checks = self.checks("--receive-window", "total")
        report = {"service": {}, "streams": {}, "ready": 0}
        for uptime, bins in [(1, [[0.5, 10_000]]), (2, [[0.5, 10_000], [2.5, 1000]])]:
            total = sum(n for _, n in bins)
            histogram = dict(epoch="a" * 32, bins=bins)
            stream = dict(id="binance-spot-BTCUSDT-trades", received=total, receive_histogram=histogram)
            status = dict(samples=total, uptime_ms=uptime, receive_histogram=histogram, subscriptions=[stream])
            sample(report, status, dict(ready=True), checks)
        self.assertEqual(report["service"]["measured_samples"]["last"], 1000)
        self.assertEqual(report["service"]["measured_receive_p999_ms"]["last"], 2.5)
        self.assertFalse(checks.report()["passed"])

    def test_named_exception_enforces_progress_and_keeps_other_streams_strict(self):
        label = "okx-futures-BTCUSDT-open_interest"
        checks = self.checks("--freshness-only", label + "=15000")
        stream = dict(id=label, feed="open_interest", state="live",
                      freshness=dict(ready=True, receive_age_ms=500, source_age_ms=900))
        for count in (5, 5, 6):
            current = dict(stream, received=count)
            checks.observe(current)
            checks.observe_freshness([current])
            self.assertEqual(checks.report()["passed"], count > 5)
        report = checks.report()
        self.assertEqual(report["exchanges"]["okx"]["passed"], 0)
        self.assertTrue(report["admission_passed"])
        self.assertEqual(report["streams"][label]["status"], "freshness_only")
        checks.observe(dict(id="okx-spot-BTCUSDT-trades", received=1))
        self.assertEqual(checks.report()["insufficient_streams"], 1)
        self.assertFalse(checks.report()["passed"])
        stream["freshness"]["source_age_ms"] = 15000
        checks.observe_freshness([dict(stream, received=7)])
        self.assertFalse(checks.report()["freshness_passed"])

    def test_availability_requires_a_ready_liquidation_stream(self):
        label = "binance-futures-BTCUSDT-liquidations"
        for feed in ("liquidations", "trades"):
            checks = self.checks("--availability-only", label)
            stream = dict(id=label, feed=feed, state="live", received=0, freshness=dict(ready=True))
            checks.observe(stream)
            checks.observe_freshness([stream])
            self.assertFalse(checks.report()["passed"])
            checks.observe_freshness([stream])
            self.assertEqual(checks.report()["passed"], feed == "liquidations")
            checks.observe_freshness([dict(stream, state="retrying")])
            self.assertFalse(checks.report()["passed"])

    def test_outlier_decode_stages_stay_correlated(self):
        summary = {}
        latest = dict(total_ms=3, input_ms=2, shared_dispatch_ms=1, decode_ms=1, inflate_ms=None)
        worst = dict(total_ms=4, input_ms=3, inflate_ms=2, decode_ms=1)
        sample_outliers(summary, dict(receive_outliers=dict(rows_total=2, latest=latest, worst=worst)))
        self.assertNotIn("inflate_ms", summary["latest_receive_outlier"])
        self.assertEqual(summary["latest_receive_outlier"]["shared_dispatch_ms"], 1)
        self.assertEqual(summary["worst_receive_outlier"], worst)
