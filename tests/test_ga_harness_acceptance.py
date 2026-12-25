import importlib.util
import pathlib
import sys
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent


def _load(rel: str, name: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


class GaHarnessAcceptanceTests(unittest.TestCase):
    def test_soak_gate_passes_clean_summary_and_renders_markdown(self):
        mod = _load("scripts/soak-chaos-gate.py", "soak_chaos_gate")
        summary = {
            "timestamp_utc": "2026-04-17T00:00:00+00:00",
            "git_sha": "abc1234",
            "project": "whitewater-soak",
            "target_duration_s": 120,
            "duration_s": 120.4,
            "writers": 4,
            "batch_size": 64,
            "chaos_interval_s": 40,
            "acked_writes": 50000,
            "avg_write_rps": 415.2,
            "write_p50_ms": 12.4,
            "write_p95_ms": 48.1,
            "verified_keys": 50000,
            "missing_keys": 0,
            "reader_verified_keys": 50000,
            "reader_missing_keys": 0,
            "chaos_injected": 2,
            "chaos_recovered": 2,
            "chaos_failures": 0,
            "chaos_events": [
                {"elapsed_s": 40.0, "action": "restart_follower", "target": "node2", "recovery_s": 6.1, "status": "recovered"},
                {"elapsed_s": 85.0, "action": "restart_owner", "target": "node1", "recovery_s": 8.4, "status": "recovered"},
            ],
            "tail_throughput_ratio": 0.94,
            "peak_rss_mb": 142.0,
            "max_rss_growth_mb": 24.5,
        }
        ok, failures = mod.evaluate_gate(summary)
        self.assertTrue(ok, failures)
        self.assertEqual(failures, [])
        md = mod.render_markdown_report(summary, ok, failures)
        self.assertIn("(PASS)", md)
        self.assertIn("restart_owner", md)

    def test_soak_gate_fails_on_data_loss_chaos_failure_or_rss_leak(self):
        mod = _load("scripts/soak-chaos-gate.py", "soak_chaos_gate")
        bad = {
            "interrupted": True,
            "acked_writes": 1000,
            "missing_keys": 3,
            "reader_missing_keys": 1,
            "chaos_failures": 1,
            "tail_throughput_ratio": 0.10,
            "max_rss_growth_mb": 900.0,
        }
        ok, failures = mod.evaluate_gate(bad)
        self.assertFalse(ok)
        self.assertEqual(len(failures), 6)

    def test_key_bitset_tracks_exact_membership_and_missing_counts(self):
        mod = _load("scripts/soak-chaos-gate.py", "soak_chaos_gate")
        expected = mod.KeyBitset(4)
        self.assertEqual(expected.mark_range(0, 0, 64), 64)
        self.assertEqual(expected.mark_range(2, 1000, 128), 128)
        # Re-marking the same range is idempotent.
        self.assertEqual(expected.mark_range(0, 0, 64), 0)
        self.assertEqual(expected.count(), 192)

        observed = mod.KeyBitset(4)
        for seq in range(64):
            self.assertTrue(observed.mark_key(f"w0-k{seq:07d}"))
        for seq in range(1000, 1125):
            self.assertTrue(observed.mark_key(f"w2-k{seq:07d}"))
        # Out-of-range / malformed keys are safely ignored.
        self.assertFalse(observed.mark_key("invalid-key"))
        self.assertFalse(observed.mark_key("w9-k0000001"))
        self.assertEqual(observed.count(), 189)
        self.assertEqual(expected.missing_from(observed), 3)

        cloned = observed.clone()
        for seq in range(1125, 1128):
            cloned.mark_key(f"w2-k{seq:07d}")
        self.assertEqual(expected.missing_from(cloned), 0)
        # Original was not mutated by clone update.
        self.assertEqual(expected.missing_from(observed), 3)

    def test_latency_reservoir_caps_memory_and_reports_percentiles(self):
        mod = _load("scripts/soak-chaos-gate.py", "soak_chaos_gate")
        res = mod.LatencyReservoir(max_samples=100, seed=42)
        for i in range(1, 5001):
            res.add(float(i))
        self.assertEqual(res.sample_count, 100)
        self.assertEqual(res.total_seen, 5000)
        p50, p95 = res.percentiles()
        self.assertGreater(p50, 1000.0)
        self.assertLess(p50, 4000.0)
        self.assertGreater(p95, p50)

    def test_mixed_version_upgrade_has_true_distinct_old_gate(self):
        src = (ROOT / "scripts" / "test-mixed-version-upgrade.py").read_text("utf-8")
        self.assertIn("WHITEWATER_OLD_REF", src)
        self.assertIn("WHITEWATER_REQUIRE_DISTINCT_OLD", src)
        self.assertIn("build_image_from_git_ref", src)
        self.assertIn("CREATE FEED {enc_feed} ENCRYPTED", src)
        self.assertIn("START AT BEGINNING", src)

    def test_verify_and_soak_workflows_wired(self):
        verify = (ROOT / ".github" / "workflows" / "verify.yml").read_text("utf-8")
        self.assertIn("WHITEWATER_REQUIRE_DISTINCT_OLD", verify)
        self.assertIn("WHITEWATER_OLD_REF", verify)
        self.assertIn("&& '0' || '1'", verify)
        self.assertNotIn("&& 0 || 1", verify)
        soak = (ROOT / ".github" / "workflows" / "soak.yml").read_text("utf-8")
        self.assertIn("soak-chaos-gate.py", soak)
        self.assertIn("workflow_dispatch:", soak)
        self.assertIn("schedule:", soak)
        self.assertIn("--target-rps", soak)
        self.assertIn("--prune-build-cache", soak)
        self.assertIn("GITHUB_STEP_SUMMARY", soak)


if __name__ == "__main__":
    unittest.main()
