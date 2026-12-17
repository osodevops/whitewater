import importlib.util
import pathlib
import sys
import unittest

_SPEC = importlib.util.spec_from_file_location(
    "autoscaler",
    pathlib.Path(__file__).resolve().parents[1] / "scripts" / "autoscaler.py",
)
autoscaler = importlib.util.module_from_spec(_SPEC)
sys.modules["autoscaler"] = autoscaler
assert _SPEC and _SPEC.loader
_SPEC.loader.exec_module(autoscaler)


class RoleAutoscalerAcceptanceTests(unittest.TestCase):
    def _scaler(self):
        return autoscaler.ExternalAutoscaler({
            "storage": autoscaler.RolePolicy(min_nodes=3, max_nodes=8, scale_out_samples=2, scale_in_samples=2, cooldown_samples=2),
            "compute": autoscaler.RolePolicy(min_nodes=1, max_nodes=8, scale_out_samples=2, scale_in_samples=2, cooldown_samples=2),
            "gateway": autoscaler.RolePolicy(min_nodes=1, max_nodes=8, scale_out_samples=2, scale_in_samples=2, cooldown_samples=2),
        })

    def test_5_to_8_to_5_one_node_steps_with_voter_exclusion_and_drain(self):
        scaler = self._scaler()
        # Start with 5 storage nodes: 3 Control Plane voters + 2 non-voters.
        nodes = [
            autoscaler.NodeObservation(f"v{i}", True, True, True, True, False, False, 0.85, 0.2, 0.2)
            for i in (1, 2, 3)
        ] + [
            autoscaler.NodeObservation(f"s{i}", False, True, False, False, False, False, 0.85, 0.0, 0.0)
            for i in (4, 5)
        ]
        # Scale out 5 -> 6 -> 7 -> 8 in strict 1-node steps with cooldowns.
        for expected_target in (6, 7, 8):
            d1 = scaler.evaluate(nodes)[0]
            self.assertEqual(d1["action"], "hold")
            d2 = scaler.evaluate(nodes)[0]
            self.assertEqual(d2["action"], "scale_out")
            self.assertEqual(d2["target_nodes"], expected_target)
            nodes.append(autoscaler.NodeObservation(f"s{expected_target}", False, True, False, False, False, False, 0.85, 0.0, 0.0))
            # Respect 2-sample cooldown
            for _ in range(2):
                self.assertEqual(scaler.evaluate(nodes)[0]["action"], "hold")

        # Drop pressure; scale-in MUST be blocked while non-voters are undrained.
        for n in nodes:
            n.storage_pressure = 0.05
        scaler.evaluate(nodes)
        blocked = scaler.evaluate(nodes)[0]
        self.assertEqual(blocked["action"], "scale_in_blocked")

        # Drain and remove 8 -> 7 -> 6 -> 5 one Node at a time; voters never selected.
        for expected_target in (7, 6, 5):
            nodes[-1].draining = True
            nodes[-1].safe_to_remove = True
            scaler.evaluate(nodes)
            d = scaler.evaluate(nodes)[0]
            self.assertEqual(d["action"], "scale_in")
            self.assertEqual(d["target_nodes"], expected_target)
            self.assertTrue(d["candidate_node_id"].startswith("s"))
            nodes = [n for n in nodes if n.node_id != d["candidate_node_id"]]
            for _ in range(2):
                self.assertEqual(scaler.evaluate(nodes)[0]["action"], "hold")

    def test_stateless_compute_and_gateway_scale_without_storage_drain(self):
        scaler = self._scaler()
        nodes = [
            autoscaler.NodeObservation(f"v{i}", True, True, True, True, False, False, 0.4, 0.05, 0.05)
            for i in (1, 2, 3)
        ] + [
            autoscaler.NodeObservation("comp-4", False, False, True, False, False, False, 0.0, 0.05, 0.0),
            autoscaler.NodeObservation("gw-5", False, False, False, True, False, False, 0.0, 0.0, 0.05),
        ]
        scaler.evaluate(nodes)
        decisions = {d["role"]: d for d in scaler.evaluate(nodes)}
        self.assertEqual(decisions["compute"]["action"], "scale_in")
        self.assertEqual(decisions["compute"]["candidate_node_id"], "comp-4")
        self.assertFalse(decisions["compute"]["requires_storage_drain"])
        self.assertEqual(decisions["gateway"]["action"], "scale_in")
        self.assertEqual(decisions["gateway"]["candidate_node_id"], "gw-5")
        self.assertFalse(decisions["gateway"]["requires_storage_drain"])


if __name__ == "__main__":
    unittest.main()
