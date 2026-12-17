#!/usr/bin/env python3
"""External role-aware Whitewater autoscaler.

Runs strictly OUTSIDE data Nodes (never mounts Docker/K8s credentials into a
Node). Polls Node metrics and Control Plane voter membership, evaluates
per-role sustained pressure with hysteresis, cooldowns, and one-Node steps,
excludes Control Plane voters from automatic scale-in, and requires completed
storage draining (`safe_to_remove`) before removing any storage-capable Node.
"""
from __future__ import annotations

import argparse
import dataclasses
import json
import sys
import time
import urllib.request
from typing import Any


@dataclasses.dataclass
class RolePolicy:
    min_nodes: int
    max_nodes: int = 20
    scale_out_threshold: float = 0.75
    scale_in_threshold: float = 0.20
    scale_out_samples: int = 6
    scale_in_samples: int = 30
    cooldown_samples: int = 12


@dataclasses.dataclass
class NodeObservation:
    node_id: str
    is_control_voter: bool
    storage: bool
    compute: bool
    gateway: bool
    draining: bool = False
    safe_to_remove: bool = False
    storage_pressure: float = 0.0
    compute_pressure: float = 0.0
    gateway_pressure: float = 0.0


class RoleWindow:
    def __init__(self) -> None:
        self.high = 0
        self.low = 0
        self.cooldown = 0

    def step(self, pol: RolePolicy, pressure: float, current: int, candidates: list[NodeObservation], role: str) -> dict[str, Any]:
        if self.cooldown > 0:
            self.cooldown -= 1
            self.high = 0
            self.low = 0
            return {"action": "hold", "role": role, "reason": f"cooldown ({self.cooldown} remaining)"}
        if pressure >= pol.scale_out_threshold:
            self.high += 1
            self.low = 0
            if self.high >= pol.scale_out_samples and current < pol.max_nodes:
                self.high = 0
                self.cooldown = pol.cooldown_samples
                return {
                    "action": "scale_out",
                    "role": role,
                    "current_nodes": current,
                    "target_nodes": current + 1,
                    "pressure": round(pressure, 4),
                    "explanation": f"sustained {role} pressure ({pressure:.2f} >= {pol.scale_out_threshold:.2f}); add 1 {role} Node",
                }
            return {"action": "hold", "role": role, "reason": f"high pressure sample {self.high}/{pol.scale_out_samples}"}
        if pressure <= pol.scale_in_threshold:
            self.low += 1
            self.high = 0
            if self.low >= pol.scale_in_samples and current > pol.min_nodes:
                if not candidates:
                    self.low = 0
                    return {
                        "action": "scale_in_blocked",
                        "role": role,
                        "pressure": round(pressure, 4),
                        "reason": "no removable non-voter candidate (voters excluded; storage Nodes require drain completion)",
                    }
                self.low = 0
                self.cooldown = pol.cooldown_samples
                victim = candidates[0]
                return {
                    "action": "scale_in",
                    "role": role,
                    "candidate_node_id": victim.node_id,
                    "current_nodes": current,
                    "target_nodes": current - 1,
                    "pressure": round(pressure, 4),
                    "requires_storage_drain": victim.storage,
                    "explanation": f"sustained low {role} pressure ({pressure:.2f} <= {pol.scale_in_threshold:.2f}); remove non-voter {victim.node_id}",
                }
            return {"action": "hold", "role": role, "reason": f"low pressure sample {self.low}/{pol.scale_in_samples}"}
        self.high = 0
        self.low = 0
        return {"action": "hold", "role": role, "reason": f"stable band ({pressure:.2f})"}


class ExternalAutoscaler:
    def __init__(self, policies: dict[str, RolePolicy] | None = None) -> None:
        self.policies = policies or {
            "storage": RolePolicy(min_nodes=3),
            "compute": RolePolicy(min_nodes=1, scale_out_samples=4, scale_in_samples=12, cooldown_samples=6),
            "gateway": RolePolicy(min_nodes=1, scale_out_samples=4, scale_in_samples=12, cooldown_samples=6),
        }
        self.windows = {role: RoleWindow() for role in ("storage", "compute", "gateway")}

    def evaluate(self, nodes: list[NodeObservation]) -> list[dict[str, Any]]:
        out = []
        for role in ("storage", "compute", "gateway"):
            matching = [n for n in nodes if getattr(n, role)]
            if not matching:
                out.append({"action": "hold", "role": role, "reason": f"no {role} nodes"})
                continue
            pressure = max(getattr(n, f"{role}_pressure") for n in matching)
            candidates = [
                n for n in matching
                if not n.is_control_voter and (n.safe_to_remove if role == "storage" else not n.storage)
            ]
            out.append(self.windows[role].step(self.policies[role], pressure, len(matching), candidates, role))
        return out


def fetch_json(url: str, api_key: str) -> dict[str, Any]:
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {api_key}"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))


def poll_fleet(endpoints: list[str], api_key: str) -> list[NodeObservation]:
    voter_ids: set[int] = set()
    for ep in endpoints:
        try:
            cp = fetch_json(f"{ep.rstrip('/')}/v1/admin/control-plane", api_key)
            voter_ids = set(cp.get("membership", []))
            break
        except Exception:
            continue
    observations: list[NodeObservation] = []
    for idx, ep in enumerate(endpoints, start=1):
        m = fetch_json(f"{ep.rstrip('/')}/v1/node/metrics", api_key)
        caps = m.get("capabilities") or {"storage": True, "compute": True, "gateway": True}
        rp = m.get("role_pressure") or {}
        nid = m.get("storage_node_id") or m.get("node_id") or f"node-{idx}"
        control_id = m.get("control_node_id")
        is_voter = (control_id in voter_ids) if control_id is not None else (idx in voter_ids)
        observations.append(NodeObservation(
            node_id=str(nid),
            is_control_voter=is_voter,
            storage=bool(caps.get("storage", True)),
            compute=bool(caps.get("compute", True)),
            gateway=bool(caps.get("gateway", True)),
            draining=bool(m.get("draining", False)),
            safe_to_remove=bool(m.get("safe_to_remove", False)),
            storage_pressure=float(rp.get("storage_pressure", 0.0)),
            compute_pressure=float(rp.get("compute_pressure", 0.0)),
            gateway_pressure=float(rp.get("gateway_pressure", 0.0)),
        ))
    return observations


def main() -> int:
    ap = argparse.ArgumentParser(description="External role-aware Whitewater autoscaler")
    ap.add_argument("--endpoints", required=True, help="Comma-separated Node HTTP URLs")
    ap.add_argument("--api-key", default="dev-admin-key")
    ap.add_argument("--interval", type=float, default=5.0)
    ap.add_argument("--once", action="store_true")
    args = ap.parse_args()
    eps = [e.strip() for e in args.endpoints.split(",") if e.strip()]
    scaler = ExternalAutoscaler()
    while True:
        obs = poll_fleet(eps, args.api_key)
        print(json.dumps({"nodes": len(obs), "decisions": scaler.evaluate(obs)}))
        sys.stdout.flush()
        if args.once:
            return 0
        time.sleep(args.interval)


if __name__ == "__main__":
    raise SystemExit(main())
