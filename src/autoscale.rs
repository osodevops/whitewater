use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct AutoscalePolicy {
    pub min_nodes: usize,
    pub max_nodes: usize,
    pub scale_out_threshold: f64,
    pub scale_in_threshold: f64,
    pub scale_out_samples: u32,
    pub scale_in_samples: u32,
    pub cooldown_samples: u32,
}

impl AutoscalePolicy {
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.min_nodes < 3 || self.min_nodes > self.max_nodes {
            return Err("min_nodes must be at least three and not exceed max_nodes");
        }
        if !self.scale_in_threshold.is_finite()
            || !self.scale_out_threshold.is_finite()
            || self.scale_in_threshold < 0.0
            || self.scale_out_threshold <= self.scale_in_threshold
        {
            return Err("scale thresholds must be finite and scale_out_threshold must exceed scale_in_threshold");
        }
        if self.scale_out_samples == 0 || self.scale_in_samples == 0 {
            return Err("scale sample counts must be greater than zero");
        }
        Ok(())
    }
}

impl Default for AutoscalePolicy {
    fn default() -> Self {
        Self {
            min_nodes: 3,
            max_nodes: 20,
            scale_out_threshold: 0.75,
            scale_in_threshold: 0.20,
            scale_out_samples: 6,
            scale_in_samples: 30,
            cooldown_samples: 12,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum ScaleDecision {
    Hold {
        reason: String,
    },
    ScaleOut {
        current_nodes: usize,
        target_nodes: usize,
        pressure: f64,
    },
    ScaleIn {
        current_nodes: usize,
        target_nodes: usize,
        pressure: f64,
    },
    ScaleInBlocked {
        reason: String,
        pressure: f64,
    },
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct RolePressureSnapshot {
    pub storage_pressure: f64,
    pub compute_pressure: f64,
    pub gateway_pressure: f64,
}

#[derive(Clone, Debug, Default)]
struct HysteresisWindow {
    high_samples: u32,
    low_samples: u32,
    cooldown_remaining: u32,
}

#[derive(Clone, Debug, Default)]
pub struct AutoscaleController {
    window: HysteresisWindow,
    pub role_aware: RoleAwareAutoscaler,
}

impl AutoscaleController {
    pub fn evaluate(
        &mut self,
        policy: &AutoscalePolicy,
        pressure: f64,
        current_nodes: usize,
        removable_nodes: usize,
    ) -> ScaleDecision {
        self.window
            .evaluate(policy, pressure, current_nodes, removable_nodes)
    }
}

impl HysteresisWindow {
    fn evaluate(
        &mut self,
        policy: &AutoscalePolicy,
        pressure: f64,
        current_nodes: usize,
        removable_nodes: usize,
    ) -> ScaleDecision {
        if self.cooldown_remaining > 0 {
            self.cooldown_remaining -= 1;
            self.high_samples = 0;
            self.low_samples = 0;
            return ScaleDecision::Hold {
                reason: format!("cooldown: {} samples remaining", self.cooldown_remaining),
            };
        }

        if pressure >= policy.scale_out_threshold {
            self.high_samples = self.high_samples.saturating_add(1);
            self.low_samples = 0;
            if self.high_samples < policy.scale_out_samples {
                return ScaleDecision::Hold {
                    reason: format!(
                        "high pressure must persist for {} more samples",
                        policy.scale_out_samples - self.high_samples
                    ),
                };
            }
            self.high_samples = 0;
            if current_nodes >= policy.max_nodes {
                return ScaleDecision::Hold {
                    reason: "maximum node count reached".to_owned(),
                };
            }
            self.cooldown_remaining = policy.cooldown_samples;
            return ScaleDecision::ScaleOut {
                current_nodes,
                target_nodes: current_nodes + 1,
                pressure,
            };
        }

        if pressure <= policy.scale_in_threshold {
            self.low_samples = self.low_samples.saturating_add(1);
            self.high_samples = 0;
            if self.low_samples < policy.scale_in_samples {
                return ScaleDecision::Hold {
                    reason: format!(
                        "low pressure must persist for {} more samples",
                        policy.scale_in_samples - self.low_samples
                    ),
                };
            }
            self.low_samples = 0;
            if current_nodes <= policy.min_nodes {
                return ScaleDecision::Hold {
                    reason: "minimum node count reached".to_owned(),
                };
            }
            if removable_nodes == 0 {
                return ScaleDecision::ScaleInBlocked {
                    reason: "no empty or fully drained node is safe to remove".to_owned(),
                    pressure,
                };
            }
            self.cooldown_remaining = policy.cooldown_samples;
            return ScaleDecision::ScaleIn {
                current_nodes,
                target_nodes: current_nodes - 1,
                pressure,
            };
        }

        self.high_samples = 0;
        self.low_samples = 0;
        ScaleDecision::Hold {
            reason: "pressure is inside the stable band".to_owned(),
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum ScaleRole {
    Storage,
    Compute,
    Gateway,
}

impl ScaleRole {
    pub fn constrained_resource(self) -> &'static str {
        match self {
            ScaleRole::Storage => "storage_disk_and_append_quorum",
            ScaleRole::Compute => "compute_pipe_and_index_cpu",
            ScaleRole::Gateway => "gateway_client_connections",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct FleetNodeObservation {
    pub node_id: String,
    #[serde(default)]
    pub is_control_voter: bool,
    pub storage: bool,
    pub compute: bool,
    pub gateway: bool,
    #[serde(default)]
    pub draining: bool,
    #[serde(default)]
    pub safe_to_remove: bool,
    #[serde(default)]
    pub storage_pressure: f64,
    #[serde(default)]
    pub compute_pressure: f64,
    #[serde(default)]
    pub gateway_pressure: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct RoleBaselinePolicy {
    pub storage: AutoscalePolicy,
    pub compute: AutoscalePolicy,
    pub gateway: AutoscalePolicy,
}

impl Default for RoleBaselinePolicy {
    fn default() -> Self {
        let stateless = AutoscalePolicy {
            min_nodes: 1,
            max_nodes: 20,
            scale_out_threshold: 0.75,
            scale_in_threshold: 0.20,
            scale_out_samples: 4,
            scale_in_samples: 12,
            cooldown_samples: 6,
        };
        Self {
            storage: AutoscalePolicy::default(),
            compute: stateless.clone(),
            gateway: stateless,
        }
    }
}

impl RoleBaselinePolicy {
    pub fn validate(&self) -> Result<(), &'static str> {
        self.storage.validate()?;
        for p in [&self.compute, &self.gateway] {
            if p.min_nodes == 0 || p.min_nodes > p.max_nodes {
                return Err("stateless role min_nodes must be >= 1 and <= max_nodes");
            }
            if !p.scale_in_threshold.is_finite()
                || !p.scale_out_threshold.is_finite()
                || p.scale_in_threshold < 0.0
                || p.scale_out_threshold <= p.scale_in_threshold
            {
                return Err("role thresholds must be finite and scale_out > scale_in");
            }
            if p.scale_out_samples == 0 || p.scale_in_samples == 0 {
                return Err("role sample counts must be > 0");
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum RoleScaleDecision {
    Hold {
        reason: String,
    },
    ScaleOut {
        role: ScaleRole,
        current_nodes: usize,
        target_nodes: usize,
        pressure: f64,
        constrained_resource: String,
        explanation: String,
    },
    ScaleIn {
        role: ScaleRole,
        candidate_node_id: String,
        current_nodes: usize,
        target_nodes: usize,
        pressure: f64,
        requires_storage_drain: bool,
        explanation: String,
    },
    ScaleInBlocked {
        role: ScaleRole,
        reason: String,
        pressure: f64,
    },
}

#[derive(Clone, Debug, Default)]
pub struct RoleAwareAutoscaler {
    storage: HysteresisWindow,
    compute: HysteresisWindow,
    gateway: HysteresisWindow,
}

impl RoleAwareAutoscaler {
    pub fn reset(&mut self) {
        self.storage = HysteresisWindow::default();
        self.compute = HysteresisWindow::default();
        self.gateway = HysteresisWindow::default();
    }

    pub fn evaluate_fleet(
        &mut self,
        policy: &RoleBaselinePolicy,
        nodes: &[FleetNodeObservation],
    ) -> Vec<RoleScaleDecision> {
        vec![
            Self::eval_role(
                &mut self.storage,
                ScaleRole::Storage,
                &policy.storage,
                nodes,
            ),
            Self::eval_role(
                &mut self.compute,
                ScaleRole::Compute,
                &policy.compute,
                nodes,
            ),
            Self::eval_role(
                &mut self.gateway,
                ScaleRole::Gateway,
                &policy.gateway,
                nodes,
            ),
        ]
    }

    fn eval_role(
        ctrl: &mut HysteresisWindow,
        role: ScaleRole,
        policy: &AutoscalePolicy,
        nodes: &[FleetNodeObservation],
    ) -> RoleScaleDecision {
        let matching: Vec<&FleetNodeObservation> = nodes
            .iter()
            .filter(|n| match role {
                ScaleRole::Storage => n.storage,
                ScaleRole::Compute => n.compute,
                ScaleRole::Gateway => n.gateway,
            })
            .collect();
        let current = matching.len();
        if current == 0 {
            return RoleScaleDecision::Hold {
                reason: format!("no {role:?} nodes observed"),
            };
        }
        let pressure = matching
            .iter()
            .map(|n| match role {
                ScaleRole::Storage => n.storage_pressure,
                ScaleRole::Compute => n.compute_pressure,
                ScaleRole::Gateway => n.gateway_pressure,
            })
            .fold(0.0_f64, f64::max);
        let candidates: Vec<&FleetNodeObservation> = matching
            .iter()
            .copied()
            .filter(|n| {
                if n.is_control_voter {
                    return false;
                }
                if role == ScaleRole::Storage {
                    n.safe_to_remove
                } else {
                    !n.storage
                }
            })
            .collect();
        match ctrl.evaluate(policy, pressure, current, candidates.len()) {
            ScaleDecision::Hold { reason } => RoleScaleDecision::Hold { reason: format!("{role:?}: {reason}") },
            ScaleDecision::ScaleOut { current_nodes, target_nodes, pressure } => RoleScaleDecision::ScaleOut {
                role,
                current_nodes,
                target_nodes,
                pressure,
                constrained_resource: role.constrained_resource().to_owned(),
                explanation: format!(
                    "sustained {role:?} pressure ({pressure:.2} >= {:.2}); adding 1 {role:?} Node ({current_nodes} -> {target_nodes})",
                    policy.scale_out_threshold
                ),
            },
            ScaleDecision::ScaleIn { current_nodes, target_nodes, pressure } => {
                let c = candidates[0];
                RoleScaleDecision::ScaleIn {
                    role,
                    candidate_node_id: c.node_id.clone(),
                    current_nodes,
                    target_nodes,
                    pressure,
                    requires_storage_drain: c.storage,
                    explanation: format!(
                        "sustained low {role:?} pressure ({pressure:.2} <= {:.2}); removing non-voter {} ({current_nodes} -> {target_nodes})",
                        policy.scale_in_threshold, c.node_id
                    ),
                }
            }
            ScaleDecision::ScaleInBlocked { reason, pressure } => RoleScaleDecision::ScaleInBlocked {
                role,
                reason: format!("{role:?}: {reason} (voters excluded; storage nodes require completed drain)"),
                pressure,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> AutoscalePolicy {
        AutoscalePolicy {
            min_nodes: 3,
            max_nodes: 6,
            scale_out_samples: 3,
            scale_in_samples: 4,
            cooldown_samples: 2,
            ..AutoscalePolicy::default()
        }
    }

    #[test]
    fn scale_out_requires_sustained_pressure_and_moves_one_node() {
        let mut controller = AutoscaleController::default();
        assert!(matches!(
            controller.evaluate(&policy(), 0.9, 3, 0),
            ScaleDecision::Hold { .. }
        ));
        assert!(matches!(
            controller.evaluate(&policy(), 0.9, 3, 0),
            ScaleDecision::Hold { .. }
        ));
        assert_eq!(
            controller.evaluate(&policy(), 0.9, 3, 0),
            ScaleDecision::ScaleOut {
                current_nodes: 3,
                target_nodes: 4,
                pressure: 0.9
            }
        );
        assert!(matches!(
            controller.evaluate(&policy(), 0.9, 4, 0),
            ScaleDecision::Hold { .. }
        ));
    }

    #[test]
    fn stable_band_resets_high_pressure_evidence() {
        let mut controller = AutoscaleController::default();
        controller.evaluate(&policy(), 0.9, 3, 0);
        controller.evaluate(&policy(), 0.5, 3, 0);
        controller.evaluate(&policy(), 0.9, 3, 0);
        assert!(matches!(
            controller.evaluate(&policy(), 0.9, 3, 0),
            ScaleDecision::Hold { .. }
        ));
    }

    #[test]
    fn scale_in_is_slow_and_requires_a_safe_removal_candidate() {
        let mut controller = AutoscaleController::default();
        for _ in 0..3 {
            controller.evaluate(&policy(), 0.1, 5, 0);
        }
        assert!(matches!(
            controller.evaluate(&policy(), 0.1, 5, 0),
            ScaleDecision::ScaleInBlocked { .. }
        ));
        for _ in 0..3 {
            controller.evaluate(&policy(), 0.1, 5, 1);
        }
        assert_eq!(
            controller.evaluate(&policy(), 0.1, 5, 1),
            ScaleDecision::ScaleIn {
                current_nodes: 5,
                target_nodes: 4,
                pressure: 0.1
            }
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn obs(
        id: &str,
        voter: bool,
        storage: bool,
        compute: bool,
        gateway: bool,
        safe: bool,
        sp: f64,
        cp: f64,
        gp: f64,
    ) -> FleetNodeObservation {
        FleetNodeObservation {
            node_id: id.to_owned(),
            is_control_voter: voter,
            storage,
            compute,
            gateway,
            draining: safe,
            safe_to_remove: safe,
            storage_pressure: sp,
            compute_pressure: cp,
            gateway_pressure: gp,
        }
    }

    fn fast_role_policy() -> RoleBaselinePolicy {
        let p = |min_nodes| AutoscalePolicy {
            min_nodes,
            max_nodes: 8,
            scale_out_threshold: 0.75,
            scale_in_threshold: 0.20,
            scale_out_samples: 2,
            scale_in_samples: 2,
            cooldown_samples: 2,
        };
        RoleBaselinePolicy {
            storage: p(3),
            compute: p(1),
            gateway: p(1),
        }
    }

    #[test]
    fn role_autoscaler_scales_out_constrained_role_and_explains_it() {
        let mut scaler = RoleAwareAutoscaler::default();
        let pol = fast_role_policy();
        let fleet = vec![
            obs("n1", true, true, true, true, false, 0.85, 0.25, 0.15),
            obs("n2", true, true, true, true, false, 0.80, 0.20, 0.15),
            obs("n3", true, true, true, true, false, 0.78, 0.20, 0.15),
        ];
        assert!(matches!(
            scaler.evaluate_fleet(&pol, &fleet)[0],
            RoleScaleDecision::Hold { .. }
        ));
        let d2 = scaler.evaluate_fleet(&pol, &fleet);
        assert!(
            matches!(&d2[0], RoleScaleDecision::ScaleOut { role: ScaleRole::Storage, current_nodes: 3, target_nodes: 4, constrained_resource, .. } if constrained_resource == "storage_disk_and_append_quorum")
        );
    }

    #[test]
    fn role_autoscaler_excludes_control_voters_and_undrained_storage() {
        let mut scaler = RoleAwareAutoscaler::default();
        let pol = fast_role_policy();
        let undrained = vec![
            obs("n1", true, true, true, true, true, 0.05, 0.5, 0.5),
            obs("n2", true, true, true, true, true, 0.05, 0.5, 0.5),
            obs("n3", true, true, true, true, true, 0.05, 0.5, 0.5),
            obs("n4", false, true, false, false, false, 0.05, 0.5, 0.5),
        ];
        scaler.evaluate_fleet(&pol, &undrained);
        assert!(matches!(
            scaler.evaluate_fleet(&pol, &undrained)[0],
            RoleScaleDecision::ScaleInBlocked {
                role: ScaleRole::Storage,
                ..
            }
        ));

        let drained = vec![
            obs("n1", true, true, true, true, true, 0.05, 0.5, 0.5),
            obs("n2", true, true, true, true, true, 0.05, 0.5, 0.5),
            obs("n3", true, true, true, true, true, 0.05, 0.5, 0.5),
            obs("n4", false, true, false, false, true, 0.05, 0.5, 0.5),
        ];
        scaler.evaluate_fleet(&pol, &drained);
        let d2 = scaler.evaluate_fleet(&pol, &drained);
        assert!(
            matches!(&d2[0], RoleScaleDecision::ScaleIn { role: ScaleRole::Storage, candidate_node_id, requires_storage_drain: true, .. } if candidate_node_id == "n4")
        );
    }

    #[test]
    fn stateless_compute_burst_scales_in_without_storage_drain() {
        let mut scaler = RoleAwareAutoscaler::default();
        let pol = fast_role_policy();
        let fleet = vec![
            obs("n1", true, true, true, true, false, 0.4, 0.1, 0.4),
            obs("n2", true, true, true, true, false, 0.4, 0.1, 0.4),
            obs("n3", true, true, true, true, false, 0.4, 0.1, 0.4),
            obs("c4", false, false, true, false, false, 0.0, 0.05, 0.0),
        ];
        scaler.evaluate_fleet(&pol, &fleet);
        let d = scaler.evaluate_fleet(&pol, &fleet);
        assert!(
            matches!(&d[1], RoleScaleDecision::ScaleIn { role: ScaleRole::Compute, candidate_node_id, requires_storage_drain: false, .. } if candidate_node_id == "c4")
        );
    }
}
