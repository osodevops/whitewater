use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
};
use serde_json::{json, Value};
use tempfile::tempdir;
use tokio::sync::Mutex;
use tower::ServiceExt;

use whitewater::{
    active_range::{CommitPosition, StorageNodeId},
    admin::AdminAuthenticator,
    api::{router, AppState},
    autoscale::{
        AutoscaleController, AutoscalePolicy, FleetNodeObservation, RoleBaselinePolicy,
        RoleScaleDecision, ScaleRole,
    },
    control::{Command, ControlController},
    demand::DemandMetrics,
    membership::{MemberAnnouncement, MembershipService},
    node::{NodeCapabilities, NodeCapacity, NODE_PROTOCOL_VERSION},
    storage::FileLogStore,
};

const ADMIN_KEY: &str = "this-is-a-long-development-api-key";

fn node(id: &str) -> StorageNodeId {
    StorageNodeId::try_new(id).unwrap()
}

fn build_test_app(
    dir: &std::path::Path,
    eligible_nodes: Vec<StorageNodeId>,
    local_node: StorageNodeId,
) -> (axum::Router, Arc<ControlController>, DemandMetrics) {
    let store = Arc::new(FileLogStore::open(dir.join("storage")).unwrap());
    let control = Arc::new(
        ControlController::open_with_storage_nodes(
            dir.join("control.json"),
            store.clone(),
            eligible_nodes,
        )
        .unwrap(),
    );
    let demand = DemandMetrics::default();
    let membership = Arc::new(MembershipService::new(
        MemberAnnouncement {
            node_id: local_node.as_str().to_owned(),
            api_url: "http://127.0.0.1:7070".to_owned(),
            capacity: 100,
            capabilities: NodeCapabilities::all(),
            resources: NodeCapacity::default(),
            protocol_version: NODE_PROTOCOL_VERSION,
            build: "0.1.0".to_owned(),
        },
        vec![],
        Duration::from_secs(1),
        Duration::from_secs(5),
    ));
    let state = AppState {
        store,
        membership,
        demand: demand.clone(),
        autoscaler: Arc::new(Mutex::new(AutoscaleController::default())),
        reader_pacing: whitewater::reader::ReaderPacingTable::default(),
        control: control.clone(),
        control_plane: None,
        progress_authority: control.clone(),
        replica_append: None,
        majority_append: None,
        subscription_progress: None,
        reader_progress: None,
        effect_journal: None,
        state_store_journal: None,
        subscription_mtls_enabled: false,
        storage_node_id: Some(local_node),
        control_endpoints: Arc::new(BTreeMap::new().into()),
        internal_key: None,
        internal_http: reqwest::Client::new(),
        internal_mtls: None,
        subscription_recovery_gates: Default::default(),
        admin_auth: AdminAuthenticator::new(Some(ADMIN_KEY.to_owned())).unwrap(),
    };
    (router(state), control, demand)
}

async fn send_json(
    app: &axum::Router,
    method: &str,
    path: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {ADMIN_KEY}"));
    let req = if let Some(b) = body {
        builder = builder.header("content-type", "application/json");
        builder
            .body(Body::from(serde_json::to_vec(&b).unwrap()))
            .unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let val: Value = serde_json::from_slice(&bytes).unwrap();
    (status, val)
}

fn tight_policy() -> RoleBaselinePolicy {
    RoleBaselinePolicy {
        storage: AutoscalePolicy {
            min_nodes: 3,
            max_nodes: 24,
            scale_out_threshold: 0.75,
            scale_in_threshold: 0.20,
            scale_out_samples: 3,
            scale_in_samples: 3,
            cooldown_samples: 2,
        },
        compute: AutoscalePolicy {
            min_nodes: 1,
            max_nodes: 24,
            scale_out_threshold: 0.75,
            scale_in_threshold: 0.20,
            scale_out_samples: 2,
            scale_in_samples: 2,
            cooldown_samples: 1,
        },
        gateway: AutoscalePolicy {
            min_nodes: 1,
            max_nodes: 24,
            scale_out_threshold: 0.75,
            scale_in_threshold: 0.20,
            scale_out_samples: 2,
            scale_in_samples: 2,
            cooldown_samples: 1,
        },
    }
}

#[tokio::test]
async fn autoscale_api_persists_hysteresis_and_exposes_live_role_metrics() {
    let dir = tempdir().unwrap();
    let voters = vec![node("control-1"), node("control-2"), node("control-3")];
    let (app, control, demand) = build_test_app(dir.path(), voters.clone(), voters[0].clone());

    demand.record_commit_latency_us(90_000);
    control
        .execute_commands(vec![Command::ReportStorageNodeCapacity {
            node: voters[0].clone(),
            capacity: NodeCapacity {
                cpu_cores: 8,
                memory_bytes: 16 * 1024 * 1024 * 1024,
                disk_total_bytes: 1_000_000_000,
                disk_free_bytes: 150_000_000,
                network_mbps: 10_000,
                failure_domain: "zone-a".to_owned(),
            },
            protocol_version: NODE_PROTOCOL_VERSION,
            build: "0.1.0".to_owned(),
        }])
        .await
        .unwrap();

    let (status, metrics) = send_json(&app, "GET", "/v1/node/metrics", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(metrics["storage_node_id"], "control-1");
    assert_eq!(metrics["capabilities"]["storage"], true);
    assert_eq!(metrics["draining"], false);
    assert!(
        metrics["role_pressure"]["storage_pressure"]
            .as_f64()
            .unwrap()
            >= 0.84
    );

    let (status, obs_body) = send_json(&app, "GET", "/v1/admin/autoscale/observations", None).await;
    assert_eq!(status, StatusCode::OK);
    let obs_nodes = obs_body["nodes"].as_array().unwrap();
    assert_eq!(obs_nodes.len(), 3);
    assert!(obs_nodes
        .iter()
        .any(|n| n["node_id"] == "control-1" && n["storage_pressure"].as_f64().unwrap() >= 0.84));

    let policy = tight_policy();
    let eval_live = json!({ "policy": policy });
    let (_, r1) = send_json(
        &app,
        "POST",
        "/v1/admin/autoscale/evaluate",
        Some(eval_live.clone()),
    )
    .await;
    assert_eq!(r1["source"], "live");
    assert_eq!(r1["decisions"][0]["action"], "hold");
    let (_, r2) = send_json(
        &app,
        "POST",
        "/v1/admin/autoscale/evaluate",
        Some(eval_live.clone()),
    )
    .await;
    assert_eq!(r2["decisions"][0]["action"], "hold");
    let (_, r3) = send_json(
        &app,
        "POST",
        "/v1/admin/autoscale/evaluate",
        Some(eval_live.clone()),
    )
    .await;
    assert_eq!(r3["decisions"][0]["action"], "scale_out");
    assert_eq!(r3["decisions"][0]["role"], "storage");
    assert_eq!(r3["decisions"][0]["current_nodes"], 3);
    assert_eq!(r3["decisions"][0]["target_nodes"], 4);
    let (_, r4) = send_json(
        &app,
        "POST",
        "/v1/admin/autoscale/evaluate",
        Some(eval_live),
    )
    .await;
    assert_eq!(r4["decisions"][0]["action"], "hold");
}

#[tokio::test]
async fn live_12_and_24_node_storage_fleet_placement_and_safe_scale_in() {
    for total_nodes in [12usize, 24usize] {
        let dir = tempdir().unwrap();
        let voters = vec![node("control-1"), node("control-2"), node("control-3")];
        let store = Arc::new(FileLogStore::open(dir.path().join("storage")).unwrap());
        let control = ControlController::open_with_storage_nodes(
            dir.path().join("control.json"),
            store,
            voters,
        )
        .unwrap();
        let voter_ids: BTreeSet<u64> = [1, 2, 3].into_iter().collect();

        for (v_idx, v) in [node("control-1"), node("control-2"), node("control-3")]
            .into_iter()
            .enumerate()
        {
            control
                .execute_commands(vec![Command::ReportStorageNodeCapacity {
                    node: v,
                    capacity: NodeCapacity {
                        cpu_cores: 8,
                        memory_bytes: 32 * 1024 * 1024 * 1024,
                        disk_total_bytes: 2_000_000_000_000,
                        disk_free_bytes: 1_800_000_000_000,
                        network_mbps: 10_000,
                        failure_domain: format!("zone-{}", (v_idx % 3) + 1),
                    },
                    protocol_version: NODE_PROTOCOL_VERSION,
                    build: "0.1.0".to_owned(),
                }])
                .await
                .unwrap();
        }
        for idx in 1..=(total_nodes - 3) {
            let nid = node(&format!("storage-{idx:02}"));
            control
                .execute_commands(vec![
                    Command::RegisterStorageNode {
                        node: nid.clone(),
                        endpoint: format!("http://10.0.0.{}:7070", 10 + idx),
                        cert_pins: BTreeSet::new(),
                        capabilities: NodeCapabilities::all(),
                    },
                    Command::ReportStorageNodeCapacity {
                        node: nid,
                        capacity: NodeCapacity {
                            cpu_cores: 8,
                            memory_bytes: 32 * 1024 * 1024 * 1024,
                            disk_total_bytes: 2_000_000_000_000,
                            disk_free_bytes: 1_800_000_000_000,
                            network_mbps: 10_000,
                            failure_domain: format!("zone-{}", (idx % 3) + 1),
                        },
                        protocol_version: NODE_PROTOCOL_VERSION,
                        build: "0.1.0".to_owned(),
                    },
                ])
                .await
                .unwrap();
        }

        let obs = control
            .live_fleet_observations(&voter_ids, None, Default::default())
            .await;
        assert_eq!(obs.len(), total_nodes);
        assert_eq!(obs.iter().filter(|n| n.is_control_voter).count(), 3);

        control
            .execute_commands(vec![Command::CreateSpace {
                name: "fleet".to_owned(),
            }])
            .await
            .unwrap();
        let mut touched_owners: BTreeSet<String> = BTreeSet::new();
        let mut touched_replicas: BTreeSet<String> = BTreeSet::new();
        for f in 1..=(total_nodes * 4) {
            let feed_name = format!("fleet.topic{f:03}");
            control
                .execute_commands(vec![Command::CreateFeed {
                    name: feed_name.clone(),
                    encrypted: false,
                }])
                .await
                .unwrap();
            let resp = control
                .execute(&format!("INSPECT PLACEMENT FOR FEED {feed_name};"))
                .await
                .unwrap();
            let data = &resp.results[0].data;
            let owner = data["owner"].as_str().unwrap().to_owned();
            let replicas: Vec<String> = data["replicas"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap().to_owned())
                .collect();
            assert_eq!(replicas.len(), 3);
            touched_owners.insert(owner);
            touched_replicas.extend(replicas);
        }
        assert_eq!(touched_owners.len(), total_nodes);
        assert_eq!(touched_replicas.len(), total_nodes);

        let policy = tight_policy();
        let mut scaler = whitewater::autoscale::RoleAwareAutoscaler::default();
        let low_obs: Vec<FleetNodeObservation> = obs
            .into_iter()
            .map(|mut n| {
                n.storage_pressure = 0.05;
                n.safe_to_remove = !n.is_control_voter;
                n
            })
            .collect();
        let mut decided = None;
        for _ in 0..4 {
            let decs = scaler.evaluate_fleet(&policy, &low_obs);
            if let RoleScaleDecision::ScaleIn {
                role: ScaleRole::Storage,
                candidate_node_id,
                target_nodes,
                ..
            } = &decs[0]
            {
                assert_eq!(*target_nodes, total_nodes - 1);
                assert!(!candidate_node_id.starts_with("control-"));
                decided = Some(candidate_node_id.clone());
                break;
            }
        }
        assert!(decided.is_some());
    }
}

#[tokio::test]
async fn live_role_aware_5_to_8_to_5_fleet_scaling_and_safe_drain() {
    let dir = tempdir().unwrap();
    let voters = vec![node("control-1"), node("control-2"), node("control-3")];
    let (app, control, _demand) = build_test_app(dir.path(), voters, node("control-1"));
    let voter_ids: BTreeSet<u64> = [1, 2, 3].into_iter().collect();

    for i in 1..=2 {
        control
            .execute_commands(vec![Command::RegisterStorageNode {
                node: node(&format!("storage-{i}")),
                endpoint: format!("http://127.0.0.1:{}", 8100 + i),
                cert_pins: BTreeSet::new(),
                capabilities: NodeCapabilities::all(),
            }])
            .await
            .unwrap();
    }
    control
        .execute_commands(vec![Command::CreateSpace {
            name: "prod".to_owned(),
        }])
        .await
        .unwrap();
    for f in 1..=6 {
        control
            .execute_commands(vec![Command::CreateFeed {
                name: format!("prod.orders{f}"),
                encrypted: false,
            }])
            .await
            .unwrap();
    }

    let policy = tight_policy();
    let mut active = control
        .live_fleet_observations(&voter_ids, None, Default::default())
        .await;
    assert_eq!(active.len(), 5);

    for new_idx in 3..=4 {
        let high_s: Vec<FleetNodeObservation> = active
            .iter()
            .cloned()
            .map(|mut n| {
                if n.storage {
                    n.storage_pressure = 0.88;
                }
                n.compute_pressure = 0.40;
                n.gateway_pressure = 0.40;
                n
            })
            .collect();
        let mut scaled = false;
        for step in 0..8 {
            let (_, body) = send_json(
                &app,
                "POST",
                "/v1/admin/autoscale/evaluate",
                Some(json!({ "policy": policy, "nodes": high_s, "reset": step == 0 && new_idx == 3 })),
            )
            .await;
            if body["decisions"][0]["action"] == "scale_out" {
                assert_eq!(
                    body["decisions"][0]["target_nodes"],
                    (active.iter().filter(|n| n.storage).count() + 1) as u64
                );
                scaled = true;
                break;
            }
        }
        assert!(scaled, "expected storage scale_out for storage-{new_idx}");
        control
            .execute_commands(vec![Command::RegisterStorageNode {
                node: node(&format!("storage-{new_idx}")),
                endpoint: format!("http://127.0.0.1:{}", 8100 + new_idx),
                cert_pins: BTreeSet::new(),
                capabilities: NodeCapabilities::all(),
            }])
            .await
            .unwrap();
        active = control
            .live_fleet_observations(&voter_ids, None, Default::default())
            .await;
    }

    let high_c: Vec<FleetNodeObservation> = active
        .iter()
        .cloned()
        .map(|mut n| {
            n.storage_pressure = 0.40;
            n.compute_pressure = 0.90;
            n.gateway_pressure = 0.40;
            n
        })
        .collect();
    let mut burst_scaled = false;
    for _ in 0..6 {
        let (_, body) = send_json(
            &app,
            "POST",
            "/v1/admin/autoscale/evaluate",
            Some(json!({ "policy": policy, "nodes": high_c })),
        )
        .await;
        if body["decisions"][1]["action"] == "scale_out" {
            burst_scaled = true;
            break;
        }
    }
    assert!(burst_scaled);
    // Confirm Control Plane refuses REGISTER STORAGE NODE for a stateless burst Node!
    assert!(control
        .execute_commands(vec![Command::RegisterStorageNode {
            node: node("compute-1"),
            endpoint: "http://127.0.0.1:8201".to_owned(),
            cert_pins: BTreeSet::new(),
            capabilities: NodeCapabilities::stateless(),
        }])
        .await
        .is_err());

    // Stateless burst compute/gateway Nodes join via gossip membership (/v1/cluster/join)
    // and appear automatically in /v1/admin/autoscale/observations with storage=false!
    let (join_status, _) = send_json(
        &app,
        "POST",
        "/v1/cluster/join",
        Some(json!({
            "node_id": "compute-1",
            "api_url": "http://127.0.0.1:8201",
            "capacity": 100,
            "capabilities": { "storage": false, "compute": true, "gateway": true },
            "resources": {
                "cpu_cores": 8,
                "memory_bytes": 16000000000u64,
                "disk_total_bytes": 0,
                "disk_free_bytes": 0,
                "network_mbps": 10000,
                "failure_domain": "zone-a"
            },
            "protocol_version": NODE_PROTOCOL_VERSION,
            "build": "0.1.0"
        })),
    )
    .await;
    assert_eq!(join_status, StatusCode::OK);

    let (_, obs8_body) = send_json(&app, "GET", "/v1/admin/autoscale/observations", None).await;
    let obs8: Vec<FleetNodeObservation> =
        serde_json::from_value(obs8_body["nodes"].clone()).unwrap();
    assert_eq!(obs8.len(), 8);
    assert!(obs8
        .iter()
        .any(|n| n.node_id == "compute-1" && !n.storage && n.compute && n.gateway));
    for f in 7..=12 {
        control
            .execute_commands(vec![Command::CreateFeed {
                name: format!("prod.orders{f}"),
                encrypted: false,
            }])
            .await
            .unwrap();
        let resp = control
            .execute(&format!("INSPECT PLACEMENT FOR FEED prod.orders{f};"))
            .await
            .unwrap();
        let replicas: Vec<String> = resp.results[0].data["replicas"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_owned())
            .collect();
        assert!(!replicas.iter().any(|r| r == "compute-1"));
    }

    let low_c: Vec<FleetNodeObservation> = obs8
        .iter()
        .cloned()
        .map(|mut n| {
            n.storage_pressure = 0.45;
            n.compute_pressure = 0.05;
            n.gateway_pressure = 0.45;
            n
        })
        .collect();
    let mut burst_victim = None;
    for _ in 0..6 {
        let (_, body) = send_json(
            &app,
            "POST",
            "/v1/admin/autoscale/evaluate",
            Some(json!({ "policy": policy, "nodes": low_c })),
        )
        .await;
        if body["decisions"][1]["action"] == "scale_in" {
            burst_victim = body["decisions"][1]["candidate_node_id"]
                .as_str()
                .map(str::to_owned);
            assert_eq!(body["decisions"][1]["requires_storage_drain"], false);
            break;
        }
    }
    assert_eq!(burst_victim.as_deref(), Some("compute-1"));
    // Stateless compute-1 exits without any Control Plane storage retirement needed.

    for victim_name in ["storage-4", "storage-3"] {
        let victim = node(victim_name);
        control
            .execute_commands(vec![Command::DrainStorageNode {
                node: victim.clone(),
            }])
            .await
            .unwrap();
        let plan = control.storage_drain_plan(&victim).await.unwrap();
        for mv in plan.moves {
            match mv {
                Command::PrepareOwnerMove {
                    feed,
                    range_id,
                    new_owner,
                } => {
                    let res = control
                        .execute_commands(vec![Command::PrepareOwnerMove {
                            feed: feed.clone(),
                            range_id,
                            new_owner,
                        }])
                        .await
                        .unwrap();
                    let plan_id =
                        uuid::Uuid::parse_str(res.results[0].data["plan_id"].as_str().unwrap())
                            .unwrap();
                    control
                        .execute_commands(vec![
                            Command::RecordOwnerMoveCatchUp {
                                feed: feed.clone(),
                                plan_id,
                                source_commit: CommitPosition::new(0),
                                target_commit: CommitPosition::new(0),
                                checksum_verified: true,
                            },
                            Command::ActivateOwnerMove { feed, plan_id },
                        ])
                        .await
                        .unwrap();
                }
                Command::PrepareFollowerMove {
                    feed,
                    range_id,
                    removed_replica,
                    replacement_replica,
                } => {
                    let res = control
                        .execute_commands(vec![Command::PrepareFollowerMove {
                            feed: feed.clone(),
                            range_id,
                            removed_replica,
                            replacement_replica,
                        }])
                        .await
                        .unwrap();
                    let plan_id =
                        uuid::Uuid::parse_str(res.results[0].data["plan_id"].as_str().unwrap())
                            .unwrap();
                    control
                        .execute_commands(vec![
                            Command::RecordFollowerMoveCatchUp {
                                feed: feed.clone(),
                                plan_id,
                                source_commit: CommitPosition::new(0),
                                target_commit: CommitPosition::new(0),
                                checksum_verified: true,
                            },
                            Command::ActivateFollowerMove { feed, plan_id },
                        ])
                        .await
                        .unwrap();
                }
                other => {
                    control.execute_commands(vec![other]).await.unwrap();
                }
            }
        }
        assert!(
            control
                .storage_drain_plan(&victim)
                .await
                .unwrap()
                .ready_to_retire
        );

        let obs_now = control
            .live_fleet_observations(&voter_ids, None, Default::default())
            .await;
        let low_s: Vec<FleetNodeObservation> = obs_now
            .into_iter()
            .map(|mut n| {
                n.storage_pressure = 0.05;
                n.compute_pressure = 0.45;
                n.gateway_pressure = 0.45;
                n.safe_to_remove = n.node_id == victim_name;
                n
            })
            .collect();
        let mut chosen = None;
        for _ in 0..8 {
            let (_, body) = send_json(
                &app,
                "POST",
                "/v1/admin/autoscale/evaluate",
                Some(json!({ "policy": policy, "nodes": low_s })),
            )
            .await;
            if body["decisions"][0]["action"] == "scale_in" {
                chosen = body["decisions"][0]["candidate_node_id"]
                    .as_str()
                    .map(str::to_owned);
                break;
            }
        }
        assert_eq!(chosen.as_deref(), Some(victim_name));
        control
            .execute_commands(vec![Command::RetireStorageNode { node: victim }])
            .await
            .unwrap();
    }

    let final_obs = control
        .live_fleet_observations(&voter_ids, None, Default::default())
        .await;
    assert_eq!(final_obs.len(), 5);
    assert_eq!(final_obs.iter().filter(|n| n.is_control_voter).count(), 3);
}
