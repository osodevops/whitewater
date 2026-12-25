use std::{collections::BTreeMap, sync::Arc};

use tempfile::TempDir;
use uuid::Uuid;
use whitewater::{
    active_range::{CommitPosition, KeyToken, StorageNodeId},
    control::{
        Command, ControlController, ControlError, RangeMergePlan, RangeMovePlan,
        RangeOwnerMovePlan, RangeSplitPlan, RangeSplitStage, ReaderFrontierTranslation,
        ReaderStart,
    },
    storage::{FileLogStore, LogStore},
};

fn storage_nodes(names: &[&str]) -> Vec<StorageNodeId> {
    names
        .iter()
        .map(|name| StorageNodeId::try_new(*name).unwrap())
        .collect()
}

fn controller(directory: &TempDir, nodes: Vec<StorageNodeId>) -> ControlController {
    let store: Arc<dyn LogStore> =
        Arc::new(FileLogStore::open(directory.path().join("data")).unwrap());
    ControlController::open_with_storage_nodes(directory.path().join("catalog.json"), store, nodes)
        .unwrap()
}

async fn create_feed(controller: &ControlController, request_id: Uuid) {
    controller
        .execute_commands_with_request_id(
            vec![
                Command::CreateSpace {
                    name: "orders".to_owned(),
                },
                Command::CreateFeed {
                    name: "orders.created".to_owned(),
                    encrypted: false,
                },
            ],
            request_id,
        )
        .await
        .unwrap();
}

async fn placement(controller: &ControlController) -> serde_json::Value {
    controller
        .execute_commands(vec![Command::InspectPlacement {
            feed: "orders.created".to_owned(),
        }])
        .await
        .unwrap()
        .results
        .remove(0)
        .data
}

fn placed_owner(placement: &serde_json::Value) -> StorageNodeId {
    serde_json::from_value(placement["owner"].clone()).unwrap()
}

fn placed_replicas(placement: &serde_json::Value) -> Vec<StorageNodeId> {
    serde_json::from_value(placement["replicas"].clone()).unwrap()
}

fn non_owner_replica(placement: &serde_json::Value) -> StorageNodeId {
    let owner = placed_owner(placement);
    placed_replicas(placement)
        .into_iter()
        .find(|node| *node != owner)
        .unwrap()
}

fn non_member(pool: &[StorageNodeId], placement: &serde_json::Value) -> StorageNodeId {
    let members = placed_replicas(placement);
    pool.iter()
        .find(|node| !members.contains(node))
        .cloned()
        .unwrap()
}

#[tokio::test]
async fn domain_typed_command_and_legacy_space_share_replicated_identity() {
    let leader_dir = TempDir::new().unwrap();
    let follower_dir = TempDir::new().unwrap();
    let leader = controller(
        &leader_dir,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );
    let follower = controller(
        &follower_dir,
        storage_nodes(&["storage-3", "storage-2", "storage-1"]),
    );
    let command = leader
        .prepare_replicated(
            whitewater::control::AuditActor::System,
            Uuid::from_u128(777),
            1_700_000_000,
            Command::CreateDomain {
                name: "orders".to_owned(),
            },
        )
        .await
        .unwrap();
    let left = leader.apply_replicated(command.clone()).await;
    let right = follower.apply_replicated(command).await;
    assert_eq!(left, right);
    assert_eq!(left.result.as_ref().unwrap().statement, "CREATE DOMAIN");
    let id = left.result.unwrap().data["space_id"].clone();
    follower
        .install_snapshot_bytes(&leader.snapshot_bytes().await.unwrap())
        .await
        .unwrap();
    let described = follower
        .execute("DESCRIBE DOMAIN orders; DESCRIBE SPACE orders; SHOW DOMAINS; SHOW SPACES;")
        .await
        .unwrap();
    assert_eq!(described.results[0].data["space_id"], id);
    assert_eq!(described.results[0].data, described.results[1].data);
    assert_eq!(described.results[2].data, described.results[3].data);
}

#[tokio::test]
async fn subscription_progress_uses_the_full_candidate_pool_without_changing_rf3() {
    for candidate_count in [3, 12, 24] {
        let directory = TempDir::new().unwrap();
        let nodes = (0..candidate_count)
            .map(|index| format!("storage-{index:02}"))
            .collect::<Vec<_>>();
        let node_ids = nodes
            .iter()
            .map(|name| StorageNodeId::try_new(name.clone()).unwrap())
            .collect::<Vec<_>>();
        let control = controller(&directory, node_ids.clone());
        create_feed(&control, Uuid::from_u128(30_000 + candidate_count as u128)).await;
        let mut selected = std::collections::BTreeSet::new();
        for index in 0..96 {
            let result = control
                .execute_commands_with_request_id(
                    vec![Command::CreateSubscription {
                        name: format!("orders.sub{index}"),
                        feed: Some("orders.created".to_owned()),
                        domain: None,
                        start: ReaderStart::Beginning,
                        delivery_delay_ns: None,
                        exhausted_policy: None,
                    }],
                    Uuid::from_u128(40_000 + index),
                )
                .await
                .unwrap();
            let public = &result.results[0].data;
            assert!(public.get("replicas").is_none());
            assert!(public.get("owner").is_none());
            let snapshot: serde_json::Value =
                serde_json::from_slice(&control.snapshot_bytes().await.unwrap()).unwrap();
            let subscription_id = public["subscription_id"].as_str().unwrap();
            let assignment = &snapshot["subscription_progress_assignments"][subscription_id];
            let replicas = assignment["replicas"].as_array().unwrap();
            assert_eq!(replicas.len(), 3);
            let assigned = replicas
                .iter()
                .map(|node| node.as_str().unwrap().to_owned())
                .collect::<std::collections::BTreeSet<_>>();
            assert_eq!(assigned.len(), 3);
            assert!(assigned.contains(assignment["owner"].as_str().unwrap()));
            assert!(assigned.iter().all(|node| nodes.contains(node)));
            selected.extend(assigned);
        }
        assert!(
            selected.len() == 3 && candidate_count == 3
                || candidate_count == 12 && selected.len() >= 8
                || candidate_count == 24 && selected.len() >= 16
        );
    }
}

#[tokio::test]
async fn follower_uses_leader_subscription_placement_not_local_candidates() {
    let leader_dir = TempDir::new().unwrap();
    let follower_dir = TempDir::new().unwrap();
    let leader_nodes = (0..24)
        .map(|index| format!("storage-{index:02}"))
        .collect::<Vec<_>>();
    let leader = controller(
        &leader_dir,
        leader_nodes
            .iter()
            .map(|node| StorageNodeId::try_new(node.clone()).unwrap())
            .collect(),
    );
    let follower = controller(
        &follower_dir,
        storage_nodes(&["storage-97", "storage-98", "storage-99"]),
    );
    create_feed(&leader, Uuid::from_u128(50_000)).await;
    follower
        .install_snapshot_bytes(&leader.snapshot_bytes().await.unwrap())
        .await
        .unwrap();
    let command = leader
        .prepare_replicated(
            whitewater::control::AuditActor::System,
            Uuid::from_u128(50_001),
            1_700_000_000,
            Command::CreateSubscription {
                name: "orders.billing".to_owned(),
                feed: Some("orders.created".to_owned()),
                domain: None,
                start: ReaderStart::Beginning,
                delivery_delay_ns: None,
                exhausted_policy: None,
            },
        )
        .await
        .unwrap();
    let fixed = command.fixed_subscription_progress.as_ref().unwrap();
    assert!(fixed
        .replicas
        .iter()
        .all(|node| leader_nodes.iter().any(|name| name == node.as_str())));
    assert_eq!(
        leader.apply_replicated(command.clone()).await,
        follower.apply_replicated(command).await
    );
    let left: serde_json::Value =
        serde_json::from_slice(&leader.snapshot_bytes().await.unwrap()).unwrap();
    let right: serde_json::Value =
        serde_json::from_slice(&follower.snapshot_bytes().await.unwrap()).unwrap();
    assert_eq!(
        left["subscription_progress_assignments"],
        right["subscription_progress_assignments"]
    );
    assert!(leader
        .active_subscription_by_name("orders.billing")
        .await
        .is_some());
}

#[tokio::test]
async fn subscription_definition_survives_catalog_snapshot_without_creating_a_feed() {
    let source_dir = TempDir::new().unwrap();
    let follower_dir = TempDir::new().unwrap();
    let nodes = storage_nodes(&["storage-1", "storage-2", "storage-3"]);
    let source = controller(&source_dir, nodes);
    let follower = controller(
        &follower_dir,
        storage_nodes(&["storage-4", "storage-3", "storage-2", "storage-1"]),
    );
    create_feed(&source, Uuid::from_u128(9_001)).await;
    let defined = source
        .execute("CREATE SUBSCRIPTION orders.billing FROM orders.created;")
        .await
        .unwrap();
    assert_eq!(defined.results[0].data["stage"], "declared");
    let subscription = source
        .active_subscription_by_name("orders.billing")
        .await
        .unwrap();
    assert_eq!(
        subscription.source.feed_id().unwrap(),
        source
            .active_feed_by_name("orders.created")
            .await
            .unwrap()
            .feed_id
    );
    assert!(defined.results[0].data.get("replicas").is_none());
    let feeds = source.execute("SHOW FEEDS;").await.unwrap();
    assert_eq!(feeds.results[0].data.as_array().unwrap().len(), 1);
    let source_snapshot = source.snapshot_bytes().await.unwrap();
    let snapshot: serde_json::Value = serde_json::from_slice(&source_snapshot).unwrap();
    let subscription_key = subscription.subscription_id.to_string();
    let progress_assignment = snapshot["subscription_progress_assignments"]
        .get(subscription_key.as_str())
        .unwrap();
    assert_eq!(progress_assignment["ownership_epoch"], 1);
    assert_eq!(progress_assignment["replicas"].as_array().unwrap().len(), 3);
    follower
        .install_snapshot_bytes(&source_snapshot)
        .await
        .unwrap();
    assert_eq!(
        follower.active_subscription_by_name("orders.billing").await,
        Some(subscription)
    );
    let installed: serde_json::Value =
        serde_json::from_slice(&follower.snapshot_bytes().await.unwrap()).unwrap();
    assert_eq!(
        installed["subscription_progress_assignments"][subscription_key.as_str()],
        *progress_assignment
    );
    assert!(follower.execute("DROP FEED orders.created;").await.is_err());
    follower
        .execute("DROP SUBSCRIPTION orders.billing; DROP FEED orders.created;")
        .await
        .unwrap();
    assert!(follower
        .active_subscription_by_name("orders.billing")
        .await
        .is_none());
}

#[tokio::test]
async fn replicated_feed_creation_produces_one_identical_rf3_assignment_on_every_voter() {
    let directories = [
        TempDir::new().unwrap(),
        TempDir::new().unwrap(),
        TempDir::new().unwrap(),
    ];
    let nodes = storage_nodes(&["storage-4", "storage-2", "storage-1", "storage-3"]);
    let controllers = directories
        .iter()
        .map(|directory| controller(directory, nodes.clone()))
        .collect::<Vec<_>>();
    let request_id = Uuid::from_u128(100);

    for controller in &controllers {
        create_feed(controller, request_id).await;
    }
    let expected = placement(&controllers[0]).await;
    assert_eq!(expected["generation"], 1);
    assert_eq!(expected["ownership_epoch"], 1);
    let expected_replicas = placed_replicas(&expected);
    assert_eq!(expected_replicas.len(), 3);
    assert!(expected_replicas.contains(&placed_owner(&expected)));
    for node in &expected_replicas {
        assert!(nodes.contains(node));
    }
    for controller in &controllers[1..] {
        assert_eq!(placement(controller).await, expected);
    }

    drop(controllers);
    for directory in &directories {
        let reopened = controller(directory, nodes.clone());
        assert_eq!(placement(&reopened).await, expected);
    }
}

#[tokio::test]
async fn followers_apply_the_leaders_embedded_placement_not_their_local_candidate_view() {
    let leader_directory = TempDir::new().unwrap();
    let follower_directory = TempDir::new().unwrap();
    let leader = controller(
        &leader_directory,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );
    let follower = controller(
        &follower_directory,
        storage_nodes(&["storage-7", "storage-8", "storage-9"]),
    );
    let create_space = leader
        .prepare_replicated(
            whitewater::control::AuditActor::System,
            Uuid::from_u128(401),
            1,
            Command::CreateSpace {
                name: "orders".to_owned(),
            },
        )
        .await
        .unwrap();
    let create_feed = leader
        .prepare_replicated(
            whitewater::control::AuditActor::System,
            Uuid::from_u128(402),
            2,
            Command::CreateFeed {
                name: "orders.created".to_owned(),
                encrypted: false,
            },
        )
        .await
        .unwrap();

    for target in [&leader, &follower] {
        assert!(target
            .apply_replicated(create_space.clone())
            .await
            .error
            .is_none());
        assert!(target
            .apply_replicated(create_feed.clone())
            .await
            .error
            .is_none());
    }
    assert_eq!(placement(&follower).await, placement(&leader).await);
    let owner = placed_owner(&placement(&follower).await);
    assert!(storage_nodes(&["storage-1", "storage-2", "storage-3"]).contains(&owner));
}

#[tokio::test]
async fn feed_creation_is_refused_when_three_storage_nodes_are_not_available() {
    let directory = TempDir::new().unwrap();
    let controller = controller(&directory, storage_nodes(&["storage-1", "storage-2"]));
    controller
        .execute_commands(vec![Command::CreateSpace {
            name: "orders".to_owned(),
        }])
        .await
        .unwrap();

    let result = controller
        .execute_commands(vec![Command::CreateFeed {
            name: "orders.created".to_owned(),
            encrypted: false,
        }])
        .await;
    assert!(matches!(
        result,
        Err(ControlError::InvalidOperation(message))
            if message.contains("three eligible storage Nodes")
    ));
    let feeds = controller
        .execute("SHOW FEEDS;")
        .await
        .unwrap()
        .results
        .remove(0)
        .data;
    assert_eq!(feeds, serde_json::json!([]));
}

#[tokio::test]
async fn owner_move_requires_a_verified_caught_up_target_and_atomic_placement_change() {
    let leader_dir = TempDir::new().unwrap();
    let follower_dir = TempDir::new().unwrap();
    let nodes = storage_nodes(&["storage-1", "storage-2", "storage-3"]);
    let leader = controller(&leader_dir, nodes.clone());
    let follower = controller(&follower_dir, nodes);
    create_feed(&leader, Uuid::from_u128(190)).await;
    let original = placement(&leader).await;
    let range_id = serde_json::from_value(original["range_id"].clone()).unwrap();
    let request_id = Uuid::from_u128(191);
    let new_owner = non_owner_replica(&original);
    let command = Command::PrepareOwnerMove {
        feed: "orders.created".to_owned(),
        range_id,
        new_owner: new_owner.clone(),
    };
    let prepared = leader
        .execute_commands_with_request_id(vec![command.clone()], request_id)
        .await
        .unwrap();
    let retry = leader
        .execute_commands_with_request_id(vec![command], request_id)
        .await
        .unwrap();
    assert_eq!(prepared.results[0].data, retry.results[0].data);
    assert_eq!(placement(&leader).await["owner"], original["owner"]);
    let plan_id = serde_json::from_value(prepared.results[0].data["plan_id"].clone()).unwrap();
    let activate = || Command::ActivateOwnerMove {
        feed: "orders.created".to_owned(),
        plan_id,
    };
    assert!(leader.execute_commands(vec![activate()]).await.is_err());
    leader
        .execute_commands(vec![Command::RecordOwnerMoveCatchUp {
            feed: "orders.created".to_owned(),
            plan_id,
            source_commit: CommitPosition::new(4),
            target_commit: CommitPosition::new(3),
            checksum_verified: true,
        }])
        .await
        .unwrap();
    assert!(leader.execute_commands(vec![activate()]).await.is_err());
    leader
        .execute_commands(vec![Command::RecordOwnerMoveCatchUp {
            feed: "orders.created".to_owned(),
            plan_id,
            source_commit: CommitPosition::new(4),
            target_commit: CommitPosition::new(4),
            checksum_verified: true,
        }])
        .await
        .unwrap();
    follower
        .install_snapshot_bytes(&leader.snapshot_bytes().await.unwrap())
        .await
        .unwrap();
    assert_eq!(
        placement(&follower).await["owner_move_plans"][0]["stage"],
        "ready"
    );
    let moved = leader
        .execute_commands(vec![activate()])
        .await
        .unwrap()
        .results
        .remove(0)
        .data;
    assert_eq!(placed_owner(&moved), new_owner);
    assert_eq!(moved["ownership_epoch"], 2);
    assert_eq!(moved["replicas"], original["replicas"]);
    assert!(placement(&leader).await["owner_move_plans"]
        .as_array()
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn owner_move_plan_cannot_overwrite_newer_recovery_placement() {
    let directory = TempDir::new().unwrap();
    let control = controller(
        &directory,
        storage_nodes(&["storage-1", "storage-2", "storage-3", "storage-4"]),
    );
    create_feed(&control, Uuid::from_u128(202)).await;
    let original = placement(&control).await;
    let range_id = serde_json::from_value(original["range_id"].clone()).unwrap();
    let pool = storage_nodes(&["storage-1", "storage-2", "storage-3", "storage-4"]);
    let prepared = control
        .execute_commands(vec![Command::PrepareOwnerMove {
            feed: "orders.created".to_owned(),
            range_id,
            new_owner: non_owner_replica(&original),
        }])
        .await
        .unwrap();
    let plan_id = serde_json::from_value(prepared.results[0].data["plan_id"].clone()).unwrap();
    assert!(control
        .execute_commands(vec![Command::PrepareFollowerMove {
            feed: "orders.created".to_owned(),
            range_id,
            removed_replica: non_owner_replica(&original),
            replacement_replica: non_member(&pool, &original),
        }])
        .await
        .is_err());
    control
        .execute_commands(vec![Command::RecordOwnerMoveCatchUp {
            feed: "orders.created".to_owned(),
            plan_id,
            source_commit: CommitPosition::new(3),
            target_commit: CommitPosition::new(3),
            checksum_verified: true,
        }])
        .await
        .unwrap();
    let recovered_owner = non_owner_replica(&original);
    control
        .execute_commands(vec![Command::RecoverActiveRangeOwnership {
            feed: "orders.created".to_owned(),
            expected_owner: placed_owner(&original),
            expected_epoch: whitewater::active_range::OwnershipEpoch::new(1),
            new_owner: recovered_owner.clone(),
        }])
        .await
        .unwrap();
    assert!(control
        .execute_commands(vec![Command::ActivateOwnerMove {
            feed: "orders.created".to_owned(),
            plan_id,
        }])
        .await
        .is_err());
    assert_eq!(placed_owner(&placement(&control).await), recovered_owner);
    control
        .execute_commands(vec![Command::AbortOwnerMove {
            feed: "orders.created".to_owned(),
            plan_id,
        }])
        .await
        .unwrap();
    assert!(placement(&control).await["owner_move_plans"]
        .as_array()
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn direct_owner_transfer_is_refused_without_verified_catch_up() {
    let directory = TempDir::new().unwrap();
    let controller = controller(
        &directory,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );
    create_feed(&controller, Uuid::from_u128(200)).await;
    let original = placement(&controller).await;
    let result = controller
        .execute_commands(vec![Command::TransferActiveRangeOwnership {
            feed: "orders.created".to_owned(),
            owner: non_owner_replica(&original),
        }])
        .await;
    assert!(
        matches!(result, Err(ControlError::InvalidOperation(message)) if message.contains("verified owner-movement"))
    );
    assert_eq!(placement(&controller).await["owner"], original["owner"]);
    assert_eq!(
        placement(&controller).await["ownership_epoch"],
        original["ownership_epoch"]
    );
    let range_id = serde_json::from_value(original["range_id"].clone()).unwrap();
    assert!(controller
        .execute_commands(vec![Command::PrepareOwnerMove {
            feed: "orders.created".to_owned(),
            range_id,
            new_owner: StorageNodeId::try_new("storage-4").unwrap(),
        }])
        .await
        .is_err());
}

#[tokio::test]
async fn follower_move_keeps_rf3_until_verified_replacement_and_survives_snapshot() {
    let leader_dir = TempDir::new().unwrap();
    let follower_dir = TempDir::new().unwrap();
    let four_nodes = storage_nodes(&["storage-1", "storage-2", "storage-3", "storage-4"]);
    let leader = controller(&leader_dir, four_nodes.clone());
    let follower = controller(
        &follower_dir,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );
    create_feed(&leader, Uuid::from_u128(500)).await;
    let original = placement(&leader).await;
    let range_id = serde_json::from_value(original["range_id"].clone()).unwrap();
    let removed = non_owner_replica(&original);
    let replacement = non_member(&four_nodes, &original);
    let move_command = Command::PrepareFollowerMove {
        feed: "orders.created".to_owned(),
        range_id,
        removed_replica: removed.clone(),
        replacement_replica: replacement.clone(),
    };
    let request_id = Uuid::from_u128(501);
    let first = leader
        .execute_commands_with_request_id(vec![move_command.clone()], request_id)
        .await
        .unwrap();
    let retry = leader
        .execute_commands_with_request_id(vec![move_command], request_id)
        .await
        .unwrap();
    assert_eq!(first.results[0].data, retry.results[0].data);
    let plan_id = serde_json::from_value(first.results[0].data["plan_id"].clone()).unwrap();
    assert_eq!(first.results[0].data["stage"], "prepared");
    assert_eq!(
        first.results[0].data["candidate_assignment"]["ownership_epoch"],
        2
    );
    assert_eq!(
        first.results[0].data["candidate_assignment"]["replicas"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    assert_eq!(placement(&leader).await["replicas"], original["replicas"]);
    assert!(leader
        .execute_commands(vec![Command::ActivateFollowerMove {
            feed: "orders.created".to_owned(),
            plan_id,
        }])
        .await
        .is_err());
    leader
        .execute_commands(vec![Command::RecordFollowerMoveCatchUp {
            feed: "orders.created".to_owned(),
            plan_id,
            source_commit: CommitPosition::new(8),
            target_commit: CommitPosition::new(7),
            checksum_verified: true,
        }])
        .await
        .unwrap();
    assert_eq!(
        placement(&leader).await["range_move_plans"][0]["stage"],
        "catching_up"
    );
    assert!(leader
        .execute_commands(vec![Command::ActivateFollowerMove {
            feed: "orders.created".to_owned(),
            plan_id,
        }])
        .await
        .is_err());
    leader
        .execute_commands(vec![Command::RecordFollowerMoveCatchUp {
            feed: "orders.created".to_owned(),
            plan_id,
            source_commit: CommitPosition::new(8),
            target_commit: CommitPosition::new(8),
            checksum_verified: true,
        }])
        .await
        .unwrap();
    follower
        .install_snapshot_bytes(&leader.snapshot_bytes().await.unwrap())
        .await
        .unwrap();
    assert_eq!(
        placement(&follower).await["range_move_plans"][0]["stage"],
        "ready"
    );
    let new_assignment = follower
        .execute_commands(vec![Command::ActivateFollowerMove {
            feed: "orders.created".to_owned(),
            plan_id,
        }])
        .await
        .unwrap()
        .results
        .remove(0)
        .data;
    assert_eq!(new_assignment["owner"], original["owner"]);
    assert_eq!(new_assignment["generation"], original["generation"]);
    assert_eq!(new_assignment["ownership_epoch"], 2);
    let mut expected_replicas: Vec<StorageNodeId> = placed_replicas(&original)
        .into_iter()
        .map(|node| {
            if node == removed {
                replacement.clone()
            } else {
                node
            }
        })
        .collect();
    expected_replicas.sort();
    let mut actual_replicas = placed_replicas(&new_assignment);
    actual_replicas.sort();
    assert_eq!(actual_replicas, expected_replicas);
    assert!(placement(&follower).await["range_move_plans"]
        .as_array()
        .unwrap()
        .is_empty());
    assert_eq!(
        placement(&follower).await["range_map"],
        original["range_map"]
    );
    drop(follower);
    let restarted = controller(
        &follower_dir,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );
    assert_eq!(
        placement(&restarted).await["replicas"],
        new_assignment["replicas"]
    );
    assert_eq!(placement(&restarted).await["ownership_epoch"], 2);
    assert_eq!(
        restarted
            .completed_follower_move(range_id)
            .await
            .unwrap()
            .plan_id,
        plan_id
    );
}

#[tokio::test]
async fn follower_move_rejects_owner_replacement_ineligible_node_and_conflicting_plan() {
    let dir = TempDir::new().unwrap();
    let control = controller(
        &dir,
        storage_nodes(&["storage-1", "storage-2", "storage-3", "storage-4"]),
    );
    create_feed(&control, Uuid::from_u128(510)).await;
    let current = placement(&control).await;
    let range_id = serde_json::from_value(current["range_id"].clone()).unwrap();
    let pool = storage_nodes(&["storage-1", "storage-2", "storage-3", "storage-4"]);
    let members = placed_replicas(&current);
    let ineligible = StorageNodeId::try_new("storage-5").unwrap();
    for (removed, replacement) in [
        (placed_owner(&current), members[1].clone()),
        (members[0].clone(), members[1].clone()),
        (members[0].clone(), ineligible.clone()),
    ] {
        assert!(control
            .execute_commands(vec![Command::PrepareFollowerMove {
                feed: "orders.created".to_owned(),
                range_id,
                removed_replica: removed,
                replacement_replica: replacement,
            }])
            .await
            .is_err());
    }
    let removed = non_owner_replica(&current);
    let replacement = non_member(&pool, &current);
    let prepared = control
        .execute_commands(vec![Command::PrepareFollowerMove {
            feed: "orders.created".to_owned(),
            range_id,
            removed_replica: removed.clone(),
            replacement_replica: replacement.clone(),
        }])
        .await
        .unwrap();
    let plan_id = serde_json::from_value(prepared.results[0].data["plan_id"].clone()).unwrap();
    // A retry of the same logical move resumes the staged plan instead of
    // fencing on itself.
    let resumed = control
        .execute_commands(vec![Command::PrepareFollowerMove {
            feed: "orders.created".to_owned(),
            range_id,
            removed_replica: removed.clone(),
            replacement_replica: replacement.clone(),
        }])
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_value::<Uuid>(resumed.results[0].data["plan_id"].clone()).unwrap(),
        plan_id
    );
    // A conflicting move — a different removed follower — must still fence.
    let other_follower = placed_replicas(&current)
        .into_iter()
        .find(|node| *node != placed_owner(&current) && *node != removed)
        .unwrap();
    assert!(control
        .execute_commands(vec![Command::PrepareFollowerMove {
            feed: "orders.created".to_owned(),
            range_id,
            removed_replica: other_follower,
            replacement_replica: replacement,
        }])
        .await
        .is_err());
    control
        .execute_commands(vec![Command::AbortFollowerMove {
            feed: "orders.created".to_owned(),
            plan_id,
        }])
        .await
        .unwrap();
    assert_eq!(placement(&control).await["replicas"], current["replicas"]);
}

#[tokio::test]
async fn follower_move_cannot_overwrite_newer_ownership() {
    let dir = TempDir::new().unwrap();
    let control = controller(
        &dir,
        storage_nodes(&["storage-1", "storage-2", "storage-3", "storage-4"]),
    );
    create_feed(&control, Uuid::from_u128(520)).await;
    let original = placement(&control).await;
    let range_id = serde_json::from_value(original["range_id"].clone()).unwrap();
    let pool = storage_nodes(&["storage-1", "storage-2", "storage-3", "storage-4"]);
    let prepared = control
        .execute_commands(vec![Command::PrepareFollowerMove {
            feed: "orders.created".to_owned(),
            range_id,
            removed_replica: non_owner_replica(&original),
            replacement_replica: non_member(&pool, &original),
        }])
        .await
        .unwrap();
    let plan_id = serde_json::from_value(prepared.results[0].data["plan_id"].clone()).unwrap();
    control
        .execute_commands(vec![Command::RecordFollowerMoveCatchUp {
            feed: "orders.created".to_owned(),
            plan_id,
            source_commit: CommitPosition::new(3),
            target_commit: CommitPosition::new(3),
            checksum_verified: true,
        }])
        .await
        .unwrap();
    let recovered_owner = non_owner_replica(&original);
    control
        .execute_commands(vec![Command::RecoverActiveRangeOwnership {
            feed: "orders.created".to_owned(),
            expected_owner: placed_owner(&original),
            expected_epoch: whitewater::active_range::OwnershipEpoch::new(1),
            new_owner: recovered_owner.clone(),
        }])
        .await
        .unwrap();
    assert!(control
        .execute_commands(vec![Command::ActivateFollowerMove {
            feed: "orders.created".to_owned(),
            plan_id,
        }])
        .await
        .is_err());
    assert_eq!(placed_owner(&placement(&control).await), recovered_owner);
    assert_eq!(placement(&control).await["replicas"], original["replicas"]);
}

#[tokio::test]
async fn registered_storage_nodes_join_the_eligible_pool_and_survive_restart() {
    let directory = TempDir::new().unwrap();
    let control = controller(
        &directory,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );
    let shown = control
        .execute("SHOW STORAGE NODES;")
        .await
        .unwrap()
        .results
        .remove(0)
        .data;
    assert_eq!(shown.as_array().unwrap().len(), 3);
    assert!(shown
        .as_array()
        .unwrap()
        .iter()
        .all(|entry| entry["source"] == "configured" && entry["eligible"] == true));

    control
        .execute("REGISTER STORAGE NODE storage-4 AT http://storage-4:7070;")
        .await
        .unwrap();
    // Re-registering the same endpoint is idempotent; a different endpoint is refused.
    control
        .execute("REGISTER STORAGE NODE storage-4 AT http://storage-4:7070;")
        .await
        .unwrap();
    assert!(control
        .execute("REGISTER STORAGE NODE storage-4 AT http://storage-4:9090;")
        .await
        .is_err());
    assert!(control
        .execute("REGISTER STORAGE NODE storage-5 AT not-a-url;")
        .await
        .is_err());

    let shown = control
        .execute("SHOW STORAGE NODES;")
        .await
        .unwrap()
        .results
        .remove(0)
        .data;
    let entries = shown.as_array().unwrap();
    assert_eq!(entries.len(), 4);
    let storage4 = entries
        .iter()
        .find(|entry| entry["node"] == "storage-4")
        .unwrap();
    assert_eq!(storage4["source"], "registered");
    assert_eq!(storage4["endpoint"], "http://storage-4:7070");
    assert_eq!(storage4["eligible"], true);

    // Retiring a registered Node that holds no placements removes it from
    // the pool immediately; a second retire is refused as unknown.
    control
        .execute("REGISTER STORAGE NODE storage-5 AT http://storage-5:7070;")
        .await
        .unwrap();
    control
        .execute("RETIRE STORAGE NODE storage-5;")
        .await
        .unwrap();
    assert!(control
        .execute("RETIRE STORAGE NODE storage-5;")
        .await
        .is_err());
    let shown = control
        .execute("SHOW STORAGE NODES;")
        .await
        .unwrap()
        .results
        .remove(0)
        .data;
    let storage5 = shown
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["node"] == "storage-5")
        .unwrap();
    assert_eq!(storage5["eligible"], false);

    // Registered Nodes widen Feed placement beyond the configured pool.
    create_feed(&control, Uuid::from_u128(700)).await;
    for index in 0..8 {
        control
            .execute_commands(vec![
                Command::CreateSpace {
                    name: format!("space{index}"),
                },
                Command::CreateFeed {
                    name: format!("space{index}.events"),
                    encrypted: false,
                },
            ])
            .await
            .unwrap();
    }
    let placement = placement(&control).await;
    let replicas = placed_replicas(&placement);
    assert_eq!(replicas.len(), 3);
    for node in &replicas {
        assert!(
            storage_nodes(&["storage-1", "storage-2", "storage-3", "storage-4"]).contains(node)
        );
    }

    // A Node that still holds placements cannot be retired: it must be
    // drained by moves first, so scale-in cannot strand replicas.
    let held = replicas[0].clone();
    let refused = control
        .execute(&format!("RETIRE STORAGE NODE {held};"))
        .await;
    assert!(refused.is_err());

    // The pool survives catalog restart.
    drop(control);
    let reopened = controller(
        &directory,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );
    let shown = reopened
        .execute("SHOW STORAGE NODES;")
        .await
        .unwrap()
        .results
        .remove(0)
        .data;
    let storage5 = shown
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["node"] == "storage-5")
        .unwrap();
    assert_eq!(storage5["eligible"], false);
    let storage4 = shown
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["node"] == "storage-4")
        .unwrap();
    assert_eq!(storage4["eligible"], true);
}

#[tokio::test]
async fn feed_creation_spreads_replicas_across_a_widened_eligible_pool() {
    let directory = TempDir::new().unwrap();
    let control = controller(
        &directory,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );
    control
        .execute(
            "REGISTER STORAGE NODE storage-4 AT http://storage-4:7070;              REGISTER STORAGE NODE storage-5 AT http://storage-5:7070;",
        )
        .await
        .unwrap();
    let mut used = std::collections::BTreeSet::new();
    let mut sets = std::collections::BTreeSet::new();
    for index in 0..10 {
        control
            .execute_commands(vec![
                Command::CreateSpace {
                    name: format!("space{index}"),
                },
                Command::CreateFeed {
                    name: format!("space{index}.events"),
                    encrypted: false,
                },
            ])
            .await
            .unwrap();
        let feed = control
            .active_feed_by_name(&format!("space{index}.events"))
            .await
            .unwrap();
        let assignment = control.active_range_assignment(feed.feed_id).await.unwrap();
        for node in assignment.replicas.as_array() {
            used.insert(node.clone());
        }
        let mut set = assignment.replicas.as_array().to_vec();
        set.sort();
        sets.insert(set);
    }
    assert!(used.len() >= 4);
    assert!(sets.len() >= 2);
}

#[tokio::test]
async fn installed_catalog_snapshot_contains_active_range_placement() {
    let leader_directory = TempDir::new().unwrap();
    let follower_directory = TempDir::new().unwrap();
    let nodes = storage_nodes(&["storage-1", "storage-2", "storage-3"]);
    let leader = controller(&leader_directory, nodes.clone());
    let follower = controller(&follower_directory, nodes);
    create_feed(&leader, Uuid::from_u128(300)).await;

    follower
        .install_snapshot_bytes(&leader.snapshot_bytes().await.unwrap())
        .await
        .unwrap();
    let leader_placement = placement(&leader).await;
    assert_eq!(placement(&follower).await, leader_placement);
    let feed_id = Uuid::parse_str(leader_placement["feed_id"].as_str().unwrap()).unwrap();
    let range_map = follower.active_range_map(feed_id).await.unwrap();
    assert_eq!(range_map.routes().len(), 1);
    let (route, assignment) = follower
        .active_range_for_key(feed_id, b"order-123")
        .await
        .unwrap();
    assert_eq!(route.range_id, assignment.range_id);
    assert_eq!(route.range_id, range_map.routes()[0].range_id);
}

#[tokio::test]
async fn split_plan_is_consensus_persisted_but_cannot_change_authoritative_routing() {
    let leader_directory = TempDir::new().unwrap();
    let follower_directory = TempDir::new().unwrap();
    let nodes = storage_nodes(&["storage-1", "storage-2", "storage-3"]);
    let leader = controller(&leader_directory, nodes.clone());
    let follower = controller(&follower_directory, nodes);
    create_feed(&leader, Uuid::from_u128(400)).await;
    let placement_before = placement(&leader).await;
    let feed_id = Uuid::parse_str(placement_before["feed_id"].as_str().unwrap()).unwrap();
    let source_owner = placement_before["owner"].as_str().unwrap().to_owned();
    let request_id = Uuid::from_u128(401);
    let split_at = KeyToken::from_bytes([0x80; 16]);
    let command = Command::PrepareActiveRangeSplit {
        feed: "orders.created".to_owned(),
        split_at,
    };
    let first = leader
        .execute_commands_with_request_id(vec![command.clone()], request_id)
        .await
        .unwrap();
    let repeated = leader
        .execute_commands_with_request_id(vec![command], request_id)
        .await
        .unwrap();
    assert_eq!(first.results[0].data, repeated.results[0].data);
    let plan: RangeSplitPlan = serde_json::from_value(first.results[0].data.clone()).unwrap();
    assert_eq!(plan.stage, RangeSplitStage::Prepared);
    assert_eq!(plan.candidate_map.routes().len(), 2);
    assert_ne!(plan.right_assignment.owner.as_str(), source_owner);
    assert_eq!(
        leader
            .active_range_map(feed_id)
            .await
            .unwrap()
            .routes()
            .len(),
        1
    );

    let catching_up = leader
        .execute_commands(vec![Command::RecordActiveRangeSplitCatchUp {
            feed: "orders.created".to_owned(),
            plan_id: plan.plan_id,
            source_commit: CommitPosition::new(10),
            source_scanned_through: CommitPosition::new(9),
            right_commit: CommitPosition::new(4),
            checksum_verified: true,
        }])
        .await
        .unwrap();
    assert_eq!(catching_up.results[0].data["stage"], "catching_up");
    let ready = leader
        .execute_commands(vec![Command::RecordActiveRangeSplitCatchUp {
            feed: "orders.created".to_owned(),
            plan_id: plan.plan_id,
            source_commit: CommitPosition::new(10),
            source_scanned_through: CommitPosition::new(10),
            right_commit: CommitPosition::new(5),
            checksum_verified: true,
        }])
        .await
        .unwrap();
    assert_eq!(ready.results[0].data["stage"], "ready");
    let activated = leader
        .execute_commands(vec![Command::ActivateActiveRangeSplit {
            feed: "orders.created".to_owned(),
            plan_id: plan.plan_id,
            left_writer_sequences: Vec::new(),
            right_writer_sequences: Vec::new(),
            reader_translations: Vec::new(),
            subscription_translations: Vec::new(),
        }])
        .await
        .unwrap();
    assert_eq!(
        activated.results[0].data["range_map"]["routes"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let active_map = leader.active_range_map(feed_id).await.unwrap();
    assert_eq!(active_map.routes().len(), 2);
    let merge_request_id = Uuid::from_u128(402);
    let merge_command = Command::PrepareActiveRangeMerge {
        feed: "orders.created".to_owned(),
        left_range_id: active_map.routes()[0].range_id,
        right_range_id: active_map.routes()[1].range_id,
    };
    let merge = leader
        .execute_commands_with_request_id(vec![merge_command.clone()], merge_request_id)
        .await
        .unwrap();
    let merge_retry = leader
        .execute_commands_with_request_id(vec![merge_command], merge_request_id)
        .await
        .unwrap();
    assert_eq!(merge.results[0].data, merge_retry.results[0].data);
    assert_eq!(merge.results[0].data["stage"], "prepared");
    assert_eq!(
        merge.results[0].data["candidate_map"]["routes"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        leader
            .active_range_map(feed_id)
            .await
            .unwrap()
            .routes()
            .len(),
        2
    );

    follower
        .install_snapshot_bytes(&leader.snapshot_bytes().await.unwrap())
        .await
        .unwrap();
    let follower_placement = placement(&follower).await;
    assert!(follower_placement["range_split_plan"].is_null());
    assert_eq!(follower_placement["range_merge_plan"]["stage"], "prepared");
    assert_eq!(
        follower
            .active_range_map(feed_id)
            .await
            .unwrap()
            .routes()
            .len(),
        2
    );
}

#[tokio::test]
async fn split_right_replicas_stay_on_the_source_replica_set() {
    let directory = TempDir::new().unwrap();
    let leader = controller(
        &directory,
        storage_nodes(&["storage-1", "storage-2", "storage-3", "storage-4"]),
    );
    leader
        .execute_commands_with_request_id(
            vec![Command::CreateSpace {
                name: "orders".to_owned(),
            }],
            Uuid::from_u128(700),
        )
        .await
        .unwrap();
    for (index, feed) in ["orders.created", "orders.shipped", "orders.paid"]
        .iter()
        .enumerate()
    {
        leader
            .execute_commands_with_request_id(
                vec![Command::CreateFeed {
                    name: feed.to_string(),
                    encrypted: false,
                }],
                Uuid::from_u128(701 + index as u128),
            )
            .await
            .unwrap();
        let feed_id = leader.active_feed_by_name(feed).await.unwrap().feed_id;
        let source = leader.active_range_assignment(feed_id).await.unwrap();
        let prepared = leader
            .execute_commands_with_request_id(
                vec![Command::PrepareActiveRangeSplit {
                    feed: feed.to_string(),
                    split_at: KeyToken::from_bytes([0x80; 16]),
                }],
                Uuid::from_u128(710 + index as u128),
            )
            .await
            .unwrap();
        let plan: RangeSplitPlan =
            serde_json::from_value(prepared.results[0].data.clone()).unwrap();
        // The consensus draw for a split is free to rank the fourth Node
        // first, but right-hand staging reads the frozen source prefix
        // locally on every replica, so membership must remain the source
        // replica set and only the owner may rotate.
        assert_eq!(plan.right_assignment.replicas, source.replicas);
        assert_ne!(plan.right_assignment.owner, source.owner);
        assert!(source.replicas.contains(&plan.right_assignment.owner));
    }
}

#[tokio::test]
async fn split_and_merge_install_reader_translations_and_fence_stale_sessions() {
    let directory = TempDir::new().unwrap();
    let control = controller(
        &directory,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );
    create_feed(&control, Uuid::from_u128(90_001)).await;
    control
        .execute(
            "CREATE READER audit FROM orders.created START AT BEGINNING; \
             CREATE READER metrics FROM orders.created START AT NOW;",
        )
        .await
        .unwrap();
    let audit = control.active_reader_by_name("audit").await.unwrap();
    let metrics = control.active_reader_by_name("metrics").await.unwrap();
    let feed_id = audit.feed_id;
    let source_range = control.active_range_map(feed_id).await.unwrap().routes()[0].range_id;
    control
        .execute_commands(vec![Command::OpenReaderSession {
            reader: "audit".to_owned(),
            capacity: 8,
        }])
        .await
        .unwrap();
    let acknowledged = BTreeMap::from([(source_range, "ack-cursor-1".to_owned())]);
    control
        .execute_commands(vec![Command::RecordReaderFrontier {
            reader: "audit".to_owned(),
            session_epoch: 1,
            cursor: "ack-token-1".to_owned(),
            positions: acknowledged.clone(),
            expected_cursor: None,
            fence_delivery: true,
            fetch_request_id: Some(Uuid::from_u128(90_002)),
            fetch_limit: None,
            fetch_retry_after_ms: None,
        }])
        .await
        .unwrap();
    control
        .execute_commands(vec![Command::AcknowledgeReader {
            reader: "audit".to_owned(),
            session_epoch: 1,
            cursor: "ack-token-1".to_owned(),
        }])
        .await
        .unwrap();
    let delivered = BTreeMap::from([(source_range, "delivered-cursor-2".to_owned())]);
    control
        .execute_commands(vec![Command::RecordReaderFrontier {
            reader: "audit".to_owned(),
            session_epoch: 1,
            cursor: "del-token-2".to_owned(),
            positions: delivered.clone(),
            expected_cursor: Some("ack-token-1".to_owned()),
            fence_delivery: true,
            fetch_request_id: Some(Uuid::from_u128(90_003)),
            fetch_limit: None,
            fetch_retry_after_ms: None,
        }])
        .await
        .unwrap();

    let prepared = control
        .execute_commands(vec![Command::PrepareActiveRangeSplit {
            feed: "orders.created".to_owned(),
            split_at: KeyToken::from_bytes([0x80; 16]),
        }])
        .await
        .unwrap();
    let plan: RangeSplitPlan = serde_json::from_value(prepared.results[0].data.clone()).unwrap();
    let (left_range, right_range) = (
        plan.candidate_map.routes()[0].range_id,
        plan.candidate_map.routes()[1].range_id,
    );
    for (scanned, right_commit, stage) in [(9_u64, 4_u64, "catching_up"), (10, 5, "ready")] {
        let result = control
            .execute_commands(vec![Command::RecordActiveRangeSplitCatchUp {
                feed: "orders.created".to_owned(),
                plan_id: plan.plan_id,
                source_commit: CommitPosition::new(10),
                source_scanned_through: CommitPosition::new(scanned),
                right_commit: CommitPosition::new(right_commit),
                checksum_verified: true,
            }])
            .await
            .unwrap();
        assert_eq!(result.results[0].data["stage"], stage);
    }

    let audit_translation = ReaderFrontierTranslation {
        reader_id: audit.reader_id,
        expected_session_epoch: 1,
        expected_acknowledged_cursor: Some("ack-token-1".to_owned()),
        expected_delivered_cursor: Some("del-token-2".to_owned()),
        expected_acknowledged: acknowledged.clone(),
        expected_delivered: delivered.clone(),
        expected_has_frontier: true,
        acknowledged: BTreeMap::from([
            (left_range, "ack-cursor-1".to_owned()),
            (right_range, String::new()),
        ]),
        translated_acknowledged_cursor: None,
    };
    let metrics_translation = ReaderFrontierTranslation {
        reader_id: metrics.reader_id,
        expected_session_epoch: 0,
        expected_acknowledged_cursor: None,
        expected_delivered_cursor: None,
        expected_acknowledged: BTreeMap::new(),
        expected_delivered: BTreeMap::new(),
        expected_has_frontier: false,
        acknowledged: BTreeMap::from([(left_range, String::new()), (right_range, String::new())]),
        translated_acknowledged_cursor: None,
    };

    // An incomplete cutover cannot activate: every active Reader needs a translation.
    assert!(control
        .execute_commands(vec![Command::ActivateActiveRangeSplit {
            feed: "orders.created".to_owned(),
            plan_id: plan.plan_id,
            left_writer_sequences: Vec::new(),
            right_writer_sequences: Vec::new(),
            reader_translations: vec![audit_translation.clone()],
            subscription_translations: Vec::new(),
        }])
        .await
        .is_err());
    // Stale Reader evidence must refuse rather than guess a frontier.
    let mut stale = audit_translation.clone();
    stale.expected_delivered_cursor = Some("other-token".to_owned());
    assert!(control
        .execute_commands(vec![Command::ActivateActiveRangeSplit {
            feed: "orders.created".to_owned(),
            plan_id: plan.plan_id,
            left_writer_sequences: Vec::new(),
            right_writer_sequences: Vec::new(),
            reader_translations: vec![stale, metrics_translation.clone()],
            subscription_translations: Vec::new(),
        }])
        .await
        .is_err());
    // A translation that does not cover every candidate route is rejected.
    let mut uncovered = audit_translation.clone();
    uncovered.acknowledged.remove(&right_range);
    assert!(control
        .execute_commands(vec![Command::ActivateActiveRangeSplit {
            feed: "orders.created".to_owned(),
            plan_id: plan.plan_id,
            left_writer_sequences: Vec::new(),
            right_writer_sequences: Vec::new(),
            reader_translations: vec![uncovered, metrics_translation.clone()],
            subscription_translations: Vec::new(),
        }])
        .await
        .is_err());
    assert_eq!(
        control
            .active_range_map(feed_id)
            .await
            .unwrap()
            .routes()
            .len(),
        1
    );

    let activated = control
        .execute_commands(vec![Command::ActivateActiveRangeSplit {
            feed: "orders.created".to_owned(),
            plan_id: plan.plan_id,
            left_writer_sequences: Vec::new(),
            right_writer_sequences: Vec::new(),
            reader_translations: vec![audit_translation, metrics_translation],
            subscription_translations: Vec::new(),
        }])
        .await
        .unwrap();
    assert_eq!(
        activated.results[0].data["range_map"]["routes"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let audit_after = control.active_reader_by_name("audit").await.unwrap();
    assert_eq!(audit_after.session_epoch, 2);
    assert!(!audit_after.session_active);
    assert_eq!(audit_after.delivered_cursor.as_deref(), Some("ack-token-1"));
    assert!(control
        .execute_commands(vec![Command::RecordReaderFrontier {
            reader: "audit".to_owned(),
            session_epoch: 1,
            cursor: "stale-delivery".to_owned(),
            positions: BTreeMap::from(
                [(left_range, "x".to_owned()), (right_range, String::new()),]
            ),
            expected_cursor: Some("ack-token-1".to_owned()),
            fence_delivery: true,
            fetch_request_id: Some(Uuid::from_u128(90_004)),
            fetch_limit: None,
            fetch_retry_after_ms: None,
        }])
        .await
        .is_err());
    let metrics_after = control.active_reader_by_name("metrics").await.unwrap();
    assert_eq!(metrics_after.session_epoch, 1);
    assert_eq!(metrics_after.acknowledged_cursor, None);
    assert_eq!(metrics_after.delivered_cursor, None);

    let merged = control
        .execute_commands(vec![Command::PrepareActiveRangeMerge {
            feed: "orders.created".to_owned(),
            left_range_id: left_range,
            right_range_id: right_range,
        }])
        .await
        .unwrap();
    let merge_plan: RangeMergePlan =
        serde_json::from_value(merged.results[0].data.clone()).unwrap();
    let merged_range = merge_plan.candidate_map.routes()[0].range_id;
    control
        .execute_commands(vec![Command::RecordActiveRangeMergeStaging {
            feed: "orders.created".to_owned(),
            plan_id: merge_plan.plan_id,
            left_commit: CommitPosition::new(2),
            right_commit: CommitPosition::new(2),
            merged_commit: CommitPosition::new(4),
            checksum_verified: true,
        }])
        .await
        .unwrap();
    let split_acknowledged = BTreeMap::from([
        (left_range, "ack-cursor-1".to_owned()),
        (right_range, String::new()),
    ]);
    let audit_merge = ReaderFrontierTranslation {
        reader_id: audit.reader_id,
        expected_session_epoch: 2,
        expected_acknowledged_cursor: Some("ack-token-1".to_owned()),
        expected_delivered_cursor: Some("ack-token-1".to_owned()),
        expected_acknowledged: split_acknowledged.clone(),
        expected_delivered: split_acknowledged,
        expected_has_frontier: true,
        acknowledged: BTreeMap::from([(merged_range, "ack-cursor-1".to_owned())]),
        translated_acknowledged_cursor: None,
    };
    let metrics_merge = ReaderFrontierTranslation {
        reader_id: metrics.reader_id,
        expected_session_epoch: 1,
        expected_acknowledged_cursor: None,
        expected_delivered_cursor: None,
        expected_acknowledged: BTreeMap::new(),
        expected_delivered: BTreeMap::new(),
        expected_has_frontier: false,
        acknowledged: BTreeMap::from([(merged_range, String::new())]),
        translated_acknowledged_cursor: None,
    };
    let merge_activated = control
        .execute_commands(vec![Command::ActivateActiveRangeMerge {
            feed: "orders.created".to_owned(),
            plan_id: merge_plan.plan_id,
            writer_sequences: Vec::new(),
            reader_translations: vec![audit_merge, metrics_merge],
            subscription_translations: Vec::new(),
        }])
        .await
        .unwrap();
    assert_eq!(
        merge_activated.results[0].data["range_map"]["routes"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let audit_merged = control.active_reader_by_name("audit").await.unwrap();
    assert_eq!(audit_merged.session_epoch, 3);
    assert!(control
        .execute_commands(vec![Command::RecordReaderFrontier {
            reader: "audit".to_owned(),
            session_epoch: 2,
            cursor: "stale".to_owned(),
            positions: BTreeMap::from([(merged_range, "x".to_owned())]),
            expected_cursor: Some("ack-token-1".to_owned()),
            fence_delivery: true,
            fetch_request_id: Some(Uuid::from_u128(90_005)),
            fetch_limit: None,
            fetch_retry_after_ms: None,
        }])
        .await
        .is_err());
    let reopened = control
        .execute_commands(vec![Command::OpenReaderSession {
            reader: "audit".to_owned(),
            capacity: 4,
        }])
        .await
        .unwrap();
    assert_eq!(reopened.results[0].data["session_epoch"], 4);
    assert_eq!(reopened.results[0].data["delivered_cursor"], "ack-token-1");
}

#[tokio::test]
async fn activation_commits_pending_subscription_translations_until_applied() {
    let directory = TempDir::new().unwrap();
    let control = controller(
        &directory,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );
    create_feed(&control, Uuid::from_u128(91_001)).await;
    control
        .execute("CREATE SUBSCRIPTION orders.billing FROM orders.created START AT BEGINNING;")
        .await
        .unwrap();
    let subscription = control
        .active_subscription_by_name("orders.billing")
        .await
        .unwrap();
    let feed_id = subscription.source.feed_id().unwrap();

    let prepared = control
        .execute_commands(vec![Command::PrepareActiveRangeSplit {
            feed: "orders.created".to_owned(),
            split_at: KeyToken::from_bytes([0x80; 16]),
        }])
        .await
        .unwrap();
    let plan: RangeSplitPlan = serde_json::from_value(prepared.results[0].data.clone()).unwrap();
    let left_range = plan.left_assignment.as_ref().unwrap().range_id;
    let right_range = plan.right_assignment.range_id;
    control
        .execute_commands(vec![Command::RecordActiveRangeSplitCatchUp {
            feed: "orders.created".to_owned(),
            plan_id: plan.plan_id,
            source_commit: CommitPosition::new(4),
            source_scanned_through: CommitPosition::new(4),
            right_commit: CommitPosition::new(4),
            checksum_verified: true,
        }])
        .await
        .unwrap();

    let staged = || whitewater::control::SubscriptionCutoverTranslation {
        subscription_id: subscription.subscription_id,
        feed_id,
        plan_id: plan.plan_id,
        expected_cursor: "frontier-7".to_owned(),
        frontier_sequence: 3,
        request_id: Uuid::from_u128(91_002),
        cursor: format!("cutover:{}", plan.plan_id),
        positions: BTreeMap::from([
            (left_range, "left-1".to_owned()),
            (right_range, "right-2".to_owned()),
        ]),
        quarantined: BTreeMap::from([(right_range, vec!["poison-1".to_owned()])]),
        skipped: BTreeMap::new(),
        deferred: BTreeMap::new(),
        tick: 11,
    };

    // A translation missing a candidate range is refused before activation.
    let mut uncovered = staged();
    uncovered.positions.remove(&right_range);
    assert!(control
        .execute_commands(vec![Command::ActivateActiveRangeSplit {
            feed: "orders.created".to_owned(),
            plan_id: plan.plan_id,
            left_writer_sequences: Vec::new(),
            right_writer_sequences: Vec::new(),
            reader_translations: Vec::new(),
            subscription_translations: vec![uncovered],
        }])
        .await
        .is_err());
    // Evidence bound to a different plan id cannot ride this activation.
    let mut stale_plan = staged();
    stale_plan.plan_id = Uuid::from_u128(91_003);
    assert!(control
        .execute_commands(vec![Command::ActivateActiveRangeSplit {
            feed: "orders.created".to_owned(),
            plan_id: plan.plan_id,
            left_writer_sequences: Vec::new(),
            right_writer_sequences: Vec::new(),
            reader_translations: Vec::new(),
            subscription_translations: vec![stale_plan],
        }])
        .await
        .is_err());
    // Quarantine evidence on a range the candidate map does not route is
    // refused rather than silently dropped.
    let mut stray_quarantine = staged();
    stray_quarantine.quarantined.insert(
        whitewater::active_range::RangeId::from_uuid(Uuid::from_u128(91_004)),
        vec!["x".to_owned()],
    );
    assert!(control
        .execute_commands(vec![Command::ActivateActiveRangeSplit {
            feed: "orders.created".to_owned(),
            plan_id: plan.plan_id,
            left_writer_sequences: Vec::new(),
            right_writer_sequences: Vec::new(),
            reader_translations: Vec::new(),
            subscription_translations: vec![stray_quarantine],
        }])
        .await
        .is_err());
    assert!(control
        .pending_subscription_cutover(subscription.subscription_id)
        .await
        .is_none());

    let translation = staged();
    control
        .execute_commands(vec![Command::ActivateActiveRangeSplit {
            feed: "orders.created".to_owned(),
            plan_id: plan.plan_id,
            left_writer_sequences: Vec::new(),
            right_writer_sequences: Vec::new(),
            reader_translations: Vec::new(),
            subscription_translations: vec![translation.clone()],
        }])
        .await
        .unwrap();
    assert_eq!(
        control
            .pending_subscription_cutover(subscription.subscription_id)
            .await,
        Some(translation.clone())
    );
    assert_eq!(
        control
            .pending_subscription_cutovers_for_feed(feed_id)
            .await
            .len(),
        1
    );

    // The pending record is durable replicated state: a reopened catalog
    // still holds the evidence for a lazy retry.
    drop(control);
    let reopened = controller(
        &directory,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );
    assert_eq!(
        reopened
            .pending_subscription_cutover(subscription.subscription_id)
            .await,
        Some(translation.clone())
    );

    // A clear naming a different plan cannot delete this transition's record.
    reopened
        .execute_commands(vec![Command::ClearSubscriptionCutover {
            subscription_id: subscription.subscription_id,
            plan_id: Uuid::from_u128(91_005),
        }])
        .await
        .unwrap();
    assert!(reopened
        .pending_subscription_cutover(subscription.subscription_id)
        .await
        .is_some());
    reopened
        .execute_commands(vec![Command::ClearSubscriptionCutover {
            subscription_id: subscription.subscription_id,
            plan_id: plan.plan_id,
        }])
        .await
        .unwrap();
    assert!(reopened
        .pending_subscription_cutover(subscription.subscription_id)
        .await
        .is_none());
}

#[tokio::test]
async fn abandoning_a_staged_split_plan_releases_the_feed_for_retry() {
    let directory = TempDir::new().unwrap();
    let control = controller(
        &directory,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );
    create_feed(&control, Uuid::from_u128(92_001)).await;

    let prepared = control
        .execute_commands(vec![Command::PrepareActiveRangeSplit {
            feed: "orders.created".to_owned(),
            split_at: KeyToken::from_bytes([0x80; 16]),
        }])
        .await
        .unwrap();
    let plan: RangeSplitPlan = serde_json::from_value(prepared.results[0].data.clone()).unwrap();

    // While the plan is staged the Feed refuses a second range operation.
    let blocked = control
        .execute_commands(vec![Command::PrepareActiveRangeSplit {
            feed: "orders.created".to_owned(),
            split_at: KeyToken::from_bytes([0x40; 16]),
        }])
        .await;
    assert!(blocked.is_err(), "a staged plan must fence a second split");

    // A stale plan_id cannot abandon the staged plan.
    control
        .execute_commands(vec![Command::AbandonActiveRangeSplit {
            feed_id: plan.feed_id,
            plan_id: Uuid::from_u128(92_099),
        }])
        .await
        .unwrap();
    let still_blocked = control
        .execute_commands(vec![Command::PrepareActiveRangeSplit {
            feed: "orders.created".to_owned(),
            split_at: KeyToken::from_bytes([0x40; 16]),
        }])
        .await;
    assert!(still_blocked.is_err(), "a stale abandon must be a no-op");

    // The fenced abandon releases the Feed so a later attempt can re-prepare.
    control
        .execute_commands(vec![Command::AbandonActiveRangeSplit {
            feed_id: plan.feed_id,
            plan_id: plan.plan_id,
        }])
        .await
        .unwrap();
    let reprepared = control
        .execute_commands(vec![Command::PrepareActiveRangeSplit {
            feed: "orders.created".to_owned(),
            split_at: KeyToken::from_bytes([0x40; 16]),
        }])
        .await
        .unwrap();
    let new_plan: RangeSplitPlan =
        serde_json::from_value(reprepared.results[0].data.clone()).unwrap();
    assert_ne!(new_plan.plan_id, plan.plan_id);
}
#[tokio::test]
async fn abandoning_a_staged_owner_move_plan_releases_the_feed_for_retry() {
    let directory = TempDir::new().unwrap();
    let control = controller(
        &directory,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );
    create_feed(&control, Uuid::from_u128(92_010)).await;
    let current = placement(&control).await;
    let range_id = serde_json::from_value(current["range_id"].clone()).unwrap();
    let new_owner = non_owner_replica(&current);

    let prepared = control
        .execute_commands(vec![Command::PrepareOwnerMove {
            feed: "orders.created".to_owned(),
            range_id,
            new_owner: new_owner.clone(),
        }])
        .await
        .unwrap();
    let plan: RangeOwnerMovePlan =
        serde_json::from_value(prepared.results[0].data.clone()).unwrap();

    // While the plan is staged the Feed refuses a second range operation.
    let blocked = control
        .execute_commands(vec![Command::PrepareActiveRangeSplit {
            feed: "orders.created".to_owned(),
            split_at: KeyToken::from_bytes([0x40; 16]),
        }])
        .await;
    assert!(blocked.is_err(), "a staged move must fence a later split");

    // A retry of the same move under a fresh request ID resumes the staged
    // plan rather than fencing on itself.
    let resumed = control
        .execute_commands(vec![Command::PrepareOwnerMove {
            feed: "orders.created".to_owned(),
            range_id,
            new_owner: new_owner.clone(),
        }])
        .await
        .unwrap();
    let resumed_plan: RangeOwnerMovePlan =
        serde_json::from_value(resumed.results[0].data.clone()).unwrap();
    assert_eq!(
        resumed_plan.plan_id, plan.plan_id,
        "the same owner move resumes the staged plan"
    );

    // A move toward a different target still fences.
    let other_target = placed_replicas(&current)
        .into_iter()
        .find(|node| *node != placed_owner(&current) && *node != new_owner)
        .unwrap();
    let conflict = control
        .execute_commands(vec![Command::PrepareOwnerMove {
            feed: "orders.created".to_owned(),
            range_id,
            new_owner: other_target,
        }])
        .await;
    assert!(conflict.is_err(), "a different owner target must fence");

    // A stale plan_id cannot abandon the staged plan.
    control
        .execute_commands(vec![Command::AbandonOwnerMove {
            feed_id: plan.feed_id,
            plan_id: Uuid::from_u128(92_099),
        }])
        .await
        .unwrap();
    let still_blocked = control
        .execute_commands(vec![Command::PrepareActiveRangeSplit {
            feed: "orders.created".to_owned(),
            split_at: KeyToken::from_bytes([0x40; 16]),
        }])
        .await;
    assert!(still_blocked.is_err(), "a stale abandon must be a no-op");

    // The fenced abandon releases the Feed so a later attempt can re-prepare.
    control
        .execute_commands(vec![Command::AbandonOwnerMove {
            feed_id: plan.feed_id,
            plan_id: plan.plan_id,
        }])
        .await
        .unwrap();
    let reprepared = control
        .execute_commands(vec![Command::PrepareOwnerMove {
            feed: "orders.created".to_owned(),
            range_id,
            new_owner,
        }])
        .await
        .unwrap();
    let new_plan: RangeOwnerMovePlan =
        serde_json::from_value(reprepared.results[0].data.clone()).unwrap();
    assert_ne!(new_plan.plan_id, plan.plan_id);
}

#[tokio::test]
async fn abandoning_a_staged_follower_move_plan_releases_the_feed_for_retry() {
    let directory = TempDir::new().unwrap();
    let control = controller(
        &directory,
        storage_nodes(&["storage-1", "storage-2", "storage-3", "storage-4"]),
    );
    create_feed(&control, Uuid::from_u128(92_020)).await;
    let current = placement(&control).await;
    let range_id = serde_json::from_value(current["range_id"].clone()).unwrap();
    let removed = non_owner_replica(&current);
    let replacement = StorageNodeId::try_new("storage-4").unwrap();

    let prepared = control
        .execute_commands(vec![Command::PrepareFollowerMove {
            feed: "orders.created".to_owned(),
            range_id,
            removed_replica: removed.clone(),
            replacement_replica: replacement.clone(),
        }])
        .await
        .unwrap();
    let plan: RangeMovePlan = serde_json::from_value(prepared.results[0].data.clone()).unwrap();

    // While the plan is staged the Feed refuses a second range operation.
    let blocked = control
        .execute_commands(vec![Command::PrepareActiveRangeSplit {
            feed: "orders.created".to_owned(),
            split_at: KeyToken::from_bytes([0x40; 16]),
        }])
        .await;
    assert!(blocked.is_err(), "a staged move must fence a later split");

    // A retry of the same move under a fresh request ID resumes the staged
    // plan rather than fencing on itself.
    let resumed = control
        .execute_commands(vec![Command::PrepareFollowerMove {
            feed: "orders.created".to_owned(),
            range_id,
            removed_replica: removed.clone(),
            replacement_replica: replacement.clone(),
        }])
        .await
        .unwrap();
    let resumed_plan: RangeMovePlan =
        serde_json::from_value(resumed.results[0].data.clone()).unwrap();
    assert_eq!(
        resumed_plan.plan_id, plan.plan_id,
        "the same follower move resumes the staged plan"
    );

    // A move removing the other follower still fences.
    let other_removed = placed_replicas(&current)
        .into_iter()
        .find(|node| *node != placed_owner(&current) && *node != removed)
        .unwrap();
    let conflict = control
        .execute_commands(vec![Command::PrepareFollowerMove {
            feed: "orders.created".to_owned(),
            range_id,
            removed_replica: other_removed,
            replacement_replica: replacement.clone(),
        }])
        .await;
    assert!(conflict.is_err(), "a different follower choice must fence");

    // A stale plan_id cannot abandon the staged plan.
    control
        .execute_commands(vec![Command::AbandonFollowerMove {
            feed_id: plan.feed_id,
            plan_id: Uuid::from_u128(92_099),
        }])
        .await
        .unwrap();
    let still_blocked = control
        .execute_commands(vec![Command::PrepareActiveRangeSplit {
            feed: "orders.created".to_owned(),
            split_at: KeyToken::from_bytes([0x40; 16]),
        }])
        .await;
    assert!(still_blocked.is_err(), "a stale abandon must be a no-op");

    // The fenced abandon releases the Feed so a later attempt can re-prepare.
    control
        .execute_commands(vec![Command::AbandonFollowerMove {
            feed_id: plan.feed_id,
            plan_id: plan.plan_id,
        }])
        .await
        .unwrap();
    let reprepared = control
        .execute_commands(vec![Command::PrepareFollowerMove {
            feed: "orders.created".to_owned(),
            range_id,
            removed_replica: removed,
            replacement_replica: replacement,
        }])
        .await
        .unwrap();
    let new_plan: RangeMovePlan =
        serde_json::from_value(reprepared.results[0].data.clone()).unwrap();
    assert_ne!(new_plan.plan_id, plan.plan_id);
}

#[tokio::test]
async fn draining_a_storage_node_excludes_new_placement_and_survives_restart() {
    let directory = TempDir::new().unwrap();
    let control = controller(
        &directory,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );
    control
        .execute(
            "REGISTER STORAGE NODE storage-4 AT http://storage-4:7070;              REGISTER STORAGE NODE storage-5 AT http://storage-5:7070;",
        )
        .await
        .unwrap();
    control
        .execute("DRAIN STORAGE NODE storage-4;")
        .await
        .unwrap();
    // A second drain reports the existing state rather than failing.
    control
        .execute("DRAIN STORAGE NODE storage-4;")
        .await
        .unwrap();
    // Draining an unknown Node is refused.
    assert!(control
        .execute("DRAIN STORAGE NODE storage-9;")
        .await
        .is_err());
    // Draining a retired Node is refused.
    control
        .execute("RETIRE STORAGE NODE storage-5;")
        .await
        .unwrap();
    assert!(control
        .execute("DRAIN STORAGE NODE storage-5;")
        .await
        .is_err());

    let shown = control
        .execute("SHOW STORAGE NODES;")
        .await
        .unwrap()
        .results
        .remove(0)
        .data;
    let storage4 = shown
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["node"] == "storage-4")
        .unwrap();
    assert_eq!(storage4["draining"], true);
    assert_eq!(storage4["eligible"], false);

    // Draining Nodes never receive new placements.
    create_feed(&control, Uuid::from_u128(800)).await;
    for index in 0..6 {
        control
            .execute_commands(vec![
                Command::CreateSpace {
                    name: format!("space{index}"),
                },
                Command::CreateFeed {
                    name: format!("space{index}.events"),
                    encrypted: false,
                },
            ])
            .await
            .unwrap();
        let feed = control
            .active_feed_by_name(&format!("space{index}.events"))
            .await
            .unwrap();
        let assignment = control.active_range_assignment(feed.feed_id).await.unwrap();
        assert!(!assignment
            .replicas
            .as_array()
            .iter()
            .any(|node| node.as_str() == "storage-4"));
        assert_ne!(assignment.owner.as_str(), "storage-4");
    }
    assert!(!placed_replicas(&placement(&control).await)
        .iter()
        .any(|node| node.as_str() == "storage-4"));

    // Draining survives catalog restart so a restarted broker does not
    // accidentally schedule new work onto a Node being decommissioned.
    drop(control);
    let reopened = controller(
        &directory,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );
    let shown = reopened
        .execute("SHOW STORAGE NODES;")
        .await
        .unwrap()
        .results
        .remove(0)
        .data;
    let storage4 = shown
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["node"] == "storage-4")
        .unwrap();
    assert_eq!(storage4["draining"], true);
    assert_eq!(storage4["eligible"], false);

    // UNDRAIN restores eligibility; a second undrain is refused.
    reopened
        .execute("UNDRAIN STORAGE NODE storage-4;")
        .await
        .unwrap();
    assert!(reopened
        .execute("UNDRAIN STORAGE NODE storage-4;")
        .await
        .is_err());
    let shown = reopened
        .execute("SHOW STORAGE NODES;")
        .await
        .unwrap()
        .results
        .remove(0)
        .data;
    let storage4 = shown
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["node"] == "storage-4")
        .unwrap();
    assert_eq!(storage4["draining"], false);
    assert_eq!(storage4["eligible"], true);
}

#[tokio::test]
async fn drain_plan_explains_ordered_moves_and_unplannable_references() {
    let directory = TempDir::new().unwrap();
    let control = controller(
        &directory,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );
    control
        .execute("REGISTER STORAGE NODE storage-4 AT http://storage-4:7070;")
        .await
        .unwrap();
    create_feed(&control, Uuid::from_u128(810)).await;
    control
        .execute_commands(vec![Command::CreateSubscription {
            name: "orders.billing".to_owned(),
            feed: Some("orders.created".to_owned()),
            domain: None,
            start: ReaderStart::Beginning,
            delivery_delay_ns: None,
            exhausted_policy: None,
        }])
        .await
        .unwrap();
    let plc = placement(&control).await;
    let held = placed_replicas(&plc)[0].clone();
    let owner = placed_owner(&plc);

    // INSPECT DRAIN explains the required moves without changing state.
    let plan: whitewater::control::StorageDrainPlan = serde_json::from_value(
        control
            .execute(&format!("INSPECT DRAIN FOR STORAGE NODE {held};"))
            .await
            .unwrap()
            .results
            .remove(0)
            .data,
    )
    .unwrap();
    assert!(!plan.draining);
    assert!(!plan.ready_to_retire);
    let owner_pos = plan
        .moves
        .iter()
        .position(|command| matches!(command, Command::PrepareOwnerMove { .. }));
    let follower_move = plan
        .moves
        .iter()
        .find_map(|command| match command {
            Command::PrepareFollowerMove {
                removed_replica,
                replacement_replica,
                ..
            } => Some((removed_replica, replacement_replica)),
            _ => None,
        })
        .expect("a follower move off the drained Node");
    assert_eq!(*follower_move.0, held);
    let expected_replacement = storage_nodes(&["storage-1", "storage-2", "storage-3", "storage-4"])
        .into_iter()
        .find(|node| !placed_replicas(&plc).contains(node))
        .unwrap();
    assert_eq!(*follower_move.1, expected_replacement);
    if held == owner {
        let owner_index = owner_pos.expect("an owner move away from the drained Node");
        let follower_index = plan
            .moves
            .iter()
            .position(|command| matches!(command, Command::PrepareFollowerMove { .. }))
            .unwrap();
        assert!(owner_index < follower_index);
    }
    // Draining a Subscription progress replica emits the matching move commands.
    let subscription = control
        .active_subscription_by_name("orders.billing")
        .await
        .unwrap();
    let progress_assignment = control
        .active_subscription_progress_assignment_by_id(subscription.subscription_id)
        .await
        .unwrap();
    let progress_held = progress_assignment.replicas.iter().next().unwrap().clone();
    let progress_plan: whitewater::control::StorageDrainPlan = serde_json::from_value(
        control
            .execute(&format!("INSPECT DRAIN FOR STORAGE NODE {progress_held};"))
            .await
            .unwrap()
            .results
            .remove(0)
            .data,
    )
    .unwrap();
    let progress_moves: Vec<&Command> = progress_plan
        .moves
        .iter()
        .filter(|command| {
            matches!(
                command,
                Command::MoveSubscriptionProgressReplica { .. }
                    | Command::RecoverSubscriptionProgressOwner { .. }
            )
        })
        .collect();
    assert!(!progress_moves.is_empty());
    let replica_move = progress_moves
        .iter()
        .find_map(|command| match command {
            Command::MoveSubscriptionProgressReplica {
                replaced,
                replacement,
                ..
            } => Some((replaced, replacement)),
            _ => None,
        })
        .expect("a Subscription progress replica move off the drained Node");
    assert_eq!(*replica_move.0, progress_held);
    if progress_assignment.owner == progress_held {
        assert!(progress_moves
            .iter()
            .any(|command| matches!(command, Command::RecoverSubscriptionProgressOwner { .. })));
    }

    // INSPECT DRAIN on an unknown Node is refused.
    assert!(control
        .execute("INSPECT DRAIN FOR STORAGE NODE storage-9;")
        .await
        .is_err());

    // DRAIN marks intent; the plan reports it and RETIRE still waits for moves.
    control
        .execute(&format!("DRAIN STORAGE NODE {held};"))
        .await
        .unwrap();
    let plan: whitewater::control::StorageDrainPlan = serde_json::from_value(
        control
            .execute(&format!("INSPECT DRAIN FOR STORAGE NODE {held};"))
            .await
            .unwrap()
            .results
            .remove(0)
            .data,
    )
    .unwrap();
    assert!(plan.draining);
    assert!(control
        .execute(&format!("RETIRE STORAGE NODE {held};"))
        .await
        .is_err());

    // With no spare eligible Node, moves are unplannable but still explained.
    let tight_dir = TempDir::new().unwrap();
    let tight = controller(
        &tight_dir,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );
    create_feed(&tight, Uuid::from_u128(820)).await;
    let tight_held = placed_replicas(&placement(&tight).await)[0].clone();
    let plan: whitewater::control::StorageDrainPlan = serde_json::from_value(
        tight
            .execute(&format!("INSPECT DRAIN FOR STORAGE NODE {tight_held};"))
            .await
            .unwrap()
            .results
            .remove(0)
            .data,
    )
    .unwrap();
    assert!(!plan.unplannable.is_empty());
}

fn pin(seed: u8) -> String {
    format!("{:064x}", seed)
}

fn pin_bytes(hex: &str) -> [u8; 32] {
    let mut out = [0u8; 32];
    for (index, chunk) in hex.as_bytes().chunks(2).enumerate() {
        out[index] = u8::from_str_radix(std::str::from_utf8(chunk).unwrap(), 16).unwrap();
    }
    out
}

#[tokio::test]
async fn registered_storage_node_certificate_pins_validate_and_resolve() {
    let directory = TempDir::new().unwrap();
    let control = controller(
        &directory,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );

    // Malformed pins are refused before the record persists.
    assert!(control
        .execute("REGISTER STORAGE NODE storage-4 AT https://storage-4:7271 WITH CERT PIN xyz;")
        .await
        .is_err());
    assert!(control
        .execute("REGISTER STORAGE NODE storage-4 AT https://storage-4:7271 WITH CERT PIN abcd;")
        .await
        .is_err());

    // Multiple pins register together for certificate rotation overlap and
    // resolve back to the owning Node in normalized lowercase hex.
    let pins = format!("{}|{}", pin(0xAB), pin(0xCD).to_ascii_uppercase());
    control
        .execute(&format!(
            "REGISTER STORAGE NODE storage-4 AT https://storage-4:7271 WITH CERT PIN {pins};"
        ))
        .await
        .unwrap();
    let record = control
        .storage_node_by_cert_pin(blake3::hash(b"").as_bytes())
        .await;
    assert_eq!(record, None);
    let first = pin_bytes(&pin(0xAB));
    let second = pin_bytes(&pin(0xCD));
    assert_eq!(
        control.storage_node_by_cert_pin(&first).await,
        Some(StorageNodeId::try_new("storage-4").unwrap())
    );
    assert_eq!(
        control.storage_node_by_cert_pin(&second).await,
        Some(StorageNodeId::try_new("storage-4").unwrap())
    );

    let shown = control
        .execute("SHOW STORAGE NODES;")
        .await
        .unwrap()
        .results
        .remove(0)
        .data;
    let storage4 = shown
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["node"] == "storage-4")
        .unwrap();
    assert_eq!(
        storage4["cert_pins"],
        serde_json::json!([pin(0xAB), pin(0xCD)])
    );
}

#[tokio::test]
async fn registered_storage_node_certificate_pins_are_unique_across_nodes() {
    let directory = TempDir::new().unwrap();
    let control = controller(
        &directory,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );
    control
        .execute(&format!(
            "REGISTER STORAGE NODE storage-4 AT https://storage-4:7271 WITH CERT PIN {};",
            pin(1)
        ))
        .await
        .unwrap();
    // A second Node cannot claim a pin already registered elsewhere; the
    // accept loop must never resolve one certificate to two identities.
    assert!(control
        .execute(&format!(
            "REGISTER STORAGE NODE storage-5 AT https://storage-5:7271 WITH CERT PIN {};",
            pin(1)
        ))
        .await
        .is_err());
    // ...including via a pin-set update on an already registered Node.
    control
        .execute(&format!(
            "REGISTER STORAGE NODE storage-5 AT https://storage-5:7271 WITH CERT PIN {};",
            pin(2)
        ))
        .await
        .unwrap();
    assert!(control
        .execute(&format!(
            "REGISTER STORAGE NODE storage-5 AT https://storage-5:7271 WITH CERT PIN {}|{};",
            pin(2),
            pin(1)
        ))
        .await
        .is_err());
    assert_eq!(
        control.storage_node_by_cert_pin(&pin_bytes(&pin(1))).await,
        Some(StorageNodeId::try_new("storage-4").unwrap())
    );
}

#[tokio::test]
async fn registered_storage_node_certificate_pins_rotate_via_reregister() {
    let directory = TempDir::new().unwrap();
    let control = controller(
        &directory,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );
    control
        .execute(&format!(
            "REGISTER STORAGE NODE storage-4 AT https://storage-4:7271 WITH CERT PIN {};",
            pin(3)
        ))
        .await
        .unwrap();
    // Rotation overlap: re-register with old and new pins; both authenticate.
    control
        .execute(&format!(
            "REGISTER STORAGE NODE storage-4 AT https://storage-4:7271 WITH CERT PIN {}|{};",
            pin(3),
            pin(4)
        ))
        .await
        .unwrap();
    assert_eq!(
        control.storage_node_by_cert_pin(&pin_bytes(&pin(4))).await,
        Some(StorageNodeId::try_new("storage-4").unwrap())
    );
    // Completing rotation drops the retired pin.
    control
        .execute(&format!(
            "REGISTER STORAGE NODE storage-4 AT https://storage-4:7271 WITH CERT PIN {};",
            pin(4)
        ))
        .await
        .unwrap();
    assert_eq!(
        control.storage_node_by_cert_pin(&pin_bytes(&pin(3))).await,
        None
    );
    assert_eq!(
        control.storage_node_by_cert_pin(&pin_bytes(&pin(4))).await,
        Some(StorageNodeId::try_new("storage-4").unwrap())
    );
    // Endpoint still cannot change without retire.
    assert!(control
        .execute(&format!(
            "REGISTER STORAGE NODE storage-4 AT https://storage-4:9999 WITH CERT PIN {};",
            pin(4)
        ))
        .await
        .is_err());
}

#[tokio::test]
async fn registered_storage_node_endpoints_resolve_through_the_catalog() {
    let directory = TempDir::new().unwrap();
    let control = controller(
        &directory,
        storage_nodes(&["storage-1", "storage-2", "storage-3"]),
    );
    control
        .execute("REGISTER STORAGE NODE storage-4 AT https://storage-4:7271;")
        .await
        .unwrap();
    control
        .execute("REGISTER STORAGE NODE storage-5 AT https://storage-5:7271;")
        .await
        .unwrap();
    assert_eq!(
        control
            .storage_node_endpoint(&StorageNodeId::try_new("storage-4").unwrap())
            .await
            .as_deref(),
        Some("https://storage-4:7271")
    );
    assert_eq!(
        control
            .storage_node_endpoint(&StorageNodeId::try_new("missing").unwrap())
            .await,
        None
    );
    let registered = control.registered_storage_node_endpoints().await;
    assert_eq!(
        registered.keys().cloned().collect::<Vec<_>>(),
        storage_nodes(&["storage-4", "storage-5"])
    );
}
