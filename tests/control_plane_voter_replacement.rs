use std::{collections::BTreeMap, io::Cursor, sync::Arc, time::Duration};

use axum::{extract::State, routing::post, Json, Router};
use openraft::{BasicNode, Snapshot};
use tempfile::TempDir;
use tokio::net::TcpListener;
use whitewater::{
    active_range::StorageNodeId,
    control::{Command, ControlController},
    control_plane::{
        ControlNodeId, ControlPlane, ControlPlaneError, ControlTypeConfig, FullSnapshotRequest,
    },
    storage::FileLogStore,
};

const TEST_KEY: &str = "whitewater-voter-replace-test-key-0123456789";

fn raft_router(cp: Arc<ControlPlane>) -> Router {
    Router::new()
        .route(
            "/internal/control-plane/raft/append",
            post(|State(cp): State<Arc<ControlPlane>>, Json(req)| async move {
                Json(cp.raft().append_entries(req).await)
            }),
        )
        .route(
            "/internal/control-plane/raft/vote",
            post(|State(cp): State<Arc<ControlPlane>>, Json(req)| async move {
                Json(cp.raft().vote(req).await)
            }),
        )
        .route(
            "/internal/control-plane/raft/install-snapshot",
            post(|State(cp): State<Arc<ControlPlane>>, Json(req)| async move {
                Json(cp.raft().install_snapshot(req).await)
            }),
        )
        .route(
            "/internal/control-plane/raft/snapshot",
            post(
                |State(cp): State<Arc<ControlPlane>>, Json(req): Json<FullSnapshotRequest>| async move {
                    let snapshot = Snapshot::<ControlTypeConfig> {
                        meta: req.meta,
                        snapshot: Box::new(Cursor::new(req.data)),
                    };
                    Json(cp.raft().install_full_snapshot(req.vote, snapshot).await)
                },
            ),
        )
        .with_state(cp)
}

async fn spawn_node(
    node_id: ControlNodeId,
    listener: TcpListener,
    peers: BTreeMap<ControlNodeId, BasicNode>,
    learner: bool,
) -> (TempDir, Arc<ControlPlane>, tokio::task::JoinHandle<()>) {
    let dir = TempDir::new().unwrap();
    let storage_nodes = vec![
        StorageNodeId::try_new("node-1").unwrap(),
        StorageNodeId::try_new("node-2").unwrap(),
        StorageNodeId::try_new("node-3").unwrap(),
    ];
    let controller = Arc::new(
        ControlController::open_with_storage_nodes(
            dir.path().join("catalog.json"),
            Arc::new(FileLogStore::open(dir.path().join("data")).unwrap()),
            storage_nodes,
        )
        .unwrap(),
    );
    let cp = if learner {
        ControlPlane::start_learner(
            node_id,
            peers,
            TEST_KEY.to_owned(),
            dir.path().join("raft.json"),
            controller,
            None,
        )
        .await
        .unwrap()
    } else {
        ControlPlane::start(
            node_id,
            peers,
            TEST_KEY.to_owned(),
            dir.path().join("raft.json"),
            controller,
            None,
        )
        .await
        .unwrap()
    };
    let cp = Arc::new(cp);
    let app = raft_router(cp.clone());
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (dir, cp, handle)
}

async fn wait_for_leader(nodes: &[Arc<ControlPlane>]) -> Arc<ControlPlane> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        for cp in nodes {
            let st = cp.status().await;
            if st.leader_id == Some(st.node_id) {
                return cp.clone();
            }
        }
        assert!(tokio::time::Instant::now() < deadline, "no leader elected");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
async fn learner_catchup_and_quorum_safe_voter_replacement() {
    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let l3 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let l4 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a1 = l1.local_addr().unwrap().to_string();
    let a2 = l2.local_addr().unwrap().to_string();
    let a3 = l3.local_addr().unwrap().to_string();
    let a4 = l4.local_addr().unwrap().to_string();

    let mut peers = BTreeMap::new();
    peers.insert(1, BasicNode::new(a1.clone()));
    peers.insert(2, BasicNode::new(a2.clone()));
    peers.insert(3, BasicNode::new(a3.clone()));

    let (_d1, cp1, h1) = spawn_node(1, l1, peers.clone(), false).await;
    let (_d2, cp2, h2) = spawn_node(2, l2, peers.clone(), false).await;
    let (_d3, cp3, h3) = spawn_node(3, l3, peers.clone(), false).await;

    cp1.initialize().await.unwrap();
    let leader = wait_for_leader(&[cp1.clone(), cp2.clone(), cp3.clone()]).await;

    leader
        .execute_commands(vec![
            Command::CreateDomain {
                name: "orders".to_owned(),
            },
            Command::CreateFeed {
                name: "orders.events".to_owned(),
                encrypted: false,
            },
        ])
        .await
        .unwrap();

    // Guardrail 1: refuse dropping below 3 voters.
    let err = leader.remove_voter(3).await.unwrap_err();
    assert!(matches!(err, ControlPlaneError::Rejected(_)));

    // Guardrail 2: refuse promoting an unknown non-learner node.
    let err = leader.promote_voter(4).await.unwrap_err();
    assert!(matches!(err, ControlPlaneError::Rejected(_)));

    // Start node 4 as a non-voting learner and verify catch-up.
    let (_d4, cp4, h4) = spawn_node(4, l4, peers.clone(), true).await;
    let st = leader.add_learner(4, a4.clone(), true).await.unwrap();
    assert_eq!(st.membership, vec![1, 2, 3]);
    assert_eq!(st.learners, vec![4]);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while cp4.controller().revision().await == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "learner did not apply catalog"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Pick a non-leader voter to replace so leader stays stable during the test.
    let leader_id = leader.status().await.leader_id;
    let victim = [1u64, 2, 3]
        .into_iter()
        .find(|id| Some(*id) != leader_id)
        .unwrap();
    let replaced = leader.replace_voter(victim, 4, a4.clone()).await.unwrap();
    assert_eq!(replaced.membership.len(), 3);
    assert!(replaced.membership.contains(&4));
    assert!(!replaced.membership.contains(&victim));
    assert!(replaced.learners.is_empty());

    // Kill the removed voter permanently and verify the new 3-voter quorum commits.
    match victim {
        1 => h1.abort(),
        2 => h2.abort(),
        3 => h3.abort(),
        _ => unreachable!(),
    }

    leader
        .execute_commands(vec![Command::CreateFeed {
            name: "orders.shipments".to_owned(),
            encrypted: false,
        }])
        .await
        .unwrap();

    let expected_rev = leader.controller().revision().await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while cp4.controller().revision().await < expected_rev {
        assert!(
            tokio::time::Instant::now() < deadline,
            "replacement voter lagged"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    h1.abort();
    h2.abort();
    h3.abort();
    h4.abort();
}
