use std::{
    collections::BTreeMap,
    fmt::Debug,
    fs::{self, File},
    io::{Cursor, Write},
    ops::RangeBounds,
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use openraft::{
    error::{
        Fatal, InstallSnapshotError, NetworkError, RPCError, RaftError, ReplicationClosed,
        StreamingError, Unreachable,
    },
    network::{RPCOption, RaftNetwork, RaftNetworkFactory},
    raft::{
        AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
        InstallSnapshotResponse, SnapshotResponse, VoteRequest, VoteResponse,
    },
    storage::{Adaptor, LogState, RaftLogReader, RaftSnapshotBuilder, Snapshot},
    BasicNode, Config, Entry, EntryPayload, LogId, OptionalSend, Raft, RaftLogId, RaftStorage,
    RaftTypeConfig, SnapshotMeta, StorageError, StorageIOError, StoredMembership, Vote,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::control::{
    derive_command_request_id, parse_wcl, AuditActor, Command, ControlController, ControlError,
    ControlExecution, ReplicatedCommand, ReplicatedCommandResult,
};

pub type ControlNodeId = u64;

openraft::declare_raft_types!(
    pub ControlTypeConfig:
        D = ReplicatedCommand,
        R = ReplicatedCommandResult,
        Node = BasicNode,
);

pub type ControlRaft = Raft<ControlTypeConfig>;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PersistedSnapshot {
    meta: SnapshotMeta<ControlNodeId, BasicNode>,
    data: Vec<u8>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct StateMachineMetadata {
    last_applied_log: Option<LogId<ControlNodeId>>,
    last_membership: StoredMembership<ControlNodeId, BasicNode>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
struct PersistentRaftData {
    last_purged_log_id: Option<LogId<ControlNodeId>>,
    committed: Option<LogId<ControlNodeId>>,
    log: BTreeMap<u64, Entry<ControlTypeConfig>>,
    vote: Option<Vote<ControlNodeId>>,
    state_machine: StateMachineMetadata,
    snapshot_index: u64,
    /// Read from legacy files that inlined it but never written back: the
    /// snapshot lives in its own sidecar so a log append rewrites only the
    /// log and metadata, not the whole serialized catalog.
    #[serde(default, skip_serializing)]
    current_snapshot: Option<PersistedSnapshot>,
}

const SNAPSHOT_SIDECAR_MAGIC: &[u8; 4] = b"WWS1";

#[derive(Clone)]
struct PersistentRaftStore {
    path: Arc<PathBuf>,
    snapshot_path: Arc<PathBuf>,
    data: Arc<RwLock<PersistentRaftData>>,
    controller: Arc<ControlController>,
}

impl PersistentRaftStore {
    fn open(
        path: impl Into<PathBuf>,
        controller: Arc<ControlController>,
    ) -> Result<Self, ControlPlaneError> {
        let path = path.into();
        let snapshot_path = path.with_extension("snapshot");
        let mut data: PersistentRaftData = if path.exists() {
            serde_json::from_slice(&fs::read(&path)?)?
        } else {
            PersistentRaftData::default()
        };
        let store = Self {
            path: Arc::new(path),
            snapshot_path: Arc::new(snapshot_path),
            data: Arc::new(RwLock::new(PersistentRaftData::default())),
            controller,
        };
        match data.current_snapshot.as_ref() {
            // Legacy layout: move the inlined snapshot into the sidecar
            // before any metadata rewrite drops it from the main file.
            Some(legacy) if !store.snapshot_path.exists() => store.persist_snapshot(legacy)?,
            Some(_) => {}
            None => data.current_snapshot = store.load_snapshot()?,
        }
        *store.data.try_write().expect("store is not shared yet") = data;
        Ok(store)
    }

    fn persist(&self, data: &PersistentRaftData) -> Result<(), std::io::Error> {
        let bytes = serde_json::to_vec(data).map_err(std::io::Error::other)?;
        write_atomically(&self.path, &bytes)
    }

    /// Sidecar layout: magic, big-endian meta length, JSON meta, raw bytes.
    fn persist_snapshot(&self, snapshot: &PersistedSnapshot) -> Result<(), std::io::Error> {
        let meta = serde_json::to_vec(&snapshot.meta).map_err(std::io::Error::other)?;
        let mut bytes = Vec::with_capacity(8 + meta.len() + snapshot.data.len());
        bytes.extend_from_slice(SNAPSHOT_SIDECAR_MAGIC);
        bytes.extend_from_slice(&(meta.len() as u32).to_be_bytes());
        bytes.extend_from_slice(&meta);
        bytes.extend_from_slice(&snapshot.data);
        write_atomically(&self.snapshot_path, &bytes)
    }

    fn load_snapshot(&self) -> Result<Option<PersistedSnapshot>, std::io::Error> {
        if !self.snapshot_path.exists() {
            return Ok(None);
        }
        let bytes = fs::read(self.snapshot_path.as_ref())?;
        let corrupt = || std::io::Error::other("corrupt Control Plane snapshot sidecar");
        if bytes.len() < 8 || &bytes[..4] != SNAPSHOT_SIDECAR_MAGIC {
            return Err(corrupt());
        }
        let meta_len = u32::from_be_bytes(bytes[4..8].try_into().expect("four bytes")) as usize;
        let meta_end = 8usize
            .checked_add(meta_len)
            .filter(|end| *end <= bytes.len());
        let meta_end = meta_end.ok_or_else(corrupt)?;
        let meta = serde_json::from_slice(&bytes[8..meta_end]).map_err(std::io::Error::other)?;
        Ok(Some(PersistedSnapshot {
            meta,
            data: bytes[meta_end..].to_vec(),
        }))
    }
}

/// Temp + fsync + rename. `fs::rename` replaces the target atomically on
/// every supported platform, so a crash never leaves the file missing.
fn write_atomically(path: &std::path::Path, bytes: &[u8]) -> Result<(), std::io::Error> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let temporary = path.with_extension("tmp");
    let mut file = File::create(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(temporary, path)
}

impl RaftLogReader<ControlTypeConfig> for PersistentRaftStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<ControlTypeConfig>>, StorageError<ControlNodeId>> {
        Ok(self
            .data
            .read()
            .await
            .log
            .range(range)
            .map(|(_, entry)| entry.clone())
            .collect())
    }
}

impl RaftSnapshotBuilder<ControlTypeConfig> for PersistentRaftStore {
    async fn build_snapshot(
        &mut self,
    ) -> Result<Snapshot<ControlTypeConfig>, StorageError<ControlNodeId>> {
        let catalog = self
            .controller
            .snapshot_bytes()
            .await
            .map_err(|error| StorageIOError::read_state_machine(&error))?;
        let mut data = self.data.write().await;
        data.snapshot_index = data.snapshot_index.saturating_add(1);
        let snapshot_data = serde_json::to_vec(&ControlSnapshotData {
            catalog,
            last_applied_log: data.state_machine.last_applied_log,
            last_membership: data.state_machine.last_membership.clone(),
        })
        .map_err(|error| StorageIOError::read_state_machine(&error))?;
        let snapshot_id = data
            .state_machine
            .last_applied_log
            .map(|log_id| {
                format!(
                    "{}-{}-{}",
                    log_id.leader_id, log_id.index, data.snapshot_index
                )
            })
            .unwrap_or_else(|| format!("--{}", data.snapshot_index));
        let meta = SnapshotMeta {
            last_log_id: data.state_machine.last_applied_log,
            last_membership: data.state_machine.last_membership.clone(),
            snapshot_id,
        };
        let snapshot = PersistedSnapshot {
            meta: meta.clone(),
            data: snapshot_data.clone(),
        };
        self.persist_snapshot(&snapshot)
            .map_err(|error| StorageIOError::write_snapshot(Some(meta.signature()), &error))?;
        data.current_snapshot = Some(snapshot);
        self.persist(&data)
            .map_err(|error| StorageIOError::write_state_machine(&error))?;
        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(snapshot_data)),
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ControlSnapshotData {
    catalog: Vec<u8>,
    last_applied_log: Option<LogId<ControlNodeId>>,
    last_membership: StoredMembership<ControlNodeId, BasicNode>,
}

impl RaftStorage<ControlTypeConfig> for PersistentRaftStore {
    type LogReader = Self;
    type SnapshotBuilder = Self;

    async fn get_log_state(
        &mut self,
    ) -> Result<LogState<ControlTypeConfig>, StorageError<ControlNodeId>> {
        let data = self.data.read().await;
        let last_log_id = data
            .log
            .values()
            .next_back()
            .map(|entry| *entry.get_log_id())
            .or(data.last_purged_log_id);
        Ok(LogState {
            last_purged_log_id: data.last_purged_log_id,
            last_log_id,
        })
    }

    async fn save_vote(
        &mut self,
        vote: &Vote<ControlNodeId>,
    ) -> Result<(), StorageError<ControlNodeId>> {
        let mut data = self.data.write().await;
        data.vote = Some(*vote);
        Ok(self
            .persist(&data)
            .map_err(|error| StorageIOError::write_vote(&error))?)
    }

    async fn read_vote(
        &mut self,
    ) -> Result<Option<Vote<ControlNodeId>>, StorageError<ControlNodeId>> {
        Ok(self.data.read().await.vote)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<ControlNodeId>>,
    ) -> Result<(), StorageError<ControlNodeId>> {
        let mut data = self.data.write().await;
        data.committed = committed;
        Ok(())
    }

    async fn read_committed(
        &mut self,
    ) -> Result<Option<LogId<ControlNodeId>>, StorageError<ControlNodeId>> {
        Ok(self.data.read().await.committed)
    }

    async fn last_applied_state(
        &mut self,
    ) -> Result<
        (
            Option<LogId<ControlNodeId>>,
            StoredMembership<ControlNodeId, BasicNode>,
        ),
        StorageError<ControlNodeId>,
    > {
        let data = self.data.read().await;
        Ok((
            data.state_machine.last_applied_log,
            data.state_machine.last_membership.clone(),
        ))
    }

    async fn delete_conflict_logs_since(
        &mut self,
        log_id: LogId<ControlNodeId>,
    ) -> Result<(), StorageError<ControlNodeId>> {
        let mut data = self.data.write().await;
        data.log.retain(|index, _| *index < log_id.index);
        Ok(self
            .persist(&data)
            .map_err(|error| StorageIOError::write_logs(&error))?)
    }

    async fn purge_logs_upto(
        &mut self,
        log_id: LogId<ControlNodeId>,
    ) -> Result<(), StorageError<ControlNodeId>> {
        let mut data = self.data.write().await;
        data.last_purged_log_id = Some(log_id);
        data.log.retain(|index, _| *index > log_id.index);
        Ok(self
            .persist(&data)
            .map_err(|error| StorageIOError::write_logs(&error))?)
    }

    async fn append_to_log<I>(&mut self, entries: I) -> Result<(), StorageError<ControlNodeId>>
    where
        I: IntoIterator<Item = Entry<ControlTypeConfig>> + OptionalSend,
    {
        let mut data = self.data.write().await;
        for entry in entries {
            data.log.insert(entry.log_id.index, entry);
        }
        Ok(self
            .persist(&data)
            .map_err(|error| StorageIOError::write_logs(&error))?)
    }

    async fn apply_to_state_machine(
        &mut self,
        entries: &[Entry<ControlTypeConfig>],
    ) -> Result<Vec<ReplicatedCommandResult>, StorageError<ControlNodeId>> {
        let mut results = Vec::with_capacity(entries.len());
        for entry in entries {
            let result = match &entry.payload {
                EntryPayload::Blank => ReplicatedCommandResult {
                    revision: self.controller.revision().await,
                    result: None,
                    error: None,
                },
                EntryPayload::Normal(command) => {
                    self.controller.apply_replicated(command.clone()).await
                }
                EntryPayload::Membership(membership) => {
                    let mut data = self.data.write().await;
                    data.state_machine.last_membership =
                        StoredMembership::new(Some(entry.log_id), membership.clone());
                    ReplicatedCommandResult {
                        revision: self.controller.revision().await,
                        result: None,
                        error: None,
                    }
                }
            };
            {
                let mut data = self.data.write().await;
                data.state_machine.last_applied_log = Some(entry.log_id);
            }
            results.push(result);
        }
        if !entries.is_empty() {
            let data = self.data.read().await;
            self.persist(&data)
                .map_err(|error| StorageIOError::write_state_machine(&error))?;
        }
        Ok(results)
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<<ControlTypeConfig as RaftTypeConfig>::SnapshotData>, StorageError<ControlNodeId>>
    {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<ControlNodeId, BasicNode>,
        snapshot: Box<<ControlTypeConfig as RaftTypeConfig>::SnapshotData>,
    ) -> Result<(), StorageError<ControlNodeId>> {
        let bytes = snapshot.into_inner();
        let snapshot_data: ControlSnapshotData = serde_json::from_slice(&bytes)
            .map_err(|error| StorageIOError::read_snapshot(Some(meta.signature()), &error))?;
        self.controller
            .install_snapshot_bytes(&snapshot_data.catalog)
            .await
            .map_err(|error| StorageIOError::write_state_machine(&error))?;
        let mut data = self.data.write().await;
        data.state_machine.last_applied_log = snapshot_data.last_applied_log;
        data.state_machine.last_membership = snapshot_data.last_membership;
        let snapshot = PersistedSnapshot {
            meta: meta.clone(),
            data: bytes,
        };
        self.persist_snapshot(&snapshot)
            .map_err(|error| StorageIOError::write_snapshot(Some(meta.signature()), &error))?;
        data.current_snapshot = Some(snapshot);
        Ok(self
            .persist(&data)
            .map_err(|error| StorageIOError::write_state_machine(&error))?)
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<ControlTypeConfig>>, StorageError<ControlNodeId>> {
        Ok(self
            .data
            .read()
            .await
            .current_snapshot
            .as_ref()
            .map(|snapshot| Snapshot {
                meta: snapshot.meta.clone(),
                snapshot: Box::new(Cursor::new(snapshot.data.clone())),
            }))
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }
}

#[derive(Clone)]
struct ControlNetworkFactory {
    key: String,
    http: reqwest::Client,
    /// Configured voter endpoints override addresses persisted in raft
    /// membership records: a Riverbed that adopts mTLS after boot still
    /// carries the old shared-key URLs inside its committed membership,
    /// and trusting those stale addresses would strand every outbound RPC
    /// on a listener that no longer serves the internal plane.
    configured_peers: Arc<BTreeMap<ControlNodeId, BasicNode>>,
}

struct ControlNetwork {
    target: ControlNodeId,
    address: String,
    key: String,
    http: reqwest::Client,
}

impl RaftNetworkFactory<ControlTypeConfig> for ControlNetworkFactory {
    type Network = ControlNetwork;

    async fn new_client(&mut self, target: ControlNodeId, node: &BasicNode) -> Self::Network {
        let address = self
            .configured_peers
            .get(&target)
            .map(|peer| peer.addr.as_str())
            .unwrap_or(node.addr.as_str());
        ControlNetwork {
            target,
            address: address.trim_end_matches('/').to_owned(),
            key: self.key.clone(),
            http: self.http.clone(),
        }
    }
}

/// Peer addresses may be bare `host:port` (shared-key development plane) or
/// fully-schemed mTLS endpoints; only the former needs `http://` supplied.
fn internal_peer_url(address: &str, path: &str) -> String {
    let address = address.trim_end_matches('/');
    if address.contains("://") {
        format!("{address}{path}")
    } else {
        format!("http://{address}{path}")
    }
}

impl ControlNetwork {
    async fn request<Request, Response, Error>(
        &self,
        path: &str,
        request: &Request,
    ) -> Result<Response, RPCError<ControlNodeId, BasicNode, Error>>
    where
        Request: Serialize + ?Sized,
        Response: DeserializeOwned,
        Error: std::error::Error + DeserializeOwned,
    {
        let url = internal_peer_url(&self.address, path);
        let response = self
            .http
            .post(&url)
            .header("x-whitewater-control-key", &self.key)
            .json(request)
            .send()
            .await
            .map_err(|error| RPCError::Unreachable(Unreachable::new(&error)))?;
        if !response.status().is_success() {
            let error = std::io::Error::other(format!("HTTP {} from {url}", response.status()));
            return Err(RPCError::Network(NetworkError::new(&error)));
        }
        let result: Result<Response, Error> = response
            .json()
            .await
            .map_err(|error| RPCError::Network(NetworkError::new(&error)))?;
        result.map_err(|error| {
            RPCError::RemoteError(openraft::error::RemoteError::new(self.target, error))
        })
    }
}

impl RaftNetwork<ControlTypeConfig> for ControlNetwork {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<ControlTypeConfig>,
        _option: RPCOption,
    ) -> Result<
        AppendEntriesResponse<ControlNodeId>,
        RPCError<ControlNodeId, BasicNode, RaftError<ControlNodeId>>,
    > {
        self.request("/internal/control-plane/raft/append", &rpc)
            .await
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<ControlNodeId>,
        _option: RPCOption,
    ) -> Result<
        VoteResponse<ControlNodeId>,
        RPCError<ControlNodeId, BasicNode, RaftError<ControlNodeId>>,
    > {
        self.request("/internal/control-plane/raft/vote", &rpc)
            .await
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<ControlTypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<ControlNodeId>,
        RPCError<ControlNodeId, BasicNode, RaftError<ControlNodeId, InstallSnapshotError>>,
    > {
        self.request("/internal/control-plane/raft/install-snapshot", &rpc)
            .await
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote<ControlNodeId>,
        snapshot: Snapshot<ControlTypeConfig>,
        _cancel: impl std::future::Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<
        SnapshotResponse<ControlNodeId>,
        StreamingError<ControlTypeConfig, Fatal<ControlNodeId>>,
    > {
        let request = FullSnapshotRequest {
            vote,
            meta: snapshot.meta,
            data: snapshot.snapshot.into_inner(),
        };
        self.request("/internal/control-plane/raft/snapshot", &request)
            .await
            .map_err(|error| match error {
                RPCError::Unreachable(error) => StreamingError::Unreachable(error),
                RPCError::Network(error) => StreamingError::Network(error),
                RPCError::RemoteError(error) => StreamingError::RemoteError(error),
                RPCError::Timeout(error) => StreamingError::Timeout(error),
                RPCError::PayloadTooLarge(error) => {
                    let error = std::io::Error::other(error.to_string());
                    StreamingError::Network(NetworkError::new(&error))
                }
            })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FullSnapshotRequest {
    pub vote: Vote<ControlNodeId>,
    pub meta: SnapshotMeta<ControlNodeId, BasicNode>,
    pub data: Vec<u8>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InternalCommandsRequest {
    pub request_id: Uuid,
    pub commands: Vec<Command>,
    /// The externally authenticated caller the forwarding Node
    /// resolved — the leader stamps it onto every replicated command
    /// so audit evidence survives the hop. Nodes running older builds
    /// omit it and decode as `Unknown`.
    #[serde(default)]
    pub actor: crate::control::AuditActor,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InternalCommandsResponse {
    pub execution: Option<ControlExecution>,
    pub error: Option<String>,
    /// Set when `error` is a semantic command rejection rather than a
    /// transient availability failure, so the forwarding Node rethrows the
    /// same kind instead of misreporting a committed verdict as a 503.
    #[serde(default)]
    pub rejected: bool,
    pub leader_id: Option<ControlNodeId>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InternalWriteResponse {
    pub result: Option<ReplicatedCommandResult>,
    pub error: Option<String>,
    /// Set when `error` is a semantic command rejection rather than a
    /// transient availability failure, so the forwarding Node rethrows the
    /// same kind instead of misreporting a committed verdict as a 503.
    #[serde(default)]
    pub rejected: bool,
    pub leader_id: Option<ControlNodeId>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ControlPlaneStatus {
    pub node_id: ControlNodeId,
    pub leader_id: Option<ControlNodeId>,
    pub state: String,
    pub current_term: u64,
    pub last_log_index: Option<u64>,
    pub last_applied_index: Option<u64>,
    pub membership: Vec<ControlNodeId>,
    #[serde(default)]
    pub learners: Vec<ControlNodeId>,
    #[serde(default)]
    pub nodes: BTreeMap<ControlNodeId, String>,
    pub catalog_revision: u64,
}

#[derive(Debug, Error)]
pub enum ControlPlaneError {
    #[error("Control Plane is unavailable: {0}")]
    Unavailable(String),
    #[error("Control Plane rejected command: {0}")]
    Rejected(String),
    #[error("Control Plane storage failed: {0}")]
    Storage(String),
    #[error(transparent)]
    Control(#[from] ControlError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Serialization(#[from] serde_json::Error),
}

#[derive(Clone)]
pub struct ControlPlane {
    node_id: ControlNodeId,
    peers: Arc<BTreeMap<ControlNodeId, BasicNode>>,
    key: String,
    raft: ControlRaft,
    controller: Arc<ControlController>,
    http: reqwest::Client,
}

impl ControlPlane {
    /// The replicated catalog controller this plane applies committed
    /// commands into. Read-only accessor for callers that need
    /// placement-authority reads alongside raft-backed writes.
    pub fn controller(&self) -> &std::sync::Arc<crate::control::ControlController> {
        &self.controller
    }

    pub async fn start(
        node_id: ControlNodeId,
        peers: BTreeMap<ControlNodeId, BasicNode>,
        key: String,
        storage_path: impl Into<PathBuf>,
        controller: Arc<ControlController>,
        http: Option<reqwest::Client>,
    ) -> Result<Self, ControlPlaneError> {
        if peers.len() < 3 || !peers.contains_key(&node_id) {
            return Err(ControlPlaneError::Unavailable(
                "Control Plane requires at least three configured voters including this Node"
                    .to_owned(),
            ));
        }
        if key.len() < 24 {
            return Err(ControlPlaneError::Unavailable(
                "WHITEWATER_CONTROL_PLANE_KEY must contain at least 24 characters".to_owned(),
            ));
        }
        let store = PersistentRaftStore::open(storage_path, controller.clone())?;
        let (log_store, state_machine) = Adaptor::new(store);
        let config = Arc::new(
            Config {
                cluster_name: "whitewater-control-plane".to_owned(),
                // openraft hard-times every AppendEntries RPC — heartbeats and
                // log replication alike — at `heartbeat_interval`. On a
                // CPU-starved host the internal HTTP round trip exceeds
                // 500ms easily, which starves the commit quorum: reads keep
                // succeeding (they need no commit) while every write stalls.
                // Two seconds of RPC headroom plus a four-to-eight-second
                // election window keeps leader failover inside single-digit
                // seconds without mistaking a busy peer for a dead one.
                heartbeat_interval: 2_000,
                election_timeout_min: 4_000,
                election_timeout_max: 8_000,
                snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(500),
                max_in_snapshot_log_to_keep: 100,
                ..Default::default()
            }
            .validate()
            .map_err(|error| ControlPlaneError::Unavailable(error.to_string()))?,
        );
        let http = http.unwrap_or_default();
        let network = ControlNetworkFactory {
            key: key.clone(),
            http: http.clone(),
            configured_peers: Arc::new(peers.clone()),
        };
        let raft = Raft::new(node_id, config, network, log_store, state_machine)
            .await
            .map_err(|error| ControlPlaneError::Unavailable(error.to_string()))?;
        Ok(Self {
            node_id,
            peers: Arc::new(peers),
            key,
            raft,
            controller,
            http,
        })
    }

    /// Start a standalone Control Plane learner Node that waits for an
    /// existing cluster's leader to add it via `add_learner` / `replace_voter`.
    pub async fn start_learner(
        node_id: ControlNodeId,
        peers: BTreeMap<ControlNodeId, BasicNode>,
        key: String,
        storage_path: impl Into<PathBuf>,
        controller: Arc<ControlController>,
        http: Option<reqwest::Client>,
    ) -> Result<Self, ControlPlaneError> {
        if node_id == 0 {
            return Err(ControlPlaneError::Rejected(
                "Control Plane node_id must be greater than zero".to_owned(),
            ));
        }
        if key.len() < 24 {
            return Err(ControlPlaneError::Unavailable(
                "WHITEWATER_CONTROL_PLANE_KEY must contain at least 24 characters".to_owned(),
            ));
        }
        let store = PersistentRaftStore::open(storage_path, controller.clone())?;
        let (log_store, state_machine) = Adaptor::new(store);
        let config = Arc::new(
            Config {
                cluster_name: "whitewater-control-plane".to_owned(),
                heartbeat_interval: 2_000,
                election_timeout_min: 4_000,
                election_timeout_max: 8_000,
                snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(500),
                max_in_snapshot_log_to_keep: 100,
                ..Default::default()
            }
            .validate()
            .map_err(|error| ControlPlaneError::Unavailable(error.to_string()))?,
        );
        let http = http.unwrap_or_default();
        let network = ControlNetworkFactory {
            key: key.clone(),
            http: http.clone(),
            configured_peers: Arc::new(peers.clone()),
        };
        let raft = Raft::new(node_id, config, network, log_store, state_machine)
            .await
            .map_err(|error| ControlPlaneError::Unavailable(error.to_string()))?;
        Ok(Self {
            node_id,
            peers: Arc::new(peers),
            key,
            raft,
            controller,
            http,
        })
    }

    fn peer_addr(&self, node_id: ControlNodeId) -> Option<String> {
        let metrics = self.raft.metrics().borrow().clone();
        if let Some(node) = metrics.membership_config.membership().get_node(&node_id) {
            return Some(node.addr.clone());
        }
        self.peers.get(&node_id).map(|peer| peer.addr.clone())
    }

    pub async fn initialize(&self) -> Result<(), ControlPlaneError> {
        if self
            .raft
            .is_initialized()
            .await
            .map_err(|error| ControlPlaneError::Unavailable(error.to_string()))?
        {
            return Ok(());
        }
        self.raft
            .initialize(self.peers.as_ref().clone())
            .await
            .map_err(|error| ControlPlaneError::Unavailable(error.to_string()))
    }

    pub async fn execute_wcl(&self, script: &str) -> Result<ControlExecution, ControlPlaneError> {
        self.execute_wcl_with_request_id(script, Uuid::new_v4())
            .await
    }

    pub async fn execute_wcl_with_request_id(
        &self,
        script: &str,
        request_id: Uuid,
    ) -> Result<ControlExecution, ControlPlaneError> {
        self.execute_commands_with_request_id(parse_wcl(script)?, request_id)
            .await
    }

    pub async fn execute_commands(
        &self,
        commands: Vec<Command>,
    ) -> Result<ControlExecution, ControlPlaneError> {
        self.execute_commands_with_request_id(commands, Uuid::new_v4())
            .await
    }

    pub async fn execute_commands_with_request_id(
        &self,
        commands: Vec<Command>,
        request_id: Uuid,
    ) -> Result<ControlExecution, ControlPlaneError> {
        self.execute_commands_as(AuditActor::System, commands, request_id)
            .await
    }

    /// Execute commands with the authenticated caller recorded for the
    /// audit trail — see `AuditActor`.
    pub async fn execute_commands_as(
        &self,
        actor: AuditActor,
        commands: Vec<Command>,
        request_id: Uuid,
    ) -> Result<ControlExecution, ControlPlaneError> {
        if commands.is_empty() {
            return Err(ControlPlaneError::Rejected(
                "request contains no commands".to_owned(),
            ));
        }
        match self.raft.current_leader().await {
            Some(leader_id) if leader_id != self.node_id => {
                return self
                    .forward_commands(leader_id, actor, commands, request_id)
                    .await;
            }
            None => {
                return Err(ControlPlaneError::Unavailable(
                    "leader election is in progress".to_owned(),
                ));
            }
            _ => {}
        }
        let mut results = Vec::with_capacity(commands.len());
        let mut revision = self.controller.revision().await;
        let issued_at_ns = unix_ns();
        for (index, command) in commands.into_iter().enumerate() {
            if command.is_read_only() {
                tokio::time::timeout(Duration::from_secs(15), self.raft.ensure_linearizable())
                    .await
                    .map_err(|_| {
                        ControlPlaneError::Unavailable(
                            "linearizable read timed out; the Control Plane may have lost quorum"
                                .to_owned(),
                        )
                    })?
                    .map_err(|error| ControlPlaneError::Unavailable(error.to_string()))?;
                results.push(self.controller.execute_query(command).await?);
                revision = self.controller.revision().await;
                continue;
            }
            let command_request_id = derive_command_request_id(request_id, index);
            let response = match self.controller.applied_result(command_request_id).await {
                Some(response) => response,
                None => {
                    let replicated = self
                        .controller
                        .prepare_replicated(
                            actor.clone(),
                            command_request_id,
                            issued_at_ns,
                            command,
                        )
                        .await?;
                    self.submit(replicated).await?
                }
            };
            revision = response.revision;
            match (response.result, response.error) {
                (Some(result), None) => results.push(result),
                (_, Some(error)) => return Err(ControlPlaneError::Rejected(error)),
                _ => {}
            }
        }
        Ok(ControlExecution {
            request_id,
            revision,
            authority: "control_plane".to_owned(),
            warning: String::new(),
            results,
        })
    }

    async fn forward_commands(
        &self,
        leader_id: ControlNodeId,
        actor: AuditActor,
        commands: Vec<Command>,
        request_id: Uuid,
    ) -> Result<ControlExecution, ControlPlaneError> {
        let leader_addr = self.peer_addr(leader_id).ok_or_else(|| {
            ControlPlaneError::Unavailable(format!("leader {leader_id} has no address"))
        })?;
        let response = self
            .http
            .post(internal_peer_url(
                &leader_addr,
                "/internal/control-plane/commands",
            ))
            .header("x-whitewater-control-key", &self.key)
            .json(&InternalCommandsRequest {
                request_id,
                commands,
                actor,
            })
            .send()
            .await
            .map_err(|error| ControlPlaneError::Unavailable(error.to_string()))?;
        if !response.status().is_success() {
            return Err(ControlPlaneError::Unavailable(format!(
                "leader returned HTTP {}",
                response.status()
            )));
        }
        let response: InternalCommandsResponse = response
            .json()
            .await
            .map_err(|error| ControlPlaneError::Unavailable(error.to_string()))?;
        response.execution.ok_or_else(|| {
            let message = response
                .error
                .unwrap_or_else(|| "leader returned no execution".to_owned());
            if response.rejected {
                ControlPlaneError::Rejected(message)
            } else {
                ControlPlaneError::Unavailable(message)
            }
        })
    }

    async fn submit(
        &self,
        command: ReplicatedCommand,
    ) -> Result<ReplicatedCommandResult, ControlPlaneError> {
        if self.raft.current_leader().await == Some(self.node_id) {
            return self.write_local(command).await;
        }
        let leader_id = self.raft.current_leader().await.ok_or_else(|| {
            ControlPlaneError::Unavailable("leader election is in progress".to_owned())
        })?;
        let leader_addr = self.peer_addr(leader_id).ok_or_else(|| {
            ControlPlaneError::Unavailable(format!("leader {leader_id} has no address"))
        })?;
        let response = self
            .http
            .post(internal_peer_url(
                &leader_addr,
                "/internal/control-plane/write",
            ))
            .header("x-whitewater-control-key", &self.key)
            .json(&command)
            .send()
            .await
            .map_err(|error| ControlPlaneError::Unavailable(error.to_string()))?;
        if !response.status().is_success() {
            return Err(ControlPlaneError::Unavailable(format!(
                "leader returned HTTP {}",
                response.status()
            )));
        }
        let response: InternalWriteResponse = response
            .json()
            .await
            .map_err(|error| ControlPlaneError::Unavailable(error.to_string()))?;
        response.result.ok_or_else(|| {
            let message = response
                .error
                .unwrap_or_else(|| "leader returned no result".to_owned());
            if response.rejected {
                ControlPlaneError::Rejected(message)
            } else {
                ControlPlaneError::Unavailable(message)
            }
        })
    }

    pub async fn write_local(
        &self,
        command: ReplicatedCommand,
    ) -> Result<ReplicatedCommandResult, ControlPlaneError> {
        tokio::time::timeout(Duration::from_secs(15), self.raft.client_write(command))
            .await
            .map_err(|_| {
                ControlPlaneError::Unavailable(
                    "majority commit timed out; the Control Plane may have lost quorum".to_owned(),
                )
            })?
            .map(|response| response.data)
            .map_err(|error| ControlPlaneError::Unavailable(error.to_string()))
    }

    pub async fn status(&self) -> ControlPlaneStatus {
        let metrics = self.raft.metrics().borrow().clone();
        let mem = metrics.membership_config.membership();
        ControlPlaneStatus {
            node_id: self.node_id,
            leader_id: metrics.current_leader,
            state: format!("{:?}", metrics.state).to_ascii_lowercase(),
            current_term: metrics.current_term,
            last_log_index: metrics.last_log_index,
            last_applied_index: metrics.last_applied.map(|log_id| log_id.index),
            membership: mem.voter_ids().collect(),
            learners: mem.learner_ids().collect(),
            nodes: mem.nodes().map(|(id, n)| (*id, n.addr.clone())).collect(),
            catalog_revision: self.controller.revision().await,
        }
    }

    fn require_leader(&self) -> Result<(), ControlPlaneError> {
        let leader = self.raft.metrics().borrow().current_leader;
        if leader != Some(self.node_id) {
            return Err(ControlPlaneError::Unavailable(format!(
                "Control Plane membership changes must run on the leader (current leader: {leader:?})"
            )));
        }
        Ok(())
    }

    pub async fn add_learner(
        &self,
        node_id: ControlNodeId,
        addr: String,
        blocking: bool,
    ) -> Result<ControlPlaneStatus, ControlPlaneError> {
        self.require_leader()?;
        if node_id == 0 || addr.trim().is_empty() {
            return Err(ControlPlaneError::Rejected(
                "learner node_id must be > 0 and addr must not be empty".to_owned(),
            ));
        }
        if self
            .raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .voter_ids()
            .any(|id| id == node_id)
        {
            return Err(ControlPlaneError::Rejected(format!(
                "node {node_id} is already a Control Plane voter"
            )));
        }
        let node = BasicNode {
            addr: addr.trim().to_owned(),
        };
        tokio::time::timeout(
            Duration::from_secs(30),
            self.raft.add_learner(node_id, node, blocking),
        )
        .await
        .map_err(|_| ControlPlaneError::Unavailable("add_learner timed out".to_owned()))?
        .map_err(|e| ControlPlaneError::Unavailable(e.to_string()))?;
        Ok(self.status().await)
    }

    pub async fn promote_voter(
        &self,
        node_id: ControlNodeId,
    ) -> Result<ControlPlaneStatus, ControlPlaneError> {
        self.require_leader()?;
        let metrics = self.raft.metrics().borrow().clone();
        let mem = metrics.membership_config.membership();
        let mut voters: std::collections::BTreeSet<ControlNodeId> = mem.voter_ids().collect();
        if voters.contains(&node_id) {
            return Err(ControlPlaneError::Rejected(format!(
                "node {node_id} is already a voter"
            )));
        }
        if !mem.learner_ids().any(|id| id == node_id) {
            return Err(ControlPlaneError::Rejected(format!(
                "node {node_id} must join and catch up as a learner before voter promotion"
            )));
        }
        voters.insert(node_id);
        tokio::time::timeout(
            Duration::from_secs(30),
            self.raft.change_membership(voters, false),
        )
        .await
        .map_err(|_| ControlPlaneError::Unavailable("promote_voter timed out".to_owned()))?
        .map_err(|e| ControlPlaneError::Unavailable(e.to_string()))?;
        Ok(self.status().await)
    }

    pub async fn replace_voter(
        &self,
        remove_node_id: ControlNodeId,
        add_node_id: ControlNodeId,
        add_addr: String,
    ) -> Result<ControlPlaneStatus, ControlPlaneError> {
        self.require_leader()?;
        if remove_node_id == add_node_id {
            return Err(ControlPlaneError::Rejected(
                "remove_node_id and add_node_id must differ".to_owned(),
            ));
        }
        if add_node_id == 0 || add_addr.trim().is_empty() {
            return Err(ControlPlaneError::Rejected(
                "replacement node_id must be > 0 and add_addr must not be empty".to_owned(),
            ));
        }
        let metrics = self.raft.metrics().borrow().clone();
        let mem = metrics.membership_config.membership();
        let mut voters: std::collections::BTreeSet<ControlNodeId> = mem.voter_ids().collect();
        if !voters.contains(&remove_node_id) {
            return Err(ControlPlaneError::Rejected(format!(
                "node {remove_node_id} is not a current voter"
            )));
        }
        let already =
            voters.contains(&add_node_id) || mem.learner_ids().any(|id| id == add_node_id);
        if !already {
            self.add_learner(add_node_id, add_addr, true).await?;
        }
        voters.remove(&remove_node_id);
        voters.insert(add_node_id);
        if voters.len() < 3 {
            return Err(ControlPlaneError::Rejected(
                "Control Plane requires at least three voters".to_owned(),
            ));
        }
        tokio::time::timeout(
            Duration::from_secs(30),
            self.raft.change_membership(voters, false),
        )
        .await
        .map_err(|_| ControlPlaneError::Unavailable("replace_voter timed out".to_owned()))?
        .map_err(|e| ControlPlaneError::Unavailable(e.to_string()))?;
        Ok(self.status().await)
    }

    pub async fn remove_voter(
        &self,
        node_id: ControlNodeId,
    ) -> Result<ControlPlaneStatus, ControlPlaneError> {
        self.require_leader()?;
        let mut voters: std::collections::BTreeSet<ControlNodeId> = self
            .raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .voter_ids()
            .collect();
        if !voters.remove(&node_id) {
            return Err(ControlPlaneError::Rejected(format!(
                "node {node_id} is not a current voter"
            )));
        }
        if voters.len() < 3 {
            return Err(ControlPlaneError::Rejected(
                "refusing to drop below three Control Plane voters".to_owned(),
            ));
        }
        tokio::time::timeout(
            Duration::from_secs(30),
            self.raft.change_membership(voters, false),
        )
        .await
        .map_err(|_| ControlPlaneError::Unavailable("remove_voter timed out".to_owned()))?
        .map_err(|e| ControlPlaneError::Unavailable(e.to_string()))?;
        Ok(self.status().await)
    }

    pub fn raft(&self) -> &ControlRaft {
        &self.raft
    }

    pub fn authorize_internal(&self, supplied: Option<&str>) -> bool {
        supplied
            .is_some_and(|supplied| constant_time_equal(self.key.as_bytes(), supplied.as_bytes()))
    }
}

pub(crate) fn constant_time_equal(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    left.iter()
        .zip(right)
        .fold(0_u8, |difference, (left, right)| {
            difference | (left ^ right)
        })
        == 0
}

fn unix_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .try_into()
        .unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use openraft::network::RaftNetworkFactory;
    use openraft::BasicNode;

    use super::{internal_peer_url, ControlNetworkFactory};

    fn raft_test_store(dir: &tempfile::TempDir) -> super::PersistentRaftStore {
        let controller = Arc::new(
            crate::control::ControlController::open(
                dir.path().join("catalog.json"),
                Arc::new(crate::storage::FileLogStore::open(dir.path().join("data")).unwrap()),
            )
            .unwrap(),
        );
        super::PersistentRaftStore::open(dir.path().join("raft.json"), controller).unwrap()
    }

    fn blank_entry(index: u64) -> openraft::Entry<super::ControlTypeConfig> {
        openraft::Entry {
            log_id: openraft::LogId::new(openraft::CommittedLeaderId::new(1, 1), index),
            payload: openraft::EntryPayload::Blank,
        }
    }

    #[tokio::test]
    async fn log_appends_leave_the_snapshot_in_its_sidecar() {
        use openraft::{RaftSnapshotBuilder, RaftStorage};
        let dir = tempfile::TempDir::new().unwrap();
        let mut store = raft_test_store(&dir);
        let built = store.build_snapshot().await.unwrap();
        let snapshot_len = std::fs::metadata(dir.path().join("raft.snapshot"))
            .unwrap()
            .len();
        store
            .append_to_log(vec![blank_entry(1), blank_entry(2)])
            .await
            .unwrap();

        let main = std::fs::read_to_string(dir.path().join("raft.json")).unwrap();
        assert!(
            !main.contains("current_snapshot"),
            "main file must not inline the snapshot"
        );
        assert!(snapshot_len > 8);

        drop(store);
        let mut reopened = raft_test_store(&dir);
        let restored = reopened
            .get_current_snapshot()
            .await
            .unwrap()
            .expect("snapshot");
        assert_eq!(restored.meta, built.meta);
        assert_eq!(restored.snapshot.into_inner(), built.snapshot.into_inner());
        let log = openraft::RaftLogReader::try_get_log_entries(&mut reopened, 1..3)
            .await
            .unwrap();
        assert_eq!(log.len(), 2);
    }

    #[tokio::test]
    async fn legacy_inlined_snapshot_migrates_to_the_sidecar_without_loss() {
        use openraft::RaftStorage;
        let dir = tempfile::TempDir::new().unwrap();
        let meta = openraft::SnapshotMeta {
            last_log_id: Some(openraft::LogId::new(
                openraft::CommittedLeaderId::new(1, 1),
                7,
            )),
            last_membership: Default::default(),
            snapshot_id: "1-7-1".to_owned(),
        };
        let legacy = super::PersistedSnapshot {
            meta: meta.clone(),
            data: b"catalog-bytes".to_vec(),
        };
        let mut value = serde_json::to_value(super::PersistentRaftData::default()).unwrap();
        value["current_snapshot"] = serde_json::to_value(&legacy).unwrap();
        std::fs::write(
            dir.path().join("raft.json"),
            serde_json::to_vec(&value).unwrap(),
        )
        .unwrap();

        let mut store = raft_test_store(&dir);
        assert!(
            dir.path().join("raft.snapshot").exists(),
            "open must migrate the snapshot"
        );
        // A metadata rewrite drops the inline copy; the sidecar keeps it.
        store.append_to_log(vec![blank_entry(8)]).await.unwrap();
        drop(store);
        let mut reopened = raft_test_store(&dir);
        let restored = reopened
            .get_current_snapshot()
            .await
            .unwrap()
            .expect("snapshot");
        assert_eq!(restored.meta, meta);
        assert_eq!(restored.snapshot.into_inner(), b"catalog-bytes".to_vec());
    }

    #[test]
    fn corrupt_snapshot_sidecar_fails_closed() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(
            dir.path().join("raft.snapshot"),
            b"WWS1\xff\xff\xff\xffshort",
        )
        .unwrap();
        let controller = Arc::new(
            crate::control::ControlController::open(
                dir.path().join("catalog.json"),
                Arc::new(crate::storage::FileLogStore::open(dir.path().join("data")).unwrap()),
            )
            .unwrap(),
        );
        assert!(
            super::PersistentRaftStore::open(dir.path().join("raft.json"), controller).is_err()
        );
    }

    #[test]
    fn internal_peer_url_keeps_fully_schemed_endpoints_verbatim() {
        // mTLS peer endpoints arrive as `https://host:port`; forwarding
        // commands must not wrap them in another scheme.
        assert_eq!(
            internal_peer_url("https://control-1:7271", "/internal/control-plane/commands"),
            "https://control-1:7271/internal/control-plane/commands"
        );
        assert_eq!(
            internal_peer_url("https://control-1:7271/", "/internal/control-plane/write"),
            "https://control-1:7271/internal/control-plane/write"
        );
    }

    #[test]
    fn internal_peer_url_supplies_http_for_bare_host_ports() {
        assert_eq!(
            internal_peer_url("control-1:7070", "/internal/control-plane/commands"),
            "http://control-1:7070/internal/control-plane/commands"
        );
        assert_eq!(
            internal_peer_url("control-1:7070/", "/internal/control-plane/write"),
            "http://control-1:7070/internal/control-plane/write"
        );
    }

    #[tokio::test]
    async fn configured_peer_endpoint_overrides_the_persisted_membership_address() {
        // A Riverbed that adopts mTLS after boot keeps the stale shared-key
        // address inside its committed membership; outbound RPCs must dial
        // the configured endpoint instead of trusting the record.
        let configured = BTreeMap::from([
            (2, BasicNode::new("https://control-2:7271")),
            (3, BasicNode::new("https://control-3:7271")),
        ]);
        let mut factory = ControlNetworkFactory {
            key: "k".to_owned(),
            http: reqwest::Client::new(),
            configured_peers: Arc::new(configured),
        };
        let persisted = BasicNode::new("node2:7070");
        let client = RaftNetworkFactory::new_client(&mut factory, 2, &persisted).await;
        assert_eq!(client.address, "https://control-2:7271");
        // Voters outside the configured map still use the membership record.
        let learner = BasicNode::new("node9:7070");
        let client = RaftNetworkFactory::new_client(&mut factory, 9, &learner).await;
        assert_eq!(client.address, "node9:7070");
    }
}
