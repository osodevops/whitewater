//! Distributary: the built-in cross-Riverbed copy mechanism. A
//! Distributary is a managed pull of one remote Feed into one local
//! Feed, driven on the Node holding the Distributary lease. Records are
//! copied with Key, `event_time_ns`, and Metadata preserved; new local
//! Cursors are minted on the destination.
//!
//! Durable progress lives on the *remote* as a named Reader frontier
//! derived from the Distributary's id: the driver opens a remote Reader
//! session, fetches a bounded page, appends each record to the local
//! target through a deterministic request id, and acknowledges the
//! delivered cursor only after every append lands. A crash between
//! append and ack causes the remote to redeliver; the same derived
//! request id dedups the local retry. A lease move is fenced by the
//! remote Reader session — the new owner's open revokes the stale
//! epoch, so two Nodes can never drive the same frontier.
//!
//! Feed-derived StateStores on the destination re-derive from the
//! copied Feed rather than receiving rows; manual StateStore journal
//! shipping is tracked separately.

use base64::Engine as _;
use uuid::Uuid;

use crate::admin::{AdminClient, AdminClientError};
use crate::api::WriterSessionAppendRequest;
use crate::control::{DistributaryDefinition, ReaderStart, ResourceKind, RiverbedLink};

/// Records fetched per drive cycle — the same bound a Pipe cycle uses.
pub const DISTRIBUTARY_DRIVE_LIMIT: usize = 64;

/// The remote Reader and local Writer identities one Distributary owns.
/// Both derive from the immutable `distributary_id` so a lease move
/// reopens the same named resources instead of duplicating progress.
pub fn distributary_reader_name(distributary_id: Uuid) -> String {
    format!("distributary.d{}", distributary_id.simple())
}

pub fn distributary_writer_name(distributary_id: Uuid) -> String {
    format!("distributary.w{}", distributary_id.simple())
}

/// The append identity for one copied record. Deriving from the source
/// record's remote Cursor makes every redelivery — after a crash, a
/// session fence, or a lease move — replay the identical request id, so
/// the destination's append dedup returns the original outcome instead
/// of writing a duplicate.
pub fn record_request_id(distributary_id: Uuid, source_cursor: &str) -> Uuid {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"whitewater-distributary-record-v1");
    hasher.update(distributary_id.as_bytes());
    hasher.update(source_cursor.as_bytes());
    let digest = hasher.finalize();
    let mut bytes: [u8; 16] = digest.as_bytes()[..16]
        .try_into()
        .expect("UUID digest length");
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

/// The destination mutation id for one shipped journal entry. Deriving
/// from `(distributary_id, source sequence)` makes every reship — after
/// a crash, a fenced frontier advance, or a lease move — replay the
/// identical mutation identity, so the destination journal's
/// idempotency dedup returns the original outcome instead of double
/// applying.
pub fn store_mutation_id(distributary_id: Uuid, source_seq: u64) -> Uuid {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"whitewater-distributary-store-mutation-v1");
    hasher.update(distributary_id.as_bytes());
    hasher.update(&source_seq.to_be_bytes());
    let digest = hasher.finalize();
    let mut bytes: [u8; 16] = digest.as_bytes()[..16]
        .try_into()
        .expect("UUID digest length");
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

/// A remote Riverbed reached through a `RiverbedLink`: one
/// `AdminClient` per endpoint with transport-only failover. An API
/// refusal is authoritative — retrying it on another Node would refuse
/// identically, so only transport errors rotate the endpoint.
pub struct RemotePool {
    clients: Vec<AdminClient>,
    next: usize,
}

impl RemotePool {
    pub fn new(link: &RiverbedLink) -> Result<Self, String> {
        let key = std::env::var(&link.key_env).map_err(|_| {
            format!(
                "Riverbed Link {} credential {} is not set on this Node",
                link.name, link.key_env
            )
        })?;
        if key.is_empty() {
            return Err(format!(
                "Riverbed Link {} credential {} is empty",
                link.name, link.key_env
            ));
        }
        let clients = link
            .endpoints
            .iter()
            .map(|endpoint| AdminClient::new(endpoint.trim_end_matches('/'), key.clone()))
            .collect::<Vec<_>>();
        if clients.is_empty() {
            return Err(format!("Riverbed Link {} has no endpoints", link.name));
        }
        Ok(Self { clients, next: 0 })
    }

    fn pick(&mut self) -> AdminClient {
        let client = self.clients[self.next % self.clients.len()].clone();
        self.next = self.next.wrapping_add(1);
        client
    }

    /// Run `call` against each endpoint in rotation until one answers.
    /// API errors return immediately; transport errors try the next.
    pub async fn run<T, F, Fut>(&mut self, call: F) -> Result<T, String>
    where
        F: Fn(AdminClient) -> Fut,
        Fut: std::future::Future<Output = Result<T, AdminClientError>>,
    {
        let mut last = String::new();
        for _ in 0..self.clients.len() {
            let client = self.pick();
            match call(client).await {
                Ok(value) => return Ok(value),
                Err(AdminClientError::Transport(error)) => {
                    last = format!("{error}");
                }
                Err(AdminClientError::Api { status, message }) => {
                    return Err(format!("remote refused ({status}): {message}"));
                }
            }
        }
        Err(format!("no reachable endpoint: {last}"))
    }
}

/// Live driver state for one locally-owned Distributary. Sessions are
/// re-opened lazily after any failure so a fenced epoch never persists.
#[derive(Default)]
pub struct DistributaryDriveState {
    /// Remote Reader session epoch; `None` forces a re-open.
    pub reader_epoch: Option<u64>,
    /// Local Writer session epoch; `None` forces a re-open.
    pub writer_epoch: Option<u64>,
    /// Whether the named Reader/Writer declarations have been verified.
    pub declared: bool,
    /// The lease epoch this driver state was built under — a bump
    /// discards session state even if ownership stayed local.
    pub lease_epoch: u64,
    /// Records the in-flight page delivered that this driver never
    /// appended — direct lag evidence while a stall holds the page:
    /// each is committed on the source and unacknowledged, so it is a
    /// strict lower bound of the remote frontier gap. Cleared when a
    /// cycle completes; the source probe remains the exact figure.
    pub pending_unacked: usize,
}

impl DistributaryDriveState {
    /// Abandon an in-flight remote page: reopening the Reader session
    /// rewinds the remote delivered frontier back to acknowledged
    /// progress, so records the page delivered but this driver never
    /// appended are fetched again instead of skipped.
    fn abandon_page(&mut self) {
        self.reader_epoch = None;
    }
}

fn build_distributary_append_batch(
    distributary_id: Uuid,
    writer: &str,
    writer_epoch: u64,
    records: &[crate::api::RecordResponse],
) -> Result<Vec<WriterSessionAppendRequest>, String> {
    let mut batch = Vec::with_capacity(records.len());
    for record in records {
        batch.push(WriterSessionAppendRequest {
            request_id: record_request_id(distributary_id, &record.cursor),
            writer: writer.to_owned(),
            session_epoch: writer_epoch,
            event_time_ns: Some(record.event_time_ns.clone()),
            key: base64::engine::general_purpose::STANDARD
                .decode(&record.key_base64)
                .map_err(|error| format!("remote record has invalid key_base64: {error}"))?
                .into(),
            payload: base64::engine::general_purpose::STANDARD
                .decode(&record.payload_base64)
                .map_err(|error| format!("remote record has invalid payload_base64: {error}"))?
                .into(),
            metadata: record
                .metadata_base64
                .iter()
                .map(|(name, value)| {
                    base64::engine::general_purpose::STANDARD
                        .decode(value)
                        .map(|bytes| (name.clone(), bytes.into()))
                        .map_err(|error| {
                            format!("remote record has invalid metadata_base64: {error}")
                        })
                })
                .collect::<Result<_, String>>()?,
            use_compression: false,
        });
    }
    Ok(batch)
}

/// One bounded drive cycle for a locally-owned Distributary: declare
/// the remote Reader and local Writer if missing, open sessions as
/// needed, copy up to `limit` records, then acknowledge the remote
/// frontier. `target_feed` is the local Feed name resolved from
/// `target_feed_id` by the caller. Returns the records copied.
pub async fn drive_distributary_once(
    local: &AdminClient,
    remote: &mut RemotePool,
    definition: &DistributaryDefinition,
    target_feed: &str,
    state: &mut DistributaryDriveState,
    limit: usize,
) -> Result<usize, String> {
    let reader = distributary_reader_name(definition.distributary_id);
    let writer = distributary_writer_name(definition.distributary_id);

    if !state.declared {
        // The Reader name is a deterministic function of the
        // Distributary id, so redeclaring can only mean this driver has
        // declared it before — a duplicate refusal is safe to treat as
        // already-declared.
        let described = remote
            .run(|client| {
                let name = reader.clone();
                async move { client.describe(ResourceKind::Reader, &name).await }
            })
            .await;
        if described.is_err() {
            let Some(source_feed) = definition.source_feed.clone() else {
                return Err("Distributary is a StateStore copy, not a Feed copy".to_owned());
            };
            let name = reader.clone();
            remote
                .run(|client| {
                    let name = name.clone();
                    let feed = source_feed.clone();
                    async move {
                        client
                            .create_reader(name, feed, ReaderStart::Beginning)
                            .await
                    }
                })
                .await
                .map_err(|error| format!("remote Reader declaration failed: {error}"))?;
        }
        if local.describe(ResourceKind::Writer, &writer).await.is_err() {
            local
                .create_writer(&writer, target_feed)
                .await
                .map_err(|error| format!("local Writer declaration failed: {error}"))?;
        }
        state.declared = true;
    }

    if state.reader_epoch.is_none() {
        let name = reader.clone();
        let session = remote
            .run(|client| {
                let name = name.clone();
                async move {
                    client
                        .open_reader_session(Uuid::new_v4(), name, limit)
                        .await
                }
            })
            .await
            .map_err(|error| format!("remote Reader open failed: {error}"))?;
        state.reader_epoch = Some(session.session_epoch);
    }
    let reader_epoch = state.reader_epoch.expect("reader session opened");

    if state.writer_epoch.is_none() {
        let session = local
            .open_writer_session(&writer)
            .await
            .map_err(|error| format!("local Writer open failed: {error}"))?;
        state.writer_epoch = Some(
            session.results[0].data["session_epoch"]
                .as_u64()
                .ok_or_else(|| "local Writer open returned no session_epoch".to_owned())?,
        );
    }
    let writer_epoch = state.writer_epoch.expect("writer session opened");

    let page = {
        let name = reader.clone();
        remote
            .run(|client| {
                let name = name.clone();
                async move {
                    client
                        .reader_session(name, reader_epoch)
                        .fetch(Uuid::new_v4(), Some(limit))
                        .await
                }
            })
            .await
            .map_err(|error| {
                state.reader_epoch = None;
                format!("remote fetch failed: {error}")
            })?
    };
    if page.records.is_empty() {
        state.pending_unacked = 0;
        return Ok(0);
    }
    state.pending_unacked = page.records.len();

    let batch = build_distributary_append_batch(
        definition.distributary_id,
        &writer,
        writer_epoch,
        &page.records,
    )?;
    let appended = batch.len();
    match local.append_writer_batch(batch).await {
        Ok(_) => {
            state.pending_unacked = 0;
        }
        Err(AdminClientError::Api { status, message })
            if status.as_u16() == 409 || status.is_client_error() =>
        {
            // A fenced or refused append must not be retried past
            // this cycle: surface it before acknowledging anything.
            // The reader session also resets — the page's delivered
            // frontier has already passed this Cursor, and only a
            // reopen rewinds it to acknowledged progress.
            state.writer_epoch = None;
            state.abandon_page();
            return Err(format!("local batch append refused ({status}): {message}"));
        }
        Err(error) => {
            state.writer_epoch = None;
            state.abandon_page();
            return Err(format!("local batch append failed: {error}"));
        }
    }

    let Some(delivered) = page.delivered_cursor.clone() else {
        state.abandon_page();
        return Err("remote fetch returned records without a delivered cursor".to_owned());
    };
    {
        let name = reader.clone();
        remote
            .run(|client| {
                let name = name.clone();
                let delivered = delivered.clone();
                async move {
                    client
                        .reader_session(name, reader_epoch)
                        .acknowledge(Uuid::new_v4(), delivered)
                        .await
                }
            })
            .await
            .map_err(|error| {
                state.reader_epoch = None;
                format!("remote acknowledge failed: {error}")
            })?;
    }
    Ok(appended)
}

/// One bounded drive cycle for a StateStore-copy Distributary: fetch a
/// committed journal page from the remote Riverbed and replay each
/// mutation on the local target store in sequence order. The
/// destination mutation id derives from `(distributary_id, source
/// sequence)`, so a mid-page crash or a fenced frontier advance makes
/// the reship dedup rather than double-apply — the same effectively-
/// once discipline as `record_request_id` gives Feed copies. Unlike
/// the Feed path there is no remote session to rewind: progress lives
/// in the destination catalog (`shipped_seq`), advanced by the caller
/// only after every mutation in the returned page committed. Returns
/// the mutations shipped and the last source sequence applied.
pub async fn drive_distributary_store_once(
    local: &AdminClient,
    remote: &mut RemotePool,
    definition: &DistributaryDefinition,
    target_store: &str,
    shipped_seq: u64,
    limit: usize,
) -> Result<(usize, Option<u64>, u64), String> {
    let Some(source_store) = definition.source_store.clone() else {
        return Err("Distributary is a Feed copy, not a StateStore copy".to_owned());
    };
    let page = remote
        .run(|client| {
            let store = source_store.clone();
            async move {
                client
                    .state_store_journal_entries(&store, shipped_seq, limit)
                    .await
            }
        })
        .await
        .map_err(|error| format!("remote journal fetch failed: {error}"))?;
    if page.entries.is_empty() {
        return Ok((0, None, page.committed_seq));
    }
    let mut shipped = 0usize;
    let mut last_seq = None;
    for entry in &page.entries {
        let mutation_id = store_mutation_id(definition.distributary_id, entry.sequence);
        local
            .replay_state_store_mutation(target_store, mutation_id, entry.op.clone())
            .await
            .map_err(|error| {
                format!(
                    "local journal replay failed at source sequence {}: {error}",
                    entry.sequence
                )
            })?;
        shipped += 1;
        last_seq = Some(entry.sequence);
    }
    Ok((shipped, last_seq, page.committed_seq))
}

/// How often an unchanged status republishes so `reported_at_ns`
/// distinguishes a quiet-but-alive driver from a dead one.
pub const DISTRIBUTARY_STATUS_HEARTBEAT_NS: i64 = 60_000_000_000;

/// Whether `next` should be committed over `last`: run-state or error
/// transitions always publish; steady state republishes only once per
/// heartbeat window so a sustained `copying` run does not churn the
/// catalog every tick.
pub fn distributary_report_due(
    last: Option<&crate::control::DistributaryStatus>,
    next: &crate::control::DistributaryStatus,
    now_ns: i64,
) -> bool {
    let Some(last) = last else {
        return true;
    };
    if last.lease_epoch != next.lease_epoch
        || last.run_state != next.run_state
        || last.last_error != next.last_error
    {
        return true;
    }
    now_ns.saturating_sub(last.reported_at_ns) >= DISTRIBUTARY_STATUS_HEARTBEAT_NS
}

/// The lag figure a stall may publish before the next source probe:
/// `pending_unacked` delivered-but-unappended records floor the remote
/// frontier gap — never below the last probed figure, never below the
/// held-page evidence, and `None` stays `None` when no page is held.
pub fn stalled_lag_floor(current: Option<u64>, pending_unacked: usize) -> Option<u64> {
    if pending_unacked == 0 {
        return current;
    }
    Some(current.unwrap_or(0).max(pending_unacked as u64))
}

/// Overlay the Control Plane's *committed* lease rows onto the locally
/// applied lease map for Distributaries the local catalog reports as
/// not locally owned. The drive gate reads the applied catalog, but a
/// Node whose catalog lags a just-committed MOVE — a lease owner that
/// only just rejoined is the live case — would yield the drive while it
/// is the committed owner, and no Node would publish at all: the status
/// row then goes silently stale. Rows the committed view still assigns
/// elsewhere are untouched; the `ReportDistributaryStatus` epoch/owner
/// fence stays authoritative either way.
pub fn overlay_committed_leases(
    leases: &mut std::collections::HashMap<Uuid, crate::control::DistributaryLease>,
    committed: &std::collections::HashMap<Uuid, crate::control::DistributaryLease>,
    distributaries: &[crate::control::DistributaryDefinition],
    local_node: &crate::active_range::StorageNodeId,
) {
    for definition in distributaries {
        let owned = leases
            .get(&definition.distributary_id)
            .is_some_and(|lease| lease.owner == *local_node);
        if owned {
            continue;
        }
        if let Some(lease) = committed.get(&definition.distributary_id) {
            if lease.owner == *local_node {
                leases.insert(definition.distributary_id, lease.clone());
            }
        }
    }
}

/// Committed lease rows read back out of a `SHOW DISTRIBUTARIES`
/// result — the leader's linearizable view. Rows without a lease or
/// with malformed identities are skipped rather than guessed at.
pub fn parse_committed_distributary_leases(
    data: &serde_json::Value,
) -> std::collections::HashMap<Uuid, crate::control::DistributaryLease> {
    let mut leases = std::collections::HashMap::new();
    let Some(rows) = data.as_array() else {
        return leases;
    };
    for row in rows {
        let (Some(id), Some(owner), Some(epoch)) = (
            row.get("distributary_id")
                .and_then(|value| value.as_str())
                .and_then(|text| Uuid::parse_str(text).ok()),
            row.get("lease_owner")
                .and_then(|value| value.as_str())
                .and_then(|text| crate::active_range::StorageNodeId::try_new(text).ok()),
            row.get("lease_epoch").and_then(|value| value.as_u64()),
        ) else {
            continue;
        };
        leases.insert(
            id,
            crate::control::DistributaryLease {
                distributary_id: id,
                owner,
                epoch,
            },
        );
    }
    leases
}

/// The Distributary a node currently drives; the supervisor reconciles
/// this set against committed leases every tick. The status fields are
/// operator-facing accumulators scoped to the lease epoch — an epoch
/// bump evicts the driver and restarts the count on the new owner.
pub struct DistributaryDriver {
    pub state: DistributaryDriveState,
    pub remote: RemotePool,
    /// Records this owner observed appended under `state.lease_epoch`.
    pub copied_records: u64,
    /// When the last cycle appended records.
    pub last_copied_at_ns: Option<i64>,
    /// Most recent failed cycle's refusal (bounded text).
    pub last_error: Option<String>,
    pub last_error_at_ns: Option<i64>,
    /// The last status snapshot committed to the catalog.
    pub reported: Option<crate::control::DistributaryStatus>,
    /// Numeric source lag from the last successful probe — remote
    /// unacknowledged records for a Feed copy, unshipped journal
    /// sequences for a StateStore copy. Probes run on report ticks so a
    /// lag change never churns the catalog by itself.
    pub lag_records: Option<u64>,
    /// Why the last lag probe failed — surfaced through the status so a
    /// persistently refused frontier read is diagnosable instead of
    /// leaving `lag_records` stuck at `None` with no explanation.
    pub lag_probe_error: Option<String>,
}

impl DistributaryDriver {
    /// The operator-facing snapshot this driver would publish for
    /// `run_state` right now.
    pub fn status_snapshot(
        &self,
        run_state: crate::control::DistributaryRunState,
        reported_by: &crate::active_range::StorageNodeId,
        now_ns: i64,
    ) -> crate::control::DistributaryStatus {
        crate::control::DistributaryStatus {
            lease_epoch: self.state.lease_epoch,
            reported_by: reported_by.clone(),
            run_state,
            copied_records: self.copied_records,
            last_copied_at_ns: self.last_copied_at_ns,
            last_error: self.last_error.clone(),
            last_error_at_ns: self.last_error_at_ns,
            reported_at_ns: now_ns,
            lag_records: self.lag_records,
            lag_probe_error: self.lag_probe_error.clone(),
        }
    }
}

/// What one supervisor tick observed for a locally-owned Distributary.
#[derive(Debug)]
pub enum DistributaryDriveOutcome {
    /// This Node does not hold the lease.
    NotOwner,
    /// No remote records were waiting.
    Idle,
    /// `count` records copied and acknowledged this cycle.
    Copied { distributary_id: Uuid, count: usize },
    /// The cycle failed; sessions are reset so the next tick re-opens.
    Failed {
        distributary_id: Uuid,
        message: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::ResourceStatus;

    #[test]
    fn store_mutation_id_is_deterministic_and_scoped() {
        let id = Uuid::new_v4();
        let one = store_mutation_id(id, 7);
        assert_eq!(one, store_mutation_id(id, 7));
        // A different source sequence or Distributary must derive a
        // different mutation identity, or reship dedup would alias
        // mutations across pages or copies.
        assert_ne!(one, store_mutation_id(id, 8));
        assert_ne!(one, store_mutation_id(Uuid::new_v4(), 7));
        // And it never collides with the feed-copy append identity for
        // the same ordinal position.
        assert_ne!(one, record_request_id(id, "7"));
    }

    #[test]
    fn record_request_id_is_deterministic_and_scoped() {
        let id = Uuid::new_v4();
        let one = record_request_id(id, "cursor-a");
        assert_eq!(one, record_request_id(id, "cursor-a"));
        // A different remote Cursor or Distributary must derive a
        // different append identity, or dedup would alias records.
        assert_ne!(one, record_request_id(id, "cursor-b"));
        assert_ne!(one, record_request_id(Uuid::new_v4(), "cursor-a"));
    }

    #[test]
    fn driver_names_are_valid_dotted_names() {
        let id = Uuid::new_v4();
        for name in [distributary_reader_name(id), distributary_writer_name(id)] {
            assert!(
                crate::control::validate_dotted_name(&name).is_ok(),
                "{name}"
            );
        }
        assert_ne!(distributary_reader_name(id), distributary_writer_name(id));
    }

    #[test]
    fn remote_pool_refuses_missing_or_empty_credentials() {
        let link = RiverbedLink {
            link_id: Uuid::new_v4(),
            name: "dr".to_owned(),
            endpoints: vec!["https://dr:9392".to_owned()],
            key_env: "WHITEWATER_TEST_MISSING_DIST_KEY".to_owned(),
            status: ResourceStatus::Active,
            created_at_ns: 0,
        };
        std::env::remove_var("WHITEWATER_TEST_MISSING_DIST_KEY");
        let error = RemotePool::new(&link).err().expect("missing key must fail");
        assert!(error.contains("not set"), "{error}");
        std::env::set_var("WHITEWATER_TEST_MISSING_DIST_KEY", "");
        let error = RemotePool::new(&link).err().expect("empty key must fail");
        assert!(error.contains("empty"), "{error}");
        std::env::set_var("WHITEWATER_TEST_MISSING_DIST_KEY", "secret");
        let pool = RemotePool::new(&link).unwrap();
        assert_eq!(pool.clients.len(), 1);
        std::env::remove_var("WHITEWATER_TEST_MISSING_DIST_KEY");
        // Key material stays in the process environment — the catalog
        // row carries only the variable name.
        assert!(!serde_json::to_string(&link).unwrap().contains("secret"));
    }

    #[test]
    fn report_due_only_on_transitions_or_heartbeat() {
        use crate::control::{DistributaryRunState, DistributaryStatus};
        let owner = crate::active_range::StorageNodeId::try_new("storage-1").unwrap();
        let base = DistributaryStatus {
            lease_epoch: 2,
            reported_by: owner.clone(),
            run_state: DistributaryRunState::Copying,
            copied_records: 10,
            lag_records: None,
            last_copied_at_ns: Some(100),
            last_error: None,
            last_error_at_ns: None,
            reported_at_ns: 1_000,
            lag_probe_error: None,
        };
        // No prior report always publishes; an unchanged row inside the
        // heartbeat does not — that is the tick-noise throttle.
        assert!(distributary_report_due(None, &base, 2_000));
        assert!(!distributary_report_due(Some(&base), &base, 2_000));
        // A counter advance alone is not a transition: sustained copying
        // waits for the heartbeat instead of committing every tick.
        let mut next = base.clone();
        next.copied_records = 74;
        assert!(!distributary_report_due(Some(&base), &next, 2_000));
        // Run-state, error, and epoch transitions always publish.
        next.run_state = DistributaryRunState::CaughtUp;
        assert!(distributary_report_due(Some(&base), &next, 2_000));
        let mut next = base.clone();
        next.run_state = DistributaryRunState::Stalled;
        next.last_error = Some("remote refused (503): unavailable".to_owned());
        next.last_error_at_ns = Some(2_000);
        assert!(distributary_report_due(Some(&base), &next, 2_000));
        let mut next = base.clone();
        next.lease_epoch = 3;
        assert!(distributary_report_due(Some(&base), &next, 2_000));
        // The heartbeat republishes an unchanged row so a stale
        // reported_at means a dead driver, not a quiet one.
        assert!(distributary_report_due(
            Some(&base),
            &base,
            1_000 + DISTRIBUTARY_STATUS_HEARTBEAT_NS
        ));
    }

    #[test]
    fn stalled_lag_floor_only_raises_from_held_page_evidence() {
        // No held page: the floor never invents or erases a figure.
        assert_eq!(stalled_lag_floor(None, 0), None);
        assert_eq!(stalled_lag_floor(Some(7), 0), Some(7));
        // A held page floors the gap at its un-appended count — the
        // evidence is committed-on-source records that never reached the
        // destination.
        assert_eq!(stalled_lag_floor(None, 10), Some(10));
        assert_eq!(stalled_lag_floor(Some(3), 10), Some(10));
        // A later exact probe figure is never dragged backwards.
        assert_eq!(stalled_lag_floor(Some(42), 10), Some(42));
    }

    #[test]
    fn committed_lease_overlay_covers_lagged_applied_catalog() {
        use crate::active_range::StorageNodeId;
        use crate::control::{DistributaryDefinition, DistributaryLease};
        let local = StorageNodeId::try_new("control-2").unwrap();
        let other = StorageNodeId::try_new("control-1").unwrap();
        let id = Uuid::new_v4();
        let definitions = vec![DistributaryDefinition {
            distributary_id: id,
            name: "dstdom.mirror".to_owned(),
            space_id: Uuid::new_v4(),
            link_id: Uuid::new_v4(),
            source_feed: Some("srcdom.events".to_owned()),
            target_feed_id: Some(Uuid::new_v4()),
            source_store: None,
            target_store_id: None,
            shipped_seq: 0,
            status: ResourceStatus::Active,
            created_at_ns: 0,
        }];
        let lease = |owner: &StorageNodeId, epoch| DistributaryLease {
            distributary_id: id,
            owner: owner.clone(),
            epoch,
        };
        // Local catalog still assigns the lease away while the committed
        // lease already moved it here — the overlay surfaces the
        // committed row so the committed owner keeps driving.
        let mut leases = std::collections::HashMap::from([(id, lease(&other, 1))]);
        let committed = std::collections::HashMap::from([(id, lease(&local, 2))]);
        overlay_committed_leases(&mut leases, &committed, &definitions, &local);
        assert_eq!(leases[&id].owner, local);
        assert_eq!(leases[&id].epoch, 2);
        // A missing local row is filled the same way.
        let mut leases = std::collections::HashMap::new();
        overlay_committed_leases(&mut leases, &committed, &definitions, &local);
        assert_eq!(leases[&id].epoch, 2);
        // Committed view still assigns the lease elsewhere — no overlay:
        // driving stays fenced off until the applied MOVE lands.
        let mut leases = std::collections::HashMap::new();
        overlay_committed_leases(
            &mut leases,
            &std::collections::HashMap::from([(id, lease(&other, 2))]),
            &definitions,
            &local,
        );
        assert!(!leases.contains_key(&id));
        // Local ownership already visible — the committed row must not
        // downgrade a fresher local view.
        let mut leases = std::collections::HashMap::from([(id, lease(&local, 3))]);
        overlay_committed_leases(&mut leases, &committed, &definitions, &local);
        assert_eq!(leases[&id].epoch, 3);
    }

    #[test]
    fn committed_lease_rows_parse_from_show_result() {
        let id = Uuid::new_v4();
        let missing_lease = Uuid::new_v4();
        let data = serde_json::json!([
            {
                "distributary_id": id.to_string(),
                "name": "dstdom.mirror",
                "lease_owner": "control-2",
                "lease_epoch": 3,
            },
            // A Distributary with no committed lease yields no row.
            {"distributary_id": missing_lease.to_string(), "name": "dstdom.s"},
        ]);
        let leases = parse_committed_distributary_leases(&data);
        assert_eq!(leases.len(), 1);
        assert_eq!(leases[&id].owner.as_str(), "control-2");
        assert_eq!(leases[&id].epoch, 3);
        // Non-array payloads and malformed rows parse to empty rather
        // than inventing ownership.
        assert!(parse_committed_distributary_leases(&serde_json::json!({})).is_empty());
        assert!(parse_committed_distributary_leases(&serde_json::json!([
            {"distributary_id": "not-a-uuid", "lease_owner": "control-1", "lease_epoch": 1}
        ]))
        .is_empty());
    }

    #[test]
    fn abandon_page_forces_reader_reopen() {
        // A mid-page local append failure must rewind the remote
        // delivered frontier: reopening resets it to acknowledged
        // progress so delivered-but-unappended records are refetched
        // rather than skipped past.
        let mut state = DistributaryDriveState {
            reader_epoch: Some(7),
            writer_epoch: Some(3),
            declared: true,
            lease_epoch: 2,
            pending_unacked: 0,
        };
        state.abandon_page();
        assert_eq!(state.reader_epoch, None);
        assert_eq!(state.writer_epoch, Some(3));
        assert!(state.declared);
    }

    #[test]
    fn build_distributary_append_batch_preserves_order_metadata_and_dedup_ids() {
        let id = Uuid::from_u128(0xD157_BEEF);
        let source = crate::api::RecordSource {
            feed_name: "orders".to_owned(),
            full_feed_name: "src.orders".to_owned(),
            feed_id: Uuid::from_u128(9),
        };
        let records = vec![
            crate::api::RecordResponse {
                cursor: "cur-1".to_owned(),
                message_id: Uuid::from_u128(1),
                producer_id: Uuid::from_u128(10),
                sequence: 1,
                event_time_ns: "1700000000000000001".to_owned(),
                ingest_time_ns: "1700000000000000002".to_owned(),
                key_base64: base64::engine::general_purpose::STANDARD.encode(b"k1"),
                payload_base64: base64::engine::general_purpose::STANDARD.encode(b"p1"),
                metadata_base64: std::collections::BTreeMap::from([(
                    "origin".to_owned(),
                    base64::engine::general_purpose::STANDARD.encode(b"src"),
                )]),
                source: source.clone(),
            },
            crate::api::RecordResponse {
                cursor: "cur-2".to_owned(),
                message_id: Uuid::from_u128(2),
                producer_id: Uuid::from_u128(10),
                sequence: 2,
                event_time_ns: "1700000000000000003".to_owned(),
                ingest_time_ns: "1700000000000000004".to_owned(),
                key_base64: base64::engine::general_purpose::STANDARD.encode(b"k2"),
                payload_base64: base64::engine::general_purpose::STANDARD.encode(b"p2"),
                metadata_base64: std::collections::BTreeMap::new(),
                source,
            },
        ];
        let batch = build_distributary_append_batch(id, "w-dist", 4, &records).unwrap();
        assert_eq!(batch.len(), 2);
        assert_eq!(batch[0].request_id, record_request_id(id, "cur-1"));
        assert_eq!(batch[1].request_id, record_request_id(id, "cur-2"));
        assert_eq!(batch[0].writer, "w-dist");
        assert_eq!(batch[0].session_epoch, 4);
        assert_eq!(batch[0].key.as_ref(), b"k1");
        assert_eq!(batch[0].payload.as_ref(), b"p1");
        assert_eq!(batch[0].metadata["origin"].as_ref(), b"src");
        assert_eq!(
            batch[0].event_time_ns.as_deref(),
            Some("1700000000000000001")
        );
    }
}
