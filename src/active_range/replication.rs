use std::{
    collections::{HashMap, HashSet},
    fmt,
    path::PathBuf,
    sync::Arc,
};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio::sync::{watch, Mutex, RwLock};
use uuid::Uuid;

use crate::{
    codec::{decode_record, MAX_FRAME_BYTES},
    control::ControlController,
};

use super::{
    ActiveRangeAppend, ActiveRangeAssignment, ActiveRangeDescriptor, ActiveRangeError,
    ActiveRangeStore, ActiveRangeStoreError, AppendIdentity, CommitPosition, FileActiveRangeStore,
    FileActiveRangeStoreOptions, OwnershipEpoch, RangeGeneration, RangeId, RangePosition,
    StorageNodeId,
};

pub const MAX_REPLICA_FRAME_BASE64_BYTES: usize = MAX_FRAME_BYTES.div_ceil(3) * 4;

/// How long an out-of-order replica batch waits for its predecessors to
/// land before the normal PositionGap refusal takes over. Windowed
/// owner sends start strictly in mint order but arrive concurrently —
/// this bounded admission delay absorbs the reordering instead of
/// paying a full gap-repair round per overlapped send. Unit tests use a
/// short bound; production keeps half a second.
#[cfg(test)]
const REPLICA_ORDER_WAIT: std::time::Duration = std::time::Duration::from_millis(50);
#[cfg(not(test))]
const REPLICA_ORDER_WAIT: std::time::Duration = std::time::Duration::from_millis(500);
pub const MAX_COMMITTED_READ_BYTES: usize = 96 * 1024 * 1024;

/// One read page carries at most a full logical read window; the
/// 96 MiB byte budget below remains the real bound on big frames.
const MAX_LOGICAL_READ_FRAMES: usize = 65_536;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicaAppendRequest {
    pub feed_id: Uuid,
    pub range_id: RangeId,
    pub generation: RangeGeneration,
    pub ownership_epoch: OwnershipEpoch,
    pub append_owner: StorageNodeId,
    pub expected_position: RangePosition,
    pub identity: AppendIdentity,
    pub cursor: String,
    #[serde(rename = "frame_base64", with = "crate::codec::serde_base64")]
    pub frame: Bytes,
    /// When set, the frame joins the named effect's pending tail: durable on
    /// the replica quorum but fenced behind the committed boundary until the
    /// effect's terminal journal marker releases it.
    #[serde(default)]
    pub pending_effect: Option<super::store::PendingEffectRef>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReplicaAppendAccepted {
    pub position: RangePosition,
    pub message_id: Uuid,
    pub cursor: String,
    pub frame_digest: [u8; 32],
    pub deduplicated: bool,
    /// The matching frame sits inside this replica's committed prefix —
    /// divergent committed history is committed-fork evidence the owner
    /// must veto, not out-vote.
    #[serde(default)]
    pub committed: bool,
    pub durable: bool,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ReplicaAppendErrorCode {
    AssignmentNotFound,
    WrongRange,
    WrongGeneration,
    StaleOwnershipEpoch,
    NotCurrentOwner,
    ReceiverNotReplica,
    InvalidFrameEncoding,
    FrameTooLarge,
    InvalidFrame,
    PositionGap,
    PositionConflict,
    CommittedPositionConflict,
    WriterSequenceConflict,
    RangeFrozen,
    PendingEffectOccupied,
    StorageFailure,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReplicaAppendError {
    pub code: ReplicaAppendErrorCode,
    pub message: String,
    pub retryable: bool,
    /// The effect holding the tail when `code` is `PendingEffectOccupied`.
    /// Boxed to keep the error type small enough for hot paths.
    #[serde(default)]
    pub pending_effect: Option<Box<super::store::PendingEffect>>,
    /// The replica's next expected RangePosition when `code` is
    /// `PositionGap`; the Append Owner uses it to re-drive the missing
    /// positions instead of abandoning the replica.
    #[serde(default)]
    pub expected_position: Option<u64>,
}

impl ReplicaAppendError {
    pub(crate) fn rejected(code: ReplicaAppendErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retryable: false,
            pending_effect: None,
            expected_position: None,
        }
    }

    pub(crate) fn temporary(code: ReplicaAppendErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retryable: true,
            pending_effect: None,
            expected_position: None,
        }
    }

    fn storage(message: impl Into<String>) -> Self {
        Self::temporary(ReplicaAppendErrorCode::StorageFailure, message)
    }

    fn pending_occupied(occupant: super::store::PendingEffect) -> Self {
        Self {
            code: ReplicaAppendErrorCode::PendingEffectOccupied,
            message: format!(
                "Active Range tail is held by pending effect {}",
                occupant.effect_id
            ),
            retryable: true,
            pending_effect: Some(Box::new(occupant)),
            expected_position: None,
        }
    }
}

impl fmt::Display for ReplicaAppendError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.message.fmt(formatter)
    }
}

impl std::error::Error for ReplicaAppendError {}

/// Bounded batch variant of [`ReplicaAppendRequest`]: the owner ships one
/// ordered run of contiguous frames under a single fencing validation so
/// a WriterSession batch costs one quorum round-trip per replica instead
/// of one per record. Position, digest, epoch, and dedup checks apply
/// per frame exactly as the single-append contract.
pub // Followers accept merged group-commit rounds: the owner may fold
// queued submissions into one quorum round (see majority.rs
// MAX_GROUP_ROUND_FRAMES). Older Nodes still cap at 512 and would
// refuse a merged round — mixed-version clusters simply merge less.
const MAX_REPLICA_BATCH_FRAMES: usize = 4_096;
/// Total base64 budget for one batch body — keeps the wire bound in the
/// same order as the single-frame limit.
pub const MAX_REPLICA_BATCH_BASE64_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicaBatchFrame {
    /// Position the Append Owner landed this frame at. `Some` on the
    /// follower path — the replica must land it exactly there or dedupe
    /// to identical bytes, exactly like the single-append contract;
    /// `None` on the owner path, where frames are unconditional tail
    /// appends whose landed positions become canonical.
    #[serde(default)]
    pub expected_position: Option<RangePosition>,
    pub identity: AppendIdentity,
    pub cursor: String,
    #[serde(rename = "frame_base64", with = "crate::codec::serde_base64")]
    pub frame: Bytes,
    #[serde(default)]
    pub pending_effect: Option<super::store::PendingEffectRef>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicaBatchAppendRequest {
    pub feed_id: Uuid,
    pub range_id: RangeId,
    pub generation: RangeGeneration,
    pub ownership_epoch: OwnershipEpoch,
    pub append_owner: StorageNodeId,
    pub frames: Vec<ReplicaBatchFrame>,
    /// Commit marker fused into the batch's durability unit. The owner
    /// sets it only for runs without pending effects; the replica
    /// applies it iff every frame landed and the run tail matches —
    /// one write + one sync + one persisted-state update instead of a
    /// separate commit round, with the same generation/epoch/monotonic/
    /// digest fences `commit` enforces.
    #[serde(default)]
    pub commit_at: Option<ReplicaBatchCommit>,
}

/// The owner-authoritative commit evidence a fused batch marker carries:
/// exactly the `commit` endpoint's position + tail-digest pair.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicaBatchCommit {
    pub position: CommitPosition,
    pub frame_digest: [u8; 32],
}

/// Header of the binary batch wire body: every field of
/// `ReplicaBatchAppendRequest` except the frame payloads, which travel as
/// raw length-prefixed bytes after this JSON header. Dropping JSON+base64
/// off the hot replication leg removes ~33% wire inflation and a ~1MB
/// JSON document per quorum round.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicaBatchAppendHeader {
    pub feed_id: Uuid,
    pub range_id: RangeId,
    pub generation: RangeGeneration,
    pub ownership_epoch: OwnershipEpoch,
    pub append_owner: StorageNodeId,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub frames: Vec<ReplicaBatchFrameMeta>,
    #[serde(default)]
    pub commit_at: Option<ReplicaBatchCommit>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicaBatchFrameMeta {
    #[serde(default)]
    pub expected_position: Option<RangePosition>,
    pub identity: AppendIdentity,
    pub cursor: String,
    #[serde(default)]
    pub pending_effect: Option<super::store::PendingEffectRef>,
}

/// Binary batch body: `[u32 header_len][header_json][u32 len + frame bytes]*`.
/// The header's `frames` metadata list is the same length as the blob
/// count — blobs pair with their metadata positionally.
pub fn encode_batch_body(
    header: &ReplicaBatchAppendHeader,
    frames: &[Vec<u8>],
) -> Result<Vec<u8>, ReplicaAppendError> {
    if header.frames.len() != frames.len() {
        return Err(ReplicaAppendError::rejected(
            ReplicaAppendErrorCode::InvalidFrame,
            "binary batch header/frame count mismatch",
        ));
    }
    let slim_header = ReplicaBatchAppendHeader {
        feed_id: header.feed_id,
        range_id: header.range_id,
        generation: header.generation,
        ownership_epoch: header.ownership_epoch,
        append_owner: header.append_owner.clone(),
        frames: Vec::new(),
        commit_at: header.commit_at,
    };
    let header_json = serde_json::to_vec(&slim_header).map_err(|error| {
        ReplicaAppendError::rejected(
            ReplicaAppendErrorCode::InvalidFrameEncoding,
            format!("binary batch header does not encode: {error}"),
        )
    })?;
    let mut body = Vec::with_capacity(
        4 + header_json.len() + 4 + 64 * frames.len() + frames.iter().map(Vec::len).sum::<usize>(),
    );
    body.extend_from_slice(&(header_json.len() as u32).to_le_bytes());
    body.extend_from_slice(&header_json);
    body.extend_from_slice(&(frames.len() as u32).to_le_bytes());
    let mut prev_pos: Option<u64> = None;
    let mut prev_id: Option<&AppendIdentity> = None;
    for (meta, frame) in header.frames.iter().zip(frames) {
        let pos_val = meta.expected_position.map(RangePosition::value);
        let pos_contig =
            matches!((prev_pos, pos_val), (Some(p), Some(c)) if c == p.wrapping_add(1));
        let id_contig = prev_id.is_some_and(|prev| {
            prev.writer_session_id == meta.identity.writer_session_id
                && prev.writer_epoch == meta.identity.writer_epoch
                && meta.identity.sequence == prev.sequence.wrapping_add(1)
        });
        let mut flags = 0_u8;
        if pos_val.is_some() {
            flags |= 0x01;
        }
        if pos_contig {
            flags |= 0x02;
        }
        if id_contig {
            flags |= 0x04;
        }
        if meta.pending_effect.is_some() {
            flags |= 0x08;
        }
        body.push(flags);
        if let Some(pos) = pos_val.filter(|_| !pos_contig) {
            body.extend_from_slice(&pos.to_le_bytes());
        }
        if !id_contig {
            body.extend_from_slice(meta.identity.writer_session_id.as_bytes());
            body.extend_from_slice(&meta.identity.writer_epoch.to_le_bytes());
            body.extend_from_slice(&meta.identity.sequence.to_le_bytes());
        }
        let cursor_bytes = meta.cursor.as_bytes();
        let cursor_len: u16 = cursor_bytes.len().try_into().map_err(|_| {
            ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::InvalidFrameEncoding,
                "binary batch cursor exceeds u16 length",
            )
        })?;
        body.extend_from_slice(&cursor_len.to_le_bytes());
        body.extend_from_slice(cursor_bytes);
        if let Some(pending) = &meta.pending_effect {
            body.extend_from_slice(pending.effect_id.as_bytes());
            body.extend_from_slice(pending.subscription_id.as_bytes());
        }
        body.extend_from_slice(&(frame.len() as u32).to_le_bytes());
        body.extend_from_slice(frame);
        prev_pos = pos_val;
        prev_id = Some(&meta.identity);
    }
    Ok(body)
}
/// Encode a `ReplicaBatchAppendRequest` directly into the binary batch wire
/// format without constructing intermediate `ReplicaBatchFrameMeta` or
/// `Vec<u8>` frame copies.
pub fn encode_batch_request_body(
    request: &ReplicaBatchAppendRequest,
) -> Result<Vec<u8>, ReplicaAppendError> {
    let slim_header = ReplicaBatchAppendHeader {
        feed_id: request.feed_id,
        range_id: request.range_id,
        generation: request.generation,
        ownership_epoch: request.ownership_epoch,
        append_owner: request.append_owner.clone(),
        frames: Vec::new(),
        commit_at: request.commit_at,
    };
    let header_json = serde_json::to_vec(&slim_header).map_err(|error| {
        ReplicaAppendError::rejected(
            ReplicaAppendErrorCode::InvalidFrameEncoding,
            format!("binary batch header does not encode: {error}"),
        )
    })?;
    let mut body = Vec::with_capacity(
        4 + header_json.len()
            + 4
            + 64 * request.frames.len()
            + request.frames.iter().map(|f| f.frame.len()).sum::<usize>(),
    );
    body.extend_from_slice(&(header_json.len() as u32).to_le_bytes());
    body.extend_from_slice(&header_json);
    body.extend_from_slice(&(request.frames.len() as u32).to_le_bytes());
    let mut prev_pos: Option<u64> = None;
    let mut prev_id: Option<&AppendIdentity> = None;
    for frame in &request.frames {
        let pos_val = frame.expected_position.map(RangePosition::value);
        let pos_contig =
            matches!((prev_pos, pos_val), (Some(p), Some(c)) if c == p.wrapping_add(1));
        let id_contig = prev_id.is_some_and(|prev| {
            prev.writer_session_id == frame.identity.writer_session_id
                && prev.writer_epoch == frame.identity.writer_epoch
                && frame.identity.sequence == prev.sequence.wrapping_add(1)
        });
        let mut flags = 0_u8;
        if pos_val.is_some() {
            flags |= 0x01;
        }
        if pos_contig {
            flags |= 0x02;
        }
        if id_contig {
            flags |= 0x04;
        }
        if frame.pending_effect.is_some() {
            flags |= 0x08;
        }
        body.push(flags);
        if let Some(pos) = pos_val.filter(|_| !pos_contig) {
            body.extend_from_slice(&pos.to_le_bytes());
        }
        if !id_contig {
            body.extend_from_slice(frame.identity.writer_session_id.as_bytes());
            body.extend_from_slice(&frame.identity.writer_epoch.to_le_bytes());
            body.extend_from_slice(&frame.identity.sequence.to_le_bytes());
        }
        let cursor_bytes = frame.cursor.as_bytes();
        let cursor_len: u16 = cursor_bytes.len().try_into().map_err(|_| {
            ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::InvalidFrameEncoding,
                "binary batch cursor exceeds u16 length",
            )
        })?;
        body.extend_from_slice(&cursor_len.to_le_bytes());
        body.extend_from_slice(cursor_bytes);
        if let Some(pending) = &frame.pending_effect {
            body.extend_from_slice(pending.effect_id.as_bytes());
            body.extend_from_slice(pending.subscription_id.as_bytes());
        }
        body.extend_from_slice(&(frame.frame.len() as u32).to_le_bytes());
        body.extend_from_slice(&frame.frame);
        prev_pos = pos_val;
        prev_id = Some(&frame.identity);
    }
    Ok(body)
}

/// Parse the binary batch body produced by `encode_batch_body`.
pub fn decode_batch_body(
    body: &[u8],
) -> Result<(ReplicaBatchAppendHeader, Vec<Vec<u8>>), ReplicaAppendError> {
    let take = |offset: &mut usize, len: usize| -> Result<&[u8], ReplicaAppendError> {
        let end = offset
            .checked_add(len)
            .filter(|e| *e <= body.len())
            .ok_or_else(|| {
                ReplicaAppendError::rejected(
                    ReplicaAppendErrorCode::InvalidFrameEncoding,
                    "binary batch body is truncated",
                )
            })?;
        let slice = &body[*offset..end];
        *offset = end;
        Ok(slice)
    };
    let mut offset = 0_usize;
    let header_len = u32::from_le_bytes(take(&mut offset, 4)?.try_into().unwrap()) as usize;
    let mut header: ReplicaBatchAppendHeader =
        serde_json::from_slice(take(&mut offset, header_len)?).map_err(|error| {
            ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::InvalidFrameEncoding,
                format!("binary batch header does not parse: {error}"),
            )
        })?;
    let count = u32::from_le_bytes(take(&mut offset, 4)?.try_into().unwrap()) as usize;
    let mut frames = Vec::with_capacity(count.min(MAX_REPLICA_BATCH_FRAMES + 1));
    if !header.frames.is_empty() {
        if count != header.frames.len() {
            return Err(ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::InvalidFrameEncoding,
                "binary batch header/frame count mismatch",
            ));
        }
        for _ in 0..count {
            let len = u32::from_le_bytes(take(&mut offset, 4)?.try_into().unwrap()) as usize;
            frames.push(take(&mut offset, len)?.to_vec());
        }
    } else {
        header
            .frames
            .reserve(count.min(MAX_REPLICA_BATCH_FRAMES + 1));
        let mut prev_pos: Option<u64> = None;
        let mut prev_id: Option<AppendIdentity> = None;
        for _ in 0..count {
            let flags = take(&mut offset, 1)?[0];
            let expected_position = if flags & 0x01 != 0 {
                let pos = if flags & 0x02 != 0 {
                    prev_pos
                        .ok_or_else(|| {
                            ReplicaAppendError::rejected(
                                ReplicaAppendErrorCode::InvalidFrameEncoding,
                                "delta position without predecessor",
                            )
                        })?
                        .wrapping_add(1)
                } else {
                    u64::from_le_bytes(take(&mut offset, 8)?.try_into().unwrap())
                };
                prev_pos = Some(pos);
                Some(RangePosition::new(pos))
            } else {
                prev_pos = None;
                None
            };
            let identity = if flags & 0x04 != 0 {
                let mut id = prev_id.ok_or_else(|| {
                    ReplicaAppendError::rejected(
                        ReplicaAppendErrorCode::InvalidFrameEncoding,
                        "delta identity without predecessor",
                    )
                })?;
                id.sequence = id.sequence.wrapping_add(1);
                id
            } else {
                AppendIdentity {
                    writer_session_id: Uuid::from_bytes(take(&mut offset, 16)?.try_into().unwrap()),
                    writer_epoch: u64::from_le_bytes(take(&mut offset, 8)?.try_into().unwrap()),
                    sequence: u64::from_le_bytes(take(&mut offset, 8)?.try_into().unwrap()),
                }
            };
            prev_id = Some(identity.clone());
            let cursor_len = u16::from_le_bytes(take(&mut offset, 2)?.try_into().unwrap()) as usize;
            let cursor =
                String::from_utf8(take(&mut offset, cursor_len)?.to_vec()).map_err(|_| {
                    ReplicaAppendError::rejected(
                        ReplicaAppendErrorCode::InvalidFrameEncoding,
                        "binary batch cursor is not UTF-8",
                    )
                })?;
            let pending_effect = if flags & 0x08 != 0 {
                Some(super::store::PendingEffectRef {
                    effect_id: Uuid::from_bytes(take(&mut offset, 16)?.try_into().unwrap()),
                    subscription_id: Uuid::from_bytes(take(&mut offset, 16)?.try_into().unwrap()),
                })
            } else {
                None
            };
            let len = u32::from_le_bytes(take(&mut offset, 4)?.try_into().unwrap()) as usize;
            frames.push(take(&mut offset, len)?.to_vec());
            header.frames.push(ReplicaBatchFrameMeta {
                expected_position,
                identity,
                cursor,
                pending_effect,
            });
        }
    }
    if offset != body.len() {
        return Err(ReplicaAppendError::rejected(
            ReplicaAppendErrorCode::InvalidFrameEncoding,
            "binary batch body carries trailing bytes",
        ));
    }
    Ok((header, frames))
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReplicaBatchAppendResponse {
    pub results: Option<Vec<ReplicaAppendAccepted>>,
    pub error: Option<ReplicaAppendError>,
}

/// Binary batch response body: `[u32 header_len][header_json]` followed
/// by one row per accepted frame — `[u64 position][u16 cursor_len]
/// [cursor][u8 flags][u8;16 message_id][u8;32 frame_digest]` where flags
/// bit0=deduplicated, bit1=committed, bit2=durable. The JSON response
/// shape costs ~200 bytes and a serde pass per frame — several ms per
/// quorum round at batch sizes — while rows encode in microseconds.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicaBatchAppendResultHeader {
    pub error: Option<ReplicaAppendError>,
}

pub fn encode_batch_result_body(
    results: &Result<Vec<ReplicaAppendAccepted>, ReplicaAppendError>,
) -> Vec<u8> {
    let header = ReplicaBatchAppendResultHeader {
        error: results.as_ref().err().cloned(),
    };
    let header_json = serde_json::to_vec(&header).unwrap_or_else(|_| b"{}".to_vec());
    let rows: &[ReplicaAppendAccepted] = results.as_ref().map(Vec::as_slice).unwrap_or(&[]);
    let mut body = Vec::with_capacity(4 + header_json.len() + 4 + rows.len() * 64);
    body.extend_from_slice(&(header_json.len() as u32).to_le_bytes());
    body.extend_from_slice(&header_json);
    body.extend_from_slice(&(rows.len() as u32).to_le_bytes());
    for result in rows {
        body.extend_from_slice(&result.position.value().to_le_bytes());
        let cursor = result.cursor.as_bytes();
        body.extend_from_slice(&(cursor.len() as u16).to_le_bytes());
        body.extend_from_slice(cursor);
        let mut flags = 0_u8;
        if result.deduplicated {
            flags |= 1;
        }
        if result.committed {
            flags |= 2;
        }
        if result.durable {
            flags |= 4;
        }
        body.push(flags);
        body.extend_from_slice(result.message_id.as_bytes());
        body.extend_from_slice(&result.frame_digest);
    }
    body
}

/// Parse the binary batch response produced by `encode_batch_result_body`.
pub fn decode_batch_result_body(
    body: &[u8],
) -> Result<ReplicaBatchAppendResponse, ReplicaAppendError> {
    let truncated = || {
        ReplicaAppendError::rejected(
            ReplicaAppendErrorCode::InvalidFrameEncoding,
            "binary batch response is truncated",
        )
    };
    if body.len() < 4 {
        return Err(truncated());
    }
    let mut offset = 4_usize;
    let header_len = u32::from_le_bytes(body[..4].try_into().unwrap()) as usize;
    let header_end = offset.checked_add(header_len).filter(|e| *e <= body.len());
    let header_json = match header_end {
        Some(end) => {
            let slice = &body[offset..end];
            offset = end;
            slice
        }
        None => return Err(truncated()),
    };
    let header: ReplicaBatchAppendResultHeader =
        serde_json::from_slice(header_json).map_err(|error| {
            ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::InvalidFrameEncoding,
                format!("binary batch response header does not parse: {error}"),
            )
        })?;
    if let Some(error) = header.error {
        return Ok(ReplicaBatchAppendResponse {
            results: None,
            error: Some(error),
        });
    }
    if body.len() < offset + 4 {
        return Err(truncated());
    }
    let count = u32::from_le_bytes(body[offset..offset + 4].try_into().unwrap()) as usize;
    offset += 4;
    let mut results = Vec::with_capacity(count);
    for _ in 0..count {
        if body.len() < offset + 8 + 2 {
            return Err(truncated());
        }
        let position = u64::from_le_bytes(body[offset..offset + 8].try_into().unwrap());
        offset += 8;
        let cursor_len = u16::from_le_bytes(body[offset..offset + 2].try_into().unwrap()) as usize;
        offset += 2;
        let end = offset + cursor_len + 1 + 16 + 32;
        if body.len() < end {
            return Err(truncated());
        }
        let cursor =
            String::from_utf8(body[offset..offset + cursor_len].to_vec()).map_err(|_| {
                ReplicaAppendError::rejected(
                    ReplicaAppendErrorCode::InvalidFrameEncoding,
                    "binary batch response cursor is not UTF-8",
                )
            })?;
        offset += cursor_len;
        let flags = body[offset];
        offset += 1;
        let message_id = Uuid::from_bytes(body[offset..offset + 16].try_into().unwrap());
        offset += 16;
        let frame_digest: [u8; 32] = body[offset..offset + 32].try_into().unwrap();
        offset += 32;
        results.push(ReplicaAppendAccepted {
            position: RangePosition::new(position),
            message_id,
            cursor,
            frame_digest,
            deduplicated: flags & 1 != 0,
            committed: flags & 2 != 0,
            durable: flags & 4 != 0,
        });
    }
    if offset != body.len() {
        return Err(truncated());
    }
    Ok(ReplicaBatchAppendResponse {
        results: Some(results),
        error: None,
    })
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReplicaAppendResponse {
    pub result: Option<ReplicaAppendAccepted>,
    pub error: Option<ReplicaAppendError>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicaCommitRequest {
    pub feed_id: Uuid,
    pub range_id: RangeId,
    pub generation: RangeGeneration,
    pub ownership_epoch: OwnershipEpoch,
    pub append_owner: StorageNodeId,
    pub commit_position: CommitPosition,
    pub frame_digest: [u8; 32],
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReplicaCommitAccepted {
    pub commit_position: CommitPosition,
    pub durable: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReplicaCommitResponse {
    pub result: Option<ReplicaCommitAccepted>,
    pub error: Option<ReplicaAppendError>,
}

/// Discard one effect's pending tail on a member replica: the uncommitted
/// frames are truncated and the marker cleared when the occupant matches.
/// Members the owner lost contact with still resolve their tail through
/// the uncommitted-truncation path on ownership change.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicaDiscardPendingRequest {
    pub feed_id: Uuid,
    pub range_id: RangeId,
    pub generation: RangeGeneration,
    pub ownership_epoch: OwnershipEpoch,
    pub append_owner: StorageNodeId,
    pub effect_id: Uuid,
    pub subscription_id: Uuid,
}

/// The replica-level outcome of a discard request.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub enum ReplicaDiscardOutcome {
    /// No effect holds the tail on this replica.
    NotPending,
    /// A different effect holds the tail; `occupant` carries its identity.
    Occupied,
    /// The matching marker's uncommitted tail was truncated and cleared.
    Discarded { dropped_frames: u64 },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicaDiscardPendingResponse {
    /// `None` means a store-level discard outcome could not be produced
    /// (the error field carries the reason).
    #[serde(default)]
    pub outcome: Option<ReplicaDiscardOutcome>,
    /// The occupant identity when the tail is held by a different effect.
    #[serde(default)]
    pub occupant: Option<super::store::PendingEffect>,
    #[serde(default)]
    pub error: Option<ReplicaAppendError>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReadReplicaEvidence {
    pub node: StorageNodeId,
    pub committed: CommitPosition,
    pub digest: Option<[u8; 32]>,
}

/// The exclusive start selectors for a single-range committed read. Exactly
/// one of `cursor`/`tail_count`/`ingest_threshold` may be set, or `after`
/// alone for physical continuation; the service rejects combinations.
#[derive(Clone, Copy, Debug, Default)]
pub struct RangeReadSpec<'a> {
    /// Opaque record Cursor to resolve against the committed index.
    pub cursor: Option<&'a str>,
    /// Physical continuation position; `None` starts at the committed head.
    pub after: Option<RangePosition>,
    /// Serve the last `n` committed frames.
    pub tail_count: Option<usize>,
    /// Ingest-clock probe: resolve the committed ingest boundary without
    /// streaming frames; the reply carries `ingest_boundary` instead.
    pub ingest_threshold: Option<i64>,
    /// Bounded point reads: resolve each committed Cursor and return the
    /// frame at that exact position — used by Subscription member fetches
    /// re-delivering deferred positions owed to a Key window.
    pub cursors: Option<&'a [String]>,
}

/// Outcome of one `retention_sweep` over every range directory on this
/// Node: spans deleted, bytes reclaimed, and per-range skips/failures a
/// later tick retries — one corrupt range never stalls the rest.
#[derive(Clone, Debug, Default)]
pub struct RetentionSweepReport {
    pub ranges_scanned: u64,
    /// Ranges fully purged because their Feed was cryptographically
    /// erased — a stronger outcome than expiry: the whole directory,
    /// not a retained-prefix deletion.
    pub erased_ranges: u64,
    /// Ranges skipped because their Feed is frozen by a legal hold —
    /// counted separately from errors so an operator can see the
    /// freeze working.
    pub held_ranges: u64,
    pub deleted_segments: u64,
    pub reclaimed_bytes: u64,
    pub skipped: Vec<String>,
}

#[derive(Clone)]
pub struct ReplicaAppendService {
    root: Arc<PathBuf>,
    local_node: StorageNodeId,
    control: Arc<ControlController>,
    stores: Arc<RwLock<HashMap<(RangeId, RangeGeneration), FileActiveRangeStore>>>,
    store_open_gate: Arc<Mutex<()>>,
    frozen_generations: Arc<RwLock<HashSet<(RangeId, RangeGeneration)>>>,
    /// Ranges whose owner-side appends last failed to reach a durable quorum
    /// (the local frame landed but the followers rejected). In-memory like
    /// `frozen_generations`; `recovery_status` reports such an owner as
    /// unhealthy so ownership moves instead of writes stalling forever.
    quorum_blocked_ranges: Arc<RwLock<HashSet<RangeId>>>,
    /// Ranges where a replica proved a committed-divergent occupant —
    /// its committed history holds different bytes than the owner's tail.
    /// Unlike `quorum_blocked_ranges` this latches until the epoch moves:
    /// a clean quorum append elsewhere does not resolve the fork, only an
    /// ownership cutover onto the divergent evidence holder can.
    diverged_ranges: Arc<RwLock<HashSet<(RangeId, OwnershipEpoch)>>>,
    // Serialized per range: appends and generation freezes for one range
    // must not interleave, but unrelated ranges pipeline on this Node.
    append_gates: Arc<Mutex<std::collections::BTreeMap<RangeId, Arc<Mutex<()>>>>>,
    // Per-range appended watermark for ordered replica-batch admission:
    // a batch expecting a future position waits on the watch channel
    // instead of instantly refusing a position gap.
    order_watermarks: Arc<Mutex<std::collections::BTreeMap<RangeId, watch::Sender<u64>>>>,
    index_apply: Arc<std::sync::RwLock<Option<Arc<crate::index_build::IndexCommitApply>>>>,
    store_options: FileActiveRangeStoreOptions,
}

impl ReplicaAppendService {
    pub fn new(
        root: impl Into<PathBuf>,
        local_node: StorageNodeId,
        control: Arc<ControlController>,
    ) -> Self {
        Self::with_options(
            root,
            local_node,
            control,
            FileActiveRangeStoreOptions::default(),
        )
    }

    /// Same as `new` but carries the segment-size bound into every store
    /// this service opens — wired from `WHITEWATER_MAX_SEGMENT_BYTES` so
    /// development and test topologies can exercise rotation and tiering
    /// without writing 256 MiB of history first.
    pub fn with_options(
        root: impl Into<PathBuf>,
        local_node: StorageNodeId,
        control: Arc<ControlController>,
        store_options: FileActiveRangeStoreOptions,
    ) -> Self {
        Self {
            root: Arc::new(root.into()),
            local_node,
            control,
            stores: Arc::new(RwLock::new(HashMap::new())),
            store_open_gate: Arc::new(Mutex::new(())),
            frozen_generations: Arc::new(RwLock::new(HashSet::new())),
            quorum_blocked_ranges: Arc::new(RwLock::new(HashSet::new())),
            diverged_ranges: Arc::new(RwLock::new(HashSet::new())),
            append_gates: Arc::new(Mutex::new(std::collections::BTreeMap::new())),
            order_watermarks: Arc::new(Mutex::new(std::collections::BTreeMap::new())),
            index_apply: Arc::new(std::sync::RwLock::new(None)),
            store_options,
        }
    }

    /// Installs the commit-boundary Index apply trigger. Optional: Nodes
    /// without an Index store simply skip the hook, and the periodic
    /// build driver remains the materialization backstop either way.
    pub fn set_index_apply(&self, apply: Arc<crate::index_build::IndexCommitApply>) {
        if let Ok(mut slot) = self.index_apply.write() {
            *slot = Some(apply);
        }
    }

    fn kick_index_apply(&self, feed_id: Uuid) {
        let apply = self
            .index_apply
            .read()
            .ok()
            .and_then(|slot| slot.as_ref().map(Arc::clone));
        if let Some(apply) = apply {
            apply.kick(feed_id);
        }
    }

    pub fn local_node(&self) -> &StorageNodeId {
        &self.local_node
    }

    /// Applies each Feed's effective History Policy to this Node's range
    /// storage: sealed spans past `expire_after_ns` or over
    /// `max_retained_bytes` are deleted as one contiguous prefix and the
    /// durable retained floor advances. Live stores expire under their
    /// range lock; unopened directories take the identical filesystem
    /// pass. Every replica resolves the same content-derived manifest
    /// fields, so keep/delete decisions agree without coordination.
    pub async fn retention_sweep(
        &self,
        policies: &HashMap<Uuid, crate::control::HistoryPolicy>,
        legal_holds: &HashSet<Uuid>,
        erased: &HashSet<Uuid>,
        feed_keys: &HashMap<Uuid, crate::control::FeedKeyState>,
        objects: Option<Arc<dyn super::tier::ObjectStore>>,
        now: i64,
    ) -> RetentionSweepReport {
        let mut report = RetentionSweepReport::default();
        for directory in super::tier::generation_directories(self.root.as_path()) {
            // Resolve lazily-slotted checkpoints too: a bare
            // range-state.json read is stale when the store's last
            // checkpoint went to a lazy slot, and expire writes must
            // outrank it to keep the retention floor.
            let mut persisted = match super::store::read_latest_persisted_state(&directory) {
                Ok(Some(state)) => state,
                _ => continue,
            };
            report.ranges_scanned += 1;
            // A legal hold freezes every destruction path: neither
            // expiry nor the byte budget may touch this Feed's history.
            if legal_holds.contains(&persisted.feed_id) {
                report.held_ranges += 1;
                continue;
            }
            // ERASE marked the Feed: purge the whole range directory —
            // every span plus the persisted state — after deleting its
            // remote objects. The DEK is already destroyed, so any
            // ciphertext that escapes the purge is unreadable anyway.
            if erased.contains(&persisted.feed_id) {
                // Drop any live store first so no in-memory writer
                // outlives the purge or re-creates the directory.
                self.stores
                    .write()
                    .await
                    .remove(&(persisted.range_id, persisted.generation));
                match super::store::purge_range_directory(
                    &directory,
                    &persisted,
                    objects.as_deref(),
                    &mut report,
                ) {
                    Ok(()) => report.erased_ranges += 1,
                    Err(error) => report
                        .skipped
                        .push(format!("{}: {error}", directory.display())),
                }
                continue;
            }
            let Some(policy) = policies.get(&persisted.feed_id).cloned() else {
                continue;
            };
            if policy.expire_after_ns.is_none() && policy.max_retained_bytes.is_none() {
                continue;
            }
            let key = (persisted.range_id, persisted.generation);
            let live = self.stores.read().await.get(&key).cloned();
            let feed_key = feed_keys.get(&persisted.feed_id).cloned();
            let outcome = match live {
                Some(store) => store.apply_retention(&policy, objects.clone(), now).await,
                None => {
                    let objects = objects.clone();
                    let path = directory.clone();
                    tokio::task::spawn_blocking(move || {
                        super::store::expire_range_directory(
                            &path,
                            &mut persisted,
                            &policy,
                            objects.as_deref(),
                            now,
                            feed_key.as_ref(),
                        )
                    })
                    .await
                    .map_err(|error| super::store::ActiveRangeStoreError::Worker(error.to_string()))
                    .and_then(|inner| inner)
                }
            };
            match outcome {
                Ok(expired) => {
                    report.deleted_segments += expired.deleted_segments;
                    report.reclaimed_bytes += expired.reclaimed_bytes;
                    report.skipped.extend(
                        expired
                            .skipped
                            .into_iter()
                            .map(|why| format!("{}: {why}", directory.display())),
                    );
                }
                Err(error) => report
                    .skipped
                    .push(format!("{}: {error}", directory.display())),
            }
        }
        report
    }

    async fn append_gate(&self, range_id: RangeId) -> Arc<Mutex<()>> {
        self.append_gates
            .lock()
            .await
            .entry(range_id)
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    /// The appended watermark watch channel for `range_id`, created
    /// lazily from the store's current appended position so a Node that
    /// restarted mid-history still admits correctly.
    async fn order_watermark(&self, range_id: RangeId) -> watch::Receiver<u64> {
        if let Some(sender) = self.order_watermarks.lock().await.get(&range_id) {
            return sender.subscribe();
        }
        let initial = match self.control.active_range_assignment_by_id(range_id).await {
            Some(assignment) => match self.store_for(&assignment).await {
                Ok(store) => store
                    .snapshot()
                    .await
                    .map(|snapshot| snapshot.progress.appended().value())
                    .unwrap_or(0),
                Err(_) => 0,
            },
            None => 0,
        };
        self.order_watermarks
            .lock()
            .await
            .entry(range_id)
            .or_insert_with(|| watch::channel(initial).0)
            .subscribe()
    }

    /// Advance the appended watermark after a successful append/import,
    /// waking any out-of-order batch waiting on its predecessors.
    async fn note_appended(&self, range_id: RangeId, position: RangePosition) {
        if let Some(sender) = self.order_watermarks.lock().await.get(&range_id) {
            sender.send_modify(|watermark| {
                *watermark = (*watermark).max(position.value());
            });
        }
    }

    async fn reset_order_watermark(&self, range_id: RangeId, position: u64) {
        if let Some(sender) = self.order_watermarks.lock().await.get(&range_id) {
            sender.send_modify(|watermark| {
                *watermark = position;
            });
        }
    }

    /// Ordered admission for replica fan-out: a batch whose first frame
    /// expects a position ahead of the appended watermark waits for its
    /// predecessors up to `REPLICA_ORDER_WAIT`, then proceeds into the
    /// normal path whose PositionGap refusal is unchanged.
    async fn wait_for_appended(&self, range_id: RangeId, expected: RangePosition) {
        let needed = expected.value().saturating_sub(1);
        if needed == 0 {
            return;
        }
        let mut receiver = self.order_watermark(range_id).await;
        if *receiver.borrow() >= needed {
            return;
        }
        let _ = tokio::time::timeout(
            REPLICA_ORDER_WAIT,
            receiver.wait_for(|watermark| *watermark >= needed),
        )
        .await;
    }

    pub async fn freeze_generation(&self, range_id: RangeId, generation: RangeGeneration) {
        let _gate = self.append_gate(range_id).await.lock_owned().await;
        self.frozen_generations
            .write()
            .await
            .insert((range_id, generation));
    }

    pub async fn unfreeze_generation(&self, range_id: RangeId, generation: RangeGeneration) {
        self.frozen_generations
            .write()
            .await
            .remove(&(range_id, generation));
    }

    pub async fn generation_is_frozen(
        &self,
        range_id: RangeId,
        generation: RangeGeneration,
    ) -> bool {
        self.frozen_generations
            .read()
            .await
            .contains(&(range_id, generation))
    }

    /// Owner-side signal: the local frame landed but durable quorum failed.
    pub async fn note_owner_quorum_blocked(&self, range_id: RangeId) {
        self.quorum_blocked_ranges.write().await.insert(range_id);
    }

    /// Clears the quorum-blocked mark after a successful quorum append.
    /// A replica reported a divergent committed occupant for this range:
    /// latch the owner as unhealthy until the epoch moves — the fork can
    /// only resolve through ownership cutover onto the evidence holder.
    pub async fn note_owner_diverged(&self, range_id: RangeId, epoch: OwnershipEpoch) {
        self.diverged_ranges.write().await.insert((range_id, epoch));
    }

    pub async fn note_owner_quorum_restored(&self, range_id: RangeId) {
        self.quorum_blocked_ranges.write().await.remove(&range_id);
    }

    /// The next contiguous Writer sequence on this replica's landed dedup
    /// stream. Owner-only use: the coordinator reads it under the range's
    /// append serialization so the mint cannot interleave with a landing.
    pub async fn next_writer_sequence(
        &self,
        assignment: &ActiveRangeAssignment,
        writer_session_id: Uuid,
        writer_epoch: u64,
    ) -> Result<u64, ReplicaAppendError> {
        let store = self.store_for(assignment).await?;
        store
            .next_writer_sequence(writer_session_id, writer_epoch)
            .await
            .map_err(|error| ReplicaAppendError::storage(error.to_string()))
    }

    pub async fn next_writer_sequences(
        &self,
        assignment: &ActiveRangeAssignment,
        writers: Vec<(Uuid, u64)>,
    ) -> Result<std::collections::BTreeMap<(Uuid, u64), u64>, ReplicaAppendError> {
        let store = self.store_for(assignment).await?;
        store
            .next_writer_sequences(writers)
            .await
            .map_err(|error| ReplicaAppendError::storage(error.to_string()))
    }

    pub async fn next_position(
        &self,
        feed_id: Uuid,
        range_id: RangeId,
    ) -> Result<RangePosition, ReplicaAppendError> {
        let assignment = self
            .control
            .active_range_assignment_by_id(range_id)
            .await
            .ok_or_else(|| {
                ReplicaAppendError::temporary(
                    ReplicaAppendErrorCode::AssignmentNotFound,
                    format!("no committed Active Range assignment exists for Feed {feed_id}"),
                )
            })?;
        let snapshot = self
            .store_for(&assignment)
            .await?
            .snapshot()
            .await
            .map_err(map_store_error)?;
        snapshot
            .progress
            .appended()
            .checked_next()
            .map_err(|error| ReplicaAppendError::storage(error.to_string()))
    }

    pub async fn stage_split_frame(
        &self,
        assignment: &ActiveRangeAssignment,
        position: RangePosition,
        identity: AppendIdentity,
        cursor: String,
        frame: Bytes,
    ) -> Result<super::ActiveRangeAppendResult, ReplicaAppendError> {
        if !assignment.replicas.contains(&self.local_node) {
            return Err(ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::ReceiverNotReplica,
                format!("Node {} is not a staged replica", self.local_node),
            ));
        }
        let result = self
            .store_for(assignment)
            .await?
            .import_split(ActiveRangeAppend {
                generation: assignment.generation,
                ownership_epoch: assignment.ownership_epoch,
                expected_position: Some(position),
                identity,
                cursor,
                frame,
                pending_effect: None,
            })
            .await
            .map_err(map_store_error)?;
        self.note_appended(assignment.range_id, result.position)
            .await;
        Ok(result)
    }

    /// Staged-import an ordered batch of frames in one call. Split/merge
    /// staging copies the full committed prefix per replica, so per-frame
    /// durability round-trips turn large histories into an unbounded
    /// single-request stall: batching pays one flush per call and each frame
    /// still dedups on position/identity/digest, so a retried call resumes
    /// instead of restaging.
    pub async fn stage_split_frames(
        &self,
        assignment: &ActiveRangeAssignment,
        frames: Vec<(RangePosition, AppendIdentity, String, Bytes)>,
    ) -> Result<Vec<super::ActiveRangeAppendResult>, ReplicaAppendError> {
        if !assignment.replicas.contains(&self.local_node) {
            return Err(ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::ReceiverNotReplica,
                format!("Node {} is not a staged replica", self.local_node),
            ));
        }
        let results = self
            .store_for(assignment)
            .await?
            .import_split_batch(
                frames
                    .into_iter()
                    .map(|(position, identity, cursor, frame)| ActiveRangeAppend {
                        generation: assignment.generation,
                        ownership_epoch: assignment.ownership_epoch,
                        expected_position: Some(position),
                        identity,
                        cursor,
                        frame,
                        pending_effect: None,
                    })
                    .collect(),
            )
            .await
            .map_err(map_store_error)?;
        if let Some(appended) = results.iter().map(|result| result.position).max() {
            self.note_appended(assignment.range_id, appended).await;
        }
        Ok(results)
    }

    pub async fn read_staged_committed(
        &self,
        assignment: &ActiveRangeAssignment,
        after: Option<RangePosition>,
        limit: usize,
    ) -> Result<Vec<super::StoredRangeFrame>, ReplicaAppendError> {
        self.store_for(assignment)
            .await?
            .read_committed(after, limit)
            .await
            .map_err(map_store_error)
    }

    pub async fn commit_staged_split(
        &self,
        assignment: &ActiveRangeAssignment,
        position: CommitPosition,
    ) -> Result<(), ReplicaAppendError> {
        let committed = self
            .store_for(assignment)
            .await?
            .commit(assignment.generation, assignment.ownership_epoch, position)
            .await
            .map_err(map_store_error);
        if committed.is_ok() {
            // Staged commits advance committed history without the append
            // path's commit RPC — the deterministic Index apply still rides
            // this boundary so children cover their inherited prefix.
            self.kick_index_apply(assignment.feed_id);
        }
        committed
    }

    pub async fn truncate_uncommitted_for_assignment(
        &self,
        assignment: &ActiveRangeAssignment,
    ) -> Result<u64, ReplicaAppendError> {
        let store = self.store_for(assignment).await?;
        let dropped = store
            .truncate_uncommitted(assignment.generation, assignment.ownership_epoch)
            .await
            .map_err(map_store_error)?;
        if let Ok(snapshot) = store.snapshot().await {
            self.reset_order_watermark(assignment.range_id, snapshot.progress.appended().value())
                .await;
        }
        Ok(dropped)
    }

    pub async fn recovery_status_for_assignment(
        &self,
        assignment: &ActiveRangeAssignment,
    ) -> Result<super::ReplicaRecoveryStatus, ReplicaAppendError> {
        let store = self.store_for(assignment).await?;
        let snapshot = store.snapshot().await.map_err(map_store_error)?;
        let diverged = assignment.owner == self.local_node
            && self
                .diverged_ranges
                .read()
                .await
                .contains(&(assignment.range_id, assignment.ownership_epoch));
        Ok(super::ReplicaRecoveryStatus {
            node: self.local_node.clone(),
            healthy: !store.persistence_failure() && !diverged,
            diverged,
            appended: snapshot.progress.appended(),
            committed: snapshot.progress.commit_position(),
        })
    }

    /// The pending marker currently holding a range's uncommitted tail.
    pub async fn pending_effect(
        &self,
        assignment: &ActiveRangeAssignment,
    ) -> Result<Option<super::store::PendingEffect>, ReplicaAppendError> {
        let store = self.store_for(assignment).await?;
        store.pending_effect().await.map_err(map_store_error)
    }

    /// Discard one effect's pending tail on this replica. Fencing matches
    /// the commit path: assignment, generation, epoch, and member checks
    /// all run before the store truncates anything.
    pub async fn discard_pending(
        &self,
        request: ReplicaDiscardPendingRequest,
    ) -> Result<ReplicaDiscardPendingResponse, ReplicaAppendError> {
        let assignment = self
            .control
            .active_range_assignment_by_id(request.range_id)
            .await
            .filter(|assignment| assignment.feed_id == request.feed_id)
            .ok_or_else(|| {
                ReplicaAppendError::temporary(
                    ReplicaAppendErrorCode::AssignmentNotFound,
                    format!(
                        "no committed Active Range assignment exists for Feed {}",
                        request.feed_id
                    ),
                )
            })?;
        assignment
            .validate_request(
                request.generation,
                request.ownership_epoch,
                &request.append_owner,
            )
            .map_err(map_assignment_error)?;
        if !assignment.replicas.contains(&self.local_node) {
            return Err(ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::ReceiverNotReplica,
                format!("Node {} is not a current replica", self.local_node),
            ));
        }
        let store = self.store_for(&assignment).await?;
        match store
            .discard_pending_effect(
                assignment.generation,
                assignment.ownership_epoch,
                super::store::PendingEffectRef {
                    effect_id: request.effect_id,
                    subscription_id: request.subscription_id,
                },
            )
            .await
            .map_err(map_store_error)?
        {
            super::store::PendingDiscardOutcome::NotPending => Ok(ReplicaDiscardPendingResponse {
                outcome: Some(ReplicaDiscardOutcome::NotPending),
                occupant: None,
                error: None,
            }),
            super::store::PendingDiscardOutcome::Occupied(marker) => {
                Ok(ReplicaDiscardPendingResponse {
                    outcome: Some(ReplicaDiscardOutcome::Occupied),
                    occupant: Some(marker),
                    error: None,
                })
            }
            super::store::PendingDiscardOutcome::Discarded { dropped_frames } => {
                if let Ok(snapshot) = store.snapshot().await {
                    self.reset_order_watermark(
                        assignment.range_id,
                        snapshot.progress.appended().value(),
                    )
                    .await;
                }
                Ok(ReplicaDiscardPendingResponse {
                    outcome: Some(ReplicaDiscardOutcome::Discarded { dropped_frames }),
                    occupant: None,
                    error: None,
                })
            }
        }
    }

    pub async fn recovery_status(
        &self,
        feed_id: Uuid,
    ) -> Result<super::ReplicaRecoveryStatus, ReplicaAppendError> {
        let assignment = self
            .control
            .active_range_assignment(feed_id)
            .await
            .ok_or_else(|| {
                ReplicaAppendError::temporary(
                    ReplicaAppendErrorCode::AssignmentNotFound,
                    format!("no committed Active Range assignment exists for Feed {feed_id}"),
                )
            })?;
        let store = self.store_for(&assignment).await?;
        let snapshot = store.snapshot().await.map_err(map_store_error)?;
        // A stale quorum mark left on a replica that stopped owning the range
        // must not degrade it: the flag only counts while this Node is owner.
        let quorum_blocked = assignment.owner == self.local_node
            && self
                .quorum_blocked_ranges
                .read()
                .await
                .contains(&assignment.range_id);
        let diverged = assignment.owner == self.local_node
            && self
                .diverged_ranges
                .read()
                .await
                .contains(&(assignment.range_id, assignment.ownership_epoch));
        Ok(super::ReplicaRecoveryStatus {
            node: self.local_node.clone(),
            healthy: !store.persistence_failure() && !quorum_blocked && !diverged,
            diverged,
            appended: snapshot.progress.appended(),
            committed: snapshot.progress.commit_position(),
        })
    }

    pub async fn reconcile_recovery(
        &self,
        feed_id: Uuid,
        committed_prefix: CommitPosition,
        authoritative: bool,
    ) -> Result<u64, ReplicaAppendError> {
        let assignment = self
            .control
            .active_range_assignment(feed_id)
            .await
            .ok_or_else(|| {
                ReplicaAppendError::temporary(
                    ReplicaAppendErrorCode::AssignmentNotFound,
                    format!("no committed Active Range assignment exists for Feed {feed_id}"),
                )
            })?;
        self.reconcile_recovery_for_assignment(&assignment, committed_prefix, authoritative)
            .await
    }

    pub async fn reconcile_recovery_for_assignment(
        &self,
        assignment: &ActiveRangeAssignment,
        committed_prefix: CommitPosition,
        authoritative: bool,
    ) -> Result<u64, ReplicaAppendError> {
        if !assignment.replicas.contains(&self.local_node) {
            return Err(ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::ReceiverNotReplica,
                format!(
                    "Node {} is not a replica for Active Range {}",
                    self.local_node, assignment.range_id
                ),
            ));
        }
        let store = self.store_for(assignment).await?;
        let snapshot = store.snapshot().await.map_err(map_store_error)?;
        // A replica behind the verified prefix cannot commit frames it does
        // not hold: promote the prefix it has and let committed repair
        // import the remainder instead of failing the recovery attempt.
        let promotable = CommitPosition::new(
            committed_prefix
                .value()
                .min(snapshot.progress.appended().value()),
        );
        // Only the evidence-holding new owner may commit its local frames
        // forward: any other replica's pending tail could hold divergent
        // bytes pushed by a superseded owner, and committing them would
        // forge committed divergence. Non-authoritative replicas truncate
        // the tail and converge through verified committed import.
        if authoritative && snapshot.progress.commit_position() < promotable {
            store
                .commit(
                    assignment.generation,
                    assignment.ownership_epoch,
                    promotable,
                )
                .await
                .map_err(map_store_error)?;
        }
        let dropped = store
            .truncate_uncommitted(assignment.generation, assignment.ownership_epoch)
            .await
            .map_err(map_store_error)?;
        if let Ok(after) = store.snapshot().await {
            self.reset_order_watermark(assignment.range_id, after.progress.appended().value())
                .await;
        }
        Ok(dropped)
    }

    pub async fn export_assignment_committed(
        &self,
        assignment: &ActiveRangeAssignment,
        after: Option<RangePosition>,
        limit: usize,
    ) -> Result<Vec<super::StoredRangeFrame>, ReplicaAppendError> {
        self.store_for(assignment)
            .await?
            .read_committed(after, limit)
            .await
            .map_err(map_store_error)
    }

    /// Frames through the appended tip, including uncommitted positions.
    /// The Append Owner replays these to replicas that report a position
    /// gap so a missed frame does not wedge the replica permanently.
    pub async fn read_assignment_uncommitted(
        &self,
        assignment: &ActiveRangeAssignment,
        after: Option<RangePosition>,
        limit: usize,
    ) -> Result<Vec<super::StoredRangeFrame>, ReplicaAppendError> {
        self.store_for(assignment)
            .await?
            .read_uncommitted(after, limit)
            .await
            .map_err(map_store_error)
    }

    pub async fn read_assignment_committed_bounded(
        &self,
        assignment: &ActiveRangeAssignment,
        after: Option<RangePosition>,
        limit: usize,
        max_bytes: usize,
    ) -> Result<Vec<super::StoredRangeFrame>, ReplicaAppendError> {
        self.store_for(assignment)
            .await?
            .read_committed_bounded(after, limit, max_bytes)
            .await
            .map_err(map_store_error)
    }

    pub async fn export_committed(
        &self,
        feed_id: Uuid,
        after: Option<RangePosition>,
        limit: usize,
    ) -> Result<Vec<super::StoredRangeFrame>, ReplicaAppendError> {
        let assignment = self
            .control
            .active_range_assignment(feed_id)
            .await
            .ok_or_else(|| {
                ReplicaAppendError::temporary(
                    ReplicaAppendErrorCode::AssignmentNotFound,
                    format!("no committed Active Range assignment exists for Feed {feed_id}"),
                )
            })?;
        self.store_for(&assignment)
            .await?
            .read_committed(after, limit)
            .await
            .map_err(map_store_error)
    }

    pub async fn quarantine_for_repair(
        &self,
        feed_id: Uuid,
    ) -> Result<Option<PathBuf>, ReplicaAppendError> {
        let assignment = self
            .control
            .active_range_assignment(feed_id)
            .await
            .ok_or_else(|| {
                ReplicaAppendError::temporary(
                    ReplicaAppendErrorCode::AssignmentNotFound,
                    format!("no committed Active Range assignment exists for Feed {feed_id}"),
                )
            })?;
        self.quarantine_assignment_for_repair(&assignment).await
    }

    pub async fn quarantine_assignment_for_repair(
        &self,
        assignment: &ActiveRangeAssignment,
    ) -> Result<Option<PathBuf>, ReplicaAppendError> {
        self.stores
            .write()
            .await
            .retain(|(range_id, _), _| range_id != &assignment.range_id);
        self.reset_order_watermark(assignment.range_id, 0).await;
        let directory = self
            .root
            .join(assignment.feed_id.to_string())
            .join(assignment.range_id.to_string())
            .join(format!("generation-{}", assignment.generation.value()));
        if !directory.exists() {
            return Ok(None);
        }
        let quarantine = directory.with_extension(format!("corrupt-{}", Uuid::new_v4()));
        tokio::task::spawn_blocking({
            let directory = directory.clone();
            let quarantine = quarantine.clone();
            move || std::fs::rename(directory, &quarantine)
        })
        .await
        .map_err(|error| ReplicaAppendError::storage(error.to_string()))?
        .map_err(|error| ReplicaAppendError::storage(error.to_string()))?;
        Ok(Some(quarantine))
    }

    pub async fn read_committed(
        &self,
        feed_id: Uuid,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<super::StoredRangeFrame>, ReplicaAppendError> {
        let assignments = self
            .control
            .active_range_assignments_for_feed(feed_id)
            .await;
        if assignments.is_empty() {
            return Err(ReplicaAppendError::temporary(
                ReplicaAppendErrorCode::AssignmentNotFound,
                format!("no committed Active Range assignments exist for Feed {feed_id}"),
            ));
        }
        require_all_assignments_locally(&assignments, &self.local_node)?;
        let mut merged = Vec::new();
        for assignment in &assignments {
            merged.extend(
                self.store_for(assignment)
                    .await?
                    .read_committed(None, 10_000)
                    .await
                    .map_err(map_store_error)?,
            );
        }
        merged.sort_by_key(|item| {
            decode_record(&item.frame)
                .map(|record| (record.ingest_time_ns, record.message_id))
                .unwrap_or((i64::MAX, Uuid::nil()))
        });
        let start = match after {
            Some(cursor) => merged
                .iter()
                .position(|item| item.cursor == cursor)
                .map(|index| index + 1)
                .ok_or_else(|| {
                    ReplicaAppendError::rejected(
                        ReplicaAppendErrorCode::PositionConflict,
                        "Cursor is unknown, uncommitted, or belongs to another Feed",
                    )
                })?,
            None => 0,
        };
        Ok(merged.into_iter().skip(start).take(limit).collect())
    }

    pub async fn read_owned_range_page(
        &self,
        assignment: &ActiveRangeAssignment,
        after: Option<RangePosition>,
        expected_commit: Option<CommitPosition>,
        page_limit: usize,
    ) -> Result<(CommitPosition, Vec<super::StoredRangeFrame>), ReplicaAppendError> {
        self.read_range_page_inner(assignment, after, expected_commit, page_limit, true)
            .await
    }

    /// Committed page served by any current replica member (Append Owner or
    /// follower). The caller must corroborate the returned committed
    /// boundary against another replica (same evidence contract as owner
    /// reads) before trusting it; a follower can legitimately lag the
    /// owner's committed watermark, so callers treat the boundary as the
    /// readable committed prefix rather than the newest committed tip.
    pub async fn read_replica_range_page(
        &self,
        assignment: &ActiveRangeAssignment,
        after: Option<RangePosition>,
        expected_commit: Option<CommitPosition>,
        page_limit: usize,
    ) -> Result<(CommitPosition, Vec<super::StoredRangeFrame>), ReplicaAppendError> {
        self.read_range_page_inner(assignment, after, expected_commit, page_limit, false)
            .await
    }

    async fn read_range_page_inner(
        &self,
        assignment: &ActiveRangeAssignment,
        after: Option<RangePosition>,
        expected_commit: Option<CommitPosition>,
        page_limit: usize,
        require_owner: bool,
    ) -> Result<(CommitPosition, Vec<super::StoredRangeFrame>), ReplicaAppendError> {
        let member = if require_owner {
            self.local_node == assignment.owner
        } else {
            assignment.replicas.contains(&self.local_node)
        };
        if !member
            || self
                .control
                .active_range_assignment_by_id(assignment.range_id)
                .await
                != Some(assignment.clone())
        {
            return Err(ReplicaAppendError::temporary(
                ReplicaAppendErrorCode::NotCurrentOwner,
                "range read requires the current committed Append Owner assignment",
            ));
        }
        let store = self.store_for(assignment).await?;
        let committed = store
            .snapshot()
            .await
            .map_err(map_store_error)?
            .progress
            .commit_position();
        if expected_commit.is_some_and(|expected| expected > committed) {
            return Err(ReplicaAppendError::temporary(
                ReplicaAppendErrorCode::StorageFailure,
                "previously committed history is unavailable on the current owner",
            ));
        }
        let boundary = expected_commit.unwrap_or(committed);
        let frames = store
            .read_committed_bounded(
                after,
                page_limit.clamp(1, MAX_LOGICAL_READ_FRAMES),
                MAX_COMMITTED_READ_BYTES,
            )
            .await
            .map_err(map_store_error)?
            .into_iter()
            .filter(|frame| frame.position.value() <= boundary.value())
            .collect();
        if self
            .control
            .active_range_assignment_by_id(assignment.range_id)
            .await
            != Some(assignment.clone())
        {
            return Err(ReplicaAppendError::temporary(
                ReplicaAppendErrorCode::NotCurrentOwner,
                "range placement changed during the committed read; retry safely",
            ));
        }
        Ok((boundary, frames))
    }

    pub async fn read_owned_range_cursor_page(
        &self,
        assignment: &ActiveRangeAssignment,
        spec: RangeReadSpec<'_>,
        expected_commit: Option<CommitPosition>,
        page_limit: usize,
    ) -> Result<
        (
            CommitPosition,
            Option<RangePosition>,
            Option<super::store::IngestBoundary>,
            Vec<super::StoredRangeFrame>,
        ),
        ReplicaAppendError,
    > {
        self.read_range_cursor_page_inner(assignment, spec, expected_commit, page_limit, true)
            .await
    }

    /// Cursor/tail/ingest/point committed reads served by any current
    /// replica member; see `read_replica_range_page` for the corroboration
    /// contract the caller must uphold.
    pub async fn read_replica_range_cursor_page(
        &self,
        assignment: &ActiveRangeAssignment,
        spec: RangeReadSpec<'_>,
        expected_commit: Option<CommitPosition>,
        page_limit: usize,
    ) -> Result<
        (
            CommitPosition,
            Option<RangePosition>,
            Option<super::store::IngestBoundary>,
            Vec<super::StoredRangeFrame>,
        ),
        ReplicaAppendError,
    > {
        self.read_range_cursor_page_inner(assignment, spec, expected_commit, page_limit, false)
            .await
    }

    async fn read_range_cursor_page_inner(
        &self,
        assignment: &ActiveRangeAssignment,
        spec: RangeReadSpec<'_>,
        expected_commit: Option<CommitPosition>,
        page_limit: usize,
        require_owner: bool,
    ) -> Result<
        (
            CommitPosition,
            Option<RangePosition>,
            Option<super::store::IngestBoundary>,
            Vec<super::StoredRangeFrame>,
        ),
        ReplicaAppendError,
    > {
        let member = if require_owner {
            self.local_node == assignment.owner
        } else {
            assignment.replicas.contains(&self.local_node)
        };
        if !member
            || self
                .control
                .active_range_assignment_by_id(assignment.range_id)
                .await
                != Some(assignment.clone())
        {
            return Err(ReplicaAppendError::temporary(
                ReplicaAppendErrorCode::NotCurrentOwner,
                "single-range read requires the current committed Append Owner assignment",
            ));
        }
        if [
            spec.cursor.is_some(),
            spec.after.is_some(),
            spec.tail_count.is_some(),
            spec.ingest_threshold.is_some(),
            spec.cursors.is_some(),
        ]
        .iter()
        .filter(|set| **set)
        .count()
            > 1
        {
            return Err(ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::InvalidFrame,
                "Cursor, physical continuation, tail, ingest-threshold, and point-read starts cannot be combined",
            ));
        }
        if spec.cursors.as_ref().is_some_and(|cursors| {
            cursors.is_empty()
                || cursors.len() > 64
                || cursors.iter().any(|c| c.is_empty() || c.len() > 256)
        }) {
            return Err(ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::InvalidFrame,
                "point-reads require 1-64 bounded Cursors",
            ));
        }
        let store = self.store_for(assignment).await?;
        let committed = store
            .snapshot()
            .await
            .map_err(map_store_error)?
            .progress
            .commit_position();
        if expected_commit.is_some_and(|expected| expected > committed) {
            return Err(ReplicaAppendError::temporary(
                ReplicaAppendErrorCode::StorageFailure,
                "previously committed history is unavailable on the current owner",
            ));
        }
        let boundary = expected_commit.unwrap_or(committed);
        let mut ingest_boundary = None;
        let start = if let Some(cursor) = spec.cursor {
            Some(
                store
                    .committed_position_for_cursor(cursor)
                    .await
                    .map_err(map_store_error)?
                    .filter(|position| position.value() <= boundary.value())
                    .ok_or_else(|| {
                        ReplicaAppendError::rejected(
                            ReplicaAppendErrorCode::PositionConflict,
                            "Cursor is unknown, uncommitted, or belongs to another Feed",
                        )
                    })?,
            )
        } else if let Some(count) = spec.tail_count {
            Some(RangePosition::new(
                boundary.value().saturating_sub(count as u64),
            ))
        } else if let Some(threshold) = spec.ingest_threshold {
            let resolved = store
                .committed_ingest_boundary(threshold, boundary)
                .await
                .map_err(map_store_error)?;
            let position = match &resolved {
                super::store::IngestBoundary::Ordered { position, .. } => *position,
                super::store::IngestBoundary::Unordered => None,
            };
            ingest_boundary = Some(resolved);
            position
        } else {
            spec.after
        };
        // An ingest probe resolves its boundary in the index and serves no
        // frames; `cursors` point-reads resolve each Cursor to its frame;
        // other modes stream the bounded page after `start`.
        let frames = if spec.ingest_threshold.is_some() {
            Vec::new()
        } else if let Some(cursors) = spec.cursors {
            let mut frames = Vec::with_capacity(cursors.len());
            for cursor in cursors {
                let position = store
                    .committed_position_for_cursor(cursor)
                    .await
                    .map_err(map_store_error)?
                    .filter(|position| position.value() <= boundary.value())
                    .ok_or_else(|| {
                        ReplicaAppendError::rejected(
                            ReplicaAppendErrorCode::PositionConflict,
                            "Cursor is unknown, uncommitted, or belongs to another Feed",
                        )
                    })?;
                let frame = store
                    .read_committed_bounded(
                        Some(RangePosition::new(position.value().saturating_sub(1))),
                        1,
                        MAX_COMMITTED_READ_BYTES,
                    )
                    .await
                    .map_err(map_store_error)?
                    .into_iter()
                    .next()
                    .filter(|frame| frame.position == position)
                    .ok_or_else(|| {
                        ReplicaAppendError::rejected(
                            ReplicaAppendErrorCode::PositionConflict,
                            "Cursor resolved to a committed position whose frame is unavailable",
                        )
                    })?;
                frames.push(frame);
            }
            frames
        } else {
            store
                .read_committed_bounded(
                    start,
                    page_limit.clamp(1, MAX_LOGICAL_READ_FRAMES),
                    MAX_COMMITTED_READ_BYTES,
                )
                .await
                .map_err(map_store_error)?
                .into_iter()
                .filter(|frame| frame.position.value() <= boundary.value())
                .collect()
        };
        if self
            .control
            .active_range_assignment_by_id(assignment.range_id)
            .await
            != Some(assignment.clone())
        {
            return Err(ReplicaAppendError::temporary(
                ReplicaAppendErrorCode::NotCurrentOwner,
                "range placement changed during the committed read; retry safely",
            ));
        }
        Ok((boundary, start, ingest_boundary, frames))
    }

    pub async fn read_replica_evidence(
        &self,
        assignment: &ActiveRangeAssignment,
        position: CommitPosition,
    ) -> Result<ReadReplicaEvidence, ReplicaAppendError> {
        if !assignment.replicas.contains(&self.local_node)
            || self
                .control
                .active_range_assignment_by_id(assignment.range_id)
                .await
                != Some(assignment.clone())
        {
            return Err(ReplicaAppendError::temporary(
                ReplicaAppendErrorCode::ReceiverNotReplica,
                "replica no longer hosts the current committed range assignment",
            ));
        }
        let store = self.store_for(assignment).await?;
        let committed = store
            .snapshot()
            .await
            .map_err(map_store_error)?
            .progress
            .commit_position();
        let digest = if position.value() > 0 && committed >= position {
            Some(
                store
                    .frame_digest(RangePosition::new(position.value()))
                    .await
                    .map_err(map_store_error)?
                    .ok_or_else(|| {
                        ReplicaAppendError::storage("committed frame digest is unavailable")
                    })?,
            )
        } else {
            None
        };
        if self
            .control
            .active_range_assignment_by_id(assignment.range_id)
            .await
            != Some(assignment.clone())
        {
            return Err(ReplicaAppendError::temporary(
                ReplicaAppendErrorCode::NotCurrentOwner,
                "range placement changed during read evidence collection; retry safely",
            ));
        }
        Ok(ReadReplicaEvidence {
            node: self.local_node.clone(),
            committed,
            digest,
        })
    }

    pub async fn append(
        &self,
        request: ReplicaAppendRequest,
    ) -> Result<ReplicaAppendAccepted, ReplicaAppendError> {
        self.append_inner(request, false, true).await
    }

    pub async fn append_owner_local(
        &self,
        request: ReplicaAppendRequest,
    ) -> Result<ReplicaAppendAccepted, ReplicaAppendError> {
        self.append_inner(request, false, false).await
    }

    /// Replay one owner-authoritative frame under the same replica fencing
    /// as `append`, but without live-Writer sequence ordering: replica
    /// fan-out, gap re-drives, and repair/catch-up all install positions from
    /// the owner's log, whose Writer sequences can sit below the local dedup
    /// high-water when dedup-consumed retries advanced the stream watermark
    /// without landing frames. Position, digest, Cursor, and pending-effect
    /// integrity checks still apply; a conflicting occupant still fails
    /// closed.
    pub async fn import_committed(
        &self,
        request: ReplicaAppendRequest,
    ) -> Result<ReplicaAppendAccepted, ReplicaAppendError> {
        self.append_inner(request, true, true).await
    }

    async fn append_inner(
        &self,
        request: ReplicaAppendRequest,
        import: bool,
        enforce_expected_position: bool,
    ) -> Result<ReplicaAppendAccepted, ReplicaAppendError> {
        let _gate = self.append_gate(request.range_id).await.lock_owned().await;
        if self
            .generation_is_frozen(request.range_id, request.generation)
            .await
        {
            return Err(ReplicaAppendError::temporary(
                ReplicaAppendErrorCode::RangeFrozen,
                "Active Range generation is frozen for split cutover; retry safely",
            ));
        }
        if request.frame.len() > MAX_FRAME_BYTES {
            return Err(ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::FrameTooLarge,
                format!(
                    "encoded replica frame exceeds the {} byte limit",
                    MAX_REPLICA_FRAME_BASE64_BYTES
                ),
            ));
        }
        let frame = request.frame.clone();
        if frame.len() > MAX_FRAME_BYTES {
            return Err(ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::FrameTooLarge,
                format!("decoded replica frame exceeds the {MAX_FRAME_BYTES} byte limit"),
            ));
        }
        let assignment = match self
            .control
            .active_range_assignment_by_id(request.range_id)
            .await
        {
            Some(assignment) if assignment.feed_id == request.feed_id => assignment,
            Some(_) => {
                return Err(ReplicaAppendError::temporary(
                    ReplicaAppendErrorCode::AssignmentNotFound,
                    format!(
                        "no committed Active Range assignment exists for Feed {}",
                        request.feed_id
                    ),
                ))
            }
            None => self
                .control
                .active_range_assignment(request.feed_id)
                .await
                .ok_or_else(|| {
                    ReplicaAppendError::temporary(
                        ReplicaAppendErrorCode::AssignmentNotFound,
                        format!(
                            "no committed Active Range assignment exists for Feed {}",
                            request.feed_id
                        ),
                    )
                })?,
        };
        self.validate_assignment(&assignment, &request)?;
        let store = self.store_for(&assignment).await?;
        let append = ActiveRangeAppend {
            generation: request.generation,
            ownership_epoch: request.ownership_epoch,
            expected_position: enforce_expected_position.then_some(request.expected_position),
            identity: request.identity,
            cursor: request.cursor,
            frame,
            pending_effect: request.pending_effect,
        };
        let result = if import {
            store.import_split(append).await
        } else {
            store.append(append).await
        }
        .map_err(map_store_error)?;
        self.note_appended(request.range_id, result.position).await;
        Ok(ReplicaAppendAccepted {
            position: result.position,
            message_id: result.message_id,
            cursor: result.cursor,
            frame_digest: result.frame_digest,
            deduplicated: result.deduplicated,
            committed: result.committed,
            durable: true,
        })
    }

    /// Replica fan-out for one ordered contiguous batch under the same
    /// fencing as `import_committed`: one gate acquisition, one
    /// assignment validation, one file flush + persisted-state write for
    /// the whole run instead of one per frame. Per-frame position,
    /// digest, Cursor, and dedup checks are unchanged — a mid-batch
    /// refusal flushes the staged prefix so the retry resumes from
    /// deduped positions exactly like a retried single append.
    /// Owner-live batch: the same per-frame Writer-sequence, dedup,
    /// position, digest, and pending-effect fences as `append`, with the
    /// gate, store lock, file sync, and persisted-state write paid once
    /// for the whole run.
    pub async fn append_batch(
        &self,
        request: ReplicaBatchAppendRequest,
    ) -> Result<Vec<ReplicaAppendAccepted>, ReplicaAppendError> {
        self.append_batch_inner(request, false).await
    }

    /// Replica fan-out batch under `import_committed` fencing — the
    /// owner-authoritative replay, so live Writer ordering does not apply.
    pub async fn import_committed_batch(
        &self,
        request: ReplicaBatchAppendRequest,
    ) -> Result<Vec<ReplicaAppendAccepted>, ReplicaAppendError> {
        self.append_batch_inner(request, true).await
    }

    async fn append_batch_inner(
        &self,
        request: ReplicaBatchAppendRequest,
        import: bool,
    ) -> Result<Vec<ReplicaAppendAccepted>, ReplicaAppendError> {
        if request.frames.is_empty() || request.frames.len() > MAX_REPLICA_BATCH_FRAMES {
            return Err(ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::InvalidFrame,
                format!("replica batch must carry 1..={MAX_REPLICA_BATCH_FRAMES} frames"),
            ));
        }
        let wire_bytes: usize = request.frames.iter().map(|f| f.frame.len()).sum();
        if wire_bytes > MAX_REPLICA_BATCH_BASE64_BYTES {
            return Err(ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::FrameTooLarge,
                format!(
                    "replica batch exceeds the {} byte limit",
                    MAX_REPLICA_BATCH_BASE64_BYTES
                ),
            ));
        }
        let mut appends = Vec::with_capacity(request.frames.len());
        for (index, frame_request) in request.frames.iter().enumerate() {
            if frame_request.frame.len() > MAX_FRAME_BYTES {
                return Err(ReplicaAppendError::rejected(
                    ReplicaAppendErrorCode::FrameTooLarge,
                    format!("batch frame {index} exceeds the single-frame byte limit"),
                ));
            }
            let frame = frame_request.frame.clone();
            if frame.len() > MAX_FRAME_BYTES {
                return Err(ReplicaAppendError::rejected(
                    ReplicaAppendErrorCode::FrameTooLarge,
                    format!("batch frame {index} exceeds the {MAX_FRAME_BYTES} byte limit"),
                ));
            }
            appends.push(ActiveRangeAppend {
                generation: request.generation,
                ownership_epoch: request.ownership_epoch,
                expected_position: frame_request.expected_position,
                identity: frame_request.identity.clone(),
                cursor: frame_request.cursor.clone(),
                frame,
                pending_effect: frame_request.pending_effect,
            });
        }
        self.append_frames_inner(
            request.feed_id,
            request.range_id,
            request.generation,
            request.ownership_epoch,
            &request.append_owner,
            appends,
            request.commit_at,
            import,
        )
        .await
    }

    /// Binary-wire batch append: the frame payloads arrive already
    /// decoded, so the hot replication leg skips the ~1MB JSON document
    /// and base64 pass the JSON path pays per round.
    pub async fn append_batch_decoded(
        &self,
        header: ReplicaBatchAppendHeader,
        frames: Vec<Vec<u8>>,
    ) -> Result<Vec<ReplicaAppendAccepted>, ReplicaAppendError> {
        if header.frames.is_empty() || header.frames.len() > MAX_REPLICA_BATCH_FRAMES {
            return Err(ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::InvalidFrame,
                format!("replica batch must carry 1..={MAX_REPLICA_BATCH_FRAMES} frames"),
            ));
        }
        if header.frames.len() != frames.len() {
            return Err(ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::InvalidFrame,
                "binary batch header/frame count mismatch",
            ));
        }
        let wire_bytes: usize = frames.iter().map(Vec::len).sum();
        if wire_bytes > MAX_REPLICA_BATCH_BASE64_BYTES {
            return Err(ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::FrameTooLarge,
                format!(
                    "replica batch exceeds the {} byte limit",
                    MAX_REPLICA_BATCH_BASE64_BYTES
                ),
            ));
        }
        let mut appends = Vec::with_capacity(frames.len());
        for (index, (meta, frame)) in header.frames.iter().zip(frames).enumerate() {
            if frame.len() > MAX_FRAME_BYTES {
                return Err(ReplicaAppendError::rejected(
                    ReplicaAppendErrorCode::FrameTooLarge,
                    format!("batch frame {index} exceeds the {MAX_FRAME_BYTES} byte limit"),
                ));
            }
            appends.push(ActiveRangeAppend {
                generation: header.generation,
                ownership_epoch: header.ownership_epoch,
                expected_position: meta.expected_position,
                identity: meta.identity.clone(),
                cursor: meta.cursor.clone(),
                frame: frame.into(),
                pending_effect: meta.pending_effect,
            });
        }
        self.append_frames_inner(
            header.feed_id,
            header.range_id,
            header.generation,
            header.ownership_epoch,
            &header.append_owner,
            appends,
            header.commit_at,
            true,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn append_frames_inner(
        &self,
        feed_id: Uuid,
        range_id: RangeId,
        generation: RangeGeneration,
        ownership_epoch: OwnershipEpoch,
        append_owner: &StorageNodeId,
        appends: Vec<ActiveRangeAppend>,
        commit_at: Option<ReplicaBatchCommit>,
        import: bool,
    ) -> Result<Vec<ReplicaAppendAccepted>, ReplicaAppendError> {
        let diag_t = std::time::Instant::now();
        // Ordered admission: windowed owner sends arrive concurrently,
        // so a replica batch may reach this Node before the batch
        // carrying its predecessor positions. Wait briefly for the
        // appended watermark rather than refusing a PositionGap the
        // owner would have to repair. The owner-live path (import ==
        // false) never waits — single appends keep strict fencing.
        // Precompute frame headers and BLAKE3 digests outside the follower's
        // `wait_for_appended` and `append_gate` so pipelined follower batches
        // overlap CPU hashing with the preceding batch's disk write.
        let (appends, precomputed) = if import && commit_at.is_some() {
            tokio::task::spawn_blocking(move || {
                let meta =
                    super::store::precompute_frame_meta(&appends).map_err(map_store_error)?;
                Ok::<_, ReplicaAppendError>((appends, Some(meta)))
            })
            .await
            .map_err(|error| ReplicaAppendError::storage(error.to_string()))??
        } else {
            (appends, None)
        };
        if import {
            let mut prev: Option<u64> = None;
            for append in &appends {
                if let Some(expected) = append.expected_position {
                    if prev.is_none_or(|p| expected.value() != p.wrapping_add(1)) {
                        self.wait_for_appended(range_id, expected).await;
                    }
                    prev = Some(expected.value());
                }
            }
        }
        let _gate = self.append_gate(range_id).await.lock_owned().await;
        let gate_ms = diag_t.elapsed();
        if self.generation_is_frozen(range_id, generation).await {
            return Err(ReplicaAppendError::temporary(
                ReplicaAppendErrorCode::RangeFrozen,
                "Active Range generation is frozen for split cutover; retry safely",
            ));
        }
        let lookup_t = std::time::Instant::now();
        let assignment = match self.control.active_range_assignment_by_id(range_id).await {
            Some(assignment) if assignment.feed_id == feed_id => assignment,
            _ => {
                return Err(ReplicaAppendError::temporary(
                    ReplicaAppendErrorCode::AssignmentNotFound,
                    format!(
                        "no committed Active Range assignment exists for Feed {}",
                        feed_id
                    ),
                ))
            }
        };
        self.validate_assignment_fields(
            &assignment,
            range_id,
            generation,
            ownership_epoch,
            append_owner,
        )?;
        let store = self.store_for(&assignment).await?;
        let lookup_ms = lookup_t.elapsed();
        let appends_len = appends.len();
        let store_t = std::time::Instant::now();
        let commit = commit_at.map(|hint| super::store::BatchCommit {
            generation,
            ownership_epoch,
            position: hint.position,
            frame_digest: hint.frame_digest,
        });
        let results = match (import, commit) {
            (true, Some(commit)) => match precomputed {
                Some(meta) => {
                    store
                        .import_commit_batch_precomputed(appends, meta, commit)
                        .await
                }
                None => store.import_commit_batch(appends, commit).await,
            },
            (false, Some(commit)) => store.append_commit_batch(appends, commit).await,
            (true, None) => store.import_split_batch(appends).await,
            (false, None) => store.append_batch(appends).await,
        }
        .map_err(map_store_error)?;
        if let Some(appended) = results.iter().map(|result| result.position).max() {
            self.note_appended(range_id, appended).await;
        }
        let store_ms = store_t.elapsed();
        tracing::debug!(
            frames = appends_len,
            gate_ms = gate_ms.as_secs_f64() * 1000.0,
            lookup_ms = lookup_ms.as_secs_f64() * 1000.0,
            store_ms = store_ms.as_secs_f64() * 1000.0,
            "replica append inner timing"
        );
        Ok(results
            .into_iter()
            .map(|result| ReplicaAppendAccepted {
                position: result.position,
                message_id: result.message_id,
                cursor: result.cursor,
                frame_digest: result.frame_digest,
                deduplicated: result.deduplicated,
                committed: result.committed,
                durable: true,
            })
            .collect())
    }

    pub async fn commit(
        &self,
        request: ReplicaCommitRequest,
    ) -> Result<ReplicaCommitAccepted, ReplicaAppendError> {
        let assignment = match self
            .control
            .active_range_assignment_by_id(request.range_id)
            .await
        {
            Some(assignment) if assignment.feed_id == request.feed_id => assignment,
            Some(_) => {
                return Err(ReplicaAppendError::temporary(
                    ReplicaAppendErrorCode::AssignmentNotFound,
                    format!(
                        "no committed Active Range assignment exists for Feed {}",
                        request.feed_id
                    ),
                ))
            }
            None => self
                .control
                .active_range_assignment(request.feed_id)
                .await
                .ok_or_else(|| {
                    ReplicaAppendError::temporary(
                        ReplicaAppendErrorCode::AssignmentNotFound,
                        format!(
                            "no committed Active Range assignment exists for Feed {}",
                            request.feed_id
                        ),
                    )
                })?,
        };
        if assignment.range_id != request.range_id {
            return Err(ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::WrongRange,
                "commit RangeId does not match the committed assignment",
            ));
        }
        assignment
            .validate_request(
                request.generation,
                request.ownership_epoch,
                &request.append_owner,
            )
            .map_err(map_assignment_error)?;
        if !assignment.replicas.contains(&self.local_node) {
            return Err(ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::ReceiverNotReplica,
                format!("Node {} is not a current replica", self.local_node),
            ));
        }
        let store = self.store_for(&assignment).await?;
        let position = RangePosition::new(request.commit_position.value());
        let local_digest = match store
            .frame_digest(position)
            .await
            .map_err(map_store_error)?
        {
            Some(digest) => digest,
            None => {
                let mut error = ReplicaAppendError::rejected(
                    ReplicaAppendErrorCode::PositionGap,
                    format!("RangePosition {position} is not durable on this replica"),
                );
                error.expected_position = store
                    .snapshot()
                    .await
                    .ok()
                    .map(|snapshot| snapshot.progress.appended().value().saturating_add(1));
                return Err(error);
            }
        };
        if local_digest != request.frame_digest {
            return Err(ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::PositionConflict,
                format!("RangePosition {position} has a different frame digest"),
            ));
        }
        match store
            .commit(
                request.generation,
                request.ownership_epoch,
                request.commit_position,
            )
            .await
        {
            Ok(()) => {}
            // A same-identity append retry reaches commit after the frame has
            // already joined the committed prefix. The digest check above
            // proved it is the same frame, so the CommitPosition evidence this
            // request asks for is already persisted; report it rather than
            // turning a completed append into a permanent failure.
            Err(ActiveRangeStoreError::CommitMovedBackwards { .. }) => {}
            Err(error) => return Err(map_store_error(error)),
        }
        // The committed frames are the replicated Index mutation intents:
        // every replica reaching this point applies the same deterministic
        // postings at the same committed boundary. The kick is coalesced
        // and async so the commit RPC never waits on Index latency.
        self.kick_index_apply(request.feed_id);
        Ok(ReplicaCommitAccepted {
            commit_position: request.commit_position,
            durable: true,
        })
    }

    fn validate_assignment(
        &self,
        assignment: &ActiveRangeAssignment,
        request: &ReplicaAppendRequest,
    ) -> Result<(), ReplicaAppendError> {
        self.validate_assignment_fields(
            assignment,
            request.range_id,
            request.generation,
            request.ownership_epoch,
            &request.append_owner,
        )
    }

    /// Shared fencing for single and batch appends: RangeId, generation,
    /// ownership epoch, claimed owner, and replica membership all check
    /// identically — a batch is a run of single appends, not a weaker
    /// contract.
    fn validate_assignment_fields(
        &self,
        assignment: &ActiveRangeAssignment,
        range_id: RangeId,
        generation: RangeGeneration,
        ownership_epoch: OwnershipEpoch,
        append_owner: &StorageNodeId,
    ) -> Result<(), ReplicaAppendError> {
        if assignment.range_id != range_id {
            return Err(ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::WrongRange,
                format!(
                    "request RangeId {range_id} does not match committed RangeId {}",
                    assignment.range_id
                ),
            ));
        }
        assignment
            .validate_request(generation, ownership_epoch, append_owner)
            .map_err(map_assignment_error)?;
        if !assignment.replicas.contains(&self.local_node) {
            return Err(ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::ReceiverNotReplica,
                format!(
                    "Node {} is not a replica for Active Range {}",
                    self.local_node, assignment.range_id
                ),
            ));
        }
        Ok(())
    }

    async fn store_for(
        &self,
        assignment: &ActiveRangeAssignment,
    ) -> Result<FileActiveRangeStore, ReplicaAppendError> {
        let store_key = (assignment.range_id, assignment.generation);
        if let Some(store) = self.stores.read().await.get(&store_key).cloned() {
            synchronize_store_epoch(&store, assignment).await?;
            return Ok(store);
        }
        let _open_guard = self.store_open_gate.lock().await;
        if let Some(store) = self.stores.read().await.get(&store_key).cloned() {
            synchronize_store_epoch(&store, assignment).await?;
            return Ok(store);
        }
        let root = Arc::clone(&self.root);
        let descriptor = ActiveRangeDescriptor {
            feed_id: assignment.feed_id,
            range_id: assignment.range_id,
            generation: assignment.generation,
            ownership_epoch: assignment.ownership_epoch,
        };
        let mut store_options = self.store_options.clone();
        // Per-Feed DEK state: seal encrypts under Active, reads decrypt
        // through it, Destroyed fails closed as erased. Resolved at open
        // so a lagged catalog never silently stores plaintext on an
        // encrypted Feed.
        store_options.feed_key = self.control.feed_key_state(assignment.feed_id).await;
        let opened = tokio::task::spawn_blocking(move || {
            FileActiveRangeStore::open_with_options(root.as_ref(), descriptor, store_options)
        })
        .await
        .map_err(|error| ReplicaAppendError::storage(error.to_string()))?
        .map_err(|error| ReplicaAppendError::storage(error.to_string()))?;
        let mut stores = self.stores.write().await;
        Ok(stores.entry(store_key).or_insert(opened).clone())
    }
}

fn require_all_assignments_locally(
    assignments: &[ActiveRangeAssignment],
    local: &StorageNodeId,
) -> Result<(), ReplicaAppendError> {
    if let Some(missing) = assignments
        .iter()
        .find(|assignment| !assignment.replicas.contains(local))
    {
        return Err(ReplicaAppendError::temporary(
            ReplicaAppendErrorCode::ReceiverNotReplica,
            format!(
                "Node {local} does not have Active Range {}; local-only reads require every assigned range, so use the topology-free Feed read API for cross-Node retrieval",
                missing.range_id
            ),
        ));
    }
    Ok(())
}

async fn synchronize_store_epoch(
    store: &FileActiveRangeStore,
    assignment: &ActiveRangeAssignment,
) -> Result<(), ReplicaAppendError> {
    if store.matches_generation_and_epoch(assignment.generation, assignment.ownership_epoch) {
        return Ok(());
    }
    let snapshot = store
        .snapshot()
        .await
        .map_err(|error| ReplicaAppendError::storage(error.to_string()))?;
    if snapshot.generation != assignment.generation {
        return Err(ReplicaAppendError::rejected(
            ReplicaAppendErrorCode::WrongGeneration,
            format!(
                "local generation {} does not match committed generation {}",
                snapshot.generation, assignment.generation
            ),
        ));
    }
    if snapshot.ownership_epoch < assignment.ownership_epoch {
        store
            .adopt_ownership_epoch(
                assignment.generation,
                snapshot.ownership_epoch,
                assignment.ownership_epoch,
            )
            .await
            .map_err(map_store_error)?;
    } else if snapshot.ownership_epoch > assignment.ownership_epoch {
        return Err(ReplicaAppendError::rejected(
            ReplicaAppendErrorCode::StaleOwnershipEpoch,
            format!(
                "local ownership epoch {} is ahead of committed epoch {}",
                snapshot.ownership_epoch, assignment.ownership_epoch
            ),
        ));
    }
    Ok(())
}

fn map_assignment_error(error: ActiveRangeError) -> ReplicaAppendError {
    match error {
        ActiveRangeError::WrongGeneration { .. } => {
            ReplicaAppendError::rejected(ReplicaAppendErrorCode::WrongGeneration, error.to_string())
        }
        ActiveRangeError::StaleEpoch { .. } => ReplicaAppendError::rejected(
            ReplicaAppendErrorCode::StaleOwnershipEpoch,
            error.to_string(),
        ),
        ActiveRangeError::NotCurrentOwner(_) => {
            ReplicaAppendError::rejected(ReplicaAppendErrorCode::NotCurrentOwner, error.to_string())
        }
        _ => {
            ReplicaAppendError::rejected(ReplicaAppendErrorCode::StorageFailure, error.to_string())
        }
    }
}

fn map_store_error(error: ActiveRangeStoreError) -> ReplicaAppendError {
    match error {
        ActiveRangeStoreError::Codec(_) | ActiveRangeStoreError::WriterIdentityMismatch => {
            ReplicaAppendError::rejected(ReplicaAppendErrorCode::InvalidFrame, error.to_string())
        }
        ActiveRangeStoreError::PositionGap { expected, .. } => {
            let mut mapped = ReplicaAppendError::rejected(
                ReplicaAppendErrorCode::PositionGap,
                error.to_string(),
            );
            mapped.expected_position = Some(expected.value());
            mapped
        }
        ActiveRangeStoreError::PositionConflict(_) => ReplicaAppendError::rejected(
            ReplicaAppendErrorCode::PositionConflict,
            error.to_string(),
        ),
        ActiveRangeStoreError::CommittedPositionConflict(_) => ReplicaAppendError::rejected(
            ReplicaAppendErrorCode::CommittedPositionConflict,
            error.to_string(),
        ),
        ActiveRangeStoreError::WriterSequenceConflict { .. }
        | ActiveRangeStoreError::StaleWriterSequence { .. }
        | ActiveRangeStoreError::WriterSequenceGap { .. } => ReplicaAppendError::rejected(
            ReplicaAppendErrorCode::WriterSequenceConflict,
            error.to_string(),
        ),
        ActiveRangeStoreError::WrongGeneration { .. } => {
            ReplicaAppendError::rejected(ReplicaAppendErrorCode::WrongGeneration, error.to_string())
        }
        ActiveRangeStoreError::StaleOwnershipEpoch { .. } => ReplicaAppendError::rejected(
            ReplicaAppendErrorCode::StaleOwnershipEpoch,
            error.to_string(),
        ),
        ActiveRangeStoreError::PendingEffectOccupied(occupant) => {
            ReplicaAppendError::pending_occupied(occupant)
        }
        // Retention and erasure are terminal: the bytes are gone by
        // contract, so the read must refuse immediately rather than
        // surface as a retryable storage failure.
        ActiveRangeStoreError::RetentionExpired { .. } | ActiveRangeStoreError::FeedErased => {
            ReplicaAppendError::rejected(ReplicaAppendErrorCode::InvalidFrame, error.to_string())
        }
        other => ReplicaAppendError::storage(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        active_range::ReplicaSet,
        control::Command,
        domain::StoredRecord,
        storage::{FileLogStore, LogStore},
    };

    #[tokio::test]
    async fn owner_quorum_block_marks_recovery_status_unhealthy_until_restored() {
        let root = tempfile::TempDir::new().unwrap();
        let nodes = ["storage-1", "storage-2", "storage-3"]
            .map(|node| StorageNodeId::try_new(node).unwrap());
        let legacy: Arc<dyn LogStore> =
            Arc::new(FileLogStore::open(root.path().join("legacy")).unwrap());
        let control = Arc::new(
            ControlController::open_with_storage_nodes(
                root.path().join("catalog.json"),
                legacy,
                nodes.to_vec(),
            )
            .unwrap(),
        );
        let created = control
            .execute_commands(vec![
                Command::CreateSpace {
                    name: "orders".to_owned(),
                },
                Command::CreateFeed {
                    name: "orders.events".to_owned(),
                    encrypted: false,
                },
            ])
            .await
            .unwrap();
        let feed_id: Uuid =
            serde_json::from_value(created.results[1].data["feed_id"].clone()).unwrap();
        let assignment = control.active_range_assignment(feed_id).await.unwrap();
        let descriptor = ActiveRangeDescriptor {
            feed_id,
            range_id: assignment.range_id,
            generation: assignment.generation,
            ownership_epoch: assignment.ownership_epoch,
        };
        let owner_root = root.path().join("owner");
        let peer_root = root.path().join("peer");
        crate::active_range::store::seed_committed_history(&owner_root, &descriptor, 7);
        crate::active_range::store::seed_committed_history(&peer_root, &descriptor, 7);
        let owner =
            ReplicaAppendService::new(&owner_root, assignment.owner.clone(), control.clone());
        let peer_id = assignment
            .replicas
            .iter()
            .find(|node| **node != assignment.owner)
            .unwrap()
            .clone();
        let peer = ReplicaAppendService::new(&peer_root, peer_id, control.clone());

        assert!(owner.recovery_status(feed_id).await.unwrap().healthy);

        // Owner appended locally but followers refused: the range must probe
        // unhealthy so ownership can move off the stalled owner.
        owner.note_owner_quorum_blocked(assignment.range_id).await;
        assert!(!owner.recovery_status(feed_id).await.unwrap().healthy);

        // The same mark on a replica that does not own the range must not
        // degrade it.
        peer.note_owner_quorum_blocked(assignment.range_id).await;
        assert!(peer.recovery_status(feed_id).await.unwrap().healthy);

        owner.note_owner_quorum_restored(assignment.range_id).await;
        assert!(owner.recovery_status(feed_id).await.unwrap().healthy);
    }

    #[tokio::test]
    async fn non_authoritative_reconcile_truncates_without_promoting_the_tail() {
        let root = tempfile::TempDir::new().unwrap();
        let nodes = ["storage-1", "storage-2", "storage-3"]
            .map(|node| StorageNodeId::try_new(node).unwrap());
        let legacy: Arc<dyn LogStore> =
            Arc::new(FileLogStore::open(root.path().join("legacy")).unwrap());
        let control = Arc::new(
            ControlController::open_with_storage_nodes(
                root.path().join("catalog.json"),
                legacy,
                nodes.to_vec(),
            )
            .unwrap(),
        );
        let created = control
            .execute_commands(vec![
                Command::CreateSpace {
                    name: "orders".to_owned(),
                },
                Command::CreateFeed {
                    name: "orders.events".to_owned(),
                    encrypted: false,
                },
            ])
            .await
            .unwrap();
        let feed_id: Uuid =
            serde_json::from_value(created.results[1].data["feed_id"].clone()).unwrap();
        let assignment = control.active_range_assignment(feed_id).await.unwrap();
        let descriptor = ActiveRangeDescriptor {
            feed_id,
            range_id: assignment.range_id,
            generation: assignment.generation,
            ownership_epoch: assignment.ownership_epoch,
        };
        let replica_root = root.path().join("replica");
        crate::active_range::store::seed_committed_history(&replica_root, &descriptor, 7);
        let replica_id = assignment
            .replicas
            .iter()
            .find(|node| **node != assignment.owner)
            .unwrap()
            .clone();
        let replica = ReplicaAppendService::new(&replica_root, replica_id, control.clone());

        // A pending frame above the committed prefix — the divergent tail a
        // superseded owner could have pushed before losing ownership.
        let writer = Uuid::from_u128(9);
        let record = StoredRecord {
            message_id: Uuid::from_u128(910),
            producer_id: writer,
            producer_sequence: 1,
            event_time_ns: 1,
            ingest_time_ns: 2,
            key: b"key".to_vec(),
            payload: b"diverged-tail".to_vec(),
            metadata: std::collections::BTreeMap::new(),
        };
        let frame = crate::codec::encode_record(&record).unwrap();
        let request = ReplicaAppendRequest {
            feed_id,
            range_id: assignment.range_id,
            generation: assignment.generation,
            ownership_epoch: assignment.ownership_epoch,
            append_owner: assignment.owner.clone(),
            expected_position: RangePosition::new(8),
            identity: AppendIdentity {
                writer_session_id: writer,
                writer_epoch: 1,
                sequence: 1,
            },
            cursor: "cursor-tail".to_owned(),
            frame: frame.into(),
            pending_effect: None,
        };
        replica.append(request.clone()).await.unwrap();

        // Non-authoritative reconcile must not promote the unverifiable
        // tail into committed history — it truncates so verified committed
        // import can restore the prefix.
        let removed = replica
            .reconcile_recovery(feed_id, CommitPosition::new(9), false)
            .await
            .unwrap();
        assert_eq!(removed, 1);
        let status = replica.recovery_status(feed_id).await.unwrap();
        assert_eq!(status.appended, RangePosition::new(7));
        assert_eq!(status.committed, CommitPosition::new(7));

        // The authoritative evidence holder still commits forward under the
        // same request — the only replica permitted to promote local bytes.
        replica.append(request).await.unwrap();
        replica
            .reconcile_recovery(feed_id, CommitPosition::new(9), true)
            .await
            .unwrap();
        let status = replica.recovery_status(feed_id).await.unwrap();
        assert_eq!(status.committed, CommitPosition::new(8));
    }

    #[tokio::test]
    async fn owner_divergence_latch_marks_recovery_status_unhealthy_for_the_epoch() {
        let root = tempfile::TempDir::new().unwrap();
        let nodes = ["storage-1", "storage-2", "storage-3"]
            .map(|node| StorageNodeId::try_new(node).unwrap());
        let legacy: Arc<dyn LogStore> =
            Arc::new(FileLogStore::open(root.path().join("legacy")).unwrap());
        let control = Arc::new(
            ControlController::open_with_storage_nodes(
                root.path().join("catalog.json"),
                legacy,
                nodes.to_vec(),
            )
            .unwrap(),
        );
        let created = control
            .execute_commands(vec![
                Command::CreateSpace {
                    name: "orders".to_owned(),
                },
                Command::CreateFeed {
                    name: "orders.events".to_owned(),
                    encrypted: false,
                },
            ])
            .await
            .unwrap();
        let feed_id: Uuid =
            serde_json::from_value(created.results[1].data["feed_id"].clone()).unwrap();
        let assignment = control.active_range_assignment(feed_id).await.unwrap();
        let descriptor = ActiveRangeDescriptor {
            feed_id,
            range_id: assignment.range_id,
            generation: assignment.generation,
            ownership_epoch: assignment.ownership_epoch,
        };
        let owner_root = root.path().join("owner");
        crate::active_range::store::seed_committed_history(&owner_root, &descriptor, 7);
        let owner =
            ReplicaAppendService::new(&owner_root, assignment.owner.clone(), control.clone());

        assert!(owner.recovery_status(feed_id).await.unwrap().healthy);

        // A latch stamped under another epoch is stale fencing — it must
        // not degrade the current owner.
        owner
            .note_owner_diverged(assignment.range_id, OwnershipEpoch::new(99))
            .await;
        assert!(owner.recovery_status(feed_id).await.unwrap().healthy);

        // The current-epoch latch keeps the owner unhealthy until the epoch
        // moves — unlike quorum_blocked, quorum appends must not clear it.
        owner
            .note_owner_diverged(assignment.range_id, assignment.ownership_epoch)
            .await;
        owner.note_owner_quorum_restored(assignment.range_id).await;
        assert!(!owner.recovery_status(feed_id).await.unwrap().healthy);
    }

    #[test]
    fn a_partially_local_multi_range_feed_cannot_appear_complete() {
        let feed_id = Uuid::from_u128(1);
        let first = StorageNodeId::try_new("node-1").unwrap();
        let second = StorageNodeId::try_new("node-2").unwrap();
        let third = StorageNodeId::try_new("node-3").unwrap();
        let fourth = StorageNodeId::try_new("node-4").unwrap();
        let left = ActiveRangeAssignment::try_new(
            feed_id,
            RangeId::from_uuid(Uuid::from_u128(2)),
            RangeGeneration::new(1),
            first.clone(),
            ReplicaSet::try_new([first.clone(), second.clone(), third.clone()]).unwrap(),
            OwnershipEpoch::new(1),
        )
        .unwrap();
        let right = ActiveRangeAssignment::try_new(
            feed_id,
            RangeId::from_uuid(Uuid::from_u128(3)),
            RangeGeneration::new(1),
            second.clone(),
            ReplicaSet::try_new([second.clone(), third, fourth.clone()]).unwrap(),
            OwnershipEpoch::new(2),
        )
        .unwrap();
        assert!(require_all_assignments_locally(std::slice::from_ref(&left), &first).is_ok());
        assert!(require_all_assignments_locally(&[left.clone(), right.clone()], &second).is_ok());
        let missing_right =
            require_all_assignments_locally(&[left.clone(), right.clone()], &first).unwrap_err();
        assert_eq!(
            missing_right.code,
            ReplicaAppendErrorCode::ReceiverNotReplica
        );
        assert!(missing_right.retryable);
        assert!(missing_right.message.contains(&right.range_id.to_string()));
        assert!(require_all_assignments_locally(&[left, right], &fourth).is_err());
    }

    #[tokio::test]
    async fn import_committed_replays_history_below_the_writer_high_water() {
        let root = tempfile::TempDir::new().unwrap();
        let nodes = ["storage-1", "storage-2", "storage-3"]
            .map(|node| StorageNodeId::try_new(node).unwrap());
        let legacy: Arc<dyn LogStore> =
            Arc::new(FileLogStore::open(root.path().join("legacy")).unwrap());
        let control = Arc::new(
            ControlController::open_with_storage_nodes(
                root.path().join("catalog.json"),
                legacy,
                nodes.to_vec(),
            )
            .unwrap(),
        );
        let created = control
            .execute_commands(vec![
                Command::CreateSpace {
                    name: "orders".to_owned(),
                },
                Command::CreateFeed {
                    name: "orders.events".to_owned(),
                    encrypted: false,
                },
            ])
            .await
            .unwrap();
        let feed_id: Uuid =
            serde_json::from_value(created.results[1].data["feed_id"].clone()).unwrap();
        let assignment = control.active_range_assignment(feed_id).await.unwrap();
        let descriptor = ActiveRangeDescriptor {
            feed_id,
            range_id: assignment.range_id,
            generation: assignment.generation,
            ownership_epoch: assignment.ownership_epoch,
        };
        let replica_root = root.path().join("replica");
        crate::active_range::store::seed_committed_history(&replica_root, &descriptor, 4);
        let replica_id = assignment
            .replicas
            .iter()
            .find(|node| **node != assignment.owner)
            .unwrap()
            .clone();
        use crate::domain::StoredRecord;
        let replica = ReplicaAppendService::new(&replica_root, replica_id, control.clone());

        // Dedup-consumed retries advance the Writer stream watermark to 8
        // without landing frames: every retry re-requests its already-landed
        // Cursor, so position 4 stays the last frame while sequence 8 is on
        // record. The seeded history uses writer_session_id 3 with sequences
        // 1-4 at positions 1-4.
        let writer_session_id = Uuid::from_u128(3);
        for sequence in 5..=8 {
            let record = StoredRecord {
                message_id: Uuid::from_u128(104),
                producer_id: writer_session_id,
                producer_sequence: sequence,
                event_time_ns: 4,
                ingest_time_ns: 4,
                key: b"key".to_vec(),
                payload: Vec::new(),
                metadata: Default::default(),
            };
            let accepted = replica
                .append(ReplicaAppendRequest {
                    feed_id,
                    range_id: assignment.range_id,
                    generation: assignment.generation,
                    ownership_epoch: assignment.ownership_epoch,
                    append_owner: assignment.owner.clone(),
                    expected_position: RangePosition::new(5),
                    identity: AppendIdentity {
                        writer_session_id,
                        writer_epoch: 1,
                        sequence,
                    },
                    cursor: "cursor-4".to_owned(),
                    frame: crate::codec::encode_record(&record).unwrap().into(),
                    pending_effect: None,
                })
                .await
                .unwrap();
            assert!(accepted.deduplicated);
            assert_eq!(accepted.position, RangePosition::new(4));
        }

        // The repair frame is committed history from the quorum: position 5,
        // Writer sequence 5. The live-Writer append path must still refuse
        // it as stale against the stream watermark.
        let repair_record = StoredRecord {
            message_id: Uuid::from_u128(105),
            producer_id: writer_session_id,
            producer_sequence: 5,
            event_time_ns: 5,
            ingest_time_ns: 5,
            key: b"key".to_vec(),
            payload: Vec::new(),
            metadata: Default::default(),
        };
        let repair_request = ReplicaAppendRequest {
            feed_id,
            range_id: assignment.range_id,
            generation: assignment.generation,
            ownership_epoch: assignment.ownership_epoch,
            append_owner: assignment.owner.clone(),
            expected_position: RangePosition::new(5),
            identity: AppendIdentity {
                writer_session_id,
                writer_epoch: 1,
                sequence: 5,
            },
            cursor: "cursor-5".to_owned(),
            frame: crate::codec::encode_record(&repair_record).unwrap().into(),
            pending_effect: None,
        };
        let live_error = replica
            .append(repair_request.clone())
            .await
            .expect_err("live appends below the stream watermark stay fenced");
        assert_eq!(
            live_error.code,
            ReplicaAppendErrorCode::WriterSequenceConflict
        );
        assert!(live_error.message.contains("is stale"));

        let accepted = replica
            .import_committed(repair_request)
            .await
            .expect("committed-history replay must bypass the stream ordering fence");
        assert_eq!(accepted.position, RangePosition::new(5));
        assert!(!accepted.deduplicated);

        replica
            .commit(ReplicaCommitRequest {
                feed_id,
                range_id: assignment.range_id,
                generation: assignment.generation,
                ownership_epoch: assignment.ownership_epoch,
                append_owner: assignment.owner.clone(),
                commit_position: CommitPosition::new(5),
                frame_digest: accepted.frame_digest,
            })
            .await
            .unwrap();

        // Position and digest remain the fork guards under import: replaying
        // the same committed frame deduplicates, while different bytes at an
        // already-committed position conflict rather than fork the log.
        let mut replay = repair_request_for(&assignment, 5);
        replay.identity.sequence = 5;
        replay.cursor = "cursor-5".to_owned();
        replay.frame = crate::codec::encode_record(&repair_record).unwrap().into();
        let replayed = replica.import_committed(replay).await.unwrap();
        assert!(replayed.deduplicated);
        assert_eq!(replayed.position, RangePosition::new(5));

        let mut tampered = repair_record.clone();
        tampered.payload = b"tampered".to_vec();
        let mut tampered_request = repair_request_for(&assignment, 5);
        tampered_request.identity.sequence = 5;
        tampered_request.cursor = "cursor-5b".to_owned();
        tampered_request.frame = crate::codec::encode_record(&tampered).unwrap().into();
        let tampered_error = replica
            .import_committed(tampered_request)
            .await
            .expect_err("different bytes at a committed position must conflict");
        assert_eq!(
            tampered_error.code,
            ReplicaAppendErrorCode::CommittedPositionConflict
        );
    }

    fn repair_request_for(
        assignment: &ActiveRangeAssignment,
        position: u64,
    ) -> ReplicaAppendRequest {
        ReplicaAppendRequest {
            feed_id: assignment.feed_id,
            range_id: assignment.range_id,
            generation: assignment.generation,
            ownership_epoch: assignment.ownership_epoch,
            append_owner: assignment.owner.clone(),
            expected_position: RangePosition::new(position),
            identity: AppendIdentity {
                writer_session_id: Uuid::from_u128(3),
                writer_epoch: 1,
                sequence: position,
            },
            cursor: String::new(),
            frame: Bytes::new(),
            pending_effect: None,
        }
    }

    async fn ordered_batch_fixture() -> (
        tempfile::TempDir,
        Arc<ControlController>,
        ActiveRangeAssignment,
        ReplicaAppendService,
    ) {
        let root = tempfile::TempDir::new().unwrap();
        let nodes = ["storage-1", "storage-2", "storage-3"]
            .map(|node| StorageNodeId::try_new(node).unwrap());
        let legacy: Arc<dyn LogStore> =
            Arc::new(FileLogStore::open(root.path().join("legacy")).unwrap());
        let control = Arc::new(
            ControlController::open_with_storage_nodes(
                root.path().join("catalog.json"),
                legacy,
                nodes.to_vec(),
            )
            .unwrap(),
        );
        control
            .execute_commands(vec![
                Command::CreateSpace {
                    name: "orders".to_owned(),
                },
                Command::CreateFeed {
                    name: "orders.events".to_owned(),
                    encrypted: false,
                },
            ])
            .await
            .unwrap();
        let feed_id = control
            .active_feed_by_name("orders.events")
            .await
            .unwrap()
            .feed_id;
        let assignment = control.active_range_assignment(feed_id).await.unwrap();
        let replica_id = assignment
            .replicas
            .iter()
            .find(|node| **node != assignment.owner)
            .unwrap()
            .clone();
        let service =
            ReplicaAppendService::new(root.path().join("replica"), replica_id, control.clone());
        (root, control, assignment, service)
    }

    fn ordered_batch_request(
        assignment: &ActiveRangeAssignment,
        positions: &[u64],
    ) -> ReplicaBatchAppendRequest {
        let writer = Uuid::from_u128(9);
        ReplicaBatchAppendRequest {
            feed_id: assignment.feed_id,
            range_id: assignment.range_id,
            generation: assignment.generation,
            ownership_epoch: assignment.ownership_epoch,
            append_owner: assignment.owner.clone(),
            frames: positions
                .iter()
                .map(|position| {
                    let record = StoredRecord {
                        message_id: Uuid::from_u128(1_000 + *position as u128),
                        producer_id: writer,
                        producer_sequence: *position,
                        event_time_ns: *position as i64,
                        ingest_time_ns: *position as i64 + 1,
                        key: format!("key-{position}").into_bytes(),
                        payload: format!("payload-{position}").into_bytes(),
                        metadata: std::collections::BTreeMap::new(),
                    };
                    ReplicaBatchFrame {
                        expected_position: Some(RangePosition::new(*position)),
                        identity: AppendIdentity {
                            writer_session_id: writer,
                            writer_epoch: 1,
                            sequence: *position,
                        },
                        cursor: format!("cursor-{position}"),
                        frame: crate::codec::encode_record(&record).unwrap().into(),
                        pending_effect: None,
                    }
                })
                .collect(),
            commit_at: None,
        }
    }

    #[tokio::test]
    async fn replica_batch_waits_for_predecessor_positions_instead_of_gapping() {
        let (_root, _control, assignment, service) = ordered_batch_fixture().await;

        // Windowed sends arrive concurrently: the 3-4 batch reaches the
        // replica before 1-2 and must wait on the appended watermark
        // rather than immediately refusing a PositionGap.
        let late = service.clone();
        let late_request = ordered_batch_request(&assignment, &[3, 4]);
        let late_send =
            tokio::spawn(async move { late.import_committed_batch(late_request).await });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;

        let first = service
            .import_committed_batch(ordered_batch_request(&assignment, &[1, 2]))
            .await
            .unwrap();
        assert_eq!(
            first.iter().map(|a| a.position.value()).collect::<Vec<_>>(),
            vec![1, 2]
        );
        let second = late_send.await.unwrap().unwrap();
        assert_eq!(
            second
                .iter()
                .map(|a| a.position.value())
                .collect::<Vec<_>>(),
            vec![3, 4],
            "the late batch lands immediately behind its predecessors"
        );

        let frames = service
            .read_assignment_uncommitted(&assignment, None, 10)
            .await
            .unwrap();
        assert_eq!(
            frames
                .iter()
                .map(|f| f.position.value())
                .collect::<Vec<_>>(),
            vec![1, 2, 3, 4],
            "on-disk order is by position, not arrival order"
        );
    }

    #[tokio::test]
    async fn replica_batch_refuses_a_gap_that_never_fills_after_the_bound() {
        let (_root, _control, assignment, service) = ordered_batch_fixture().await;
        let started = std::time::Instant::now();
        let error = service
            .import_committed_batch(ordered_batch_request(&assignment, &[3, 4]))
            .await
            .unwrap_err();
        assert_eq!(error.code, ReplicaAppendErrorCode::PositionGap);
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "the bound keeps a genuinely missing predecessor from stalling"
        );
    }

    #[test]
    fn compact_batch_body_round_trips_delta_and_non_contiguous_frames() {
        let session = Uuid::from_u128(42);
        let header = ReplicaBatchAppendHeader {
            feed_id: Uuid::from_u128(1),
            range_id: RangeId::from_uuid(Uuid::from_u128(2)),
            generation: RangeGeneration::new(1),
            ownership_epoch: OwnershipEpoch::new(3),
            append_owner: StorageNodeId::try_new("node-1").unwrap(),
            frames: vec![
                ReplicaBatchFrameMeta {
                    expected_position: Some(RangePosition::new(10)),
                    identity: AppendIdentity {
                        writer_session_id: session,
                        writer_epoch: 2,
                        sequence: 100,
                    },
                    cursor: "c-10".to_owned(),
                    pending_effect: None,
                },
                ReplicaBatchFrameMeta {
                    expected_position: Some(RangePosition::new(11)),
                    identity: AppendIdentity {
                        writer_session_id: session,
                        writer_epoch: 2,
                        sequence: 101,
                    },
                    cursor: "c-11".to_owned(),
                    pending_effect: None,
                },
                ReplicaBatchFrameMeta {
                    expected_position: Some(RangePosition::new(25)),
                    identity: AppendIdentity {
                        writer_session_id: Uuid::from_u128(99),
                        writer_epoch: 1,
                        sequence: 1,
                    },
                    cursor: "c-25".to_owned(),
                    pending_effect: Some(super::super::store::PendingEffectRef {
                        effect_id: Uuid::from_u128(7),
                        subscription_id: Uuid::from_u128(8),
                    }),
                },
            ],
            commit_at: Some(ReplicaBatchCommit {
                position: CommitPosition::new(25),
                frame_digest: [0xAB; 32],
            }),
        };
        let payloads = vec![b"f1".to_vec(), b"f2".to_vec(), b"f3".to_vec()];
        let encoded = encode_batch_body(&header, &payloads).unwrap();
        let (decoded, decoded_payloads) = decode_batch_body(&encoded).unwrap();
        assert_eq!(decoded_payloads, payloads);
        assert_eq!(decoded.frames.len(), 3);
        assert_eq!(
            decoded.frames[0].expected_position,
            Some(RangePosition::new(10))
        );
        assert_eq!(
            decoded.frames[1].expected_position,
            Some(RangePosition::new(11))
        );
        assert_eq!(decoded.frames[1].identity.sequence, 101);
        assert_eq!(
            decoded.frames[2].expected_position,
            Some(RangePosition::new(25))
        );
        assert!(decoded.frames[2].pending_effect.is_some());

        let request = ReplicaBatchAppendRequest {
            feed_id: header.feed_id,
            range_id: header.range_id,
            generation: header.generation,
            ownership_epoch: header.ownership_epoch,
            append_owner: header.append_owner.clone(),
            frames: header
                .frames
                .iter()
                .zip(payloads.iter())
                .map(|(meta, payload)| ReplicaBatchFrame {
                    expected_position: meta.expected_position,
                    identity: meta.identity.clone(),
                    cursor: meta.cursor.clone(),
                    frame: payload.clone().into(),
                    pending_effect: meta.pending_effect,
                })
                .collect(),
            commit_at: header.commit_at,
        };
        let direct = encode_batch_request_body(&request).unwrap();
        assert_eq!(direct, encoded);
    }
}
