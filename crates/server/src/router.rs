use std::sync::Arc;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use protocol_core::{
    DEFAULT_MAX_FRAME_BYTES, DemandMessage, Frame, FrameFlags, FrameHeader, Opcode,
    PROTOCOL_VERSION_DRAFT0, ProtocolError, ServerHandshakeConfig, WindowUpdateMessage,
};
use strata_journal::{Durability, ExpectedRevision, Journal};
use strata_record::batch::RecordBatchV0;
use strata_record::compression::CompressionCodec;
use strata_record::header::{HEADER_LEN, MAX_RECORD_COUNT, MAX_TOTAL_LEN};
use strata_record::{ProposedRecord, Record};
use strata_subscription::{Lease, RetryPolicy, WorkState, WorkStatus};
use strata_types::{Clock, JournalId, LeaseId, RecordId};
use tokio::sync::{Mutex, RwLock, watch};
use uuid::Uuid;

use crate::session::SessionState;

/// Fixed per-entry framing overhead inside an uncompressed `RecordBatchV0`
/// (`length:u32 + timestamp_delta:u32 + flags:u8 + headers_count:u16 + payload_len:u32`).
const BASE_RECORD_ENTRY_LEN: usize = 4 + 4 + 1 + 2 + 4;

/// Maximum uncompressed `RecordBatchV0` size deliverable over the transport.
fn max_delivery_batch_bytes() -> usize {
    (MAX_TOTAL_LEN as usize).min(DEFAULT_MAX_FRAME_BYTES as usize)
}

/// Exact encoded byte length of a [`ProposedRecord`] once committed and serialized
/// inside an uncompressed `RecordBatchV0`.
fn proposed_encoded_entry_len(record: &ProposedRecord) -> usize {
    let mut len = BASE_RECORD_ENTRY_LEN + record.payload().len();
    if let Some(subject) = record.subject() {
        // u16 subject_len + subject bytes + u64 committed revision
        len = len
            .saturating_add(2)
            .saturating_add(subject.as_str().len())
            .saturating_add(8);
    }
    if let Some(key) = record.key() {
        len = len.saturating_add(4).saturating_add(key.len());
    }
    for (name, value) in record.headers() {
        len = len
            .saturating_add(2)
            .saturating_add(name.len())
            .saturating_add(4)
            .saturating_add(value.len());
    }
    len
}

/// Exact encoded byte length of a committed [`Record`] inside an uncompressed `RecordBatchV0`.
fn record_encoded_entry_len(record: &Record) -> usize {
    let mut len = BASE_RECORD_ENTRY_LEN + record.payload().len();
    if let Some(subject) = record.subject() {
        len = len.saturating_add(2).saturating_add(subject.as_str().len());
    }
    if record.revision().is_some() {
        len = len.saturating_add(8);
    }
    if let Some(key) = record.key() {
        len = len.saturating_add(4).saturating_add(key.len());
    }
    for (name, value) in record.headers() {
        len = len
            .saturating_add(2)
            .saturating_add(name.len())
            .saturating_add(4)
            .saturating_add(value.len());
    }
    len
}

/// Shared broker state accessed concurrently by all active TCP connection actors.
pub struct BrokerState {
    pub journal: RwLock<Journal>,
    pub work: Mutex<WorkState>,
    pub clock: Arc<dyn Clock>,
    pub handshake_config: ServerHandshakeConfig,
    journal_updates_tx: watch::Sender<u64>,
}

impl BrokerState {
    #[must_use]
    pub fn new(handshake_config: ServerHandshakeConfig, clock: Arc<dyn Clock>) -> Self {
        let (journal_updates_tx, _) = watch::channel(0u64);
        Self {
            journal: RwLock::new(Journal::with_clock(Arc::clone(&clock))),
            work: Mutex::new(WorkState::new(RetryPolicy::default())),
            clock,
            handshake_config,
            journal_updates_tx,
        }
    }

    /// Subscribe to journal append notifications for pushing newly committed records
    /// to streams with active demand windows.
    #[must_use]
    pub fn subscribe_journal_updates(&self) -> watch::Receiver<u64> {
        self.journal_updates_tx.subscribe()
    }

    fn notify_journal_updated(&self) {
        self.journal_updates_tx.send_modify(|v| {
            *v = v.wrapping_add(1);
        });
    }
}

/// Wire payload for `PUBLISH_RESULT (0x0102)`.
///
/// Layout (big-endian):
/// `commit_ts:u64 | first_position:u64 | durability:u8 | deduplicated:u8 | reserved:u16 |
///  record_count:u32 | record_ids:[16 bytes * record_count]`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishResultPayload {
    pub commit_ts: u64,
    pub first_position: u64,
    pub durability: Durability,
    pub deduplicated: bool,
    pub record_ids: Vec<RecordId>,
}

impl PublishResultPayload {
    pub const HEADER_LEN: usize = 24;

    #[must_use]
    pub fn record_count(&self) -> u32 {
        self.record_ids.len() as u32
    }

    pub fn encode(&self, dst: &mut BytesMut) {
        dst.put_u64(self.commit_ts);
        dst.put_u64(self.first_position);
        dst.put_u8(self.durability.as_u8());
        dst.put_u8(if self.deduplicated { 1 } else { 0 });
        dst.put_u16(0); // reserved
        dst.put_u32(self.record_ids.len() as u32);
        for id in &self.record_ids {
            dst.put_slice(id.as_uuid().as_bytes());
        }
    }

    pub fn decode(src: &mut Bytes) -> Result<Self, ProtocolError> {
        if src.remaining() < Self::HEADER_LEN {
            return Err(ProtocolError::MalformedPayload(
                "Truncated PublishResultPayload".into(),
            ));
        }
        let commit_ts = src.get_u64();
        let first_position = src.get_u64();
        let raw_durability = src.get_u8();
        let durability = Durability::from_u8(raw_durability).ok_or_else(|| {
            ProtocolError::MalformedPayload(format!("Unknown durability level: {raw_durability}"))
        })?;
        let deduplicated = match src.get_u8() {
            0 => false,
            1 => true,
            v => {
                return Err(ProtocolError::MalformedPayload(format!(
                    "deduplicated must be 0 or 1, got {v}"
                )));
            }
        };
        let reserved = src.get_u16();
        if reserved != 0 {
            return Err(ProtocolError::MalformedPayload(
                "reserved bytes must be zero".into(),
            ));
        }
        let count = src.get_u32() as usize;
        let expected_bytes = count.checked_mul(16).ok_or_else(|| {
            ProtocolError::MalformedPayload("PublishResult record_count overflow".into())
        })?;
        if src.remaining() < expected_bytes {
            return Err(ProtocolError::MalformedPayload(
                "Truncated PublishResult record_ids".into(),
            ));
        }
        let mut record_ids = Vec::with_capacity(count);
        for _ in 0..count {
            let mut id_bytes = [0u8; 16];
            src.copy_to_slice(&mut id_bytes);
            record_ids.push(RecordId::from(Uuid::from_bytes(id_bytes)));
        }
        Ok(Self {
            commit_ts,
            first_position,
            durability,
            deduplicated,
            record_ids,
        })
    }
}

/// Wire payload for `METADATA (0x0010)` response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetadataPayload {
    pub journal_id: JournalId,
    pub record_count: u64,
}

impl MetadataPayload {
    pub const ENCODED_LEN: usize = 24;

    pub fn encode(&self, dst: &mut BytesMut) {
        dst.put_slice(self.journal_id.as_uuid().as_bytes());
        dst.put_u64(self.record_count);
    }

    pub fn decode(src: &mut Bytes) -> Result<Self, ProtocolError> {
        if src.remaining() < Self::ENCODED_LEN {
            return Err(ProtocolError::MalformedPayload(
                "Truncated MetadataPayload".into(),
            ));
        }
        let mut id_bytes = [0u8; 16];
        src.copy_to_slice(&mut id_bytes);
        let journal_id = JournalId::from(Uuid::from_bytes(id_bytes));
        let record_count = src.get_u64();
        Ok(Self {
            journal_id,
            record_count,
        })
    }
}

/// Single lease acknowledgment entry inside `ACK_BATCH (0x0230)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AckEntry {
    pub record_id: RecordId,
    pub lease_id: LeaseId,
    pub generation: u64,
}

/// Wire payload for `ACK_BATCH (0x0230)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AckBatchPayload {
    pub entries: Vec<AckEntry>,
}

impl AckBatchPayload {
    const ENTRY_LEN: usize = 16 + 16 + 8;

    pub fn encode(&self, dst: &mut BytesMut) {
        dst.put_u32(self.entries.len() as u32);
        for entry in &self.entries {
            dst.put_slice(entry.record_id.as_uuid().as_bytes());
            dst.put_slice(entry.lease_id.as_uuid().as_bytes());
            dst.put_u64(entry.generation);
        }
    }

    pub fn decode(src: &mut Bytes) -> Result<Self, ProtocolError> {
        if src.remaining() < 4 {
            return Err(ProtocolError::MalformedPayload(
                "Truncated AckBatch count".into(),
            ));
        }
        let count = src.get_u32() as usize;
        let expected_bytes = count.checked_mul(Self::ENTRY_LEN).ok_or_else(|| {
            ProtocolError::MalformedPayload("AckBatch entry count overflow".into())
        })?;
        if src.remaining() < expected_bytes {
            return Err(ProtocolError::MalformedPayload(
                "Truncated AckBatch entries".into(),
            ));
        }
        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            let mut rec_bytes = [0u8; 16];
            src.copy_to_slice(&mut rec_bytes);
            let mut lease_bytes = [0u8; 16];
            src.copy_to_slice(&mut lease_bytes);
            let generation = src.get_u64();
            entries.push(AckEntry {
                record_id: RecordId::from(Uuid::from_bytes(rec_bytes)),
                lease_id: LeaseId::from(Uuid::from_bytes(lease_bytes)),
                generation,
            });
        }
        Ok(Self { entries })
    }
}

/// Result of dispatching a single inbound NMP frame.
#[derive(Debug)]
pub enum DispatchOutcome {
    Responses(Vec<Frame>),
    Close,
}

/// Build an NMP response frame with the given opcode, routing identifiers, and payload.
#[must_use]
pub fn build_response_frame(
    opcode: Opcode,
    flags: FrameFlags,
    stream_id: u32,
    request_id: u64,
    payload: Bytes,
) -> Frame {
    Frame {
        header: FrameHeader {
            version: PROTOCOL_VERSION_DRAFT0,
            flags,
            opcode,
            stream_id,
            request_id,
            payload_len: payload.len() as u32,
        },
        payload,
    }
}

/// Build an `ERROR (0x7FFE)` frame scoped to `(stream_id, request_id)`.
#[must_use]
pub fn build_error_frame(stream_id: u32, request_id: u64, message: &str) -> Frame {
    build_response_frame(
        Opcode::Error,
        FrameFlags::ERROR,
        stream_id,
        request_id,
        Bytes::copy_from_slice(message.as_bytes()),
    )
}

/// Dispatch an authenticated post-handshake NMP frame to the appropriate handler.
pub async fn dispatch_frame(
    broker: &BrokerState,
    session: &Arc<Mutex<SessionState>>,
    frame: Frame,
) -> DispatchOutcome {
    let stream_id = frame.header.stream_id;
    let request_id = frame.header.request_id;

    if stream_id == 0 {
        return dispatch_control(broker, frame).await;
    }

    match frame.header.opcode {
        Opcode::Publish => {
            let resp = handle_publish(broker, stream_id, request_id, frame.payload).await;
            DispatchOutcome::Responses(vec![resp])
        }
        Opcode::PublishBatch => {
            let resp = handle_publish_batch(broker, stream_id, request_id, &frame.payload).await;
            DispatchOutcome::Responses(vec![resp])
        }
        Opcode::Demand => {
            let resps = handle_demand(broker, session, stream_id, request_id, frame.payload).await;
            DispatchOutcome::Responses(resps)
        }
        Opcode::WindowUpdate => {
            let resps =
                handle_window_update(broker, session, stream_id, request_id, frame.payload).await;
            DispatchOutcome::Responses(resps)
        }
        Opcode::AckBatch => {
            let resp =
                handle_ack_batch(broker, session, stream_id, request_id, frame.payload).await;
            DispatchOutcome::Responses(vec![resp])
        }
        Opcode::Unknown(raw) => DispatchOutcome::Responses(vec![build_error_frame(
            stream_id,
            request_id,
            &format!("Unsupported opcode: 0x{raw:04X}"),
        )]),
        other => DispatchOutcome::Responses(vec![build_error_frame(
            stream_id,
            request_id,
            &format!("Unhandled opcode on data stream: {other:?}"),
        )]),
    }
}

/// Drain deliverable batches for all streams in `session` that can receive push delivery.
/// Called when new records are appended to the journal so waiting/continuous consumers
/// receive newly published records without sending another `DEMAND` frame.
pub async fn drain_active_streams(
    broker: &BrokerState,
    session: &Arc<Mutex<SessionState>>,
) -> Vec<Frame> {
    let now = broker.clock.now_millis();
    let stream_ids: Vec<u32> = {
        let sess = session.lock().await;
        sess.active_stream_ids()
            .into_iter()
            .filter(|id| sess.stream(*id).is_some_and(|s| s.demand.can_push(now)))
            .collect()
    };
    let mut frames = Vec::new();
    for stream_id in stream_ids {
        frames.extend(drain_deliverable_batch(broker, session, stream_id, 0).await);
    }
    frames
}

async fn dispatch_control(broker: &BrokerState, frame: Frame) -> DispatchOutcome {
    let request_id = frame.header.request_id;
    match frame.header.opcode {
        Opcode::Ping => DispatchOutcome::Responses(vec![build_response_frame(
            Opcode::Ping,
            FrameFlags::empty(),
            0,
            request_id,
            frame.payload,
        )]),
        Opcode::Metadata => {
            let journal = broker.journal.read().await;
            let meta = MetadataPayload {
                journal_id: journal.id(),
                record_count: journal.len() as u64,
            };
            let mut buf = BytesMut::with_capacity(MetadataPayload::ENCODED_LEN);
            meta.encode(&mut buf);
            DispatchOutcome::Responses(vec![build_response_frame(
                Opcode::Metadata,
                FrameFlags::empty(),
                0,
                request_id,
                buf.freeze(),
            )])
        }
        Opcode::Goaway => DispatchOutcome::Close,
        Opcode::Hello => DispatchOutcome::Responses(vec![build_error_frame(
            0,
            request_id,
            "HELLO already completed for this session",
        )]),
        Opcode::Unknown(raw) => DispatchOutcome::Responses(vec![build_error_frame(
            0,
            request_id,
            &format!("Unsupported control opcode: 0x{raw:04X}"),
        )]),
        other => DispatchOutcome::Responses(vec![build_error_frame(
            0,
            request_id,
            &format!("Opcode {other:?} is not valid on stream 0"),
        )]),
    }
}

async fn handle_publish(
    broker: &BrokerState,
    stream_id: u32,
    request_id: u64,
    payload: Bytes,
) -> Frame {
    let proposed = ProposedRecord::new(payload);
    let max_batch_bytes = max_delivery_batch_bytes();
    let encoded_size = HEADER_LEN.saturating_add(proposed_encoded_entry_len(&proposed));
    if encoded_size > max_batch_bytes {
        return build_error_frame(
            stream_id,
            request_id,
            &format!(
                "Record encoded delivery size {encoded_size} exceeds maximum batch size {max_batch_bytes}"
            ),
        );
    }

    let (position, commit_ts, record_id) = {
        let mut journal = broker.journal.write().await;
        match journal.append(proposed, ExpectedRevision::Any) {
            Ok(res) => {
                let rec = journal
                    .get(res.position as usize)
                    .expect("just-appended record exists");
                (res.position, rec.timestamp(), rec.id())
            }
            Err(err) => {
                return build_error_frame(stream_id, request_id, &err.to_string());
            }
        }
    };

    broker.work.lock().await.register(record_id);
    broker.notify_journal_updated();

    let receipt = PublishResultPayload {
        commit_ts,
        first_position: position,
        durability: Durability::InMemory,
        deduplicated: false,
        record_ids: vec![record_id],
    };
    let mut buf = BytesMut::with_capacity(PublishResultPayload::HEADER_LEN + 16);
    receipt.encode(&mut buf);
    build_response_frame(
        Opcode::PublishResult,
        FrameFlags::empty(),
        stream_id,
        request_id,
        buf.freeze(),
    )
}

async fn handle_publish_batch(
    broker: &BrokerState,
    stream_id: u32,
    request_id: u64,
    payload: &[u8],
) -> Frame {
    let batch = match RecordBatchV0::decode(payload) {
        Ok(batch) => batch,
        Err(err) => {
            return build_error_frame(
                stream_id,
                request_id,
                &format!("Invalid RecordBatchV0: {err}"),
            );
        }
    };

    let max_batch_records = broker.handshake_config.max_batch_records as usize;
    if batch.records.len() > max_batch_records {
        return build_error_frame(
            stream_id,
            request_id,
            &format!(
                "Batch record count {} exceeds configured max_batch_records {}",
                batch.records.len(),
                max_batch_records
            ),
        );
    }

    // Validate all records before committing any to ensure every committed record
    // fits within an uncompressed RecordBatchV0 on delivery.
    let max_batch_bytes = max_delivery_batch_bytes();
    for rec in &batch.records {
        let proposed = record_to_proposed(rec);
        let encoded_size = HEADER_LEN.saturating_add(proposed_encoded_entry_len(&proposed));
        if encoded_size > max_batch_bytes {
            return build_error_frame(
                stream_id,
                request_id,
                &format!(
                    "Record encoded delivery size {encoded_size} exceeds maximum batch size {max_batch_bytes}"
                ),
            );
        }
    }

    let commit_receipt = {
        let mut journal = broker.journal.write().await;
        match journal.append_batch(&batch, Durability::InMemory) {
            Ok(receipt) => receipt,
            Err(err) => return build_error_frame(stream_id, request_id, &err.to_string()),
        }
    };

    if !commit_receipt.deduplicated && !commit_receipt.record_ids.is_empty() {
        {
            let mut work = broker.work.lock().await;
            for &id in &commit_receipt.record_ids {
                work.register(id);
            }
        }
        broker.notify_journal_updated();
    }

    let receipt = PublishResultPayload {
        commit_ts: commit_receipt.commit_ts,
        first_position: commit_receipt.first_position,
        durability: commit_receipt.durability,
        deduplicated: commit_receipt.deduplicated,
        record_ids: commit_receipt.record_ids,
    };
    let mut buf =
        BytesMut::with_capacity(PublishResultPayload::HEADER_LEN + receipt.record_ids.len() * 16);
    receipt.encode(&mut buf);
    build_response_frame(
        Opcode::PublishResult,
        FrameFlags::empty(),
        stream_id,
        request_id,
        buf.freeze(),
    )
}

fn record_to_proposed(record: &Record) -> ProposedRecord {
    let mut proposed = ProposedRecord::new(record.payload().clone());
    if let Some(subject) = record.subject() {
        proposed = proposed.with_subject(subject.clone());
    }
    if let Some(key) = record.key() {
        proposed = proposed.with_key(key.clone());
    }
    for (name, value) in record.headers() {
        proposed = proposed.with_header(name.clone(), value.clone());
    }
    proposed
}

async fn handle_demand(
    broker: &BrokerState,
    session: &Arc<Mutex<SessionState>>,
    stream_id: u32,
    request_id: u64,
    mut payload: Bytes,
) -> Vec<Frame> {
    let demand = match DemandMessage::decode(&mut payload) {
        Ok(d) => d,
        Err(err) => return vec![build_error_frame(stream_id, request_id, &err.to_string())],
    };

    let now = broker.clock.now_millis();
    {
        let mut sess = session.lock().await;
        sess.grant_demand(stream_id, demand, now);
    }

    drain_deliverable_batch(broker, session, stream_id, request_id).await
}

async fn handle_window_update(
    broker: &BrokerState,
    session: &Arc<Mutex<SessionState>>,
    stream_id: u32,
    request_id: u64,
    mut payload: Bytes,
) -> Vec<Frame> {
    let update = match WindowUpdateMessage::decode(&mut payload) {
        Ok(u) => u,
        Err(err) => return vec![build_error_frame(stream_id, request_id, &err.to_string())],
    };

    let now = broker.clock.now_millis();
    {
        let mut sess = session.lock().await;
        if let Err(err) = sess.replenish_demand(stream_id, update, now) {
            return vec![build_error_frame(stream_id, request_id, &err.to_string())];
        }
    }

    drain_deliverable_batch(broker, session, stream_id, request_id).await
}

async fn drain_deliverable_batch(
    broker: &BrokerState,
    session: &Arc<Mutex<SessionState>>,
    stream_id: u32,
    request_id: u64,
) -> Vec<Frame> {
    let mut frames = Vec::new();
    let max_encoded_bytes = max_delivery_batch_bytes();
    let batch_record_cap = MAX_RECORD_COUNT.min(broker.handshake_config.max_batch_records);

    loop {
        let now = broker.clock.now_millis();

        let (start_pos, max_records, max_bytes, allow_oversized_first) = {
            let sess = session.lock().await;
            let Some(stream) = sess.stream(stream_id) else {
                break;
            };
            if !stream.demand.can_deliver(now) {
                break;
            }
            (
                stream.next_position,
                stream.demand.remaining_records().min(batch_record_cap) as usize,
                stream.demand.remaining_bytes() as usize,
                stream.demand.delivered_since_credit() == 0,
            )
        };

        let (records, total_bytes) = {
            let journal = broker.journal.read().await;
            let candidates = journal.records_by_range(start_pos, max_records);
            let mut selected = Vec::new();
            let mut used_payload_bytes = 0usize;
            let mut used_encoded_bytes = HEADER_LEN;
            let first_ts = candidates.first().map(Record::timestamp).unwrap_or(0);

            for rec in candidates {
                let rec_payload_bytes = rec.payload().len();
                let rec_encoded_bytes = record_encoded_entry_len(rec);
                let delta_ok = rec
                    .timestamp()
                    .checked_sub(first_ts)
                    .is_some_and(|d| u32::try_from(d).is_ok());

                if !delta_ok
                    || used_encoded_bytes.saturating_add(rec_encoded_bytes) > max_encoded_bytes
                {
                    break;
                }

                let exceeds_demand_bytes =
                    used_payload_bytes.saturating_add(rec_payload_bytes) > max_bytes;
                if exceeds_demand_bytes {
                    // Forward-progress guarantee (#57): allow a single oversized record on a
                    // fresh credit grant so ordered streams never deadlock permanently.
                    if selected.is_empty() && allow_oversized_first {
                        used_payload_bytes = rec_payload_bytes;
                        selected.push(rec.clone());
                    }
                    break;
                }

                used_payload_bytes = used_payload_bytes.saturating_add(rec_payload_bytes);
                used_encoded_bytes = used_encoded_bytes.saturating_add(rec_encoded_bytes);
                selected.push(rec.clone());
            }
            (selected, used_payload_bytes)
        };

        if records.is_empty() {
            break;
        }

        let first_ts = records[0].timestamp();
        let batch = RecordBatchV0 {
            producer_id: 0,
            producer_epoch: 0,
            first_sequence: start_pos,
            first_timestamp: first_ts,
            is_transactional: false,
            records: records.clone(),
        };

        let encoded = match batch.encode(CompressionCodec::None) {
            Ok(bytes) => Bytes::from(bytes),
            Err(err) => {
                frames.push(build_error_frame(
                    stream_id,
                    request_id,
                    &format!("Failed to encode delivery batch: {err}"),
                ));
                break;
            }
        };

        {
            let mut sess = session.lock().await;
            let stream = sess.stream_mut(stream_id);
            if stream.next_position != start_pos {
                break;
            }
            let delivered_count = records.len() as u32;
            let delivered_bytes = total_bytes as u32;
            if let Err(err) = stream.demand.deduct(delivered_count, delivered_bytes, now) {
                frames.push(build_error_frame(stream_id, request_id, &err.to_string()));
                break;
            }
            stream.next_position = stream.next_position.saturating_add(records.len() as u64);
        }

        frames.push(build_response_frame(
            Opcode::DeliverBatch,
            FrameFlags::empty(),
            stream_id,
            request_id,
            encoded,
        ));
    }

    frames
}

async fn handle_ack_batch(
    broker: &BrokerState,
    session: &Arc<Mutex<SessionState>>,
    stream_id: u32,
    request_id: u64,
    mut payload: Bytes,
) -> Frame {
    let ack_batch = match AckBatchPayload::decode(&mut payload) {
        Ok(batch) => batch,
        Err(err) => return build_error_frame(stream_id, request_id, &err.to_string()),
    };

    let now = broker.clock.now_millis();
    let mut work = broker.work.lock().await;
    let mut sess = session.lock().await;
    let stream = sess.stream_mut(stream_id);

    for entry in &ack_batch.entries {
        let lease = if let Some(active) = stream
            .active_leases
            .get(&(entry.record_id, entry.lease_id))
            .copied()
        {
            Lease {
                generation: entry.generation,
                ..active
            }
        } else if let Some(WorkStatus::Leased {
            consumer_id,
            expires_at,
            ..
        }) = work.get_item_state(&entry.record_id).map(|s| &s.status)
        {
            Lease {
                record_id: entry.record_id,
                lease_id: entry.lease_id,
                consumer_id: *consumer_id,
                generation: entry.generation,
                expires_at: *expires_at,
            }
        } else {
            Lease {
                record_id: entry.record_id,
                lease_id: entry.lease_id,
                consumer_id: stream.consumer_id,
                generation: entry.generation,
                expires_at: 0,
            }
        };

        if let Err(err) = work.ack(lease, now) {
            return build_error_frame(stream_id, request_id, &err.to_string());
        }
        stream
            .active_leases
            .remove(&(entry.record_id, entry.lease_id));
    }

    build_response_frame(
        Opcode::AckBatch,
        FrameFlags::empty(),
        stream_id,
        request_id,
        Bytes::new(),
    )
}
