use std::sync::Arc;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use protocol_core::{
    DemandMessage, Frame, FrameFlags, FrameHeader, Opcode, PROTOCOL_VERSION_DRAFT0, ProtocolError,
    ServerHandshakeConfig, WindowUpdateMessage,
};
use strata_journal::{ExpectedRevision, Journal};
use strata_record::batch::RecordBatchV0;
use strata_record::compression::CompressionCodec;
use strata_record::{ProposedRecord, Record};
use strata_subscription::{Lease, RetryPolicy, WorkState, WorkStatus};
use strata_types::{Clock, JournalId, LeaseId, RecordId};
use tokio::sync::{Mutex, Notify, RwLock};
use uuid::Uuid;

use crate::session::SessionState;

/// Shared broker state accessed concurrently by all active TCP connection actors.
pub struct BrokerState {
    pub journal: RwLock<Journal>,
    pub work: Mutex<WorkState>,
    pub clock: Arc<dyn Clock>,
    pub handshake_config: ServerHandshakeConfig,
    pub record_notify: Notify,
}

impl BrokerState {
    #[must_use]
    pub fn new(handshake_config: ServerHandshakeConfig, clock: Arc<dyn Clock>) -> Self {
        Self {
            journal: RwLock::new(Journal::with_clock(Arc::clone(&clock))),
            work: Mutex::new(WorkState::new(RetryPolicy::default())),
            clock,
            handshake_config,
            record_notify: Notify::new(),
        }
    }
}

/// Wire payload for `PUBLISH_RESULT (0x0102)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublishResultPayload {
    pub commit_ts: u64,
    pub first_position: u64,
    pub record_count: u32,
}

impl PublishResultPayload {
    pub const ENCODED_LEN: usize = 20;

    pub fn encode(&self, dst: &mut BytesMut) {
        dst.put_u64(self.commit_ts);
        dst.put_u64(self.first_position);
        dst.put_u32(self.record_count);
    }

    pub fn decode(src: &mut Bytes) -> Result<Self, ProtocolError> {
        if src.remaining() < Self::ENCODED_LEN {
            return Err(ProtocolError::MalformedPayload(
                "Truncated PublishResultPayload".into(),
            ));
        }
        Ok(Self {
            commit_ts: src.get_u64(),
            first_position: src.get_u64(),
            record_count: src.get_u32(),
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
    broker.record_notify.notify_waiters();

    let receipt = PublishResultPayload {
        commit_ts,
        first_position: position,
        record_count: 1,
    };
    let mut buf = BytesMut::with_capacity(PublishResultPayload::ENCODED_LEN);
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

    if batch.records.is_empty() {
        let journal = broker.journal.read().await;
        let receipt = PublishResultPayload {
            commit_ts: broker.clock.now_millis(),
            first_position: journal.len() as u64,
            record_count: 0,
        };
        let mut buf = BytesMut::with_capacity(PublishResultPayload::ENCODED_LEN);
        receipt.encode(&mut buf);
        return build_response_frame(
            Opcode::PublishResult,
            FrameFlags::empty(),
            stream_id,
            request_id,
            buf.freeze(),
        );
    }

    let mut committed_ids = Vec::with_capacity(batch.records.len());
    let (first_position, commit_ts, record_count) = {
        let mut journal = broker.journal.write().await;
        let mut first_pos = None;
        let mut last_ts = 0u64;

        for rec in &batch.records {
            let proposed = record_to_proposed(rec);
            match journal.append(proposed, ExpectedRevision::Any) {
                Ok(res) => {
                    if first_pos.is_none() {
                        first_pos = Some(res.position);
                    }
                    let committed = journal
                        .get(res.position as usize)
                        .expect("just-appended record exists");
                    last_ts = committed.timestamp();
                    committed_ids.push(committed.id());
                }
                Err(err) => {
                    return build_error_frame(stream_id, request_id, &err.to_string());
                }
            }
        }

        (first_pos.unwrap_or(0), last_ts, committed_ids.len() as u32)
    };

    {
        let mut work = broker.work.lock().await;
        for id in committed_ids {
            work.register(id);
        }
    }
    broker.record_notify.notify_waiters();

    let receipt = PublishResultPayload {
        commit_ts,
        first_position,
        record_count,
    };
    let mut buf = BytesMut::with_capacity(PublishResultPayload::ENCODED_LEN);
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

    {
        let mut sess = session.lock().await;
        if let Err(err) = sess.replenish_demand(stream_id, update) {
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
    let now = broker.clock.now_millis();

    let (start_pos, max_records, max_bytes) = {
        let sess = session.lock().await;
        let Some(stream) = sess.stream(stream_id) else {
            return Vec::new();
        };
        if !stream.demand.can_deliver(now) {
            return Vec::new();
        }
        (
            stream.next_position,
            stream.demand.remaining_records() as usize,
            stream.demand.remaining_bytes() as usize,
        )
    };

    let (records, total_bytes) = {
        let journal = broker.journal.read().await;
        let candidates = journal.records_by_range(start_pos, max_records);
        let mut selected = Vec::new();
        let mut used_bytes = 0usize;
        for rec in candidates {
            let rec_bytes = rec.payload().len();
            if used_bytes.saturating_add(rec_bytes) > max_bytes {
                break;
            }
            used_bytes = used_bytes.saturating_add(rec_bytes);
            selected.push(rec.clone());
        }
        (selected, used_bytes)
    };

    if records.is_empty() {
        return Vec::new();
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
            return vec![build_error_frame(
                stream_id,
                request_id,
                &format!("Failed to encode delivery batch: {err}"),
            )];
        }
    };

    {
        let mut sess = session.lock().await;
        let stream = sess.stream_mut(stream_id);
        let delivered_count = records.len() as u32;
        let delivered_bytes = total_bytes as u32;
        if let Err(err) = stream.demand.deduct(delivered_count, delivered_bytes) {
            return vec![build_error_frame(stream_id, request_id, &err.to_string())];
        }
        stream.next_position = stream.next_position.saturating_add(records.len() as u64);
    }

    vec![build_response_frame(
        Opcode::DeliverBatch,
        FrameFlags::empty(),
        stream_id,
        request_id,
        encoded,
    )]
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
