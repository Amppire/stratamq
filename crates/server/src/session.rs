use std::collections::HashMap;

use protocol_core::{
    Capabilities, DemandError, DemandLimits, DemandMessage, DemandTracker, HelloMessage,
    WelcomeMessage, WindowUpdateMessage,
};
use strata_subscription::Lease;
use strata_types::{ConsumerId, LeaseId, RecordId, SessionId};

/// Per-logical-stream state maintained within a multiplexed NMP session.
#[derive(Debug, Clone)]
pub struct StreamState {
    pub stream_id: u32,
    pub consumer_id: ConsumerId,
    pub demand: DemandTracker,
    pub next_position: u64,
    pub active_leases: HashMap<(RecordId, LeaseId), Lease>,
}

impl StreamState {
    #[must_use]
    pub fn new(stream_id: u32, demand_limits: DemandLimits) -> Self {
        Self {
            stream_id,
            consumer_id: ConsumerId::new(),
            demand: DemandTracker::new(demand_limits),
            next_position: 0,
            active_leases: HashMap::new(),
        }
    }
}

/// Active connection session state established after a successful `HELLO`/`WELCOME` handshake.
#[derive(Debug, Clone)]
pub struct SessionState {
    pub session_id: SessionId,
    pub client_id: String,
    pub capabilities: Capabilities,
    pub max_frame_bytes: u32,
    pub max_batch_records: u32,
    pub demand_limits: DemandLimits,
    streams: HashMap<u32, StreamState>,
}

impl SessionState {
    #[must_use]
    pub fn from_handshake(hello: &HelloMessage, welcome: &WelcomeMessage) -> Self {
        Self {
            session_id: welcome.session_id,
            client_id: hello.client_id.clone(),
            capabilities: welcome.capabilities,
            max_frame_bytes: welcome.max_frame_bytes,
            max_batch_records: welcome.max_batch_records,
            demand_limits: welcome.demand_limits,
            streams: HashMap::new(),
        }
    }

    /// Return the mutable state for `stream_id`, lazily initializing it on first use.
    pub fn stream_mut(&mut self, stream_id: u32) -> &mut StreamState {
        let limits = self.demand_limits;
        self.streams
            .entry(stream_id)
            .or_insert_with(|| StreamState::new(stream_id, limits))
    }

    /// Look up an existing logical stream without creating one.
    #[must_use]
    pub fn stream(&self, stream_id: u32) -> Option<&StreamState> {
        self.streams.get(&stream_id)
    }

    /// Apply a `DEMAND` frame to `stream_id`.
    pub fn grant_demand(&mut self, stream_id: u32, demand: DemandMessage, now: u64) {
        self.stream_mut(stream_id).demand.grant(demand, now);
    }

    /// Apply a `WINDOW_UPDATE` frame to `stream_id`.
    pub fn replenish_demand(
        &mut self,
        stream_id: u32,
        update: WindowUpdateMessage,
        now: u64,
    ) -> Result<(), DemandError> {
        self.stream_mut(stream_id).demand.replenish(
            update.additional_records,
            update.additional_bytes,
            now,
        )
    }

    /// Number of currently active logical streams in this session.
    #[must_use]
    pub fn active_stream_count(&self) -> usize {
        self.streams.len()
    }

    /// Snapshot the IDs of all active logical streams in this session.
    #[must_use]
    pub fn active_stream_ids(&self) -> Vec<u32> {
        self.streams.keys().copied().collect()
    }

    /// Remove a logical stream and release its resources.
    pub fn remove_stream(&mut self, stream_id: u32) -> Option<StreamState> {
        self.streams.remove(&stream_id)
    }

    /// Clear all streams during session teardown.
    pub fn clear_streams(&mut self) {
        self.streams.clear();
    }
}
