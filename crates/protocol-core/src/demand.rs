use crate::{error::DemandError, messages::DemandMessage};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DemandLimits {
    pub max_demand_records: u32, // Default: 100,000 records
    pub max_demand_bytes: u32,   // Default: 64 MiB
}

impl Default for DemandLimits {
    fn default() -> Self {
        Self {
            max_demand_records: 100_000,
            max_demand_bytes: 64 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DemandTracker {
    remaining_records: u32,
    remaining_bytes: u32,
    continuous: bool,
    window_open: bool,
    delivered_since_credit: u32,
    wait_deadline: Option<u64>,
    limits: DemandLimits,
}

impl DemandTracker {
    #[must_use]
    pub fn new(limits: DemandLimits) -> Self {
        Self {
            remaining_records: 0,
            remaining_bytes: 0,
            continuous: false,
            window_open: false,
            delivered_since_credit: 0,
            wait_deadline: None,
            limits,
        }
    }

    /// Apply a new `DEMAND` command, opening or resetting the credit window.
    pub fn grant(&mut self, demand: DemandMessage, now: u64) {
        // Enforce server bounds to prevent integer overflow attacks
        self.remaining_records = demand.max_records.min(self.limits.max_demand_records);
        self.remaining_bytes = demand.max_bytes.min(self.limits.max_demand_bytes);
        self.continuous = demand.continuous;
        self.window_open = true;
        self.delivered_since_credit = 0;

        self.wait_deadline = if demand.wait_ms > 0 {
            Some(now.saturating_add(demand.wait_ms as u64))
        } else {
            None
        };
    }

    /// Replenish credits with `WINDOW_UPDATE` (saturating up to server limits).
    ///
    /// Returns `DemandError::WindowNotOpen` if no `DEMAND` window has been opened yet,
    /// or `DemandError::WindowExpired` if the active window's deadline has elapsed.
    pub fn replenish(&mut self, records: u32, bytes: u32, now: u64) -> Result<(), DemandError> {
        if !self.window_open {
            return Err(DemandError::WindowNotOpen);
        }
        if let Some(deadline) = self.wait_deadline
            && now >= deadline
        {
            return Err(DemandError::WindowExpired { deadline });
        }

        self.remaining_records = self
            .remaining_records
            .saturating_add(records)
            .min(self.limits.max_demand_records);

        self.remaining_bytes = self
            .remaining_bytes
            .saturating_add(bytes)
            .min(self.limits.max_demand_bytes);

        if records > 0 || bytes > 0 {
            self.delivered_since_credit = 0;
        }

        Ok(())
    }

    /// Check if at least 1 record and 1 byte can be delivered right now.
    #[must_use]
    pub fn can_deliver(&self, now: u64) -> bool {
        if !self.window_open || self.remaining_records == 0 || self.remaining_bytes == 0 {
            return false;
        }
        if let Some(deadline) = self.wait_deadline
            && now >= deadline
        {
            return false;
        }
        true
    }

    /// Check whether a candidate batch of `(records, bytes)` can be delivered at `now`.
    ///
    /// Implements Kafka-style forward-progress semantics: when no record has been delivered
    /// since the last `DEMAND` or `WINDOW_UPDATE` (`delivered_since_credit == 0`) and at least
    /// 1 record and 1 byte of credit remain, a single record (`records == 1`) is permitted even
    /// if `bytes > remaining_bytes`, preventing permanent head-of-line stalls on oversized records.
    #[must_use]
    pub fn can_deliver_batch(&self, now: u64, records: u32, bytes: u32) -> bool {
        if !self.can_deliver(now) || records == 0 {
            return false;
        }
        if records <= self.remaining_records && bytes <= self.remaining_bytes {
            return true;
        }
        // Forward-progress guarantee: allow a single oversized record on a fresh credit grant.
        records == 1 && self.delivered_since_credit == 0
    }

    /// Whether this stream can accept an unsolicited push delivery on newly published records.
    ///
    /// Continuous streams always accept pushes while credits remain; non-continuous (pull)
    /// streams only accept a push if they have not yet delivered any record since `grant`.
    #[must_use]
    pub fn can_push(&self, now: u64) -> bool {
        self.can_deliver(now) && (self.continuous || self.delivered_since_credit == 0)
    }

    /// Deduct delivered batch credits from the window.
    ///
    /// When `records == 1` and `delivered_since_credit == 0` with at least 1 record and 1 byte
    /// of credit available, an oversized single record is permitted and saturates
    /// `remaining_bytes` to `0` to guarantee forward progress.
    pub fn deduct(&mut self, records: u32, bytes: u32, now: u64) -> Result<(), DemandError> {
        if !self.window_open {
            return Err(DemandError::WindowNotOpen);
        }
        if let Some(deadline) = self.wait_deadline
            && now >= deadline
        {
            return Err(DemandError::WindowExpired { deadline });
        }

        let single_record_forward_progress = records == 1
            && self.delivered_since_credit == 0
            && self.remaining_records >= 1
            && self.remaining_bytes >= 1;

        if !single_record_forward_progress
            && (records > self.remaining_records || bytes > self.remaining_bytes)
        {
            return Err(DemandError::CreditExceeded {
                requested_records: records,
                available_records: self.remaining_records,
                requested_bytes: bytes,
                available_bytes: self.remaining_bytes,
            });
        }

        self.remaining_records = self.remaining_records.saturating_sub(records);
        self.remaining_bytes = self.remaining_bytes.saturating_sub(bytes);
        self.delivered_since_credit = self.delivered_since_credit.saturating_add(records);
        Ok(())
    }

    #[must_use]
    pub fn remaining_records(&self) -> u32 {
        self.remaining_records
    }

    #[must_use]
    pub fn remaining_bytes(&self) -> u32 {
        self.remaining_bytes
    }

    #[must_use]
    pub fn is_continuous(&self) -> bool {
        self.continuous
    }

    #[must_use]
    pub fn is_window_open(&self) -> bool {
        self.window_open
    }

    #[must_use]
    pub fn delivered_since_credit(&self) -> u32 {
        self.delivered_since_credit
    }
}
