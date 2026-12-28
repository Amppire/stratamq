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
            wait_deadline: None,
            limits,
        }
    }

    /// Apply a new DEMAND command, resetting or initializing the credit window
    pub fn grant(&mut self, demand: DemandMessage, now: u64) {
        // Enforce server bounds to prevent integer overflow attacks
        self.remaining_records = demand.max_records.min(self.limits.max_demand_records);
        self.remaining_bytes = demand.max_bytes.min(self.limits.max_demand_bytes);
        self.continuous = demand.continuous;
        self.window_open = true;

        self.wait_deadline = if demand.wait_ms > 0 {
            Some(now.saturating_add(demand.wait_ms as u64))
        } else {
            None
        };
    }

    /// Replenish credits with WINDOW_UPDATE (saturating up to server limits).
    /// Returns `DemandError::WindowNotOpen` if no `DEMAND` window has been opened yet.
    pub fn replenish(&mut self, records: u32, bytes: u32) -> Result<(), DemandError> {
        if !self.window_open {
            return Err(DemandError::WindowNotOpen);
        }

        self.remaining_records = self
            .remaining_records
            .saturating_add(records)
            .min(self.limits.max_demand_records);

        self.remaining_bytes = self
            .remaining_bytes
            .saturating_add(bytes)
            .min(self.limits.max_demand_bytes);

        Ok(())
    }

    /// Check if at least 1 record and 1 byte can be delivered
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

    /// Deduct delivered batch credits from the window
    pub fn deduct(&mut self, records: u32, bytes: u32) -> Result<(), DemandError> {
        if records > self.remaining_records || bytes > self.remaining_bytes {
            return Err(DemandError::CreditExceeded {
                requested_records: records,
                available_records: self.remaining_records,
                requested_bytes: bytes,
                available_bytes: self.remaining_bytes,
            });
        }

        self.remaining_records = self.remaining_records.saturating_sub(records);
        self.remaining_bytes = self.remaining_bytes.saturating_sub(bytes);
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
}
