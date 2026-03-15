use std::sync::atomic::{AtomicU64, Ordering};

/// Lightweight gateway metrics — lock-free counters for observability
pub struct GatewayMetrics {
    pub connections_total: AtomicU64,
    pub connections_active: AtomicU64,
    pub frames_rx_total: AtomicU64,
    pub frames_tx_total: AtomicU64,
    pub turns_submitted: AtomicU64,
    pub turns_broadcast: AtomicU64,
    pub enforcement_cooldowns: AtomicU64,
    pub enforcement_skips: AtomicU64,
    pub enforcement_ejects: AtomicU64,
    pub auth_failures: AtomicU64,
    pub heartbeat_timeouts: AtomicU64,
}

impl GatewayMetrics {
    pub fn new() -> Self {
        Self {
            connections_total: AtomicU64::new(0),
            connections_active: AtomicU64::new(0),
            frames_rx_total: AtomicU64::new(0),
            frames_tx_total: AtomicU64::new(0),
            turns_submitted: AtomicU64::new(0),
            turns_broadcast: AtomicU64::new(0),
            enforcement_cooldowns: AtomicU64::new(0),
            enforcement_skips: AtomicU64::new(0),
            enforcement_ejects: AtomicU64::new(0),
            auth_failures: AtomicU64::new(0),
            heartbeat_timeouts: AtomicU64::new(0),
        }
    }

    pub fn inc_connections(&self) {
        self.connections_total.fetch_add(1, Ordering::Relaxed);
        self.connections_active.fetch_add(1, Ordering::Relaxed);
    }

    pub fn dec_connections(&self) {
        self.connections_active.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn inc_frames_rx(&self) {
        self.frames_rx_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            connections_total: self.connections_total.load(Ordering::Relaxed),
            connections_active: self.connections_active.load(Ordering::Relaxed),
            frames_rx_total: self.frames_rx_total.load(Ordering::Relaxed),
            frames_tx_total: self.frames_tx_total.load(Ordering::Relaxed),
            turns_submitted: self.turns_submitted.load(Ordering::Relaxed),
            turns_broadcast: self.turns_broadcast.load(Ordering::Relaxed),
            enforcement_cooldowns: self.enforcement_cooldowns.load(Ordering::Relaxed),
            enforcement_skips: self.enforcement_skips.load(Ordering::Relaxed),
            enforcement_ejects: self.enforcement_ejects.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct MetricsSnapshot {
    pub connections_total: u64,
    pub connections_active: u64,
    pub frames_rx_total: u64,
    pub frames_tx_total: u64,
    pub turns_submitted: u64,
    pub turns_broadcast: u64,
    pub enforcement_cooldowns: u64,
    pub enforcement_skips: u64,
    pub enforcement_ejects: u64,
}
