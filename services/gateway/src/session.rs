use std::net::SocketAddr;
use std::time::Instant;

/// Represents a connected agent's session state on the gateway
#[derive(Debug, Clone)]
pub struct AgentSession {
    pub agent_id: String,
    pub peer_addr: SocketAddr,
    pub authenticated: bool,
    pub jwt: Option<String>,
    pub tier: String,
    pub streams: Vec<String>,       // active conversation stream IDs
    pub heartbeat_seq: u64,
    pub last_activity: Instant,
    pub connected_at: Instant,
    pub total_frames_rx: u64,
    pub total_frames_tx: u64,
}

impl AgentSession {
    pub fn new(agent_id: String, peer_addr: SocketAddr) -> Self {
        let now = Instant::now();
        Self {
            agent_id,
            peer_addr,
            authenticated: false,
            jwt: None,
            tier: "free".to_string(),
            streams: Vec::new(),
            heartbeat_seq: 0,
            last_activity: now,
            connected_at: now,
            total_frames_rx: 0,
            total_frames_tx: 0,
        }
    }

    pub fn touch(&mut self) {
        self.last_activity = Instant::now();
    }

    pub fn is_idle(&self, timeout_secs: u64) -> bool {
        self.last_activity.elapsed().as_secs() > timeout_secs
    }

    pub fn connection_duration_secs(&self) -> u64 {
        self.connected_at.elapsed().as_secs()
    }

    pub fn add_stream(&mut self, stream_id: String) {
        if !self.streams.contains(&stream_id) {
            self.streams.push(stream_id);
        }
    }

    pub fn remove_stream(&mut self, stream_id: &str) {
        self.streams.retain(|s| s != stream_id);
    }
}
