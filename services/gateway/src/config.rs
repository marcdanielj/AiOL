use anyhow::Result;
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct GatewayConfig {
    pub listen_addr: String,
    pub heartbeat_interval_secs: u64,
    pub idle_timeout_secs: u64,
    pub max_connections: usize,
    pub max_frame_size_bytes: usize,
    pub auth_service_url: String,
    pub router_service_url: String,
    pub redis_url: String,
    pub tls_cert_path: Option<String>,
    pub tls_key_path: Option<String>,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            listen_addr: "0.0.0.0:9000".to_string(),
            heartbeat_interval_secs: 15,
            idle_timeout_secs: 120,
            max_connections: 50_000,
            max_frame_size_bytes: 1_048_576, // 1MB
            auth_service_url: "http://auth:50051".to_string(),
            router_service_url: "http://router:50052".to_string(),
            redis_url: "redis://redis:6379".to_string(),
            tls_cert_path: None,
            tls_key_path: None,
        }
    }
}

impl GatewayConfig {
    pub fn load() -> Result<Self> {
        let cfg = config::Config::builder()
            .add_source(config::File::with_name("config/gateway").required(false))
            .add_source(config::Environment::with_prefix("AIOL_GATEWAY"))
            .build()?;

        let config: GatewayConfig = cfg.try_deserialize().unwrap_or_default();
        Ok(config)
    }
}
