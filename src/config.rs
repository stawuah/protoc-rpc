use clap::Parser;

#[derive(Clone, Debug, Parser)]
#[command(
    name = "protoc-rpc",
    about = "Low-latency Solana RPC and trading data plane"
)]
pub struct Config {
    #[arg(long, env = "PROTOC_REGION", default_value = "local")]
    pub region: String,
    #[arg(long, env = "PROTOC_HTTP_ADDR", default_value = "0.0.0.0:8899")]
    pub http_addr: String,
    #[arg(long, env = "PROTOC_GRPC_ADDR", default_value = "0.0.0.0:10000")]
    pub grpc_addr: String,
    #[arg(long, env = "PROTOC_ADMIN_ADDR", default_value = "127.0.0.1:9090")]
    pub admin_addr: String,
    #[arg(long, env = "PROTOC_UPSTREAMS", value_delimiter = ',', required = true)]
    pub upstreams: Vec<String>,
    #[arg(long, env = "PROTOC_REPLAY_CAPACITY", default_value_t = 100_000)]
    pub replay_capacity: usize,
    #[arg(long, env = "PROTOC_REQUEST_TIMEOUT_MS", default_value_t = 1_500)]
    pub request_timeout_ms: u64,
    #[arg(long, env = "PROTOC_SHRED_LISTEN_ADDR")]
    pub shred_listen_addr: Option<String>,
    #[arg(long, env = "PROTOC_SHRED_SOURCE", default_value = "turbine")]
    pub shred_source: String,
    #[arg(long, env = "PROTOC_SHRED_STALE_MS", default_value_t = 2_000)]
    pub shred_stale_ms: u64,
    #[arg(long, env = "PROTOC_SHRED_MAX_TRACKED_SLOTS", default_value_t = 64)]
    pub shred_max_tracked_slots: usize,
}
