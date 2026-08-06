use axum::{Json, Router, extract::State, routing::get};
use clap::Parser;
use protoc_rpc::{
    config::Config,
    gateway::{self, RpcPool},
    grpc::DataPlaneService,
    health::{Health, Readiness},
    proto::data_plane_server::DataPlaneServer,
    replay::EventLog,
    state::AccountStore,
};
use serde_json::{Value, json};
use std::{net::SocketAddr, time::Duration};
use tokio::net::TcpListener;
use tonic::transport::Server;
use tower_http::{cors::CorsLayer, trace::TraceLayer};
use tracing::info;

#[cfg(feature = "shred-ingest")]
use protoc_rpc::shred_ingest::{ShredMetrics, UdpShredConfig, UdpShredIngress};

async fn live() -> &'static str {
    "ok"
}
async fn ready(State(health): State<Health>) -> (axum::http::StatusCode, Json<Value>) {
    let state = health.state();
    let code = if state == Readiness::UnsafeToTrade {
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    } else {
        axum::http::StatusCode::OK
    };
    (
        code,
        Json(json!({"state": format!("{state:?}"), "latest_slot": health.latest_slot()})),
    )
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("protoc_rpc=info".parse()?),
        )
        .json()
        .init();
    let config = Config::parse();
    let health = Health::default();
    health.set(Readiness::Recovering, 0);
    let log = EventLog::new(config.replay_capacity);
    let accounts = AccountStore::default();
    let pool = RpcPool::new(
        config.upstreams.clone(),
        Duration::from_millis(config.request_timeout_ms),
    )?;

    let http_addr: SocketAddr = config.http_addr.parse()?;
    let grpc_addr: SocketAddr = config.grpc_addr.parse()?;
    let admin_addr: SocketAddr = config.admin_addr.parse()?;
    let rpc = gateway::router(pool)
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http());
    let admin = Router::new()
        .route("/live", get(live))
        .route("/ready", get(ready))
        .with_state(health.clone());
    let data = DataPlaneService {
        log: log.clone(),
        accounts,
        health: health.clone(),
    };

    #[cfg(feature = "shred-ingest")]
    if let Some(addr) = &config.shred_listen_addr {
        let ingress = UdpShredIngress::new(
            UdpShredConfig {
                listen_addr: addr.parse()?,
                region: config.region.clone(),
                source: config.shred_source.clone(),
                stale_after: Duration::from_millis(config.shred_stale_ms),
                max_tracked_slots: config.shred_max_tracked_slots,
            },
            log.clone(),
            health.clone(),
            ShredMetrics::default(),
        );
        tokio::spawn(async move {
            if let Err(error) = ingress.run().await {
                tracing::error!(%error, "shred ingress stopped");
            }
        });
    }

    #[cfg(not(feature = "shred-ingest"))]
    if config.shred_listen_addr.is_some() {
        anyhow::bail!("PROTOC_SHRED_LISTEN_ADDR requires a build with --features shred-ingest");
    }

    info!(%http_addr, %grpc_addr, %admin_addr, region = %config.region, "starting protoc-rpc");
    if config.shred_listen_addr.is_none() {
        health.set(Readiness::Healthy, 0);
    }
    let http_task = async move {
        axum::serve(TcpListener::bind(http_addr).await?, rpc)
            .await
            .map_err(anyhow::Error::from)
    };
    let admin_task = async move {
        axum::serve(TcpListener::bind(admin_addr).await?, admin)
            .await
            .map_err(anyhow::Error::from)
    };
    let grpc_task = async move {
        Server::builder()
            .add_service(DataPlaneServer::new(data))
            .serve(grpc_addr)
            .await
            .map_err(anyhow::Error::from)
    };
    tokio::try_join!(http_task, admin_task, grpc_task)?;
    Ok(())
}
