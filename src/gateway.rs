use axum::{
    Json, Router, extract::State, http::StatusCode, response::IntoResponse, routing::get,
    routing::post,
};
use reqwest::Client;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

#[derive(Clone)]
pub struct RpcPool {
    client: Client,
    upstreams: Arc<Vec<String>>,
    cursor: Arc<AtomicUsize>,
}

impl RpcPool {
    pub fn new(upstreams: Vec<String>, timeout: Duration) -> anyhow::Result<Self> {
        anyhow::ensure!(!upstreams.is_empty(), "at least one upstream is required");
        Ok(Self {
            client: Client::builder()
                .pool_max_idle_per_host(128)
                .timeout(timeout)
                .build()?,
            upstreams: Arc::new(upstreams),
            cursor: Arc::new(AtomicUsize::new(0)),
        })
    }
    pub async fn forward(&self, request: &Value) -> anyhow::Result<Value> {
        let start = self.cursor.fetch_add(1, Ordering::Relaxed);
        let mut last = None;
        for offset in 0..self.upstreams.len() {
            let upstream = &self.upstreams[(start + offset) % self.upstreams.len()];
            match self.client.post(upstream).json(request).send().await {
                Ok(response) if response.status().is_success() => {
                    return Ok(response.json().await?);
                }
                Ok(response) => {
                    last = Some(anyhow::anyhow!(
                        "upstream {upstream} returned {}",
                        response.status()
                    ))
                }
                Err(error) => last = Some(error.into()),
            }
        }
        Err(last.unwrap_or_else(|| anyhow::anyhow!("all upstreams unavailable")))
    }
}

async fn rpc(State(pool): State<RpcPool>, Json(request): Json<Value>) -> impl IntoResponse {
    match pool.forward(&request).await {
        Ok(value) => (StatusCode::OK, Json(value)),
        Err(error) => {
            let id = request.get("id").cloned().unwrap_or(Value::Null);
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(
                    json!({"jsonrpc":"2.0","id":id,"error":{"code":-32005,"message":"upstream unavailable","data":error.to_string()}}),
                ),
            )
        }
    }
}

async fn health() -> &'static str {
    "ok"
}

pub fn router(pool: RpcPool) -> Router {
    Router::new()
        .route("/", post(rpc))
        .route("/health", get(health))
        .with_state(pool)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_empty_pool() {
        assert!(RpcPool::new(vec![], Duration::from_secs(1)).is_err());
    }
}
