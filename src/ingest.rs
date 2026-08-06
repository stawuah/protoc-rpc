use crate::event::ChainEvent;
use async_trait::async_trait;
use tokio::sync::mpsc;

#[derive(Debug, thiserror::Error)]
pub enum IngestError {
    #[error("ingest source stopped: {0}")]
    Stopped(String),
}

#[async_trait]
pub trait IngestSource: Send + Sync {
    fn name(&self) -> &'static str;
    async fn run(&self, output: mpsc::Sender<ChainEvent>) -> Result<(), IngestError>;
}

/// Integration boundary for native Turbine, DoubleZero, and Yellowstone sources.
/// Production adapters must emit stable source-level payloads and must not hide gaps.
pub struct ChannelSource {
    pub receiver: tokio::sync::Mutex<mpsc::Receiver<ChainEvent>>,
}

#[async_trait]
impl IngestSource for ChannelSource {
    fn name(&self) -> &'static str {
        "channel"
    }
    async fn run(&self, output: mpsc::Sender<ChainEvent>) -> Result<(), IngestError> {
        let mut input = self.receiver.lock().await;
        while let Some(event) = input.recv().await {
            output
                .send(event)
                .await
                .map_err(|e| IngestError::Stopped(e.to_string()))?;
        }
        Err(IngestError::Stopped("input closed".into()))
    }
}
