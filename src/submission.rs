use async_trait::async_trait;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
pub enum SubmissionState {
    Submitted,
    Observed,
    Processed,
    Confirmed,
    Finalized,
    Failed(String),
    Expired,
    ForkedOut,
}

#[derive(Clone, Debug)]
pub struct SignedTransaction {
    pub signature: String,
    pub wire_bytes: Arc<[u8]>,
    pub last_valid_block_height: u64,
}

#[async_trait]
pub trait TransactionSender: Send + Sync {
    async fn send(&self, transaction: &SignedTransaction) -> anyhow::Result<()>;
}

#[derive(Clone, Default)]
pub struct SubmissionTracker {
    states: Arc<DashMap<String, SubmissionState>>,
}
impl SubmissionTracker {
    pub fn begin(&self, signature: &str) -> bool {
        self.states
            .insert(signature.into(), SubmissionState::Submitted)
            .is_none()
    }
    pub fn transition(&self, signature: &str, state: SubmissionState) {
        self.states.insert(signature.into(), state);
    }
    pub fn get(&self, signature: &str) -> Option<SubmissionState> {
        self.states.get(signature).map(|v| v.clone())
    }
}

pub struct RacingSender {
    pub tpu: Arc<dyn TransactionSender>,
    pub rpc_fallbacks: Vec<Arc<dyn TransactionSender>>,
}
impl RacingSender {
    pub async fn send(&self, tx: &SignedTransaction) -> anyhow::Result<()> {
        if self.tpu.send(tx).await.is_ok() {
            return Ok(());
        }
        for fallback in &self.rpc_fallbacks {
            if fallback.send(tx).await.is_ok() {
                return Ok(());
            }
        }
        anyhow::bail!("all transaction submission paths failed")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn deduplicates_signatures() {
        let t = SubmissionTracker::default();
        assert!(t.begin("sig"));
        assert!(!t.begin("sig"));
    }
}
