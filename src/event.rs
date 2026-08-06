use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub enum Commitment {
    #[default]
    Incomplete,
    Processed,
    Confirmed,
    Finalized,
    Dead,
    RolledBack,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EventMeta {
    pub event_id: String,
    pub region: String,
    pub source: String,
    pub sequence: u64,
    pub slot: u64,
    pub parent_slot: u64,
    pub commitment: Commitment,
    pub observed_at_unix_nanos: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChainEvent {
    pub meta: EventMeta,
    pub kind: String,
    pub payload: Vec<u8>,
    pub account_keys: Vec<String>,
    pub program_ids: Vec<String>,
}

impl ChainEvent {
    pub fn new(
        region: &str,
        source: &str,
        slot: u64,
        parent_slot: u64,
        kind: &str,
        payload: Vec<u8>,
    ) -> Self {
        let observed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as i64;
        let mut hash = Sha256::new();
        hash.update(source.as_bytes());
        hash.update(slot.to_le_bytes());
        hash.update(kind.as_bytes());
        hash.update(&payload);
        Self {
            meta: EventMeta {
                event_id: hex::encode(hash.finalize()),
                region: region.into(),
                source: source.into(),
                sequence: 0,
                slot,
                parent_slot,
                commitment: Commitment::Incomplete,
                observed_at_unix_nanos: observed,
            },
            kind: kind.into(),
            payload,
            account_keys: vec![],
            program_ids: vec![],
        }
    }
}
