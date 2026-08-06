use crate::event::ChainEvent;
use parking_lot::RwLock;
use std::{
    collections::VecDeque,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::broadcast;

#[derive(Clone)]
pub struct EventLog {
    inner: Arc<RwLock<VecDeque<ChainEvent>>>,
    capacity: usize,
    head: Arc<AtomicU64>,
    tx: broadcast::Sender<ChainEvent>,
}

#[derive(Debug, thiserror::Error)]
pub enum ReplayError {
    #[error("requested cursor {requested} is older than retained cursor {oldest}")]
    Gap { requested: u64, oldest: u64 },
}

impl EventLog {
    pub fn new(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(capacity.clamp(16, 65_536));
        Self {
            inner: Arc::new(RwLock::new(VecDeque::with_capacity(capacity))),
            capacity,
            head: Arc::new(AtomicU64::new(0)),
            tx,
        }
    }
    pub fn append(&self, mut event: ChainEvent) -> u64 {
        let seq = self.head.fetch_add(1, Ordering::SeqCst) + 1;
        event.meta.sequence = seq;
        let mut log = self.inner.write();
        if log.len() == self.capacity {
            log.pop_front();
        }
        log.push_back(event.clone());
        drop(log);
        let _ = self.tx.send(event);
        seq
    }
    pub fn replay_after(&self, cursor: u64) -> Result<Vec<ChainEvent>, ReplayError> {
        let log = self.inner.read();
        if let Some(first) = log.front()
            && cursor.saturating_add(1) < first.meta.sequence
        {
            return Err(ReplayError::Gap {
                requested: cursor,
                oldest: first.meta.sequence,
            });
        }
        Ok(log
            .iter()
            .filter(|e| e.meta.sequence > cursor)
            .cloned()
            .collect())
    }
    pub fn subscribe(&self) -> broadcast::Receiver<ChainEvent> {
        self.tx.subscribe()
    }
    pub fn head(&self) -> u64 {
        self.head.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reports_replay_gaps() {
        let log = EventLog::new(2);
        for slot in 1..=3 {
            log.append(ChainEvent::new("r", "test", slot, slot - 1, "slot", vec![]));
        }
        assert!(matches!(
            log.replay_after(0),
            Err(ReplayError::Gap { oldest: 2, .. })
        ));
        assert_eq!(log.replay_after(1).unwrap().len(), 2);
    }
}
