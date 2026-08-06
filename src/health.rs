use std::sync::{
    Arc,
    atomic::{AtomicU8, AtomicU64, Ordering},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Readiness {
    Healthy = 0,
    Lagging = 1,
    Recovering = 2,
    UnsafeToTrade = 3,
}

#[derive(Clone, Default)]
pub struct Health {
    state: Arc<AtomicU8>,
    latest_slot: Arc<AtomicU64>,
}
impl Health {
    pub fn set(&self, state: Readiness, slot: u64) {
        self.state.store(state as u8, Ordering::Relaxed);
        self.latest_slot.store(slot, Ordering::Relaxed);
    }
    pub fn state(&self) -> Readiness {
        match self.state.load(Ordering::Relaxed) {
            0 => Readiness::Healthy,
            1 => Readiness::Lagging,
            2 => Readiness::Recovering,
            _ => Readiness::UnsafeToTrade,
        }
    }
    pub fn latest_slot(&self) -> u64 {
        self.latest_slot.load(Ordering::Relaxed)
    }
}
