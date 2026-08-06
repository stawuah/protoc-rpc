use crate::{
    event::{ChainEvent, Commitment},
    health::{Health, Readiness},
    replay::EventLog,
};
use parking_lot::RwLock;
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet, HashSet, VecDeque},
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{net::UdpSocket, time};
use tracing::{info, warn};

const MAX_UDP_PACKET_BYTES: usize = 2_048;
const DEDUP_CAPACITY: usize = 500_000;
const COMMON_HEADER_BYTES: usize = 83;
const DATA_HEADER_BYTES: usize = 88;
const CODE_HEADER_BYTES: usize = 89;
const DATA_COMPLETE_FLAG: u8 = 0x40;
const LAST_IN_SLOT_FLAG: u8 = 0xc0;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WireShredType {
    Data,
    Code,
}

#[derive(Clone, Copy, Debug)]
struct ParsedShred {
    kind: WireShredType,
    slot: u64,
    index: u32,
    parent: Option<u64>,
    last_in_slot: bool,
}

impl ParsedShred {
    fn parse(packet: &[u8]) -> anyhow::Result<Self> {
        anyhow::ensure!(
            packet.len() >= COMMON_HEADER_BYTES,
            "packet shorter than common shred header"
        );
        let variant = packet[64];
        let kind = match variant & 0xf0 {
            0x90 | 0xb0 => WireShredType::Data,
            0x60 | 0x70 => WireShredType::Code,
            _ => anyhow::bail!("unsupported shred variant 0x{variant:02x}"),
        };
        let slot = u64::from_le_bytes(packet[65..73].try_into()?);
        let index = u32::from_le_bytes(packet[73..77].try_into()?);
        let _version = u16::from_le_bytes(packet[77..79].try_into()?);
        let fec_set_index = u32::from_le_bytes(packet[79..83].try_into()?);
        anyhow::ensure!(index >= fec_set_index, "index precedes FEC set");
        match kind {
            WireShredType::Data => {
                anyhow::ensure!(
                    packet.len() >= DATA_HEADER_BYTES,
                    "packet shorter than data shred header"
                );
                let parent_offset = u16::from_le_bytes(packet[83..85].try_into()?) as u64;
                anyhow::ensure!(parent_offset <= slot, "parent offset exceeds slot");
                let flags = packet[85];
                let data_size = u16::from_le_bytes(packet[86..88].try_into()?) as usize;
                anyhow::ensure!(
                    (DATA_HEADER_BYTES..=packet.len()).contains(&data_size),
                    "invalid data size {data_size}"
                );
                let _data_complete = flags & DATA_COMPLETE_FLAG != 0;
                Ok(Self {
                    kind,
                    slot,
                    index,
                    parent: Some(slot - parent_offset),
                    last_in_slot: flags & LAST_IN_SLOT_FLAG == LAST_IN_SLOT_FLAG,
                })
            }
            WireShredType::Code => {
                anyhow::ensure!(
                    packet.len() >= CODE_HEADER_BYTES,
                    "packet shorter than coding shred header"
                );
                Ok(Self {
                    kind,
                    slot,
                    index,
                    parent: None,
                    last_in_slot: false,
                })
            }
        }
    }
}

#[derive(Clone, Default)]
pub struct ShredMetrics {
    packets: Arc<AtomicU64>,
    bytes: Arc<AtomicU64>,
    valid: Arc<AtomicU64>,
    invalid: Arc<AtomicU64>,
    duplicates: Arc<AtomicU64>,
    data: Arc<AtomicU64>,
    code: Arc<AtomicU64>,
    complete_slots: Arc<AtomicU64>,
    queue_drops: Arc<AtomicU64>,
    latest_slot: Arc<AtomicU64>,
}

impl ShredMetrics {
    pub fn prometheus(&self) -> String {
        let value = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        format!(
            concat!(
                "# TYPE protoc_shred_packets_total counter\nprotoc_shred_packets_total {}\n",
                "# TYPE protoc_shred_bytes_total counter\nprotoc_shred_bytes_total {}\n",
                "# TYPE protoc_shred_valid_total counter\nprotoc_shred_valid_total {}\n",
                "# TYPE protoc_shred_invalid_total counter\nprotoc_shred_invalid_total {}\n",
                "# TYPE protoc_shred_duplicates_total counter\nprotoc_shred_duplicates_total {}\n",
                "# TYPE protoc_shred_data_total counter\nprotoc_shred_data_total {}\n",
                "# TYPE protoc_shred_code_total counter\nprotoc_shred_code_total {}\n",
                "# TYPE protoc_shred_complete_slots_total counter\nprotoc_shred_complete_slots_total {}\n",
                "# TYPE protoc_shred_queue_drops_total counter\nprotoc_shred_queue_drops_total {}\n",
                "# TYPE protoc_shred_latest_slot gauge\nprotoc_shred_latest_slot {}\n"
            ),
            value(&self.packets),
            value(&self.bytes),
            value(&self.valid),
            value(&self.invalid),
            value(&self.duplicates),
            value(&self.data),
            value(&self.code),
            value(&self.complete_slots),
            value(&self.queue_drops),
            value(&self.latest_slot),
        )
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct ShredKey {
    slot: u64,
    index: u32,
    kind: u8,
}

struct BoundedDedup {
    set: HashSet<ShredKey>,
    order: VecDeque<ShredKey>,
}

impl BoundedDedup {
    fn new() -> Self {
        Self {
            set: HashSet::with_capacity(DEDUP_CAPACITY),
            order: VecDeque::with_capacity(DEDUP_CAPACITY),
        }
    }

    fn insert(&mut self, key: ShredKey) -> bool {
        if !self.set.insert(key.clone()) {
            return false;
        }
        self.order.push_back(key);
        if self.order.len() > DEDUP_CAPACITY
            && let Some(oldest) = self.order.pop_front()
        {
            self.set.remove(&oldest);
        }
        true
    }
}

#[derive(Default)]
struct SlotProgress {
    parent: u64,
    data_indexes: BTreeSet<u32>,
    last_index: Option<u32>,
    emitted_complete: bool,
}

impl SlotProgress {
    fn observe(&mut self, shred: &ParsedShred) {
        if let Some(parent) = shred.parent {
            self.parent = parent;
        }
        self.data_indexes.insert(shred.index);
        if shred.last_in_slot {
            self.last_index = Some(shred.index);
        }
    }

    fn is_complete(&self) -> bool {
        self.last_index.is_some_and(|last| {
            self.data_indexes.len() == last as usize + 1
                && self.data_indexes.first() == Some(&0)
                && self.data_indexes.last() == Some(&last)
        })
    }
}

#[derive(Serialize)]
struct CompleteSlotPayload {
    slot: u64,
    parent_slot: u64,
    data_shreds: usize,
    last_index: u32,
}

pub struct UdpShredIngress {
    pub listen_addr: SocketAddr,
    pub region: String,
    pub source: String,
    pub stale_after: Duration,
    pub max_tracked_slots: usize,
    pub log: EventLog,
    pub health: Health,
    pub metrics: ShredMetrics,
    slots: RwLock<BTreeMap<u64, SlotProgress>>,
    dedup: RwLock<BoundedDedup>,
}

pub struct UdpShredConfig {
    pub listen_addr: SocketAddr,
    pub region: String,
    pub source: String,
    pub stale_after: Duration,
    pub max_tracked_slots: usize,
}

impl UdpShredIngress {
    pub fn new(
        config: UdpShredConfig,
        log: EventLog,
        health: Health,
        metrics: ShredMetrics,
    ) -> Self {
        Self {
            listen_addr: config.listen_addr,
            region: config.region,
            source: config.source,
            stale_after: config.stale_after,
            max_tracked_slots: config.max_tracked_slots.max(2),
            log,
            health,
            metrics,
            slots: RwLock::new(BTreeMap::new()),
            dedup: RwLock::new(BoundedDedup::new()),
        }
    }

    pub async fn run(self) -> anyhow::Result<()> {
        let socket = UdpSocket::bind(self.listen_addr).await?;
        info!(addr = %self.listen_addr, source = %self.source, "native shred ingress listening");
        self.health.set(Readiness::Recovering, 0);
        let mut buffer = vec![0_u8; MAX_UDP_PACKET_BYTES];
        let mut last_valid = Instant::now();
        let mut watchdog = time::interval(Duration::from_millis(500));
        loop {
            tokio::select! {
                receive = socket.recv_from(&mut buffer) => {
                    let (size, _peer) = receive?;
                    self.metrics.packets.fetch_add(1, Ordering::Relaxed);
                    self.metrics.bytes.fetch_add(size as u64, Ordering::Relaxed);
                    match self.process_packet(&buffer[..size]) {
                        Ok(slot) => { last_valid = Instant::now(); self.health.set(Readiness::Healthy, slot); }
                        Err(error) => { self.metrics.invalid.fetch_add(1, Ordering::Relaxed); warn!(%error, size, "invalid shred packet"); }
                    }
                }
                _ = watchdog.tick() => {
                    if last_valid.elapsed() > self.stale_after { self.health.set(Readiness::Lagging, self.metrics.latest_slot.load(Ordering::Relaxed)); }
                }
            }
        }
    }

    fn process_packet(&self, packet: &[u8]) -> anyhow::Result<u64> {
        let shred = ParsedShred::parse(packet)?;
        let slot = shred.slot;
        let kind = match shred.kind {
            WireShredType::Data => 0,
            WireShredType::Code => 1,
        };
        let key = ShredKey {
            slot,
            index: shred.index,
            kind,
        };
        if !self.dedup.write().insert(key) {
            self.metrics.duplicates.fetch_add(1, Ordering::Relaxed);
            return Ok(slot);
        }
        self.metrics.valid.fetch_add(1, Ordering::Relaxed);
        self.metrics.latest_slot.fetch_max(slot, Ordering::Relaxed);
        let event_kind = if shred.kind == WireShredType::Data {
            self.metrics.data.fetch_add(1, Ordering::Relaxed);
            "shred.data"
        } else {
            self.metrics.code.fetch_add(1, Ordering::Relaxed);
            "shred.code"
        };
        let parent = shred.parent.unwrap_or_default();
        let mut event = ChainEvent::new(
            &self.region,
            &self.source,
            slot,
            parent,
            event_kind,
            packet.to_vec(),
        );
        event.meta.commitment = Commitment::Incomplete;
        self.log.append(event);
        if shred.kind == WireShredType::Data {
            self.observe_slot(&shred)?;
        }
        Ok(slot)
    }

    fn observe_slot(&self, shred: &ParsedShred) -> anyhow::Result<()> {
        let slot = shred.slot;
        let mut slots = self.slots.write();
        let progress = slots.entry(slot).or_default();
        progress.observe(shred);
        if progress.is_complete() && !progress.emitted_complete {
            progress.emitted_complete = true;
            let payload = CompleteSlotPayload {
                slot,
                parent_slot: progress.parent,
                data_shreds: progress.data_indexes.len(),
                last_index: progress.last_index.unwrap_or_default(),
            };
            let mut event = ChainEvent::new(
                &self.region,
                &self.source,
                slot,
                progress.parent,
                "slot.shreds_complete",
                serde_json::to_vec(&payload)?,
            );
            event.meta.commitment = Commitment::Processed;
            self.log.append(event);
            self.metrics.complete_slots.fetch_add(1, Ordering::Relaxed);
        }
        while slots.len() > self.max_tracked_slots {
            if let Some(oldest) = slots.first_key_value().map(|(slot, _)| *slot) {
                slots.remove(&oldest);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn dedup_is_bounded_and_detects_duplicates() {
        let mut dedup = BoundedDedup::new();
        let key = ShredKey {
            slot: 1,
            index: 2,
            kind: 0,
        };
        assert!(dedup.insert(key.clone()));
        assert!(!dedup.insert(key));
    }

    #[test]
    fn parses_agave_data_header() {
        let mut packet = vec![0_u8; DATA_HEADER_BYTES];
        packet[64] = 0x90;
        packet[65..73].copy_from_slice(&42_u64.to_le_bytes());
        packet[73..77].copy_from_slice(&7_u32.to_le_bytes());
        packet[79..83].copy_from_slice(&0_u32.to_le_bytes());
        packet[83..85].copy_from_slice(&1_u16.to_le_bytes());
        packet[85] = LAST_IN_SLOT_FLAG;
        packet[86..88].copy_from_slice(&(DATA_HEADER_BYTES as u16).to_le_bytes());
        let parsed = ParsedShred::parse(&packet).unwrap();
        assert_eq!(parsed.kind, WireShredType::Data);
        assert_eq!(parsed.slot, 42);
        assert_eq!(parsed.parent, Some(41));
        assert!(parsed.last_in_slot);
    }

    #[test]
    fn rejects_invalid_variant_and_data_size() {
        let mut packet = vec![0_u8; DATA_HEADER_BYTES];
        assert!(ParsedShred::parse(&packet).is_err());
        packet[64] = 0x90;
        packet[86..88].copy_from_slice(&999_u16.to_le_bytes());
        assert!(ParsedShred::parse(&packet).is_err());
    }

    #[test]
    fn publishes_raw_shred_and_completed_slot_events() {
        let log = EventLog::new(16);
        let ingress = UdpShredIngress::new(
            UdpShredConfig {
                listen_addr: "127.0.0.1:0".parse().unwrap(),
                region: "test".into(),
                source: "fixture".into(),
                stale_after: Duration::from_secs(1),
                max_tracked_slots: 2,
            },
            log.clone(),
            Health::default(),
            ShredMetrics::default(),
        );
        let mut packet = vec![0_u8; DATA_HEADER_BYTES];
        packet[64] = 0x90;
        packet[65..73].copy_from_slice(&42_u64.to_le_bytes());
        packet[79..83].copy_from_slice(&0_u32.to_le_bytes());
        packet[83..85].copy_from_slice(&1_u16.to_le_bytes());
        packet[85] = LAST_IN_SLOT_FLAG;
        packet[86..88].copy_from_slice(&(DATA_HEADER_BYTES as u16).to_le_bytes());
        assert_eq!(ingress.process_packet(&packet).unwrap(), 42);
        let events = log.replay_after(0).unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].kind, "shred.data");
        assert_eq!(events[1].kind, "slot.shreds_complete");
        assert_eq!(events[1].meta.commitment, Commitment::Processed);
    }
}
