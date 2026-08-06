use crate::event::Commitment;
use dashmap::DashMap;
use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

#[derive(Clone, Debug)]
pub struct AccountVersion {
    pub pubkey: String,
    pub owner: String,
    pub data: Arc<[u8]>,
    pub lamports: u64,
    pub slot: u64,
    pub write_version: u64,
    pub commitment: Commitment,
}

#[derive(Clone, Default)]
pub struct AccountStore {
    accounts: Arc<AccountVersions>,
    parents: Arc<DashMap<u64, u64>>,
    slot_status: Arc<DashMap<u64, Commitment>>,
}

type AccountVersions = DashMap<String, BTreeMap<(u64, u64), AccountVersion>>;

impl AccountStore {
    pub fn set_parent(&self, slot: u64, parent: u64) {
        self.parents.insert(slot, parent);
    }
    pub fn set_slot_status(&self, slot: u64, status: Commitment) {
        self.slot_status.insert(slot, status);
    }
    pub fn insert(&self, version: AccountVersion) {
        self.accounts
            .entry(version.pubkey.clone())
            .or_default()
            .insert((version.slot, version.write_version), version);
    }
    pub fn latest_at(&self, pubkey: &str, min_slot: u64) -> Option<AccountVersion> {
        self.accounts
            .get(pubkey)?
            .iter()
            .rev()
            .find(|((slot, _), v)| {
                *slot >= min_slot
                    && !matches!(v.commitment, Commitment::Dead | Commitment::RolledBack)
            })
            .map(|(_, v)| v.clone())
    }
    pub fn snapshot(
        &self,
        pubkeys: &[String],
        min_slot: u64,
    ) -> Option<HashMap<String, AccountVersion>> {
        let values: HashMap<_, _> = pubkeys
            .iter()
            .filter_map(|k| self.latest_at(k, min_slot).map(|v| (k.clone(), v)))
            .collect();
        (values.len() == pubkeys.len()).then_some(values)
    }
    pub fn rollback_slot(&self, slot: u64) {
        self.slot_status.insert(slot, Commitment::RolledBack);
        for mut versions in self.accounts.iter_mut() {
            for ((s, _), value) in versions.value_mut().iter_mut() {
                if *s == slot {
                    value.commitment = Commitment::RolledBack;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn excludes_rolled_back_versions() {
        let store = AccountStore::default();
        for slot in [10, 11] {
            store.insert(AccountVersion {
                pubkey: "A".into(),
                owner: "O".into(),
                data: Arc::from([]),
                lamports: slot,
                slot,
                write_version: 1,
                commitment: Commitment::Processed,
            });
        }
        store.rollback_slot(11);
        assert_eq!(store.latest_at("A", 0).unwrap().slot, 10);
        assert!(store.latest_at("A", 11).is_none());
    }
}
