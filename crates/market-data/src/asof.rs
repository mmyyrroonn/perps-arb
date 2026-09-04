//! As-of join helpers: never read versions with `ingest_seq > decision`.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::hash::Hash;

use core_domain::IngestSeq;

/// Keyed version store for as-of joins.
///
/// For each key, versions are indexed by `IngestSeq`. Lookups at `decision`
/// return the latest value with `ingest_seq <= decision` (never future).
#[derive(Clone, Debug, Default)]
pub struct AsOfKeyedStore<K, V> {
    by_key: HashMap<K, BTreeMap<u64, V>>,
}

impl<K, V> AsOfKeyedStore<K, V>
where
    K: Eq + Hash,
{
    pub fn new() -> Self {
        Self {
            by_key: HashMap::new(),
        }
    }

    /// Insert or replace the value at `(key, seq)`.
    pub fn insert(&mut self, key: K, seq: IngestSeq, value: V) {
        self.by_key.entry(key).or_default().insert(seq.0, value);
    }

    /// Latest value for `key` with `ingest_seq <= decision`, if any.
    pub fn get_as_of(&self, key: &K, decision: IngestSeq) -> Option<&V> {
        let versions = self.by_key.get(key)?;
        versions.range(..=decision.0).next_back().map(|(_, v)| v)
    }

    /// Exact value for `key` at `seq`, if present.
    pub fn get_exact(&self, key: &K, seq: IngestSeq) -> Option<&V> {
        self.by_key.get(key)?.get(&seq.0)
    }

    /// All versions for `key` with `ingest_seq <= decision` (ascending).
    pub fn versions_as_of(
        &self,
        key: &K,
        decision: IngestSeq,
    ) -> impl Iterator<Item = (IngestSeq, &V)> {
        self.by_key
            .get(key)
            .into_iter()
            .flat_map(move |m| m.range(..=decision.0).map(|(&s, v)| (IngestSeq(s), v)))
    }

    /// Retain at most the newest `max_versions_per_key` versions for each key.
    ///
    /// Pruning is deliberately per key so updates to a hot feed never evict the
    /// latest retained state for an unrelated quiet feed.
    pub fn retain_latest_per_key(&mut self, max_versions_per_key: usize) {
        assert!(
            max_versions_per_key > 0,
            "as-of retention must keep at least one version per key"
        );
        for versions in self.by_key.values_mut() {
            while versions.len() > max_versions_per_key {
                versions.pop_first();
            }
        }
    }

    /// Deterministic retained-version diagnostic for one key.
    pub fn retained_version_count(&self, key: &K) -> usize {
        self.by_key.get(key).map_or(0, BTreeMap::len)
    }

    /// Remove the exact value for `key` and `seq`, if present.
    pub fn remove(&mut self, key: &K, seq: IngestSeq) -> Option<V> {
        self.by_key.get_mut(key)?.remove(&seq.0)
    }
}
