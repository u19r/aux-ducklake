use std::collections::BTreeMap;

/// Holds entries up to a total weight, and drops the least recently used first.
pub(crate) struct LruCache<K, V> {
    capacity: usize,
    weight: usize,
    entries: BTreeMap<K, LruCacheEntry<V>>,
    recency: BTreeMap<u64, K>,
    next_sequence: u64,
}

struct LruCacheEntry<V> {
    value: V,
    weight: usize,
    sequence: u64,
}

impl<K, V> LruCache<K, V>
where
    K: Clone + Ord,
    V: Clone,
{
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            weight: 0,
            entries: BTreeMap::new(),
            recency: BTreeMap::new(),
            next_sequence: 0,
        }
    }

    pub(crate) fn get(&mut self, key: &K) -> Option<V> {
        let entry = self.entries.get(key)?;
        let value = entry.value.clone();
        if self.recency.last_key_value().map(|(sequence, _)| *sequence) != Some(entry.sequence) {
            self.touch(key);
        }
        Some(value)
    }

    pub(crate) fn insert(&mut self, key: K, value: V) {
        self.insert_weighted(key, value, 1);
    }

    pub(crate) fn insert_weighted(&mut self, key: K, value: V, weight: usize) {
        self.remove(&key);
        if weight > self.capacity {
            return;
        }
        let sequence = self.next_recency_sequence();
        self.entries.insert(
            key.clone(),
            LruCacheEntry {
                value,
                weight,
                sequence,
            },
        );
        self.recency.insert(sequence, key);
        self.weight += weight;
        while self.weight > self.capacity {
            let (_, oldest) = self
                .recency
                .pop_first()
                .expect("each entry has a recency key");
            if let Some(entry) = self.entries.remove(&oldest) {
                self.weight -= entry.weight;
            }
        }
    }

    #[cfg_attr(not(feature = "foundationdb"), allow(dead_code))]
    pub(crate) fn keys(&self) -> impl Iterator<Item = &K> {
        self.entries.keys()
    }

    #[cfg_attr(not(feature = "foundationdb"), allow(dead_code))]
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.entries.iter().map(|(key, entry)| (key, &entry.value))
    }

    pub(crate) fn remove(&mut self, key: &K) {
        if let Some(entry) = self.entries.remove(key) {
            self.recency.remove(&entry.sequence);
            self.weight -= entry.weight;
        }
    }

    pub(crate) fn retain(&mut self, mut keep: impl FnMut(&K, &V) -> bool) {
        self.entries.retain(|key, entry| keep(key, &entry.value));
        self.recency.retain(|_, key| self.entries.contains_key(key));
        self.weight = self.entries.values().map(|entry| entry.weight).sum();
    }

    #[cfg(test)]
    pub(crate) fn assert_bounded(&self) {
        let weight = self
            .entries
            .values()
            .map(|entry| entry.weight)
            .sum::<usize>();
        assert_eq!(self.weight, weight);
        assert!(self.weight <= self.capacity);
        assert_eq!(self.recency.len(), self.entries.len());
    }

    fn touch(&mut self, key: &K) {
        let sequence = self.next_recency_sequence();
        if let Some(entry) = self.entries.get_mut(key) {
            self.recency.remove(&entry.sequence);
            entry.sequence = sequence;
            self.recency.insert(sequence, key.clone());
        }
    }

    fn next_recency_sequence(&mut self) -> u64 {
        let sequence = self.next_sequence;
        self.next_sequence = self.next_sequence.wrapping_add(1);
        sequence
    }
}
