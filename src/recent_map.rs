//! A bounded map that keeps its most recently inserted entries.

use std::{
    collections::{HashMap, VecDeque},
    hash::Hash,
    time::{Duration, Instant},
};

/// A map in insertion order. A re-insert counts as newest. Above the
/// capacity the oldest entry is evicted, and with a TTL every access first
/// removes expired entries from the old end. The caller passes `now`.
#[derive(Clone)]
pub(crate) struct RecentMap<K, V> {
    entries: HashMap<K, (V, Instant)>,
    order: VecDeque<K>,
    capacity: Option<usize>,
    ttl: Option<Duration>,
}

impl<K: Clone + Eq + Hash, V> RecentMap<K, V> {
    /// An empty map. `None` leaves that bound off.
    pub(crate) fn new(capacity: Option<usize>, ttl: Option<Duration>) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            capacity,
            ttl,
        }
    }

    /// The live value for `key`, after removing expired entries.
    pub(crate) fn get(&mut self, key: &K, now: Instant) -> Option<&V> {
        self.remove_expired(now);
        let ttl = self.ttl;
        self.entries
            .get(key)
            .filter(|(_, inserted_at)| ttl.is_none_or(|ttl| !expired(*inserted_at, ttl, now)))
            .map(|(value, _)| value)
    }

    /// Inserts `key` as the newest entry, evicting the oldest above the cap.
    pub(crate) fn insert(&mut self, key: K, value: V, now: Instant) {
        self.remove_expired(now);
        self.order.retain(|queued| queued != &key);
        self.order.push_back(key.clone());
        self.entries.insert(key, (value, now));
        let capacity = self.capacity.unwrap_or(usize::MAX);
        while self.entries.len() > capacity {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
    }

    /// Entries oldest first, expired ones included until the next access.
    pub(crate) fn iter(&self) -> impl DoubleEndedIterator<Item = (&K, &V)> {
        self.order.iter().filter_map(|key| {
            self.entries
                .get_key_value(key)
                .map(|(key, (value, _))| (key, value))
        })
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    fn remove_expired(&mut self, now: Instant) {
        let Some(ttl) = self.ttl else {
            return;
        };
        while let Some(oldest) = self.order.front() {
            if self
                .entries
                .get(oldest)
                .is_some_and(|(_, inserted_at)| !expired(*inserted_at, ttl, now))
            {
                break;
            }
            if let Some(oldest) = self.order.pop_front() {
                self.entries.remove(&oldest);
            }
        }
    }
}

impl<K: Clone + Eq + Hash> RecentMap<K, ()> {
    /// Records `key` and returns whether it was new.
    pub(crate) fn first(&mut self, key: K, now: Instant) -> bool {
        let first = self.get(&key, now).is_none();
        if first {
            self.insert(key, (), now);
        }
        first
    }
}

fn expired(inserted_at: Instant, ttl: Duration, now: Instant) -> bool {
    now.saturating_duration_since(inserted_at) >= ttl
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::collections::HashSet;

    #[test]
    fn a_reinsert_counts_as_newest_and_the_oldest_is_evicted_above_the_cap() {
        let now = Instant::now();
        let mut map = RecentMap::new(Some(2), None);
        map.insert(1, "a", now);
        map.insert(2, "b", now);
        map.insert(1, "c", now);
        map.insert(3, "d", now);

        assert_eq!(map.get(&2, now), None);
        assert_eq!(map.get(&1, now), Some(&"c"));
        assert_eq!(map.iter().map(|(key, _)| *key).collect::<Vec<_>>(), [1, 3]);
    }

    #[test]
    fn an_uncapped_map_with_a_ttl_removes_expired_entries() {
        let now = Instant::now();
        let ttl = Duration::from_secs(60);
        let mut map = RecentMap::new(None, Some(ttl));
        map.insert(1, None::<String>, now);
        map.insert(2, Some("she/her".to_owned()), now + Duration::from_secs(30));

        assert_eq!(map.get(&1, now + ttl - Duration::from_secs(1)), Some(&None));
        assert_eq!(map.get(&1, now + ttl), None);
        assert_eq!(map.len(), 1);
        assert_eq!(map.get(&2, now + ttl), Some(&Some("she/her".to_owned())));
        assert_eq!(map.get(&2, now + ttl + Duration::from_secs(30)), None);
        assert_eq!(map.len(), 0);
    }

    proptest! {
        #[test]
        fn order_and_map_remain_bijective_under_refreshes(
            keys in proptest::collection::vec(1u64..50, 1..120),
            capacity in 1usize..8,
        ) {
            let mut map = RecentMap::new(Some(capacity), Some(Duration::from_secs(300)));
            let now = Instant::now();
            for (index, key) in keys.into_iter().enumerate() {
                map.insert(key, index, now);

                let queued: HashSet<_> = map.order.iter().copied().collect();
                prop_assert_eq!(queued.len(), map.order.len());
                prop_assert_eq!(queued.len(), map.entries.len());
                prop_assert!(queued.iter().all(|key| map.entries.contains_key(key)));
                prop_assert!(map.entries.len() <= capacity);
            }
        }
    }
}
