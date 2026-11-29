/*
 * Parseable Server (C) 2022 - 2025 Parseable, Inc.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 *
 */

//! Async locks looked up by key, for work that must be serialized per tenant
//! or per stream without making unrelated tenants or streams wait.

use std::hash::Hash;
use std::sync::Arc;

use dashmap::{DashMap, mapref::entry::Entry};
use tokio::sync::{Mutex, OwnedMutexGuard};

#[derive(Default)]
struct Slot {
    lock: Arc<Mutex<()>>,
    /// Tasks holding the lock or waiting for it
    users: usize,
}

/// One async mutex per key. A key's mutex exists only while a task holds it or
/// waits for it, so the map never holds more keys than there are such tasks,
/// whatever keys callers come up with.
pub struct KeyedLocks<K> {
    slots: DashMap<K, Slot>,
}

impl<K: Eq + Hash + Clone> Default for KeyedLocks<K> {
    fn default() -> Self {
        Self {
            slots: DashMap::new(),
        }
    }
}

impl<K: Eq + Hash + Clone> std::fmt::Debug for KeyedLocks<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyedLocks")
            .field("keys_in_use", &self.slots.len())
            .finish()
    }
}

impl<K: Eq + Hash + Clone> KeyedLocks<K> {
    /// Waits for the lock of `key`. Waiters of one key get it in the order
    /// they asked. Other keys are not waited for.
    pub async fn lock(&self, key: K) -> KeyedGuard<'_, K> {
        let lock = {
            let mut slot = self.slots.entry(key.clone()).or_default();
            slot.users += 1;
            slot.lock.clone()
        };
        // Counted from here on, so a caller that stops waiting (a dropped
        // request) is uncounted like one that got the lock and released it.
        let mut held = KeyedGuard {
            locks: self,
            key,
            guard: None,
        };
        held.guard = Some(lock.lock_owned().await);
        held
    }

    /// Keys with a holder or a waiter
    #[cfg(test)]
    pub fn keys_in_use(&self) -> usize {
        self.slots.len()
    }
}

/// Holds the lock of one key until dropped.
pub struct KeyedGuard<'a, K: Eq + Hash + Clone> {
    locks: &'a KeyedLocks<K>,
    key: K,
    guard: Option<OwnedMutexGuard<()>>,
}

impl<K: Eq + Hash + Clone> Drop for KeyedGuard<'_, K> {
    fn drop(&mut self) {
        // Unlock, then forget the key if no other task holds or awaits it
        self.guard.take();
        if let Entry::Occupied(mut slot) = self.locks.slots.entry(self.key.clone()) {
            slot.get_mut().users -= 1;
            if slot.get().users == 0 {
                slot.remove();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn one_key_is_held_by_one_task_and_other_keys_are_free() {
        let locks = KeyedLocks::default();
        let held = locks.lock("acme").await;

        // Another key does not wait
        let other = tokio::time::timeout(Duration::from_secs(5), locks.lock("globex"))
            .await
            .expect("an unrelated key is free");
        drop(other);

        // The same key waits until the holder is done
        let waiting = locks.lock("acme");
        tokio::pin!(waiting);
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        drop(held);
        let second = tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .expect("the lock is free once its holder is done");
        drop(second);
    }

    #[tokio::test]
    async fn a_key_is_kept_only_while_held_or_awaited() {
        let locks = KeyedLocks::default();
        assert_eq!(locks.keys_in_use(), 0);

        // Many keys used one after another leave nothing behind
        for key in 0..1000 {
            drop(locks.lock(key).await);
        }
        assert_eq!(locks.keys_in_use(), 0);

        let held = locks.lock(1).await;
        assert_eq!(locks.keys_in_use(), 1);
        {
            // A waiter that gives up, as a dropped request does
            let waiting = locks.lock(1);
            tokio::pin!(waiting);
            assert!(futures::poll!(waiting.as_mut()).is_pending());
            assert_eq!(locks.keys_in_use(), 1);
        }
        // The holder is still counted after the waiter left
        assert_eq!(locks.keys_in_use(), 1);
        let waiting = locks.lock(1);
        tokio::pin!(waiting);
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        drop(held);
        // The waiter keeps the key alive, and gets the same lock
        assert_eq!(locks.keys_in_use(), 1);
        drop(waiting.await);
        assert_eq!(locks.keys_in_use(), 0);
    }
}
