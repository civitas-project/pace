#[cfg(test)]
mod tests {
    use super::*;
    use crate::resource::PageRoot;

    #[test]
    fn registration_publishes_each_effect_in_order() {
        let root = PageRoot::new(4096);
        let mut registry = EffectRegistry::new(&root).unwrap();
        let a = registry.register(10, &[1, 2]).unwrap();
        let b = registry.register(20, &[2]).unwrap();
        assert_eq!(registry.requests_for(1).collect::<Vec<_>>(), vec![a]);
        assert_eq!(registry.requests_for(2).collect::<Vec<_>>(), vec![a, b]);
        assert_eq!(registry.requests.get(a), Some(&10));
    }

    #[test]
    fn registration_failure_keeps_existing_effects_and_value() {
        for failure in 1..=4 {
            let root = PageRoot::new(4096);
            let mut registry = EffectRegistry::new(&root).unwrap();
            let old = registry.register(1, &[7]).unwrap();
            for _ in 1..SEGMENT_SIZE {
                registry.register(1, &[]).unwrap();
            }
            let before = (root.charged(), root.outstanding());
            root.fail_after(failure);
            let (error, value) = registry.register(42, &[7, 8, 9]).unwrap_err();
            assert_eq!(error, Error::BackendFailure);
            assert_eq!(value, 42);
            assert_eq!(registry.requests_for(7).collect::<Vec<_>>(), vec![old]);
            assert_eq!(registry.requests_for(8).count(), 0);
            assert_eq!((root.charged(), root.outstanding()), before);
        }
    }

    #[test]
    fn failed_batch_restores_new_segment_capacity() {
        let root = PageRoot::new(2 * std::mem::size_of::<Segment<'_, i32>>());
        let mut registry = RequestRegistry::new(&root).unwrap();
        let existing = registry.insert(10).unwrap();
        let before = (root.charged(), root.outstanding());
        let mut values = [Some(0); 8];
        let mut ids = [None; 8];
        assert!(registry.insert_batch(&mut values, &mut ids).is_err());
        assert_eq!(values, [Some(0); 8]);
        assert_eq!(ids, [None; 8]);
        assert_eq!(registry.get(existing), Some(&10));
        assert_eq!((root.charged(), root.outstanding()), before);
    }

    #[test]
    fn batch_fits_existing_capacity_without_backend_call() {
        let size = std::mem::size_of::<Segment<'_, i32>>();
        let root = PageRoot::new(size);
        let mut registry = RequestRegistry::new(&root).unwrap();
        let old = registry.insert(10).unwrap();
        let mut values = [Some(20), Some(30), Some(40)];
        let mut ids = [None; 3];
        registry.insert_batch(&mut values, &mut ids).unwrap();
        assert_eq!(root.backend_calls(), 1);
        assert_eq!(root.backend_peak(), size);
        assert_eq!(registry.get(old), Some(&10));
        for (id, value) in ids.into_iter().zip([20, 30, 40]) {
            assert_eq!(registry.get(id.unwrap()), Some(&value));
        }
    }

    #[test]
    fn batch_limit_counts_old_and_new_segments() {
        let size = std::mem::size_of::<Segment<'_, i32>>();
        for limit in [3 * size - 1, 3 * size, 3 * size + 1] {
            let root = PageRoot::new(limit);
            let mut registry = RequestRegistry::new(&root).unwrap();
            let old = registry.insert(10).unwrap();
            let mut values = [Some(20); 8];
            let mut ids = [None; 8];
            let result = registry.insert_batch(&mut values, &mut ids);
            if limit < 3 * size {
                assert!(matches!(result, Err(Error::LimitExceeded { .. })));
                assert_eq!(values, [Some(20); 8]);
                assert_eq!(ids, [None; 8]);
                assert_eq!((root.charged(), root.outstanding()), (size, size));
                assert_eq!(root.backend_calls(), 2);
                assert_eq!(root.backend_peak(), 2 * size);
                let reused = registry.insert(30).unwrap();
                assert_eq!(registry.get(reused), Some(&30));
                assert_eq!(root.backend_calls(), 2);
            } else {
                result.unwrap();
                assert_eq!(values, [None; 8]);
                for id in ids {
                    assert_eq!(registry.get(id.unwrap()), Some(&20));
                }
                assert_eq!((root.charged(), root.outstanding()), (3 * size, 3 * size));
                assert_eq!(root.backend_calls(), 3);
                assert_eq!(root.backend_peak(), 3 * size);
            }
            assert_eq!(registry.get(old), Some(&10));
            drop(registry);
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
        }
    }

    #[test]
    fn batch_backend_failures_restore_reusable_segment_state() {
        let segment_size = std::mem::size_of::<Segment<'_, i32>>();
        for failure in 1..=2 {
            let root = PageRoot::new(segment_size * 3);
            let mut registry = RequestRegistry::new(&root).unwrap();
            let old = registry.insert(10).unwrap();
            let before = (root.charged(), root.outstanding());
            let mut values = [Some(20); 8];
            let mut ids = [None; 8];
            root.fail_after(failure);
            assert_eq!(
                registry.insert_batch(&mut values, &mut ids),
                Err(Error::BackendFailure)
            );
            assert_eq!(values, [Some(20); 8]);
            assert_eq!(ids, [None; 8]);
            assert_eq!(registry.get(old), Some(&10));
            assert_eq!((root.charged(), root.outstanding()), before);
            assert_eq!(root.backend_calls(), 1 + failure);
            assert_eq!(root.backend_peak(), failure * segment_size);
            let reused = registry.insert(30).unwrap();
            assert_eq!(registry.get(reused), Some(&30));
            assert_eq!((root.charged(), root.outstanding()), before);
            assert_eq!(root.backend_calls(), 1 + failure);
        }
    }

    #[test]
    fn batch_publishes_values_and_reuses_capacity() {
        let root = PageRoot::new(4096);
        let mut registry = RequestRegistry::new(&root).unwrap();
        let existing = registry.insert(10).unwrap();
        let mut values = [Some(11), Some(12), Some(13), Some(14), Some(15)];
        let mut ids = [None; 5];
        registry.insert_batch(&mut values, &mut ids).unwrap();
        assert_eq!(values, [None; 5]);
        assert_eq!(registry.get(existing), Some(&10));
        for (id, value) in ids.into_iter().zip(11..=15) {
            assert_eq!(registry.get(id.unwrap()), Some(&value));
        }
    }

    #[test]
    fn second_request_uses_existing_segment() {
        let root = PageRoot::new(4096);
        let mut registry = RequestRegistry::new(&root).unwrap();
        let first = registry.insert(1).unwrap();
        let before = (root.charged(), root.outstanding());
        let second = registry.insert(2).unwrap();
        assert_eq!((root.charged(), root.outstanding()), before);
        assert_eq!(registry.get(first), Some(&1));
        assert_eq!(registry.get(second), Some(&2));
    }

    #[test]
    fn reuse_rejects_stale_and_foreign_ids_without_allocating() {
        let root = PageRoot::new(4096);
        let mut a = RequestRegistry::new(&root).unwrap();
        let mut b = RequestRegistry::new(&root).unwrap();
        let old = a.insert(10).unwrap();
        assert_eq!(a.remove(old), Some(10));
        let charged = root.charged();
        let new = a.insert(20).unwrap();
        assert_eq!(root.charged(), charged);
        assert_ne!(old, new);
        assert_eq!(a.get(old), None);
        assert_eq!(a.get(new), Some(&20));
        let other = b.insert(30).unwrap();
        assert_eq!(b.get(new), None);
        assert_eq!(a.get(other), None);
    }

    #[test]
    fn failed_growth_preserves_existing_entries_and_charge() {
        let root = PageRoot::new(4096);
        let mut registry = RequestRegistry::new(&root).unwrap();
        let id = registry.insert(1).unwrap();
        for _ in 1..SEGMENT_SIZE {
            registry.insert(1).unwrap();
        }
        let before = (root.charged(), root.outstanding());
        root.fail_next();
        assert!(registry.insert(2).is_err());
        assert_eq!(registry.get(id), Some(&1));
        assert_eq!((root.charged(), root.outstanding()), before);
    }

    #[test]
    fn failed_insert_preserves_value_ownership() {
        use std::cell::Cell;
        struct Value<'a>(&'a Cell<bool>);
        impl Drop for Value<'_> {
            fn drop(&mut self) {
                self.0.set(true);
            }
        }
        let dropped = Cell::new(false);
        let root = PageRoot::new(0);
        let mut registry = RequestRegistry::new(&root).unwrap();
        let result = registry.insert(Value(&dropped));
        assert!(result.is_err());
        assert!(!dropped.get());
        drop(result);
        assert!(dropped.get());
    }

    #[test]
    fn retired_slot_never_reuses_exhausted_generation() {
        let root = PageRoot::new(4096);
        let mut registry = RequestRegistry::new(&root).unwrap();
        let id = registry.insert(7).unwrap();
        registry.slot(id).unwrap().generation = u64::MAX;
        let last = RequestId {
            generation: u64::MAX,
            ..id
        };
        assert_eq!(registry.remove(last), Some(7));
        let next = registry.insert(8).unwrap();
        assert_ne!(last.slot, next.slot);
        assert_eq!(registry.get(last), None);
    }

    #[test]
    fn slot_layout_limit_and_release() {
        let size = std::mem::size_of::<Segment<'_, u64>>();
        for limit in [size - 1, size, size + 1] {
            let root = PageRoot::new(limit);
            let mut registry: RequestRegistry<'_, u64> = RequestRegistry::new(&root).unwrap();
            assert_eq!(registry.insert(5).is_ok(), limit >= size);
            assert_eq!(root.charged(), if limit >= size { size } else { 0 });
            drop(registry);
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
        }
    }
}
use crate::Error;
use crate::backend::Owned;
use crate::identity::{Instance, InstanceId};
use crate::resource::PageRoot;

struct EffectEntry<'a> {
    effect: u64,
    request: Option<RequestId>,
    next: Option<Owned<'a, EffectEntry<'a>>>,
}

pub(crate) struct EffectRegistry<'a, T> {
    requests: RequestRegistry<'a, T>,
    head: Option<Owned<'a, EffectEntry<'a>>>,
}

impl<'a, T> EffectRegistry<'a, T> {
    pub(crate) fn new(root: &'a PageRoot) -> Result<Self, Error> {
        Ok(Self {
            requests: RequestRegistry::new(root)?,
            head: None,
        })
    }

    pub(crate) fn register(&mut self, value: T, effects: &[u64]) -> Result<RequestId, (Error, T)> {
        if effects
            .iter()
            .enumerate()
            .any(|(i, effect)| effects[..i].contains(effect))
        {
            return Err((
                Error::LayoutInvalid {
                    detail: "duplicate effect",
                },
                value,
            ));
        }
        let mut staged = Self {
            requests: RequestRegistry {
                root: self.requests.root,
                id: self.requests.id,
                head: None,
                next_index: Some(0),
            },
            head: None,
        };
        for &effect in effects {
            let entry = self.requests.root.allocate_metadata(EffectEntry {
                effect,
                request: None,
                next: None,
            });
            let mut entry = match entry {
                Ok(entry) => entry,
                Err(error) => return Err((error, value)),
            };
            entry.get_mut().next = staged.head.take();
            staged.head = Some(entry);
        }
        let id = self.requests.insert(value)?;
        let mut cursor = &mut self.head;
        while let Some(entry) = cursor {
            cursor = &mut entry.get_mut().next;
        }
        while let Some(mut entry) = staged.head.take() {
            staged.head = entry.get_mut().next.take();
            entry.get_mut().request = Some(id);
            *cursor = Some(entry);
            cursor = &mut cursor.as_mut().unwrap().get_mut().next;
        }
        Ok(id)
    }

    pub(crate) fn requests_for(&self, effect: u64) -> impl Iterator<Item = RequestId> + '_ {
        let mut cursor = self.head.as_ref();
        std::iter::from_fn(move || {
            loop {
                let entry = cursor?;
                let entry = entry.get();
                cursor = entry.next.as_ref();
                if entry.effect == effect {
                    return entry.request;
                }
            }
        })
    }
}

impl<T> Drop for EffectRegistry<'_, T> {
    fn drop(&mut self) {
        while let Some(mut entry) = self.head.take() {
            self.head = entry.get_mut().next.take();
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RequestId {
    registry: InstanceId,
    slot: usize,
    generation: u64,
}

const SEGMENT_SIZE: usize = 4;

struct Slot<T> {
    index: usize,
    generation: u64,
    value: Option<T>,
    retired: bool,
}

struct Segment<'a, T> {
    slots: [Slot<T>; SEGMENT_SIZE],
    next: Option<Owned<'a, Segment<'a, T>>>,
}

pub(crate) struct RequestRegistry<'a, T> {
    root: &'a PageRoot,
    id: InstanceId,
    head: Option<Owned<'a, Segment<'a, T>>>,
    next_index: Option<usize>,
}

impl<'a, T> RequestRegistry<'a, T> {
    pub(crate) fn new(root: &'a PageRoot) -> Result<Self, Error> {
        Ok(Self {
            root,
            id: Instance::new().issue().ok_or(Error::IdExhausted)?,
            head: None,
            next_index: Some(0),
        })
    }

    pub(crate) fn insert(&mut self, value: T) -> Result<RequestId, (Error, T)> {
        let mut cursor = &mut self.head;
        while let Some(entry) = cursor {
            let segment = entry.get_mut();
            for slot in &mut segment.slots {
                if slot.value.is_none() && !slot.retired {
                    slot.value = Some(value);
                    return Ok(RequestId {
                        registry: self.id,
                        slot: slot.index,
                        generation: slot.generation,
                    });
                }
            }
            cursor = &mut segment.next;
        }
        let Some(index) = self.next_index else {
            return Err((Error::IdExhausted, value));
        };
        let Some(end) = index.checked_add(SEGMENT_SIZE - 1) else {
            return Err((Error::IdExhausted, value));
        };
        let entry = self.root.allocate_metadata(Segment {
            slots: std::array::from_fn(|offset| Slot {
                index: index + offset,
                generation: 1,
                value: None,
                retired: false,
            }),
            next: None,
        });
        let mut entry = match entry {
            Ok(entry) => entry,
            Err(error) => return Err((error, value)),
        };
        entry.get_mut().slots[0].value = Some(value);
        *cursor = Some(entry);
        self.next_index = end.checked_add(1);
        Ok(RequestId {
            registry: self.id,
            slot: index,
            generation: 1,
        })
    }

    pub(crate) fn insert_batch(
        &mut self,
        values: &mut [Option<T>],
        ids: &mut [Option<RequestId>],
    ) -> Result<(), Error> {
        if values.len() != ids.len() || values.iter().any(Option::is_none) {
            return Err(Error::LayoutInvalid {
                detail: "invalid batch buffers",
            });
        }
        let mut vacant = 0usize;
        let mut cursor = &mut self.head;
        while let Some(entry) = cursor {
            let segment = entry.get_mut();
            vacant = vacant.saturating_add(
                segment
                    .slots
                    .iter()
                    .filter(|s| s.value.is_none() && !s.retired)
                    .count(),
            );
            cursor = &mut segment.next;
        }
        let mut staged = Self {
            root: self.root,
            id: self.id,
            head: None,
            next_index: self.next_index,
        };
        let mut needed = values.len().saturating_sub(vacant);
        while needed > 0 {
            let index = staged.next_index.ok_or(Error::IdExhausted)?;
            let end = index
                .checked_add(SEGMENT_SIZE - 1)
                .ok_or(Error::IdExhausted)?;
            let mut entry = self.root.allocate_metadata(Segment {
                slots: std::array::from_fn(|offset| Slot {
                    index: index + offset,
                    generation: 1,
                    value: None,
                    retired: false,
                }),
                next: None,
            })?;
            entry.get_mut().next = staged.head.take();
            staged.head = Some(entry);
            staged.next_index = end.checked_add(1);
            needed = needed.saturating_sub(SEGMENT_SIZE);
        }
        while let Some(mut entry) = staged.head.take() {
            staged.head = entry.get_mut().next.take();
            entry.get_mut().next = self.head.take();
            self.head = Some(entry);
        }
        self.next_index = staged.next_index;
        let mut input = values.iter_mut().zip(ids.iter_mut());
        let mut current = input.next();
        let mut cursor = &mut self.head;
        while let (Some(entry), Some(_)) = (cursor, &current) {
            let segment = entry.get_mut();
            for slot in &mut segment.slots {
                if slot.value.is_none() && !slot.retired {
                    if let Some((value, id)) = current.take() {
                        slot.value = value.take();
                        *id = Some(RequestId {
                            registry: self.id,
                            slot: slot.index,
                            generation: slot.generation,
                        });
                        current = input.next();
                    } else {
                        break;
                    }
                }
            }
            cursor = &mut segment.next;
        }
        Ok(())
    }

    fn slot(&mut self, id: RequestId) -> Option<&mut Slot<T>> {
        if id.registry != self.id {
            return None;
        }
        let mut cursor = &mut self.head;
        while let Some(entry) = cursor {
            let segment = entry.get_mut();
            for slot in &mut segment.slots {
                if slot.index == id.slot && slot.generation == id.generation {
                    return Some(slot);
                }
            }
            cursor = &mut segment.next;
        }
        None
    }

    pub(crate) fn get(&mut self, id: RequestId) -> Option<&T> {
        self.slot(id)?.value.as_ref()
    }

    pub(crate) fn remove(&mut self, id: RequestId) -> Option<T> {
        let slot = self.slot(id)?;
        let value = slot.value.take()?;
        if let Some(next) = slot.generation.checked_add(1) {
            slot.generation = next;
        } else {
            slot.retired = true;
        }
        Some(value)
    }
}

impl<T> Drop for RequestRegistry<'_, T> {
    fn drop(&mut self) {
        while let Some(mut entry) = self.head.take() {
            self.head = entry.get_mut().next.take();
        }
    }
}
