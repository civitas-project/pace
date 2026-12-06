//! Instance, generation and extent identifiers.
//!
//! Non-owning, copyable keys only, no references, no ownership. Instance IDs
//! and generation IDs are distinct namespaces. IDs are issued monotonically;
//! exhaustion retires rather than wraps.

use std::sync::Mutex;

/// Non-owning copyable instance key. `0` is the unset sentinel and is never
/// issued by `Instance::issue`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InstanceId(u64);

impl InstanceId {
    pub const fn unset() -> Self {
        Self(0)
    }
    pub const fn raw(self) -> u64 {
        self.0
    }
}

/// Generational logical identifier: identifies the object, not the lifetime of
/// any pointer. Exhaustion retires rather than wraps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Generation(u64);

impl Generation {
    pub const fn raw(self) -> u64 {
        self.0
    }
}

/// Allocated extent identity: generation included, independent of offset/size.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ExtentId(u64);

impl ExtentId {
    pub const fn raw(self) -> u64 {
        self.0
    }

    /// Construct from a raw u64. Used internally to hand out pre-peeked IDs.
    pub(crate) fn from_raw(v: u64) -> Self {
        Self(v)
    }
}

/// Monotonic non-wrapping ID cursor; retires after issuing `u64::MAX`.
struct Cursor {
    next: Mutex<Option<u64>>,
}

impl Cursor {
    fn new(start: u64) -> Self {
        Self {
            next: Mutex::new(Some(start)),
        }
    }

    fn next(&self) -> Option<u64> {
        let mut n = self.next.lock().unwrap();
        let id = (*n)?;
        *n = id.checked_add(1);
        Some(id)
    }

    /// Peek the next ID without consuming it. Allows issuing an ID only after
    /// a dependent allocation succeeds (transactional rollback).
    fn peek(&self) -> Option<u64> {
        *self.next.lock().unwrap()
    }

    /// Consume the previously peeked ID. No-op if already past `u64::MAX`.
    fn advance(&self) {
        let mut n = self.next.lock().unwrap();
        *n = n.and_then(|v| v.checked_add(1));
    }

    #[cfg(test)]
    fn set_next_for_tests(&self, value: u64) {
        *self.next.lock().unwrap() = Some(value);
    }
}

/// Issues process-wide instance IDs. Zero is never issued.
pub struct Instance;

static INSTANCES: Cursor = Cursor {
    next: Mutex::new(Some(1)),
};

impl Default for Instance {
    fn default() -> Self {
        Self::new()
    }
}

impl Instance {
    pub fn new() -> Self {
        Self
    }

    pub fn issue(&self) -> Option<InstanceId> {
        INSTANCES.next().map(InstanceId)
    }
}

/// Issues generational IDs; retired at `u64::MAX`, never wraps.
pub struct GenerationIssuer {
    cursor: Cursor,
}

impl Default for GenerationIssuer {
    fn default() -> Self {
        Self::new()
    }
}

impl GenerationIssuer {
    pub fn new() -> Self {
        Self {
            cursor: Cursor::new(1),
        }
    }

    pub fn next(&self) -> Option<Generation> {
        self.cursor.next().map(Generation)
    }

    #[cfg(test)]
    pub(crate) fn set_next_for_tests(&self, value: u64) {
        self.cursor.set_next_for_tests(value);
    }
}

/// Issues extent IDs; retired at `u64::MAX`, never wraps.
pub struct ExtentIdIssuer {
    cursor: Cursor,
}

impl Default for ExtentIdIssuer {
    fn default() -> Self {
        Self::new()
    }
}

impl ExtentIdIssuer {
    pub fn new() -> Self {
        Self {
            cursor: Cursor::new(1),
        }
    }

    pub fn next(&self) -> Option<ExtentId> {
        self.cursor.next().map(ExtentId)
    }

    /// Peek the next extent ID without consuming it.
    pub(crate) fn peek(&self) -> Option<u64> {
        self.cursor.peek()
    }

    /// Consume the previously peeked extent ID.
    pub(crate) fn advance(&self) {
        self.cursor.advance();
    }

    #[cfg(test)]
    pub(crate) fn set_next_for_tests(&self, value: u64) {
        self.cursor.set_next_for_tests(value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn instance_ids_are_sequential_and_never_return_unset() {
        let instance = Instance::new();
        let first = instance.issue().unwrap();
        assert_ne!(first, InstanceId::unset());
        let second = instance.issue().unwrap();
        assert!(second.raw() > first.raw());
        assert!(instance.issue().unwrap().raw() > second.raw());
    }

    #[test]
    fn instance_exhaustion_retires_instead_of_wrapping() {
        let cursor = Cursor::new(u64::MAX);
        assert_eq!(cursor.next(), Some(u64::MAX));
        assert_eq!(cursor.next(), None);
    }

    #[test]
    fn generation_exhaustion_retires_instead_of_wrapping() {
        let issuer = GenerationIssuer::new();
        issuer.set_next_for_tests(u64::MAX);
        assert_eq!(issuer.next().unwrap().raw(), u64::MAX);
        assert!(issuer.next().is_none());
    }

    #[test]
    fn extent_ids_are_independent_namespace() {
        let extent = ExtentIdIssuer::new();
        let extent_id: ExtentId = extent.next().unwrap();
        assert_eq!(extent_id.raw(), 1);
    }

    #[test]
    fn extent_exhaustion_retires_permanently() {
        let issuer = ExtentIdIssuer::new();
        issuer.set_next_for_tests(u64::MAX);
        assert_eq!(issuer.next().unwrap().raw(), u64::MAX);
        assert!(issuer.next().is_none());
        assert!(issuer.next().is_none());
    }
}
