//! Hard-budget resource ledger and the prepare/grant/finalize transaction.
//!
//! One authority for capacity: the ledger. Units move
//! `U (available) <-> R (reserved) <-> A (charged)` with
//! `available + reserved + charged == limit` at every observable state
//!. All mutations are under one mutex.
//!
//! `Reservation` and `Charge` are non-`Copy` tokens; transitions are expressed
//! with consumed owned values, not `Copy` state flags.

use std::sync::Mutex;

use crate::backend::{Allocation, FallibleBackend, Owned, SharedOwned};
use crate::{CheckedLayout, Error};

/// Fixed inline bootstrap. Controlled heap allocations are charged to its ledger.
pub struct PageRoot {
    ledger: Ledger,
    credits: CreditBank,
    backend: FallibleBackend,
}

struct PageDescriptor<'a> {
    _backing: Allocation<'a>,
}

/// A page and its charged descriptor, released together.
pub struct Page<'a> {
    _descriptor: Owned<'a, PageDescriptor<'a>>,
}

/// Charged segmented page registry. Entries are published only after acquisition.
pub struct Registry<'a> {
    root: &'a PageRoot,
    head: Option<Owned<'a, RegistryEntry<'a>>>,
    len: usize,
}

struct RegistryEntry<'a> {
    _page: Page<'a>,
    next: Option<Owned<'a, RegistryEntry<'a>>>,
}

impl<'a> Registry<'a> {
    pub fn new(root: &'a PageRoot) -> Self {
        Self {
            root,
            head: None,
            len: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn insert(&mut self, layout: CheckedLayout) -> Result<(), Error> {
        let page = self.root.allocate_page(layout)?;
        let mut entry = self.root.backend.allocate_owned(
            &self.root.ledger,
            RegistryEntry {
                _page: page,
                next: None,
            },
        )?;
        entry.get_mut().next = self.head.take();
        self.head = Some(entry);
        self.len += 1;
        Ok(())
    }

    pub fn insert_batch(&mut self, layouts: &[CheckedLayout]) -> Result<(), Error> {
        let mut staged = Registry::new(self.root);
        for &layout in layouts {
            staged.insert(layout)?;
        }
        while let Some(mut entry) = staged.head.take() {
            staged.head = entry.get_mut().next.take();
            entry.get_mut().next = self.head.take();
            self.head = Some(entry);
        }
        self.len += staged.len;
        Ok(())
    }
}

impl Drop for Registry<'_> {
    fn drop(&mut self) {
        while let Some(mut entry) = self.head.take() {
            self.head = entry.get_mut().next.take();
        }
    }
}

impl PageRoot {
    pub(crate) fn allocate_metadata<T>(&self, value: T) -> Result<Owned<'_, T>, Error> {
        self.backend.allocate_owned(&self.ledger, value)
    }

    pub(crate) fn allocate_shared<T>(&self, value: T) -> Result<SharedOwned<'_, T>, (Error, T)> {
        self.backend.allocate_shared(&self.ledger, value)
    }

    #[cfg(test)]
    pub(crate) fn fail_next(&self) {
        self.fail_after(1);
    }

    #[cfg(test)]
    pub(crate) fn backend_calls(&self) -> usize {
        self.backend.calls()
    }

    #[cfg(test)]
    pub(crate) fn backend_peak(&self) -> usize {
        self.backend.stats().peak
    }

    #[cfg(test)]
    pub(crate) fn fail_after(&self, offset: usize) {
        self.backend
            .set_schedule(crate::backend::FailSchedule::FailNth(
                self.backend.calls() + offset,
            ));
    }

    pub fn bootstrap_size() -> usize {
        std::mem::size_of::<Self>()
    }
    pub fn new(limit: usize) -> Self {
        Self {
            ledger: Ledger::new(limit),
            credits: CreditBank::new(),
            backend: FallibleBackend::new(),
        }
    }

    pub(crate) fn credits_bank(&self) -> &CreditBank {
        &self.credits
    }

    /// Reserves `amount` using fast-path `Ledger::reserve` when no credits exist
    /// (or unassigned `U` suffices and home shard is empty), or local shard /
    /// refill / demand-stealing `CreditBank`.
    pub(crate) fn reserve_budget(
        &self,
        shard_hint: usize,
        amount: usize,
    ) -> Option<Reservation<'_>> {
        if self.credits.shard_balance(shard_hint) > 0 || self.ledger.credits() > 0 {
            self.credits
                .reserve_via_credits(&self.ledger, shard_hint, amount, 0)
        } else {
            self.ledger.reserve(amount)
        }
    }

    pub fn descriptor_size() -> usize {
        std::mem::size_of::<PageDescriptor<'static>>()
    }

    pub fn charged(&self) -> usize {
        self.ledger.charged()
    }

    pub fn credits(&self) -> usize {
        self.ledger.credits()
    }

    pub fn available(&self) -> usize {
        self.ledger.available()
    }

    pub fn limit(&self) -> usize {
        self.ledger.limit()
    }

    pub fn outstanding(&self) -> usize {
        self.backend.stats().outstanding
    }

    pub fn peak(&self) -> usize {
        self.backend.stats().peak
    }

    pub(crate) fn ledger(&self) -> &Ledger {
        &self.ledger
    }

    pub(crate) fn backend(&self) -> &FallibleBackend {
        &self.backend
    }

    pub fn allocate_page(&self, layout: CheckedLayout) -> Result<Page<'_>, Error> {
        let backing = self.backend.allocate(&self.ledger, layout)?;
        let descriptor = self
            .backend
            .allocate_owned(&self.ledger, PageDescriptor { _backing: backing })?;
        Ok(Page {
            _descriptor: descriptor,
        })
    }
}

/// One mutable borrow of ledger capacity. Dropping it without committing
/// rolls the reservation back to `U`.
pub struct Reservation<'a> {
    ledger: &'a Ledger,
    amount: usize,
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if self.amount > 0 {
            let mut state = self.ledger.state.lock().unwrap();
            state.reserved -= self.amount;
        }
    }
}

impl<'a> Reservation<'a> {
    /// Grant commit: the reservation becomes a charge. This is not the
    /// operation commit; capacity stays charged until `finalize`/`free`.
    pub fn commit(mut self) -> Charge<'a> {
        let amount = self.amount;
        if amount > 0 {
            let mut state = self.ledger.state.lock().unwrap();
            state.reserved -= amount;
            state.charged += amount;
            self.amount = 0;
        }
        Charge {
            ledger: self.ledger,
            amount,
        }
    }
}

/// A committed charge. Dropping it returns capacity to `U` (the free path).
pub struct Charge<'a> {
    ledger: &'a Ledger,
    amount: usize,
}

impl Drop for Charge<'_> {
    fn drop(&mut self) {
        if self.amount > 0 {
            let mut state = self.ledger.state.lock().unwrap();
            state.charged -= self.amount;
        }
    }
}

impl Charge<'_> {
    /// Transfers charge ownership to a `RawAllocation`/`RawOwned` managed by
    /// `FallibleBackend`, which must later release via `Ledger::release_charged`
    /// only after actual deallocation.
    pub(crate) fn into_raw_amount(mut self) -> usize {
        let amount = self.amount;
        self.amount = 0;
        amount
    }
}

enum TransactionToken<'a> {
    Reserved(Reservation<'a>),
    Charged(Charge<'a>),
}

/// Hard-budget ledger: `limit` units, all tracked through `available`.
pub struct Ledger {
    limit: usize,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    reserved: usize,
    charged: usize,
    credits: usize,
}

impl Ledger {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            state: Mutex::new(State::default()),
        }
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    /// Unreserved, uncharged, uncredited capacity (`U = L - C - R - A`).
    pub fn available(&self) -> usize {
        let state = self.state.lock().unwrap();
        self.limit - state.credits - state.reserved - state.charged
    }

    /// Committed capacity (`A`), excluding reservations and unspent credits.
    pub fn charged(&self) -> usize {
        self.state.lock().unwrap().charged
    }

    pub fn reserved(&self) -> usize {
        self.state.lock().unwrap().reserved
    }

    /// Unspent distributed local credits (`C`).
    pub fn credits(&self) -> usize {
        self.state.lock().unwrap().credits
    }

    /// Reserves `amount` units, moving `U -> R`. Returns `None` when the hard
    /// limit would be exceeded; no state changes on failure.
    pub fn reserve(&self, amount: usize) -> Option<Reservation<'_>> {
        let mut state = self.state.lock().unwrap();
        if self.limit - state.credits - state.reserved - state.charged < amount {
            return None;
        }
        state.reserved += amount;
        Some(Reservation {
            ledger: self,
            amount,
        })
    }

    /// Moves up to `amount` from unassigned capacity `U` into credit `C` (`U -> C`).
    pub(crate) fn checkout_credit(&self, amount: usize) -> CreditToken<'_> {
        if amount == 0 {
            return CreditToken {
                ledger: self,
                amount: 0,
            };
        }
        let mut state = self.state.lock().unwrap();
        let avail = self.limit - state.credits - state.reserved - state.charged;
        let granted = avail.min(amount);
        state.credits += granted;
        CreditToken {
            ledger: self,
            amount: granted,
        }
    }

    /// Returns `amount` of unspent credit back to unassigned `U` (`C -> U`).
    pub(crate) fn return_credit_amount(&self, amount: usize) {
        if amount > 0 {
            let mut state = self.state.lock().unwrap();
            debug_assert!(state.credits >= amount);
            state.credits -= amount;
        }
    }

    /// Atomically converts exact `amount` of held `CreditToken` from `C -> R`.
    pub(crate) fn convert_credit_to_reservation<'a>(
        &'a self,
        mut token: CreditToken<'a>,
        needed: usize,
    ) -> Option<(Reservation<'a>, CreditToken<'a>)> {
        if token.amount < needed {
            return None;
        }
        token.amount -= needed;
        {
            let mut state = self.state.lock().unwrap();
            state.credits -= needed;
            state.reserved += needed;
        }
        Some((
            Reservation {
                ledger: self,
                amount: needed,
            },
            token,
        ))
    }

    /// Returns a coherent atomic snapshot `(available, credits, reserved, charged)`.
    pub(crate) fn snapshot(&self) -> (usize, usize, usize, usize) {
        let state = self.state.lock().unwrap();
        let avail = self.limit - state.credits - state.reserved - state.charged;
        (avail, state.credits, state.reserved, state.charged)
    }

    /// Releases `amount` previously committed via `Charge::into_raw_amount`.
    /// Must be called only by `FallibleBackend` after `dealloc_raw`.
    pub(crate) fn release_charged(&self, amount: usize) {
        if amount > 0 {
            let mut state = self.state.lock().unwrap();
            state.charged -= amount;
        }
    }
}

/// Non-`Copy` RAII owner for in-transit unspent credit (`C`).
/// Dropping it without depositing or converting automatically returns `C -> U`.
pub(crate) struct CreditToken<'a> {
    ledger: &'a Ledger,
    amount: usize,
}

impl CreditToken<'_> {
    pub(crate) fn amount(&self) -> usize {
        self.amount
    }

    pub(crate) fn add_stolen(&mut self, stolen: usize) {
        self.amount += stolen;
    }

    pub(crate) fn into_raw_amount(mut self) -> usize {
        let a = self.amount;
        self.amount = 0;
        a
    }
}

impl Drop for CreditToken<'_> {
    fn drop(&mut self) {
        if self.amount == 0 {
            return;
        }
        self.ledger.return_credit_amount(self.amount);
        self.amount = 0;
    }
}

pub(crate) const MAX_CREDIT_SHARDS: usize = 16;

pub(crate) fn current_shard() -> usize {
    use std::hash::{Hash, Hasher};
    thread_local! {
        static SHARD: usize = {
            let mut h = std::collections::hash_map::DefaultHasher::new();
            std::thread::current().id().hash(&mut h);
            h.finish() as usize
        };
    }
    SHARD.with(|s| *s)
}

/// Sharded local spend credit authority with demand-driven peer stealing
///. Never holds `Ledger::state` while locking
/// a shard or another shard (strict single-shard lock order, no deadlock).
pub(crate) struct CreditBank {
    shards: [Mutex<usize>; MAX_CREDIT_SHARDS],
}

impl CreditBank {
    pub(crate) fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| Mutex::new(0)),
        }
    }

    pub(crate) fn refill_shard(&self, ledger: &Ledger, shard: usize, quantum: usize) -> usize {
        let idx = shard % MAX_CREDIT_SHARDS;
        let tok = ledger.checkout_credit(quantum);
        let added = tok.amount();
        if added > 0 {
            let mut s = self.shards[idx].lock().unwrap();
            *s += tok.into_raw_amount();
        }
        added
    }

    pub(crate) fn drain_shard(&self, ledger: &Ledger, shard: usize) -> usize {
        let idx = shard % MAX_CREDIT_SHARDS;
        let mut s = self.shards[idx].lock().unwrap();
        let bal = *s;
        if bal > 0 {
            *s = 0;
            ledger.return_credit_amount(bal);
        }
        bal
    }

    pub(crate) fn drain_all(&self, ledger: &Ledger) -> usize {
        let mut total = 0usize;
        for i in 0..MAX_CREDIT_SHARDS {
            total += self.drain_shard(ledger, i);
        }
        total
    }

    /// Bounded shortage path: local shard `C` -> global refill `U` ->
    /// demand-driven peer shard stealing (`C_peer`) -> return `None`.
    pub(crate) fn reserve_via_credits<'a>(
        &self,
        ledger: &'a Ledger,
        shard: usize,
        amount: usize,
        refill_quantum: usize,
    ) -> Option<Reservation<'a>> {
        if amount == 0 {
            return ledger.reserve(0);
        }
        let home = shard % MAX_CREDIT_SHARDS;

        // Take from home local credit shard.
        let taken_local = {
            let mut s = self.shards[home].lock().unwrap();
            let take = (*s).min(amount);
            *s -= take;
            take
        };
        let mut tok = CreditToken {
            ledger,
            amount: taken_local,
        };

        // Refill from global `U` if needed (`amount - tok.amount()` plus optional quantum).
        let mut taken_global = 0usize;
        if tok.amount() < amount {
            let want = (amount - tok.amount()).max(refill_quantum);
            let refilled = ledger.checkout_credit(want);
            taken_global = refilled.amount();
            tok.add_stolen(refilled.into_raw_amount());
        }

        // Demand-driven credit stealing from peer shards.
        let mut peer_steals: [(usize, usize); MAX_CREDIT_SHARDS] = [(0, 0); MAX_CREDIT_SHARDS];
        let mut n_steals = 0usize;
        if tok.amount() < amount {
            for offset in 1..MAX_CREDIT_SHARDS {
                let peer = (home + offset) % MAX_CREDIT_SHARDS;
                let need = amount - tok.amount();
                if need == 0 {
                    break;
                }
                if let Ok(mut ps) = self.shards[peer].lock() {
                    let take = (*ps).min(need);
                    if take > 0 {
                        *ps -= take;
                        tok.add_stolen(take);
                        peer_steals[n_steals] = (peer, take);
                        n_steals += 1;
                    }
                }
            }
        }

        if tok.amount() < amount {
            // Failure: restore exact shard credits (`taken_local`, `peer_steals`)
            // and let `CreditToken::drop` return `taken_global` to unassigned `U`.
            let total_held = tok.into_raw_amount();
            let mut remaining = total_held;
            if taken_local > 0 {
                let put = taken_local.min(remaining);
                *self.shards[home].lock().unwrap() += put;
                remaining -= put;
            }
            for &(peer, amt) in &peer_steals[..n_steals] {
                let put = amt.min(remaining);
                if put > 0 {
                    *self.shards[peer].lock().unwrap() += put;
                    remaining -= put;
                }
            }
            debug_assert_eq!(remaining, taken_global);
            if remaining > 0 {
                ledger.return_credit_amount(remaining);
            }
            return None;
        }

        let (res, excess_tok) = ledger.convert_credit_to_reservation(tok, amount)?;
        let excess = excess_tok.into_raw_amount();
        if excess > 0 {
            let mut s = self.shards[home].lock().unwrap();
            *s += excess;
        }
        Some(res)
    }

    pub(crate) fn shard_balance(&self, shard: usize) -> usize {
        *self.shards[shard % MAX_CREDIT_SHARDS].lock().unwrap()
    }
}

// Typestate transaction states (Discover / Prepare / Eligible / Claim /
// Grant COMMIT / Accept / Execute / Operation COMMIT / Finalize). The empty
// enums are uninhabited type markers; values of `Transaction<State>` are
// constructed only inside this module, so the compiler enforces ordering.
pub enum Prepared {}
pub enum Granted {}
pub enum OperationCommitted {}

pub struct Transaction<'a, State> {
    token: TransactionToken<'a>,
    _marker: std::marker::PhantomData<State>,
}

impl<'a> Transaction<'a, Prepared> {
    /// Prepare: fallible capacity acquisition. Returns `None` at the hard
    /// limit with no state change. The reservation is uncommitted, dropping
    /// it rolls back.
    pub fn prepare(ledger: &'a Ledger, amount: usize) -> Option<Self> {
        let reservation = ledger.reserve(amount)?;
        Some(Self {
            token: TransactionToken::Reserved(reservation),
            _marker: std::marker::PhantomData,
        })
    }

    /// Grant commit: `R -> A`. Consumes the uncommitted reservation; after
    /// this point capacity is committed and cannot be rolled back by abort.
    pub fn grant(self) -> Transaction<'a, Granted> {
        let charge = match self.token {
            TransactionToken::Reserved(reservation) => reservation.commit(),
            TransactionToken::Charged(charge) => charge,
        };
        Transaction {
            token: TransactionToken::Charged(charge),
            _marker: std::marker::PhantomData,
        }
    }
}

impl<'a> Transaction<'a, Granted> {
    /// Operation commit: publishes the logical outcome. Allocates nothing,
    /// calls no user code, performs no fallible work.
    pub fn operation_commit(self) -> Transaction<'a, OperationCommitted> {
        Transaction {
            token: self.token,
            _marker: std::marker::PhantomData,
        }
    }
}

impl Transaction<'_, OperationCommitted> {
    /// Finalize / release: returns the charge to `U`.
    pub fn finalize(self) {
        drop(self);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(not(miri))]
    #[test]
    fn finalize_before_operation_commit_does_not_compile() {
        use std::{fs, process::Command};
        let root = env!("CARGO_MANIFEST_DIR");
        let dir = std::env::temp_dir().join(format!("pace-typestate-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let source = dir.join("main.rs");
        fs::write(
            &source,
            format!(
                r#"
            #![allow(dead_code)]
            #[path = "{root}/src/backend.rs"] mod backend;
            #[path = "{root}/src/error.rs"] mod error;
            #[path = "{root}/src/layout.rs"] mod layout;
            #[path = "{root}/src/resource.rs"] mod resource;
            use error::Error;
            use layout::CheckedLayout;
            fn main() {{
                let ledger = resource::Ledger::new(1);
                resource::Transaction::prepare(&ledger, 1).unwrap().grant().finalize();
            }}
        "#
            ),
        )
        .unwrap();
        let output = Command::new("rustc")
            .args(["--edition=2024", "--crate-type=lib"])
            .arg(&source)
            .arg("-o")
            .arg(dir.join("out.rlib"))
            .output()
            .unwrap();
        assert!(!output.status.success(), "premature finalize compiled");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("no method named `finalize`"),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        fs::remove_file(source).unwrap();
        fs::remove_dir(dir).unwrap();
    }

    #[test]
    fn batch_limit_counts_existing_and_staged_capacity() {
        let layout = CheckedLayout::from_size_align(64, 8).unwrap();
        let page = layout.padded_size() + PageRoot::descriptor_size();
        let entry = std::mem::size_of::<RegistryEntry<'_>>();
        let one = page + entry;
        let total = 3 * one;
        for limit in [total - 1, total, total + 1] {
            let root = PageRoot::new(limit);
            let mut registry = Registry::new(&root);
            registry.insert(layout).unwrap();
            let result = registry.insert_batch(&[layout, layout]);
            if limit < total {
                assert!(matches!(result, Err(Error::LimitExceeded { .. })));
                assert_eq!(
                    (registry.len(), root.charged(), root.outstanding()),
                    (1, one, one)
                );
                assert_eq!(root.backend.calls(), 8);
                assert_eq!(root.backend.stats().peak, total - entry);
            } else {
                assert!(result.is_ok());
                assert_eq!(
                    (registry.len(), root.charged(), root.outstanding()),
                    (3, total, total)
                );
                assert_eq!(root.backend.calls(), 9);
                assert_eq!(root.backend.stats().peak, total);
            }
            drop(registry);
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
        }
    }

    #[test]
    fn batch_growth_rolls_back_every_acquisition_and_preserves_existing_page() {
        let layout = CheckedLayout::from_size_align(64, 8).unwrap();
        for failure in 4..=9 {
            let root = PageRoot::new(8192);
            let mut registry = Registry::new(&root);
            registry.insert(layout).unwrap();
            let before = (root.charged(), root.outstanding(), registry.len());
            root.backend
                .set_schedule(crate::backend::FailSchedule::FailNth(failure));
            assert!(registry.insert_batch(&[layout, layout]).is_err());
            assert_eq!((root.charged(), root.outstanding(), registry.len()), before);
            assert_eq!(root.backend.calls(), failure);
            let page = layout.padded_size() + PageRoot::descriptor_size();
            let entry = std::mem::size_of::<RegistryEntry<'_>>();
            let acquired = failure - 4;
            let expected_peak = before.0
                + (acquired / 3) * (page + entry)
                + match acquired % 3 {
                    0 => 0,
                    1 => layout.padded_size(),
                    _ => page,
                };
            assert_eq!(root.backend.stats().peak, expected_peak);
            registry.insert(layout).unwrap();
            assert_eq!(registry.len(), 2);
            drop(registry);
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
        }
    }

    #[test]
    fn registry_growth_failure_preserves_existing_page_and_capacity() {
        let layout = CheckedLayout::from_size_align(64, 8).unwrap();
        for failure in 4..=6 {
            let root = PageRoot::new(8192);
            let mut registry = Registry::new(&root);
            registry.insert(layout).unwrap();
            let before = (root.charged(), root.outstanding(), registry.len());
            root.backend
                .set_schedule(crate::backend::FailSchedule::FailNth(failure));
            assert!(registry.insert(layout).is_err());
            assert_eq!((root.charged(), root.outstanding(), registry.len()), before);
        }
    }

    #[test]
    fn root_reports_inline_bootstrap_size() {
        assert_eq!(PageRoot::bootstrap_size(), std::mem::size_of::<PageRoot>());
    }

    #[test]
    fn registry_entry_and_page_obey_actual_layout_limit() {
        let layout = CheckedLayout::from_size_align(64, 8).unwrap();
        let total = layout.padded_size()
            + PageRoot::descriptor_size()
            + std::mem::size_of::<RegistryEntry<'_>>();
        for limit in [total - 1, total, total + 1] {
            let root = PageRoot::new(limit);
            let mut registry = Registry::new(&root);
            assert_eq!(registry.insert(layout).is_ok(), limit >= total);
            assert_eq!(root.charged(), if limit >= total { total } else { 0 });
            assert_eq!(root.outstanding(), root.charged());
            assert!(root.backend.stats().peak <= limit);
            if limit >= total {
                assert_eq!(root.backend.stats().peak, total);
            }
            drop(registry);
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
        }
    }

    #[test]
    fn page_descriptor_and_backing_obey_actual_layout_limit() {
        let payload = crate::CheckedLayout::from_size_align(4000, 16).unwrap();
        let total = PageRoot::descriptor_size() + payload.padded_size();
        for limit in [total - 1, total, total + 1] {
            let root = PageRoot::new(limit);
            let result = root.allocate_page(payload);
            if limit < total {
                assert!(result.is_err());
                assert_eq!(root.charged(), 0);
                assert_eq!(root.outstanding(), 0);
            } else {
                let page = result.unwrap();
                assert_eq!(root.charged(), total);
                assert_eq!(root.outstanding(), total);
                drop(page);
                assert_eq!(root.charged(), 0);
                assert_eq!(root.outstanding(), 0);
            }
        }
    }

    #[test]
    fn page_acquisition_failure_releases_all_new_capacity() {
        let payload = crate::CheckedLayout::from_size_align(4000, 16).unwrap();
        for failure in 1..=2 {
            let root = PageRoot::new(8192);
            root.backend
                .set_schedule(crate::backend::FailSchedule::FailNth(failure));
            assert!(root.allocate_page(payload).is_err());
            assert_eq!((root.charged(), root.outstanding()), (0, 0));
        }
    }

    #[test]
    fn reserve_rolls_back_on_drop_and_charge_releases() {
        let ledger = Ledger::new(16);
        let reservation = ledger.reserve(12).unwrap();
        assert_eq!(ledger.available(), 4);
        assert!(ledger.reserve(5).is_none());
        drop(reservation);
        assert_eq!(ledger.available(), 16);
        let charge = ledger.reserve(16).unwrap().commit();
        assert_eq!(ledger.available(), 0);
        assert_eq!(ledger.charged(), 16);
        drop(charge);
        assert_eq!(ledger.available(), 16);
    }

    #[test]
    fn hard_limit_exact_and_one_byte_short() {
        let ledger = Ledger::new(4096);
        let reservation = ledger.reserve(4096).unwrap();
        assert_eq!(ledger.available(), 0);
        assert!(ledger.reserve(1).is_none());
        drop(reservation);
        assert_eq!(ledger.available(), 4096);
    }

    #[test]
    fn conservation_available_equals_limit_minus_charged() {
        let ledger = Ledger::new(1000);
        let r = ledger.reserve(300).unwrap();
        assert_eq!(ledger.available(), 700);
        let _c = r.commit();
        assert_eq!(ledger.charged(), 300);
        assert_eq!(ledger.available(), 700);
        drop(_c);
        assert_eq!(ledger.available(), 1000);
    }

    #[test]
    fn prepare_rollback_grant_commit_and_finalize() {
        let ledger = Ledger::new(1024);
        let prepared = Transaction::prepare(&ledger, 256).unwrap();
        assert_eq!(ledger.available(), 768);
        drop(prepared); // uncommitted: rolled back
        assert_eq!(ledger.available(), 1024);

        let granted = Transaction::prepare(&ledger, 256).unwrap().grant();
        assert_eq!(ledger.available(), 768); // committed: not rolled back
        granted.operation_commit().finalize();
        assert_eq!(ledger.available(), 1024);
    }

    #[test]
    fn zero_amount_reserve_succeeds_without_charge() {
        let ledger = Ledger::new(10);
        let _r = ledger.reserve(0).unwrap();
        assert_eq!(ledger.available(), 10);
    }

    #[test]
    fn grant_keeps_capacity_until_drop_and_releases_once() {
        let ledger = Ledger::new(10);
        let granted = Transaction::prepare(&ledger, 7).unwrap().grant();
        assert_eq!(ledger.available(), 3);
        assert!(ledger.reserve(4).is_none());
        drop(granted);
        assert_eq!(ledger.available(), 10);
        drop(ledger.reserve(10).unwrap());
        assert_eq!(ledger.available(), 10);
    }

    #[test]
    fn prepared_transaction_rolls_back_during_unwind() {
        let ledger = Ledger::new(10);
        let result = std::panic::catch_unwind(|| {
            let _prepared = Transaction::prepare(&ledger, 7).unwrap();
            panic!("abort");
        });
        assert!(result.is_err());
        assert_eq!(ledger.available(), 10);
    }

    #[test]
    fn credit_bank_steals_peer_credit_preserves_conservation_and_unwinds_cleanly() {
        let ledger = Ledger::new(1000);
        let bank = CreditBank::new();

        assert_eq!(bank.refill_shard(&ledger, 0, 700), 700);
        assert_eq!(bank.refill_shard(&ledger, 1, 200), 200);
        assert_eq!(ledger.credits(), 900);
        assert_eq!(ledger.available(), 100);

        // Shard 2 wants 450: steals from U (100) + shard 0/1 (350) without exceeding L.
        let r = bank.reserve_via_credits(&ledger, 2, 450, 0).unwrap();
        assert_eq!(ledger.reserved(), 450);
        assert_eq!(
            ledger.available() + ledger.credits() + ledger.reserved() + ledger.charged(),
            ledger.limit()
        );

        // Exceeding total remaining (available + credits = 550) fails cleanly without
        // mutating U, C, or peer shard balances.
        let snap_before = (
            ledger.snapshot(),
            bank.shard_balance(0),
            bank.shard_balance(1),
            bank.shard_balance(2),
        );
        assert!(bank.reserve_via_credits(&ledger, 2, 600, 0).is_none());
        let snap_after = (
            ledger.snapshot(),
            bank.shard_balance(0),
            bank.shard_balance(1),
            bank.shard_balance(2),
        );
        assert_eq!(snap_after, snap_before);

        // Unwind with in-transit CreditToken returns C -> U cleanly.
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _tok = ledger.checkout_credit(50);
            panic!("abort in transit");
        }));
        assert!(unwind.is_err());

        drop(r);
        bank.drain_all(&ledger);
        assert_eq!(
            (ledger.available(), ledger.credits(), ledger.reserved()),
            (1000, 0, 0)
        );
    }

    #[test]
    fn bounded_credit_refill_steal_release_and_drain_schedules() {
        // Two ordered sequences: refill before drain, reserve before release.
        for refill in 0..3 {
            for drain in refill + 1..4 {
                let ledger = Ledger::new(10);
                let bank = CreditBank::new();
                assert_eq!(bank.refill_shard(&ledger, 1, 10), 10);
                let mut reservation = None;
                let mut spent = false;
                for step in 0..4 {
                    if step == refill {
                        bank.refill_shard(&ledger, 0, 4);
                    } else if step == drain {
                        bank.drain_all(&ledger);
                    } else if !spent {
                        reservation = bank.reserve_via_credits(&ledger, 0, 6, 0);
                        assert!(reservation.is_some());
                        spent = true;
                    } else {
                        drop(reservation.take());
                    }
                    let (available, credits, reserved, charged) = ledger.snapshot();
                    assert_eq!(available + credits + reserved + charged, 10);
                    assert_eq!(credits, bank.shard_balance(0) + bank.shard_balance(1));
                    assert_eq!(reserved, if reservation.is_some() { 6 } else { 0 });
                }
                bank.drain_all(&ledger);
                assert_eq!(ledger.snapshot(), (10, 0, 0, 0));
            }
        }
    }

    // Bounded split-transition credit model (Task A4). The spender's
    // `reserve_via_credits` path and the refiller's `refill_shard` path are
    // modelled as their actual steps (withdraw local, checkout global,
    // withdraw peer, hold token, convert or restore, return excess) rather
    // than indivisible operations. In-transit `CreditToken` amounts are
    // part of ledger credits `C` and are never also counted in shard
    // balances. The closer may only perform the final drain when no
    // admitted actor is in flight; after that drain, deposit transitions
    // are forbidden. Invariant at every state:
    // `U + C + R + A == 6` and `C == shards + refill_token + spender_token`.
    #[test]
    fn bounded_credit_in_transit_close_model() {
        #[derive(Clone, Copy, Default)]
        struct S {
            avail: usize,
            ledger_credits: usize,
            reserved: usize,
            charged: usize,
            shards: [usize; 2],
            refill_token: usize,
            spender_token: usize,
            taken_local: usize,
            taken_global: usize,
            taken_peer: usize,
            in_flight: usize,
            closing: bool,
            closed_final: bool,
            bad_deposit: bool,
        }

        fn invariants(s: &S) {
            assert!(!s.bad_deposit, "deposit after quiescent final drain");
            assert_eq!(s.avail + s.ledger_credits + s.reserved + s.charged, 6);
            assert_eq!(
                s.ledger_credits,
                s.shards[0] + s.shards[1] + s.refill_token + s.spender_token
            );
        }

        fn explore(s: S, pc: [u8; 3]) -> usize {
            invariants(&s);
            let mut leaves = 0;
            for actor in 0..3 {
                let mut next = s;
                let mut next_pc = pc;
                match actor {
                    // Refiller: checkout global credit, then deposit.
                    0 => match pc[0] {
                        0 => {
                            let g = next.avail.min(3);
                            next.avail -= g;
                            next.ledger_credits += g;
                            next.refill_token += g;
                            next_pc[0] = 1;
                        }
                        1 => {
                            if s.closed_final {
                                next.bad_deposit = true;
                                next.avail += next.refill_token;
                                next.ledger_credits -= next.refill_token;
                            } else {
                                next.shards[0] += next.refill_token;
                            }
                            next.refill_token = 0;
                            next.in_flight -= 1;
                            next_pc[0] = 9;
                        }
                        _ => continue,
                    },
                    // Spender: withdraw local, checkout global, withdraw
                    // peer, convert or restore, return excess/release.
                    1 => match pc[1] {
                        0 => {
                            let take = next.shards[0].min(5);
                            next.shards[0] -= take;
                            next.taken_local = take;
                            next.spender_token += take;
                            next_pc[1] = 1;
                        }
                        1 => {
                            let want = 5usize.saturating_sub(next.spender_token);
                            let g = next.avail.min(want);
                            next.avail -= g;
                            next.ledger_credits += g;
                            next.taken_global = g;
                            next.spender_token += g;
                            next_pc[1] = 2;
                        }
                        2 => {
                            let need = 5usize.saturating_sub(next.spender_token);
                            let take = next.shards[1].min(need);
                            next.shards[1] -= take;
                            next.taken_peer = take;
                            next.spender_token += take;
                            next_pc[1] = 3;
                        }
                        3 => {
                            if next.spender_token >= 5 {
                                next.ledger_credits -= 5;
                                next.reserved += 5;
                                next.spender_token -= 5;
                                next_pc[1] = 4;
                            } else {
                                next_pc[1] = 6;
                            }
                        }
                        4 => {
                            next.shards[0] += next.spender_token;
                            next.spender_token = 0;
                            next_pc[1] = 5;
                        }
                        5 => {
                            next.avail += next.reserved;
                            next.reserved = 0;
                            next.in_flight -= 1;
                            next_pc[1] = 9;
                        }
                        6 => {
                            next.shards[0] += next.taken_local;
                            next.shards[1] += next.taken_peer;
                            next.ledger_credits -= next.taken_global;
                            next.avail += next.taken_global;
                            next.spender_token = 0;
                            next.in_flight -= 1;
                            next_pc[1] = 9;
                        }
                        _ => continue,
                    },
                    // Closer: begin permanent close, then up to three
                    // finalize attempts gated on admission quiescence.
                    2 => match pc[2] {
                        0 => {
                            next.closing = true;
                            next_pc[2] = 1;
                        }
                        1..=3 => {
                            if s.in_flight == 0 {
                                let sum = next.shards[0] + next.shards[1];
                                next.avail += sum;
                                next.ledger_credits -= sum;
                                next.shards = [0, 0];
                                next.closed_final = true;
                            }
                            next_pc[2] = if pc[2] == 3 { 9 } else { pc[2] + 1 };
                        }
                        _ => continue,
                    },
                    _ => unreachable!(),
                }
                leaves += explore(next, next_pc);
            }
            if leaves == 0 {
                assert_eq!(pc, [9, 9, 9]);
                assert_eq!(s.in_flight, 0);
                assert_eq!(s.refill_token, 0);
                assert_eq!(s.spender_token, 0);
                if s.closed_final {
                    assert_eq!(s.avail, 6);
                    assert_eq!(s.ledger_credits, 0);
                    assert_eq!(s.reserved, 0);
                    assert_eq!(s.shards, [0, 0]);
                }
                1
            } else {
                leaves
            }
        }

        let initial = S {
            avail: 4,
            ledger_credits: 2,
            shards: [1, 1],
            in_flight: 2,
            ..Default::default()
        };
        let leaves = explore(initial, [0; 3]);
        assert!(leaves > 100, "too few credit schedules: {leaves}");
    }

    #[test]
    fn in_transit_credit_token_pauses_close_until_deposit() {
        use crate::admission::AdmissionGate;
        use std::sync::mpsc;

        let ledger = Ledger::new(10);
        let bank = CreditBank::new();
        let admission = AdmissionGate::new();
        let (checked_tx, checked_rx) = mpsc::channel::<()>();
        let (resume_tx, resume_rx) = mpsc::channel::<()>();
        let resume_rx = std::sync::Mutex::new(resume_rx);
        let (deposited_tx, deposited_rx) = mpsc::channel::<()>();
        std::thread::scope(|scope| {
            let op = scope.spawn(|| {
                let _guard = admission.enter(0).unwrap();
                let tok = ledger.checkout_credit(4);
                assert_eq!(tok.amount(), 4);
                checked_tx.send(()).unwrap();
                resume_rx.lock().unwrap().recv().unwrap();
                let amount = tok.into_raw_amount();
                *bank.shards[1].lock().unwrap() += amount;
                deposited_tx.send(()).unwrap();
            });
            checked_rx.recv().unwrap();
            // Close is attempted while the admitted operation is paused
            // between checkout and deposit: quiescence must fail and the
            // in-transit token remains counted exactly once in credits.
            admission.begin_permanent_close();
            assert!(admission.has_in_flight());
            assert_eq!(ledger.snapshot(), (6, 4, 0, 0));
            assert_eq!(bank.shard_balance(1), 0);
            resume_tx.send(()).unwrap();
            deposited_rx.recv().unwrap();
            op.join().unwrap();
            assert!(!admission.has_in_flight());
            assert_eq!(ledger.snapshot(), (6, 4, 0, 0));
            assert_eq!(bank.shard_balance(1), 4);
            assert_eq!(bank.drain_all(&ledger), 4);
            assert!(admission.mark_closed_if_quiescent());
            assert_eq!(ledger.snapshot(), (10, 0, 0, 0));
            assert!(admission.enter(0).is_err());
        });
    }

    #[test]
    fn concurrent_credit_refill_steal_spend_and_drain_preserve_conservation() {
        let ledger = Ledger::new(4096);
        let bank = CreditBank::new();
        std::thread::scope(|s| {
            for id in 0..4usize {
                let l = &ledger;
                let b = &bank;
                s.spawn(move || {
                    for _ in 0..20 {
                        let _ = b.refill_shard(l, id, 256);
                        if let Some(res) = b.reserve_via_credits(l, id, 192, 64) {
                            let ch = res.commit();
                            let (u, c, r, a) = l.snapshot();
                            assert_eq!(u + c + r + a, 4096);
                            drop(ch);
                        }
                        b.drain_shard(l, id);
                    }
                });
            }
        });
        bank.drain_all(&ledger);
        assert_eq!(
            (
                ledger.available(),
                ledger.credits(),
                ledger.reserved(),
                ledger.charged()
            ),
            (4096, 0, 0, 0)
        );
    }
}
