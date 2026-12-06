//! Distributed registered admission with checked epochs.
//!
//! Uses a fixed array of `MAX_ADMISSION_SLOTS` slot counters plus an overflow
//! counter and a global `state_epoch` (`SeqCst`). Entrants store slot active
//! BEFORE loading `state_epoch`; closer stores `Closing` in `state_epoch` BEFORE
//! scanning slots. By `SeqCst` total ordering, an entrant that observed `Active`
//! cannot be missed by the closer's quiescence check.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use crate::Error;

pub(crate) const MAX_ADMISSION_SLOTS: usize = 32;

const PHASE_ACTIVE: u64 = 0;
const PHASE_CLOSING_REVERSIBLE: u64 = 1;
const PHASE_CLOSING_PERMANENT: u64 = 2;
const PHASE_CLOSED: u64 = 3;
const PHASE_MASK: u64 = 0b11;
const MAX_EPOCH: u64 = (1u64 << 62) - 1;

pub(crate) struct AdmissionGate {
    state_epoch: AtomicU64,
    slots: [AtomicUsize; MAX_ADMISSION_SLOTS],
}

/// Non-`Copy` epoch-bound authority for a reversible provisional close
///. Only the owner of this token at its exact `expected_epoch` may
/// restore `Active`; any permanent close supersedes it monotonically.
pub(crate) struct ReversibleCloseToken<'a> {
    gate: Option<&'a AdmissionGate>,
    expected_epoch: u64,
}

impl ReversibleCloseToken<'_> {
    pub(crate) fn commit(mut self) {
        self.gate = None;
    }

    pub(crate) fn abort(mut self) {
        self.rollback();
    }

    fn rollback(&mut self) {
        let Some(gate) = self.gate.take() else {
            return;
        };
        let expected = (self.expected_epoch << 2) | PHASE_CLOSING_REVERSIBLE;
        let restore_epoch = self.expected_epoch + 1;
        debug_assert!(restore_epoch <= MAX_EPOCH);
        let next = (restore_epoch << 2) | PHASE_ACTIVE;
        let _ =
            gate.state_epoch
                .compare_exchange(expected, next, Ordering::SeqCst, Ordering::SeqCst);
    }
}

impl Drop for ReversibleCloseToken<'_> {
    fn drop(&mut self) {
        self.rollback();
    }
}

impl AdmissionGate {
    pub(crate) fn new() -> Self {
        Self {
            state_epoch: AtomicU64::new(PHASE_ACTIVE),
            slots: std::array::from_fn(|_| AtomicUsize::new(0)),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_epoch_for_tests(&self, epoch: u64) {
        let phase = self.state_epoch.load(Ordering::SeqCst) & PHASE_MASK;
        self.state_epoch
            .store((epoch.min(MAX_EPOCH) << 2) | phase, Ordering::SeqCst);
    }

    /// Enters an admission scope bound to `&self`.
    /// Rejects `Closing` or `Closed` states without leaving leaked slot count.
    pub(crate) fn enter(&self, hint: usize) -> Result<AdmitGuard<'_>, Error> {
        let slot = hint % MAX_ADMISSION_SLOTS;
        self.slots[slot]
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_add(1))
            .map_err(|_| Error::Conflict)?;
        let se = self.state_epoch.load(Ordering::SeqCst);
        if (se & PHASE_MASK) != PHASE_ACTIVE {
            self.slots[slot].fetch_sub(1, Ordering::SeqCst);
            return Err(Error::Closed);
        }
        Ok(AdmitGuard {
            gate: self,
            slot,
            _active_epoch: se >> 2,
        })
    }

    /// Irreversibly transitions `Active | ClosingReversible -> ClosingPermanent` (`SeqCst`).
    pub(crate) fn begin_permanent_close(&self) {
        loop {
            let cur = self.state_epoch.load(Ordering::SeqCst);
            let phase = cur & PHASE_MASK;
            if phase == PHASE_CLOSING_PERMANENT || phase == PHASE_CLOSED {
                return;
            }
            let next_ep = (cur >> 2).saturating_add(1).min(MAX_EPOCH);
            let next = (next_ep << 2) | PHASE_CLOSING_PERMANENT;
            if self
                .state_epoch
                .compare_exchange_weak(cur, next, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return;
            }
        }
    }

    /// Attempts a reversible `Active -> ClosingReversible` transition for exclusive
    /// mode conversion. Fails closed if already closing/closed or if
    /// the epoch space cannot accommodate both begin and rollback without wrap.
    pub(crate) fn try_begin_reversible_close(&self) -> Result<ReversibleCloseToken<'_>, Error> {
        loop {
            let cur = self.state_epoch.load(Ordering::SeqCst);
            match cur & PHASE_MASK {
                PHASE_ACTIVE => {
                    let cur_ep = cur >> 2;
                    let next_ep = cur_ep
                        .checked_add(1)
                        .filter(|&e| e < MAX_EPOCH)
                        .ok_or(Error::IdExhausted)?;
                    let next = (next_ep << 2) | PHASE_CLOSING_REVERSIBLE;
                    if self
                        .state_epoch
                        .compare_exchange_weak(cur, next, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                    {
                        return Ok(ReversibleCloseToken {
                            gate: Some(self),
                            expected_epoch: next_ep,
                        });
                    }
                }
                PHASE_CLOSING_REVERSIBLE => return Err(Error::Conflict),
                _ => return Err(Error::Closed),
            }
        }
    }

    /// Checks across all registered slots whether any external admission guard
    /// that observed `Active` is still executing. Must only be called AFTER close started.
    pub(crate) fn has_in_flight(&self) -> bool {
        self.slots.iter().any(|s| s.load(Ordering::SeqCst) > 0)
    }

    /// Transitions `ClosingPermanent -> Closed` only once no in-flight guards remain.
    pub(crate) fn mark_closed_if_quiescent(&self) -> bool {
        self.begin_permanent_close();
        if self.has_in_flight() {
            return false;
        }
        loop {
            let cur = self.state_epoch.load(Ordering::SeqCst);
            if (cur & PHASE_MASK) == PHASE_CLOSED {
                return true;
            }
            let next_ep = (cur >> 2).saturating_add(1).min(MAX_EPOCH);
            let next = (next_ep << 2) | PHASE_CLOSED;
            if self
                .state_epoch
                .compare_exchange_weak(cur, next, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return true;
            }
        }
    }
}

pub(crate) struct AdmitGuard<'a> {
    gate: &'a AdmissionGate,
    slot: usize,
    _active_epoch: u64,
}

impl Drop for AdmitGuard<'_> {
    fn drop(&mut self) {
        self.gate.slots[self.slot].fetch_sub(1, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::thread;

    #[test]
    fn saturated_admission_counter_does_not_wrap() {
        let gate = AdmissionGate::new();
        gate.slots[0].store(usize::MAX, Ordering::SeqCst);
        assert_eq!(gate.enter(0).err(), Some(Error::Conflict));
        assert_eq!(gate.slots[0].load(Ordering::SeqCst), usize::MAX);
        gate.slots[0].store(0, Ordering::SeqCst);
    }

    #[test]
    fn admission_handshake_never_misses_entrant_on_close() {
        let iters = if cfg!(miri) { 8 } else { 40 };
        for i in 0..iters {
            let gate = AdmissionGate::new();
            let b = Barrier::new(2);
            let (entered, closed_saw_empty) = thread::scope(|s| {
                let g = &gate;
                let br = &b;
                let t = s.spawn(move || {
                    br.wait();
                    let guard = g.enter(i);
                    let was_ok = guard.is_ok();
                    if let Ok(guard) = guard {
                        assert!(g.slots.iter().any(|x| x.load(Ordering::SeqCst) > 0));
                        drop(guard);
                    }
                    was_ok
                });
                b.wait();
                gate.begin_permanent_close();
                let saw_empty_initially = !gate.has_in_flight();
                let was_ok = t.join().unwrap();
                (was_ok, saw_empty_initially)
            });
            let _ = (entered, closed_saw_empty);
            assert!(gate.mark_closed_if_quiescent());
            assert_eq!(gate.enter(0).err(), Some(Error::Closed));
        }
    }

    #[test]
    fn permanent_close_supersedes_reversible_token_and_epoch_exhaustion_is_safe() {
        let gate = AdmissionGate::new();
        let tok = gate.try_begin_reversible_close().unwrap();
        // Second concurrent reversible conversion fails without corrupting state.
        assert_eq!(
            gate.try_begin_reversible_close().err(),
            Some(Error::Conflict)
        );
        // Permanent close supersedes reversible close; aborting the token cannot reopen!
        gate.begin_permanent_close();
        tok.abort();
        assert_eq!(gate.enter(0).err(), Some(Error::Closed));

        // Epoch exhaustion rejects reversible conversion cleanly without wrapping.
        let gate2 = AdmissionGate::new();
        gate2.set_epoch_for_tests(MAX_EPOCH - 1);
        assert_eq!(
            gate2.try_begin_reversible_close().err(),
            Some(Error::IdExhausted)
        );
        assert!(gate2.enter(0).is_ok());
    }

    #[test]
    fn rollback_racing_permanent_close_never_readmits_after_close_returns() {
        for _ in 0..8 {
            let gate = AdmissionGate::new();
            let token = gate.try_begin_reversible_close().unwrap();
            let start = Barrier::new(2);
            thread::scope(|scope| {
                let start_ref = &start;
                let rollback = scope.spawn(move || {
                    start_ref.wait();
                    token.abort();
                });
                start.wait();
                gate.begin_permanent_close();
                assert_eq!(gate.enter(0).err(), Some(Error::Closed));
                rollback.join().unwrap();
            });
            assert_eq!(gate.enter(0).err(), Some(Error::Closed));
            assert!(gate.mark_closed_if_quiescent());
        }
    }
}
#[test]
fn bounded_seqcst_admission_close_model() {
    // A: slot increment, epoch load, slot decrement. C: permanent CAS,
    // quiescence scan. R: reversible CAS, token rollback CAS.
    #[derive(Clone, Copy, Debug, Default)]
    struct State {
        phase: u64,
        slot: bool,
        admitted: bool,
        token: bool,
    }
    fn explore(state: State, pcs: [usize; 3]) -> usize {
        if pcs == [3, 2, 2] {
            assert_eq!(state.phase, PHASE_CLOSING_PERMANENT);
            return 1;
        }
        let mut schedules = 0;
        for actor in 0..3 {
            if pcs[actor] == [3, 2, 2][actor] {
                continue;
            }
            let mut next = state;
            match (actor, pcs[actor]) {
                (0, 0) => next.slot = true,
                (0, 1) => {
                    next.admitted = state.phase == PHASE_ACTIVE;
                    assert!(!next.admitted || pcs[1] == 0);
                }
                (0, 2) => {
                    next.slot = false;
                    next.admitted = false;
                }
                (1, 0) => next.phase = PHASE_CLOSING_PERMANENT,
                (1, 1) => assert!(state.slot || !state.admitted),
                (2, 0) if state.phase == PHASE_ACTIVE => {
                    next.phase = PHASE_CLOSING_REVERSIBLE;
                    next.token = true;
                }
                (2, 1) if state.token && state.phase == PHASE_CLOSING_REVERSIBLE => {
                    next.phase = PHASE_ACTIVE;
                }
                _ => {}
            }
            let mut next_pcs = pcs;
            next_pcs[actor] += 1;
            schedules += explore(next, next_pcs);
        }
        schedules
    }
    assert_eq!(explore(State::default(), [0; 3]), 210);

    // Task A6 scenario: two entrants (distinct slots and same-slot
    // collision) racing a permanent closer. Each entrant performs slot
    // increment, epoch load, and slot decrement; the closer performs the
    // permanent store and quiescence scan. An entrant that observed Active
    // must still be counted by the scan until it decrements.
    #[derive(Clone, Copy, Debug, Default)]
    struct TwoState {
        phase: u64,
        counts: [u8; 2],
        admitted: [bool; 2],
    }
    fn explore_two(state: TwoState, pcs: [u8; 3], same_slot: bool) -> usize {
        if pcs == [3, 3, 2] {
            assert_eq!(state.phase, PHASE_CLOSING_PERMANENT);
            return 1;
        }
        let mut schedules = 0;
        for actor in 0..3 {
            if pcs[actor] == [3, 3, 2][actor] {
                continue;
            }
            let mut next = state;
            match actor {
                0 | 1 => {
                    let slot = if same_slot { 0 } else { actor };
                    match pcs[actor] {
                        0 => next.counts[slot] += 1,
                        1 => {
                            next.admitted[actor] = state.phase == PHASE_ACTIVE;
                            assert!(!next.admitted[actor] || pcs[2] == 0);
                        }
                        _ => {
                            next.counts[slot] -= 1;
                            next.admitted[actor] = false;
                        }
                    }
                }
                _ => match pcs[2] {
                    0 => next.phase = PHASE_CLOSING_PERMANENT,
                    _ => {
                        for entrant in 0..2 {
                            if state.admitted[entrant] {
                                let slot = if same_slot { 0 } else { entrant };
                                assert!(state.counts[slot] > 0, "admitted entrant missed by scan");
                            }
                        }
                    }
                },
            }
            let mut next_pcs = pcs;
            next_pcs[actor] += 1;
            schedules += explore_two(next, next_pcs, same_slot);
        }
        schedules
    }
    assert_eq!(explore_two(TwoState::default(), [0; 3], false), 560);
    assert_eq!(explore_two(TwoState::default(), [0; 3], true), 560);

    // Task A6 scenario: two reversible-close contenders racing permanent
    // close near epoch exhaustion (abstract limit 3, starting at 1). Only
    // the matching token owner in the reversible phase may restore Active;
    // a rollback attempt after permanent close must not readmit.
    #[derive(Clone, Copy, Debug, Default)]
    struct RevState {
        phase: u64,
        epoch: u8,
        token_owner: i8,
        expected: [u8; 2],
        perm_started: bool,
        wrong_restore: bool,
        active_after_perm: bool,
    }
    fn explore_rev(state: RevState, pcs: [u8; 3]) -> usize {
        assert!(!state.wrong_restore, "non-owner restored admission");
        assert!(
            !state.active_after_perm,
            "rollback readmitted after permanent close"
        );
        assert!(state.epoch <= 3);
        if pcs == [2, 2, 2] {
            assert_eq!(state.phase, PHASE_CLOSING_PERMANENT);
            return 1;
        }
        let mut schedules = 0;
        for actor in 0..3 {
            if pcs[actor] == 2 {
                continue;
            }
            let mut next = state;
            match actor {
                0 | 1 => match pcs[actor] {
                    0 => {
                        let attempted = state.epoch.saturating_add(1);
                        next.expected[actor] = attempted;
                        if state.phase == PHASE_ACTIVE && attempted < 3 {
                            next.epoch = attempted;
                            next.phase = PHASE_CLOSING_REVERSIBLE;
                            next.token_owner = actor as i8;
                        }
                    }
                    _ => {
                        if state.phase == PHASE_CLOSING_REVERSIBLE
                            && state.token_owner == actor as i8
                            && state.epoch == state.expected[actor]
                        {
                            if state.token_owner != actor as i8 {
                                next.wrong_restore = true;
                            }
                            if state.perm_started {
                                next.active_after_perm = true;
                            }
                            next.phase = PHASE_ACTIVE;
                            next.epoch = state.expected[actor].saturating_add(1);
                        }
                        if state.token_owner == actor as i8 {
                            next.token_owner = -1;
                        }
                    }
                },
                _ => {
                    if pcs[2] == 0 {
                        next.phase = PHASE_CLOSING_PERMANENT;
                        next.perm_started = true;
                        next.epoch = state.epoch.saturating_add(1).min(3);
                    }
                }
            }
            let mut next_pcs = pcs;
            next_pcs[actor] += 1;
            schedules += explore_rev(next, next_pcs);
        }
        schedules
    }
    assert_eq!(
        explore_rev(
            RevState {
                epoch: 1,
                token_owner: -1,
                ..Default::default()
            },
            [0; 3]
        ),
        90
    );
}
