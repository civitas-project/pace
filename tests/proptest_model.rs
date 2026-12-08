//! Model-based property tests for PACE (development-only dependency:
//! proptest). Each property drives a short random operation sequence
//! against the real public API and checks it against an independent,
//! simple reference model after every operation.
//!
//! Payloads whose charged size matters are fixed-size inline arrays
//! (the heap buffer behind a `Vec` is outside the hard budget, so
//! `Vec<u8>` lengths do not vary the charged extent). `Vec<u8>` is
//! kept only for the stream model, where it is the reference model
//! itself.
//!
//! Budgets: `PACE_PROPTEST_CASES` cases per property (default 64;
//! deep gate 512). An invalid or zero budget is a hard error, not a
//! silent fallback. Shrinking is enabled and failing cases persist
//! under `proptest-regressions/`; the saved case reproduces the
//! failure on re-run.
//!
//! The models never assume PACE's internal capacity equals the
//! model's: budget rejection is a legal outcome, and the properties
//! assert ledger invariants (conservation, unchanged charge and
//! intact returned value on failed insert, exact credit funding
//! transitions) rather than a specific capacity.

use pace::{Config, Error, LocalPace, SharedPace};
use proptest::collection::vec as prop_vec;
use proptest::prelude::*;
use std::cell::Cell;
use std::rc::Rc;

const LIMIT: usize = 64 * 1024;

fn prop_config() -> ProptestConfig {
    let cases: u32 = match std::env::var("PACE_PROPTEST_CASES") {
        Ok(raw) => raw
            .parse()
            .unwrap_or_else(|_| panic!("invalid PACE_PROPTEST_CASES={raw:?}: not a u32")),
        Err(_) => 64,
    };
    assert!(
        (1..=100_000).contains(&cases),
        "PACE_PROPTEST_CASES={cases} out of range 1..=100000"
    );
    ProptestConfig {
        cases,
        max_shrink_iters: 4096,
        timeout: 10_000,
        ..ProptestConfig::default()
    }
}

fn assert_conservation(pace: &LocalPace) {
    assert_conservation_limit(pace, LIMIT);
}

fn assert_conservation_limit(pace: &LocalPace, limit: usize) {
    let s = pace.stats();
    assert_eq!(s.limit, limit);
    assert_eq!(
        s.available + s.credits + s.reserved + s.charged,
        s.limit,
        "ledger conservation U+C+R+A=L violated: {s:?}"
    );
    assert!(s.charged <= s.limit, "charged exceeds limit: {s:?}");
}

/// Inline-charged payloads of several size/align classes. The byte
/// pattern depends on position, so readback equality also detects
/// extent overlap with a neighbour holding a different pattern.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
enum Payload {
    Zst([u8; 0]),
    Tiny([u8; 16]),
    Small([u8; 64]),
    Medium([u8; 256]),
    Page([u8; 512]),
    Oversized([u8; 2048]),
    Aligned(AlignedPayload),
}

#[repr(align(64))]
#[derive(Debug, Clone, PartialEq, Eq)]
struct AlignedPayload([u8; 64]);

fn patterned<const N: usize>(seed: u8) -> [u8; N] {
    let mut out = [0u8; N];
    for (i, b) in out.iter_mut().enumerate() {
        *b = seed.wrapping_add(i as u8);
    }
    out
}

impl Payload {
    fn filled(kind: usize, seed: u8) -> Self {
        match kind % 7 {
            0 => Payload::Zst(patterned(seed)),
            1 => Payload::Tiny(patterned(seed)),
            2 => Payload::Small(patterned(seed)),
            3 => Payload::Medium(patterned(seed)),
            4 => Payload::Page(patterned(seed)),
            5 => Payload::Oversized(patterned(seed)),
            _ => Payload::Aligned(AlignedPayload(patterned(seed))),
        }
    }
}

fn payload() -> impl Strategy<Value = Payload> {
    (0..7usize, any::<u8>()).prop_map(|(kind, seed)| Payload::filled(kind, seed))
}

#[derive(Debug, Clone)]
enum LifeOp {
    Insert(Payload),
    Destroy(usize),
    Read(usize),
    Overwrite(usize, Payload),
}

fn life_op() -> impl Strategy<Value = LifeOp> {
    prop_oneof![
        payload().prop_map(LifeOp::Insert),
        any::<usize>().prop_map(LifeOp::Destroy),
        any::<usize>().prop_map(LifeOp::Read),
        (any::<usize>(), payload()).prop_map(|(i, p)| LifeOp::Overwrite(i, p)),
    ]
}

/// (handle, expected payload while alive) per inserted slot; the
/// handle is retained after destruction for stale probes.
type SlotModel<T> = Vec<(pace::Handle<T>, Option<T>)>;

/// Runtime selection over the whole history (live and stale slots),
/// never a fixed small index window.
fn pick(model_len: usize, raw: usize) -> usize {
    raw % model_len
}

proptest! {
    #![proptest_config(prop_config())]

    /// Resource ledger + object lifecycle: conservation after every
    /// operation, exact readback of live values, stale rejection of
    /// destroyed handles (including double destroy), and charge/value
    /// rollback on failed insert.
    #[test]
    fn ledger_and_lifecycle_match_model(ops in prop_vec(life_op(), 16..=64)) {
        let pace = LocalPace::new(Config::new(LIMIT).with_page_size(512)).unwrap();
        // (handle, expected payload while alive); handle retained
        // after destruction to probe stale rejection.
        let mut model: SlotModel<Payload> = Vec::new();

        for op in &ops {
            // An empty history turns any op into an insert, so the
            // sequence never degenerates into no-ops.
            let op = if model.is_empty() && !matches!(op, LifeOp::Insert(_)) {
                &LifeOp::Insert(Payload::filled(2, 0x51))
            } else {
                op
            };
            match op {
                LifeOp::Insert(data) => {
                    let before = pace.stats();
                    match pace.insert_movable(data.clone()) {
                        Ok(h) => model.push((h, Some(data.clone()))),
                        Err(e) => {
                            // Legal budget rejection: no charge, value intact.
                            assert_eq!(pace.stats().charged, before.charged);
                            assert_eq!(&e.value, data);
                        }
                    }
                }
                LifeOp::Destroy(raw) => {
                    let idx = pick(model.len(), *raw);
                    let h = model[idx].0;
                    if model[idx].1.is_some() {
                        pace.destroy(h).unwrap();
                        model[idx].1 = None;
                    } else {
                        prop_assert!(pace.destroy(h).is_err());
                    }
                }
                LifeOp::Read(raw) => {
                    let idx = pick(model.len(), *raw);
                    let (h, expected) = &model[idx];
                    match expected {
                        Some(expected) => {
                            let got = pace.with_read(*h, |v| v.clone()).unwrap();
                            prop_assert_eq!(&got, expected);
                        }
                        None => {
                            prop_assert!(pace.with_read(*h, |v| v.clone()).is_err());
                        }
                    }
                }
                LifeOp::Overwrite(raw, data) => {
                    let idx = pick(model.len(), *raw);
                    let (h, expected) = &mut model[idx];
                    match expected {
                        Some(slot) => {
                            pace.with_write_unpin(*h, |v| *v = data.clone()).unwrap();
                            *slot = data.clone();
                        }
                        None => {
                            prop_assert!(pace.with_write_unpin(*h, |v| *v = data.clone()).is_err());
                        }
                    }
                }
            }
            assert_conservation(&pace);
        }

        for (h, expected) in model.iter().filter_map(|(h, e)| e.as_ref().map(|e| (h, e))) {
            let got = pace.with_read(*h, |v| v.clone()).unwrap();
            prop_assert_eq!(&got, expected);
        }
        for (h, expected) in &model {
            if expected.is_some() {
                pace.destroy(*h).unwrap();
            }
        }
        assert_conservation(&pace);
        let drained = pace.stats();
        assert!(drained.charged <= LIMIT / 4, "charge not released: {drained:?}");
        pace.try_close().unwrap();
    }

    /// Destroying the same handle twice and reading a destroyed
    /// handle must be rejected, including after the slot is reused
    /// by a later insert (generational handles).
    #[test]
    fn destroyed_handles_are_stale_forever(
        first in payload(),
        second in payload(),
        reuse in payload(),
    ) {
        let pace = LocalPace::new(Config::new(LIMIT).with_page_size(512)).unwrap();
        let h1 = pace.insert_movable(first.clone()).unwrap();
        assert_eq!(pace.with_read(h1, |v| v.clone()).unwrap(), first);
        pace.destroy(h1).unwrap();

        prop_assert!(pace.destroy(h1).is_err());
        prop_assert!(pace.with_read(h1, |v| v.clone()).is_err());
        prop_assert!(pace.with_write_unpin(h1, |v| *v = second.clone()).is_err());

        let h2 = pace.insert_movable(second.clone()).unwrap();
        prop_assert!(pace.with_read(h1, |v| v.clone()).is_err());
        assert_eq!(pace.with_read(h2, |v| v.clone()).unwrap(), second);

        let h3 = pace.insert_movable(reuse.clone()).unwrap();
        prop_assert!(pace.with_read(h1, |v| v.clone()).is_err());
        pace.destroy(h2).unwrap();
        pace.destroy(h3).unwrap();
        assert_conservation(&pace);
        pace.try_close().unwrap();
    }

    /// Streams: byte integrity against a Vec<u8> model across
    /// append/insert/remove/overwrite/resize, with out-of-bounds
    /// operations rejected without mutation.
    #[test]
    fn stream_matches_vec_model(
        ops in prop_vec(
            prop_oneof![
                prop_vec(any::<u8>(), 0..=512).prop_map(|b| (0u8, b, 0usize, 0usize)),
                ((0..600usize), prop_vec(any::<u8>(), 0..=512)).prop_map(|(o, b)| (1u8, b, o, 0usize)),
                ((0..600usize), (0..64usize)).prop_map(|(o, n)| (2u8, Vec::new(), o, n)),
                ((0..600usize), prop_vec(any::<u8>(), 0..=512)).prop_map(|(o, b)| (3u8, b, o, 0usize)),
                ((0..600usize), any::<u8>()).prop_map(|(n, f)| (4u8, Vec::new(), n, f as usize)),
            ],
            16..=64,
        ),
    ) {
        let pace = LocalPace::new(Config::new(256 * 1024).with_page_size(512)).unwrap();
        let sid = pace.create_stream().unwrap();
        let mut model: Vec<u8> = Vec::new();

        for (kind, data, a, b) in &ops {
            match kind {
                0 => {
                    if model.len() + data.len() <= 8192 {
                        pace.stream_append(sid, data).unwrap();
                        model.extend_from_slice(data);
                    }
                }
                1 => {
                    if model.len() + data.len() <= 8192 {
                        let at = a % (model.len() + 1);
                        pace.stream_insert(sid, at, data).unwrap();
                        let tail: Vec<u8> = model.drain(at..).collect();
                        model.extend_from_slice(data);
                        model.extend(tail);
                    }
                }
                2 => {
                    if !model.is_empty() {
                        let at = a % (model.len() + 1);
                        let n = b % (model.len() - at + 1);
                        pace.stream_remove(sid, at, n).unwrap();
                        model.drain(at..at + n);
                    }
                }
                3 => {
                    if !model.is_empty() && !data.is_empty() {
                        let at = a % model.len();
                        let take = data.len().min(model.len() - at);
                        pace.stream_overwrite(sid, at, &data[..take]).unwrap();
                        model[at..at + take].copy_from_slice(&data[..take]);
                    }
                }
                _ => {
                    let new_len = (*a).min(8192);
                    let fill = *b as u8;
                    pace.stream_resize(sid, new_len, fill).unwrap();
                    model.resize(new_len, fill);
                }
            }
            assert_eq!(pace.stream_len(sid).unwrap(), model.len());
            let mut buf = vec![0u8; model.len()];
            if !buf.is_empty() {
                pace.stream_read(sid, 0, &mut buf).unwrap();
                prop_assert_eq!(&buf, &model);
            }
            assert_conservation_limit(&pace, 256 * 1024);
        }

        let bad_len = model.len() + 1;
        let snapshot = model.clone();
        assert!(matches!(
            pace.stream_overwrite(sid, bad_len, b"x"),
            Err(Error::LayoutInvalid { .. })
        ));
        let mut one = [0u8; 1];
        prop_assert!(pace.stream_read(sid, bad_len, &mut one).is_err());
        assert_eq!(pace.stream_len(sid).unwrap(), snapshot.len());
        let mut check = vec![0u8; snapshot.len()];
        if !check.is_empty() {
            pace.stream_read(sid, 0, &mut check).unwrap();
            prop_assert_eq!(&check, &snapshot);
        }

        pace.stream_close(sid).unwrap();
        prop_assert!(pace.stream_len(sid).is_err());
        pace.try_close().unwrap();
    }
}

/// Payload with a per-instance drop counter for exactly-once
/// destruction checks. Each logical value owns its own counter cell;
/// the model clones the cell handle to observe drops after the
/// payload has moved into (or been returned by) PACE.
struct Counted {
    id: u64,
    drops: Rc<Cell<usize>>,
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.drops.set(self.drops.get() + 1);
    }
}

#[derive(Debug, Clone)]
enum CountOp {
    Insert(u64),
    Destroy(usize),
    Read(usize),
}

proptest! {
    #![proptest_config(prop_config())]

    /// Exactly-once destruction: a payload PACE owns is dropped
    /// exactly once when destroyed, never while live, and never via
    /// a stale handle. A payload returned to the caller by a failed
    /// insert stays caller-owned (0 drops while held, 1 after the
    /// caller drops it).
    #[test]
    fn destruction_is_exactly_once(
        ops in prop_vec(
            prop_oneof![
                any::<u64>().prop_map(CountOp::Insert),
                any::<usize>().prop_map(CountOp::Destroy),
                any::<usize>().prop_map(CountOp::Read),
            ],
            16..=64,
        ),
    ) {
        // Small budget so insert failure (returned ownership) occurs.
        let pace = LocalPace::new(Config::new(8 * 1024).with_page_size(512)).unwrap();
        struct Slot {
            handle: pace::Handle<Counted>,
            live: bool,
            drops: Rc<Cell<usize>>,
            id: u64,
        }
        let mut slots: Vec<Slot> = Vec::new();

        for op in &ops {
            let op = if slots.is_empty() && !matches!(op, CountOp::Insert(_)) {
                &CountOp::Insert(0xC0FFEE)
            } else {
                op
            };
            match op {
                CountOp::Insert(id) => {
                    let drops = Rc::new(Cell::new(0usize));
                    let value = Counted { id: *id, drops: drops.clone() };
                    match pace.insert_movable(value) {
                        Ok(h) => {
                            assert_eq!(drops.get(), 0, "pace-owned payload dropped early");
                            slots.push(Slot { handle: h, live: true, drops, id: *id });
                        }
                        Err(e) => {
                            assert_eq!(e.value.id, *id);
                            assert_eq!(drops.get(), 0, "returned payload dropped by pace");
                            drop(e.value);
                            assert_eq!(drops.get(), 1, "caller drop must count once");
                        }
                    }
                }
                CountOp::Destroy(raw) => {
                    let idx = pick(slots.len(), *raw);
                    let h = slots[idx].handle;
                    if slots[idx].live {
                        pace.destroy(h).unwrap();
                        slots[idx].live = false;
                        assert_eq!(slots[idx].drops.get(), 1);
                    } else {
                        prop_assert!(pace.destroy(h).is_err());
                        assert_eq!(slots[idx].drops.get(), 1);
                    }
                }
                CountOp::Read(raw) => {
                    let idx = pick(slots.len(), *raw);
                    let h = slots[idx].handle;
                    if slots[idx].live {
                        let got = pace.with_read(h, |v| v.id).unwrap();
                        assert_eq!(got, slots[idx].id);
                        assert_eq!(slots[idx].drops.get(), 0);
                    } else {
                        prop_assert!(pace.with_read(h, |v| v.id).is_err());
                        assert_eq!(slots[idx].drops.get(), 1);
                    }
                }
            }
        }

        for slot in &slots {
            if slot.live {
                pace.destroy(slot.handle).unwrap();
            }
            assert_eq!(slot.drops.get(), 1, "every payload dropped exactly once");
        }
        pace.try_close().unwrap();
        for slot in &slots {
            assert_eq!(slot.drops.get(), 1, "root teardown must not re-drop");
        }
    }
}

#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
enum CreditOp {
    Preallocate(usize, usize),
    Reclaim,
    Insert(Payload),
    Destroy(usize),
}

proptest! {
    #![proptest_config(prop_config())]

    /// Credit/ledger state machine on a shared root (single caller
    /// thread): preallocation and reclaim have exact transitions;
    /// insert funding takes U first, then C; destroy refunds charge
    /// to U. Conservation U+C+R+A=L holds after every operation.
    #[test]
    fn credit_ledger_state_machine(
        ops in prop_vec(
            prop_oneof![
                ((0..4usize), prop_oneof![Just(0usize), Just(1), Just(100), Just(4096), Just(65_536), (0..100_000usize)])
                    .prop_map(|(s, a)| CreditOp::Preallocate(s, a)),
                Just(CreditOp::Reclaim),
                prop_oneof![
                    (0..7usize, any::<u8>()).prop_map(|(k, seed)| CreditOp::Insert(Payload::filled(k % 5, seed))),
                ],
                any::<usize>().prop_map(CreditOp::Destroy),
            ],
            16..=64,
        ),
    ) {
        let pace = SharedPace::new(Config::new(LIMIT).with_page_size(512)).unwrap();
        let mut model: SlotModel<Payload> = Vec::new();

        for op in &ops {
            let s0 = pace.stats();
            assert_eq!(s0.available + s0.credits + s0.reserved + s0.charged, s0.limit);
            match op {
                CreditOp::Preallocate(shard, amount) => {
                    let shard_credit_before = pace.shard_credit(*shard);
                    let moved = pace.preallocate_credit(*shard, *amount);
                    let s1 = pace.stats();
                    prop_assert_eq!(moved, (*amount).min(s0.available));
                    prop_assert_eq!(s1.credits, s0.credits + moved);
                    prop_assert_eq!(s1.available, s0.available - moved);
                    prop_assert_eq!(s1.charged, s0.charged);
                    prop_assert_eq!(pace.shard_credit(*shard), shard_credit_before + moved);
                }
                CreditOp::Reclaim => {
                    let moved = pace.reclaim_credits();
                    let s1 = pace.stats();
                    prop_assert_eq!(moved, s0.credits);
                    prop_assert_eq!(s1.credits, 0);
                    prop_assert_eq!(s1.available, s0.available + moved);
                    prop_assert_eq!(s1.charged, s0.charged);
                }
                CreditOp::Insert(data) => {
                    match pace.insert_movable(data.clone()) {
                        Ok(h) => {
                            let s1 = pace.stats();
                            let cost = s1.charged - s0.charged;
                            prop_assert!(cost >= 1);
                            let u_take = s0.available.min(cost);
                            prop_assert_eq!(s1.available, s0.available - u_take);
                            prop_assert_eq!(s1.credits, s0.credits - (cost - u_take));
                            prop_assert_eq!(s1.reserved, s0.reserved);
                            model.push((h, Some(data.clone())));
                        }
                        Err(e) => {
                            let s1 = pace.stats();
                            prop_assert_eq!(s1.charged, s0.charged);
                            prop_assert_eq!(s1.credits, s0.credits);
                            prop_assert_eq!(s1.available, s0.available);
                            prop_assert_eq!(&e.value, data);
                        }
                    }
                }
                CreditOp::Destroy(raw) => {
                    if model.is_empty() {
                        continue;
                    }
                    let idx = pick(model.len(), *raw);
                    if let Some(expected) = &model[idx].1 {
                        let h = model[idx].0;
                        pace.destroy(h).unwrap();
                        let s1 = pace.stats();
                        let released = s0.charged - s1.charged;
                        prop_assert!(released >= 1);
                        prop_assert_eq!(s1.available, s0.available + released);
                        prop_assert_eq!(s1.credits, s0.credits);
                        let _ = expected;
                        model[idx].1 = None;
                    } else {
                        // Stale handles are not retained for destroy
                        // here; liveness is probed in the lifecycle test.
                    }
                }
            }
            let s = pace.stats();
            prop_assert_eq!(s.available + s.credits + s.reserved + s.charged, s.limit);
        }

        for (h, expected) in &model {
            if expected.is_some() {
                pace.destroy(*h).unwrap();
            }
        }
        pace.reclaim_credits();
        let s = pace.stats();
        prop_assert_eq!(s.credits, 0);
        prop_assert_eq!(s.available + s.credits + s.reserved + s.charged, s.limit);
        let mut closed = false;
        for _ in 0..10_000 {
            match pace.close_poll() {
                Ok(()) => {
                    closed = true;
                    break;
                }
                Err(Error::IncompleteClose) => std::thread::yield_now(),
                Err(e) => panic!("close_poll: {e:?}"),
            }
        }
        prop_assert!(closed, "close_poll did not complete");
    }

    /// Transaction atomicity on a shared root. The model predicts
    /// the outcome exactly: a checked-add overflow or an
    /// out-of-range stream range fails the whole transaction
    /// (counter, stream bytes, and accounting unchanged); otherwise
    /// both halves apply.
    #[test]
    fn transaction_is_atomic(
        ops in prop_vec(
            (
                prop_oneof![
                    any::<i64>(),
                    (1..=1000i64),
                    (-1000..=-1i64),
                    Just(i64::MAX),
                    Just(i64::MIN),
                    Just(1i64),
                    Just(-1i64),
                ],
                0..80usize,
                prop_vec(any::<u8>(), 0..=16),
            ),
            16..=64,
        ),
    ) {
        let pace = SharedPace::new(Config::new(256 * 1024).with_page_size(512)).unwrap();
        let counter = pace.insert(0i64).unwrap();
        let sid = pace.create_stream().unwrap();
        let mut model_bytes: Vec<u8> = (0..64u8).collect();
        pace.stream_append(sid, &model_bytes).unwrap();
        let mut model_value: i64 = 0;

        for (delta, off_raw, data) in &ops {
            let at = off_raw % 80;
            let before = pace.stats();
            let overflow = model_value.checked_add(*delta).is_none();
            let range_ok = at + data.len() <= model_bytes.len();
            let r = pace.tx_delta_and_stream_overwrite(counter, *delta, sid, at, data);
            if overflow || !range_ok {
                prop_assert!(r.is_err(), "expected atomic failure, got {r:?}");
                let after = pace.stats();
                prop_assert_eq!(after.charged, before.charged);
                prop_assert_eq!(after.credits, before.credits);
                prop_assert_eq!(after.available, before.available);
            } else {
                let new = r.unwrap();
                model_value += *delta;
                prop_assert_eq!(new, model_value);
                model_bytes[at..at + data.len()].copy_from_slice(data);
            }
            prop_assert_eq!(pace.with_read(counter, |v| *v).unwrap(), model_value);
            let mut buf = vec![0u8; model_bytes.len()];
            pace.stream_read(sid, 0, &mut buf).unwrap();
            prop_assert_eq!(&buf, &model_bytes);
            let s = pace.stats();
            prop_assert_eq!(s.available + s.credits + s.reserved + s.charged, s.limit);
        }
    }

    /// Compaction over a fixture family (inline [u8; 320] anchors +
    /// a [u8; 32] shuttle object) that requires relocation in every
    /// mask except "only the first anchor destroyed": with that one
    /// mask the shuttle already sits in the lowest page at its
    /// settling offset and compaction correctly reports no move
    /// (placement verified empirically), so the moved>=1 requirement
    /// is asserted for the other masks only. Values and handles
    /// survive in all masks, a pinned object is preserved, and
    /// compaction stabilizes within a bounded number of passes.
    #[test]
    fn compaction_preserves_values_and_stabilizes(
        fills in (any::<u8>(), any::<u8>(), any::<u8>()),
        mask in 0..4u8,
        pinned in any::<bool>(),
    ) {
        let destroy_a1 = mask == 2 || mask == 3;
        let destroy_a2 = mask == 1 || mask == 2;
        let pace = LocalPace::new(Config::new(256 * 1024).with_page_size(512)).unwrap();
        let (f1, f2, f3) = fills;
        let a1 = pace.insert_movable([f1; 320]).unwrap();
        let a2 = pace.insert_movable([f2; 320]).unwrap();
        let shuttle = pace.insert_movable(patterned::<32>(f3)).unwrap();
        let pinned_h = if pinned {
            Some(pace.insert(patterned::<160>(0xA5)).unwrap())
        } else {
            None
        };
        if destroy_a1 {
            pace.destroy(a1).unwrap();
        }
        if destroy_a2 {
            pace.destroy(a2).unwrap();
        }

        let mut total_moved = 0usize;
        let mut stabilized = false;
        for _ in 0..5 {
            let r = pace.compact().unwrap();
            total_moved += r.moved_objects;
            if r.moved_objects == 0 {
                stabilized = true;
                break;
            }
        }
        prop_assert!(stabilized, "compaction did not stabilize within 5 passes");
        if mask != 3 {
            prop_assert!(total_moved >= 1, "fixture requires relocation but nothing moved");
        }
        prop_assert_eq!(pace.with_read(shuttle, |v| *v).unwrap(), patterned::<32>(f3));
        if !destroy_a2 {
            prop_assert_eq!(pace.with_read(a2, |v| *v).unwrap(), [f2; 320]);
        }
        if !destroy_a1 {
            prop_assert_eq!(pace.with_read(a1, |v| *v).unwrap(), [f1; 320]);
        }
        if let Some(h) = pinned_h {
            prop_assert_eq!(pace.with_read(h, |v| *v).unwrap(), patterned::<160>(0xA5));
        }
        let again = pace.compact().unwrap();
        prop_assert_eq!(again.moved_objects, 0);
        assert_conservation_limit(&pace, 256 * 1024);
        pace.try_close().unwrap();
    }
}

#[derive(Debug, Clone)]
enum DepOp {
    Add(usize, usize),
    Remove(usize, usize),
    Destroy(usize),
}

proptest! {
    #![proptest_config(prop_config())]

    /// Object dependency graph: destruction is refused while a live
    /// dependent edge requires the target to outlive it; cycles may
    /// be recorded but block destruction until an edge is removed.
    #[test]
    fn dependency_graph_matches_model(
        ops in prop_vec(
            prop_oneof![
                ((0..6usize), (0..6usize)).prop_map(|(a, b)| DepOp::Add(a, b)),
                ((0..6usize), (0..6usize)).prop_map(|(a, b)| DepOp::Remove(a, b)),
                (0..6usize).prop_map(DepOp::Destroy),
            ],
            16..=64,
        ),
    ) {
        let pace = LocalPace::new(Config::new(LIMIT).with_page_size(512)).unwrap();
        let mut handles = Vec::new();
        for i in 0..6u8 {
            handles.push(pace.insert_movable([i; 16]).unwrap());
        }
        let mut alive = [true; 6];
        let mut edges = [[0usize; 6]; 6];

        for op in &ops {
            match *op {
                DepOp::Add(a, b) => {
                    if a == b {
                        continue;
                    }
                    let r = pace.add_dependency(handles[a], handles[b]);
                    if alive[a] && alive[b] {
                        r.unwrap();
                        edges[a][b] += 1;
                    } else {
                        prop_assert!(r.is_err());
                    }
                }
                DepOp::Remove(a, b) => {
                    let r = pace.remove_dependency(handles[a], handles[b]);
                    if edges[a][b] > 0 {
                        r.unwrap();
                        edges[a][b] -= 1;
                    } else {
                        prop_assert!(r.is_err());
                    }
                }
                DepOp::Destroy(x) => {
                    if !alive[x] {
                        prop_assert!(pace.destroy(handles[x]).is_err());
                        continue;
                    }
                    let blocked = (0..6).any(|d| alive[d] && edges[d][x] > 0);
                    let r = pace.destroy(handles[x]);
                    if blocked {
                        prop_assert_eq!(r, Err(Error::DependencyFailed));
                    } else {
                        r.unwrap();
                        alive[x] = false;
                        for row in edges.iter_mut() {
                            row[x] = 0;
                        }
                        edges[x] = [0; 6];
                    }
                }
            }
            for i in 0..6 {
                if alive[i] {
                    let got = pace.with_read(handles[i], |v| *v).unwrap();
                    prop_assert_eq!(&got, &[i as u8; 16]);
                }
            }
        }

        for a in 0..6 {
            for b in 0..6 {
                while edges[a][b] > 0 {
                    pace.remove_dependency(handles[a], handles[b]).unwrap();
                    edges[a][b] -= 1;
                }
            }
        }
        for i in 0..6 {
            if alive[i] {
                pace.destroy(handles[i]).unwrap();
            }
        }
        assert_conservation(&pace);
        pace.try_close().unwrap();
    }
}
