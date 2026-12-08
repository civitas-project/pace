//! Model-based property tests for PACE (development-only dependency:
//! proptest). Each property drives a short random operation sequence
//! against the real public API and checks it against an independent,
//! simple reference model after every operation.
//!
//! Budgets: `PACE_PROPTEST_CASES` cases per property (default 64;
//! the deep gate uses 512). Shrinking is enabled by default and
//! failing cases are persisted under `proptest-regressions/` by
//! proptest's file persistence; the saved minimal case is the
//! regression evidence to replay a failure.
//!
//! The models never assume PACE's internal capacity equals the
//! model's: budget rejection is a legal outcome, and the properties
//! assert the ledger invariants (conservation, unchanged charge and
//! intact value on failed insert) rather than a specific capacity.

use pace::{Config, Error, LocalPace, SharedPace};
use proptest::collection::vec as prop_vec;
use proptest::prelude::*;

const LIMIT: usize = 64 * 1024;

/// (handle, expected bytes) per slot; `None` bytes = destroyed.
type LifecycleModel = Vec<(pace::Handle<Vec<u8>>, Option<Vec<u8>>)>;

/// (handle, expected bytes) per slot; `None` entry = destroyed.
type CompactionModel = Vec<Option<(pace::Handle<Vec<u8>>, Vec<u8>)>>;

fn prop_config() -> ProptestConfig {
    let cases: u32 = std::env::var("PACE_PROPTEST_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(64);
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

fn bytes() -> impl Strategy<Value = Vec<u8>> {
    prop_vec(any::<u8>(), 0..=512)
}

#[derive(Debug, Clone)]
enum LifeOp {
    Insert(Vec<u8>),
    Destroy(usize),
    Read(usize),
    Overwrite(usize, Vec<u8>),
}

fn life_op() -> impl Strategy<Value = LifeOp> {
    prop_oneof![
        bytes().prop_map(LifeOp::Insert),
        (0..8usize).prop_map(LifeOp::Destroy),
        (0..8usize).prop_map(LifeOp::Read),
        ((0..8usize), bytes()).prop_map(|(i, b)| LifeOp::Overwrite(i, b)),
    ]
}

proptest! {
    #![proptest_config(prop_config())]

    /// Resource ledger + object lifecycle: conservation after every
    /// operation, exact readback of live values, stale rejection of
    /// destroyed handles, and charge/value rollback on failed insert.
    #[test]
    fn ledger_and_lifecycle_match_model(ops in prop_vec(life_op(), 16..=64)) {
        let pace = LocalPace::new(Config::new(LIMIT).with_page_size(512)).unwrap();
        // model[i] = (handle, Some(expected bytes)) while alive;
        // the handle is retained after destruction to probe stale
        // rejection (double destroy, read, overwrite).
        let mut model: LifecycleModel = Vec::new();

        for op in &ops {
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
                LifeOp::Destroy(i) => {
                    if model.is_empty() {
                        continue;
                    }
                    let idx = i % model.len();
                    let h = model[idx].0;
                    if model[idx].1.is_some() {
                        pace.destroy(h).unwrap();
                        model[idx].1 = None;
                    } else {
                        prop_assert!(pace.destroy(h).is_err());
                    }
                }
                LifeOp::Read(i) => {
                    if model.is_empty() {
                        continue;
                    }
                    let idx = i % model.len();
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
                LifeOp::Overwrite(i, data) => {
                    if model.is_empty() {
                        continue;
                    }
                    let idx = i % model.len();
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

        // Final sweep: every live handle reads back its model bytes,
        // then destroying everything returns charge to the baseline
        // region (conservation is the exact invariant; drained charge
        // must not exceed what a fresh root of the same config holds
        // after warm-page retention, asserted loosely via limit).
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
    /// handle must be rejected (exactly-once destruction, stale
    /// rejection), including after the slot is reused by a later
    /// insert (generational handles).
    #[test]
    fn destroyed_handles_are_stale_forever(
        first in bytes(),
        second in bytes(),
        reuse in bytes(),
    ) {
        let pace = LocalPace::new(Config::new(LIMIT).with_page_size(512)).unwrap();
        let h1 = pace.insert_movable(first.clone()).unwrap();
        assert_eq!(pace.with_read(h1, |v| v.clone()).unwrap(), first);
        pace.destroy(h1).unwrap();

        prop_assert!(pace.destroy(h1).is_err());
        prop_assert!(pace.with_read(h1, |v| v.clone()).is_err());
        prop_assert!(pace.with_write_unpin(h1, |v| *v = second.clone()).is_err());

        // Slot reuse must not resurrect the old handle.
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
                bytes().prop_map(|b| (0u8, b, 0usize, 0usize)),
                ((0..600usize), bytes()).prop_map(|(o, b)| (1u8, b, o, 0usize)),
                ((0..600usize), (0..64usize)).prop_map(|(o, n)| (2u8, Vec::new(), o, n)),
                ((0..600usize), bytes()).prop_map(|(o, b)| (3u8, b, o, 0usize)),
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
                    // append, unless the model grows past the cap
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
                let before = buf.clone();
                pace.stream_read(sid, 0, &mut buf).unwrap();
                prop_assert_eq!(&buf, &model);
                let _ = before;
            }
            assert_conservation_limit(&pace, 256 * 1024);
        }

        // Out-of-bounds overwrite/read fail without mutation.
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
            handles.push(pace.insert_movable(vec![i; 16]).unwrap());
        }
        let mut alive = [true; 6];
        // edges[dependent][dependency] = multiplicity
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
                        // Destroying a dead handle probes staleness:
                        // remove its edges from the model first.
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
            // Invariant visible through the public API: a live
            // object's bytes are untouched by graph operations.
            for i in 0..6 {
                if alive[i] {
                    let got = pace.with_read(handles[i], |v| v.clone()).unwrap();
                    prop_assert_eq!(&got, &vec![i as u8; 16]);
                }
            }
        }

        // Drain: remove every modelled edge, then destroy the rest.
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

    /// Transaction atomicity on a shared root: a combined
    /// counter-delta + stream-overwrite either applies both halves
    /// or (on an out-of-bounds stream range) neither.
    #[test]
    fn transaction_is_atomic(
        ops in prop_vec(
            prop_oneof![
                ((-(1000i64)..=1000), (0..128usize), prop_vec(any::<u8>(), 1..=16))
                    .prop_map(|(d, o, b)| (d, o, b, false)),
                (prop_vec(any::<u8>(), 1..=16), (0..16usize))
                    .prop_map(|(b, extra)| (0i64, 10_000 + extra, b, true)),
            ],
            16..=64,
        ),
    ) {
        let pace = SharedPace::new(Config::new(256 * 1024).with_page_size(512)).unwrap();
        let counter = pace.insert(0i64).unwrap();
        let sid = pace.create_stream().unwrap();
        let mut model_bytes: Vec<u8> = (0..64u8).collect();
        pace.stream_append(sid, &model_bytes).unwrap();
        let mut model_value: i64 = 0;

        for (delta, off, data, expect_fail) in &ops {
            let at = if *expect_fail {
                *off
            } else {
                off % (model_bytes.len() - data.len() + 1)
            };
            let r = pace.tx_delta_and_stream_overwrite(counter, *delta, sid, at, data);
            if *expect_fail {
                prop_assert!(r.is_err(), "expected failure, got {r:?}");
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
        }
    }

    /// Compaction: values and handles survive relocation, and a
    /// second immediate compaction moves nothing (stability).
    #[test]
    fn compaction_preserves_values_and_stabilizes(
        sizes in prop_vec(16..=512usize, 1..=12),
        destroy_mask in prop_vec(any::<bool>(), 1..=12),
        extra in prop_vec(16..=256usize, 0..=6),
    ) {
        let pace = LocalPace::new(Config::new(256 * 1024).with_page_size(512)).unwrap();
        let mut model: CompactionModel = Vec::new();
        for (i, size) in sizes.iter().enumerate() {
            let data = vec![(i + 1) as u8; *size];
            model.push(Some((pace.insert_movable(data.clone()).unwrap(), data)));
        }
        for (i, entry) in model.iter_mut().enumerate() {
            if destroy_mask.get(i).copied().unwrap_or(false) {
                let (h, _) = entry.take().unwrap();
                pace.destroy(h).unwrap();
            }
        }
        let _ = pace.compact().unwrap();
        for entry in model.iter().flatten() {
            let got = pace.with_read(entry.0, |v| v.clone()).unwrap();
            prop_assert_eq!(&got, &entry.1);
        }
        let again = pace.compact().unwrap();
        prop_assert_eq!(again.moved_objects, 0);

        for size in &extra {
            let data = vec![0xABu8; *size];
            let h = pace.insert_movable(data.clone()).unwrap();
            model.push(Some((h, data)));
        }
        let _ = pace.compact().unwrap();
        for entry in model.iter().flatten() {
            let got = pace.with_read(entry.0, |v| v.clone()).unwrap();
            prop_assert_eq!(&got, &entry.1);
        }
        let again = pace.compact().unwrap();
        prop_assert_eq!(again.moved_objects, 0);
        assert_conservation_limit(&pace, 256 * 1024);
        pace.try_close().unwrap();
    }
}
