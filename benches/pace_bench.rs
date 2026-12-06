//! Bounded reproducible comparative benchmarks.
//!
//! Run without sanitizers via `cargo bench --locked --offline`.

use std::time::Instant;

use pace::{Config, LocalPace, SharedPace};

fn percentile(sorted: &[u64], num: usize, den: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = (sorted.len() - 1) * num / den;
    sorted[idx]
}

fn bench_local_vs_shared_uncontended() {
    const N: usize = 5_000;
    let local = LocalPace::new(Config::new(512 * 1024)).unwrap();
    let lh = local.insert(0u64).unwrap();
    let mut local_lat = Vec::with_capacity(N);
    let t0 = Instant::now();
    for _ in 0..N {
        let s = Instant::now();
        local
            .with_write_unpin(lh, |v| *v = v.wrapping_add(1))
            .unwrap();
        local_lat.push(s.elapsed().as_nanos() as u64);
    }
    let local_total = t0.elapsed();
    let local_sum = local.with_read(lh, |v| *v).unwrap();
    let local_peak = local.peak();
    local.try_close().unwrap();

    local_lat.sort_unstable();

    let shared = SharedPace::new(Config::new(512 * 1024)).unwrap();
    let sh = shared.insert(0u64).unwrap();
    let mut shared_lat = Vec::with_capacity(N);
    let t1 = Instant::now();
    for _ in 0..N {
        let s = Instant::now();
        shared
            .with_write_unpin(sh, |v| *v = v.wrapping_add(1))
            .unwrap();
        shared_lat.push(s.elapsed().as_nanos() as u64);
    }
    let shared_total = t1.elapsed();
    let shared_sum = shared.with_read(sh, |v| *v).unwrap();
    let shared_peak = shared.peak();
    shared.try_close().unwrap();
    shared_lat.sort_unstable();

    assert_eq!(local_sum, N as u64);
    assert_eq!(shared_sum, N as u64);
    println!(
        "[uncontended single-thread N={N}] Local: {:.0} ns total (p50={}ns p95={}ns peak={}B) | Shared: {:.0} ns total (p50={}ns p95={}ns peak={}B)",
        local_total.as_nanos(),
        percentile(&local_lat, 50, 100),
        percentile(&local_lat, 95, 100),
        local_peak,
        shared_total.as_nanos(),
        percentile(&shared_lat, 50, 100),
        percentile(&shared_lat, 95, 100),
        shared_peak,
    );
}

fn bench_parallel_disjoint_vs_contended() {
    const PER_THREAD: usize = 2_000;
    const SAMPLES: usize = 9;
    for contended in [false, true] {
        for threads in [2usize, 4] {
            let mut samples = [0; SAMPLES];
            let mut peak = 0;
            let checksum = (threads * PER_THREAD + threads * (threads - 1) / 2) as u64;
            for sample in &mut samples {
                let shared = SharedPace::new(Config::new(1024 * 1024)).unwrap();
                let handles: Vec<_> = (0..threads)
                    .map(|i| shared.insert(i as u64).unwrap())
                    .collect();

                let t0 = Instant::now();
                std::thread::scope(|s| {
                    for &h in &handles {
                        let p = &shared;
                        let h = if contended { handles[0] } else { h };
                        s.spawn(move || {
                            for _ in 0..PER_THREAD {
                                p.with_write_unpin(h, |v| *v = v.wrapping_add(1)).unwrap();
                            }
                        });
                    }
                });
                *sample = t0.elapsed().as_nanos() as u64;
                let observed: u64 = handles
                    .iter()
                    .map(|&h| shared.with_read(h, |v| *v).unwrap())
                    .sum();
                assert_eq!(observed, checksum);
                peak = peak.max(shared.peak());
                shared.try_close().unwrap();
            }
            samples.sort_unstable();
            let elapsed = samples.iter().sum::<u64>() as f64 * 1e-9;
            let throughput = (SAMPLES * threads * PER_THREAD) as f64 / elapsed;
            let mode = if contended { "contended" } else { "disjoint" };
            println!(
                "[shared {mode} threads={threads} n={SAMPLES}] throughput={throughput:.0}/s p50={}ns p95={}ns peak={peak}B checksum={checksum}",
                percentile(&samples, 50, 100),
                percentile(&samples, 95, 100)
            );
        }
    }
}

fn bench_warm_vs_cold_retention() {
    const CYCLES: usize = 300;
    const SAMPLES: usize = 9;
    for warm_pages in [0, 2] {
        let mut samples = [0; SAMPLES];
        let mut peak = 0;
        for sample in &mut samples {
            let p = SharedPace::new(
                Config::new(128 * 1024)
                    .with_page_size(512)
                    .with_warm_pages(warm_pages),
            )
            .unwrap();
            let t0 = Instant::now();
            let mut checksum = 0;
            for i in 0..CYCLES {
                let h = p.insert([i; 32]).unwrap();
                checksum += p.with_read(h, |values| values[31]).unwrap();
                p.destroy(h).unwrap();
            }
            *sample = t0.elapsed().as_nanos() as u64;
            assert_eq!(checksum, CYCLES * (CYCLES - 1) / 2);
            peak = peak.max(p.peak());
            p.try_close().unwrap();
        }
        samples.sort_unstable();
        let seconds = samples.iter().sum::<u64>() as f64 * 1e-9;
        println!(
            "[warm pages={warm_pages} cycles={CYCLES} n={SAMPLES}] throughput={:.0}/s p50={}ns p95={}ns peak={peak}B",
            (SAMPLES * CYCLES) as f64 / seconds,
            percentile(&samples, 50, 100),
            percentile(&samples, 95, 100),
        );
    }
}

fn bench_direct_vs_hybrid_credits() {
    const LIMIT: usize = 256 * 1024;
    const SAMPLES: usize = 9;
    const OPS: usize = 300;
    for hybrid in [false, true] {
        let mut samples = [0; SAMPLES];
        let mut peak = 0;
        for sample in &mut samples {
            let pace = SharedPace::new(Config::new(LIMIT)).unwrap();
            if hybrid {
                assert_eq!(pace.preallocate_credit(0, LIMIT / 2), LIMIT / 2);
            }
            let start = Instant::now();
            let mut checksum = 0;
            for i in 0..OPS {
                let item = pace.insert([i; 16]).unwrap();
                checksum += pace.with_read(item, |value| value[0]).unwrap();
                pace.destroy(item).unwrap();
            }
            *sample = start.elapsed().as_nanos() as u64;
            assert_eq!(checksum, OPS * (OPS - 1) / 2);
            assert_eq!((pace.charged(), pace.outstanding()), (0, 0));
            peak = peak.max(pace.peak());
            pace.try_close().unwrap();
        }
        samples.sort_unstable();
        let seconds = samples.iter().sum::<u64>() as f64 * 1e-9;
        println!(
            "[credit hybrid={hybrid} n={SAMPLES}] throughput={:.0}/s p50={}ns p95={}ns peak={peak}B",
            (SAMPLES * OPS) as f64 / seconds,
            percentile(&samples, 50, 100),
            percentile(&samples, 95, 100)
        );
    }
}

fn bench_stream_and_graph() {
    let p = std::sync::Arc::new(SharedPace::new(Config::new(512 * 1024)).unwrap());
    let sid = p.create_stream().unwrap();
    p.stream_append(sid, &[1u8; 1024]).unwrap();
    let t0 = Instant::now();
    std::thread::scope(|s| {
        let pr = &p;
        s.spawn(move || {
            for _ in 0..200 {
                pr.stream_overwrite(sid, 0, &[2u8; 64]).unwrap();
            }
        });
        s.spawn(move || {
            for _ in 0..200 {
                pr.stream_overwrite(sid, 512, &[3u8; 64]).unwrap();
            }
        });
    });
    let stream_t = t0.elapsed();

    let mut nodes = Vec::new();
    for i in 0..32usize {
        nodes.push(p.insert(i).unwrap());
    }
    for i in 0..31usize {
        p.add_dependency(nodes[i], nodes[i + 1]).unwrap();
    }
    let erased: Vec<_> = nodes.iter().map(|h| h.any()).collect();
    let t1 = Instant::now();
    let destroyed = p.group_destroy_parallel(&erased, 2).unwrap();
    let graph_t = t1.elapsed();
    assert_eq!(destroyed, 32);
    drop(p);

    println!(
        "[stream 2-thread disjoint overwrite 400 ops]: {stream_t:?} | [graph 32-chain parallel group_destroy]: {graph_t:?}"
    );
}

fn bench_batch_comparison() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    struct Item(u64, Arc<AtomicU64>);
    impl Drop for Item {
        fn drop(&mut self) {
            self.1.fetch_add(self.0, Ordering::Relaxed);
        }
    }
    const SAMPLES: usize = 31;
    let config = Config::new(512 * 1024).with_workers(4).with_page_size(4096);
    for workload in ["compact", "chain", "forest", "branching"] {
        for mode in ["serial", "parallel-cold", "parallel-warm"] {
            let mut latency = [0; SAMPLES];
            let mut peak = 0;
            let mut units = 0;
            for sample in &mut latency {
                let pace = Arc::new(SharedPace::new(config).unwrap());
                if mode == "parallel-warm" {
                    let h = pace.insert(()).unwrap();
                    pace.group_destroy_parallel(&[h.any()], 4).unwrap();
                }
                let now;
                if workload == "compact" {
                    let handles: [_; 16] =
                        std::array::from_fn(|i| pace.insert_movable([i as u8; 512]).unwrap());
                    for &item in &handles[..7] {
                        pace.destroy(item).unwrap();
                    }
                    let anchors = (
                        pace.read(handles[7]).unwrap(),
                        pace.read(handles[15]).unwrap(),
                    );
                    now = Instant::now();
                    let report = if mode == "serial" {
                        pace.compact()
                    } else {
                        pace.compact_parallel(4)
                    }
                    .unwrap();
                    *sample = now.elapsed().as_nanos() as u64;
                    assert_eq!(report.moved_objects, 7);
                    drop(anchors);
                    for (i, &item) in handles.iter().enumerate().skip(7) {
                        assert_eq!(*pace.read(item).unwrap(), [i as u8; 512]);
                    }
                    units += report.moved_objects;
                } else {
                    let checksum = Arc::new(AtomicU64::new(0));
                    let handles: [_; 32] = std::array::from_fn(|i| {
                        pace.insert(Item(i as u64 + 1, Arc::clone(&checksum)))
                            .unwrap()
                    });
                    for i in 1..handles.len() {
                        let parent = match workload {
                            "chain" => i - 1,
                            "branching" => (i - 1) / 2,
                            _ => continue,
                        };
                        pace.add_dependency(handles[i], handles[parent]).unwrap();
                    }
                    let items = handles.map(|h| h.any());
                    now = Instant::now();
                    let count = if mode == "serial" {
                        pace.group_destroy(&items)
                    } else {
                        pace.group_destroy_parallel(&items, 4)
                    }
                    .unwrap();
                    *sample = now.elapsed().as_nanos() as u64;
                    assert_eq!(count, 32);
                    assert_eq!(checksum.load(Ordering::Relaxed), 528);
                    units += count;
                }
                peak = peak.max(pace.peak());
            }
            latency.sort_unstable();
            let seconds = latency.iter().sum::<u64>() as f64 * 1e-9;
            println!(
                "[{workload} {mode} n={SAMPLES}] units={units} throughput={:.0}/s p50={}ns p95={}ns peak={peak}B",
                units as f64 / seconds,
                percentile(&latency, 50, 100),
                percentile(&latency, 95, 100)
            );
        }
    }
}

fn main() {
    bench_local_vs_shared_uncontended();
    bench_parallel_disjoint_vs_contended();
    bench_warm_vs_cold_retention();
    bench_direct_vs_hybrid_credits();
    bench_stream_and_graph();
    bench_batch_comparison();
}
