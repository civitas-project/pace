# PACE — Deep static audit: redundancy, correctness and advanced optimization

**Tanggal audit:** 8 Desember 2026 (WIB)  
**Repositori:** https://github.com/civitas-project/pace  
**Snapshot:** [`35fc96892d6fda7b877384cabca5fcf7a939f87e`](https://github.com/civitas-project/pace/tree/35fc96892d6fda7b877384cabca5fcf7a939f87e), branch `main`  
**Versi manifest:** `0.1.0-alpha.1`, Rust 1.100.1, edition 2024  
**Jenis audit:** read-only; static source inspection, cross-reference scan, targeted manual review, review terhadap evidence dan CI. Tidak ada perubahan repository.  
**Status:** PARTIAL QUALIFICATION — temuan statis dan hipotesis untuk direproduksi, bukan sertifikasi soundness atau penutupan seluruh defect.

## 0. Ringkasan eksekutif

PACE telah memiliki arsitektur yang jauh lebih matang daripada allocator konvensional: hard-budget ledger, slot table generasional, typed leases, canonical multi-effect coordination, staged allocation, targeted handover, dan recovery melalui quarantine. Tidak tepat menghapus mekanisme tersebut hanya karena tampak kompleks.

Namun, ada beberapa masalah yang penting ditangani sebelum menambah mekanisme baru:

1. **Dead-code detection dinonaktifkan di seluruh crate.** `lib.rs` memiliki `#![allow(dead_code)]` dan `#[allow(dead_code)]` khusus `mod request`; atribut kedua tidak memiliki efek tambahan.
2. **Registry alternatif tidak digunakan produksi.** `src/request.rs` berisi 539 baris, termasuk test, dengan `RequestRegistry`/`EffectRegistry` terpisah dari `CoordEngine`. Ada prototipe serupa di modul lain.
3. **Bug diagnostik yang dapat dibuktikan secara statis:** `RootDiagnostics::live_requests` berisi boolean yang dikonversi ke `usize` (0/1), bukan jumlah request.
4. **Kandidat deadlock lintas efek:** nested stream atau object operation dapat menunggu request pendahulu yang justru membutuhkan lease yang dipegang thread pemanggil. Pemeriksaan reentrancy saat ini tampak terbatas pada target langsung, batch yang sudah dipegang, atau overflow tracker. Wajib dibuat reproducer deterministik sebelum menetapkan defect sebagai confirmed-runtime.
5. **Kontrak non-blocking terlalu kuat:** `try_read`/`try_write` tetap menggunakan blocking metadata locks; `close_poll` menjalankan destructor pengguna secara sinkron. Perlu menetapkan kontrak yang benar, bukan langsung mengganti semua lock.
6. **Compaction tidak memiliki objective global yang monoton:** bisa melewatkan lower-offset fit atau memindahkan object bolak-balik antar page. Kandidat paling penting untuk mengurangi kerja tanpa manfaat setelah correctness ditutup.
7. **Overhead yang dapat dihilangkan tanpa mengubah protokol:** fault-injection mutex/counter pada backend produksi, hashing thread ID berulang, dan state stream tanpa konsumen.
8. **Optimasi struktural berikutnya harus evidence-driven:** fixed target buckets, global coordination/directory locks, ledger, wake-all workers, stream offset index, compaction policy, dan request metadata footprint.

**Keputusan audit:** jangan melakukan rewrite besar, mengganti seluruh mutex dengan atomics, atau mengganti memory ordering sebelum temuan correctness, kontrak dan regressions ditutup. Tidak ada P0 (UB/memory corruption) yang terbukti dalam audit statis ini; ini bukan bukti bahwa P0 tidak ada.

## 1. Evidence, cakupan dan batasan

### 1.1 Evidence yang benar-benar diakses

- GitHub connector: metadata repository, branch `main`, recursive Git tree pada commit di atas (`truncated: false`), seluruh 19 file `src/*.rs` (27.080 baris menurut pemisahan newline pada hasil fetch), source manifest, CI, toolchain, README dan dokumentasi relevan.
- Cross-reference lexical: `RequestRegistry`, `EffectRegistry`, `mapping_version`, `active_ranges`, beberapa kandidat fungsi dengan satu kemunculan nama, `GenerationIssuer`, `Registry`, `Transaction`, fault-injection hooks, target effects, status/scan flags.
- Manual review terarah: admission, fast/slow acquisition, wait tickets, request registration, claim, certificate, predecessor scanning, release, worker enqueue/park/close, stream mapping, memory/page allocation, graph accounting, conversion, dan compaction.
- [GitHub Actions run 47618521386](https://github.com/civitas-project/pace/actions/runs/47618521386), dikembalikan oleh endpoint workflow runs untuk snapshot ini (event push): `success`. Jobs `fmt-clippy-check`, `test-debug`, `test-release`, `docs` sukses; `miri` skipped. Ini adalah hasil CI yang dilaporkan GitHub, bukan pengujian baru oleh auditor.
- [Engineering status](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/docs/engineering/status.md#L1-L44) melaporkan baseline M8 337 passed / 0 failed / 12 ignored pada debug dan release. Fingerprint internal tersebut bukan Git commit SHA di atas; tidak dianggap verifikasi independen snapshot ini.
- [Optimization map](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/docs/engineering/optimization-map.md#L5-L18) menyediakan beberapa benchmark pembanding. Angka tersebut adalah hasil yang tercatat di repository; belum direplikasi.

### 1.2 Yang belum dilakukan

Percobaan `git clone --depth 1 https://github.com/civitas-project/pace.git` di environment eksekusi gagal karena DNS (`Could not resolve host: github.com`). GitHub connector berhasil mengambil source, tetapi snapshot tidak tersedia sebagai checkout lokal yang dapat dikompilasi. Oleh karena itu, tidak ada eksekusi Cargo, Clippy setelah lint suppression dicabut, Miri, sanitizer, stress test, mutation testing, profiler, atau benchmark baru. Tidak semua test, example, atau blueprint dibaca line-by-line; inspeksi manual source berfokus pada area berisiko, sedangkan scan lexical mencakup semua `src/*.rs`.

Kata “semua” pada audit harus dipahami sebagai tujuan coverage, bukan jaminan exhaustiveness. Tidak mungkin membuktikan ketiadaan seluruh bug concurrency dengan static inspection terarah. Jangan menggunakan laporan ini untuk menyatakan allocator formally verified atau otomatis publish-ready.

### 1.3 Klasifikasi

- **CONFIRMED-STATIC**: source memperlihatkan fakta/ketidaksesuaian secara langsung; pengujian runtime tetap diperlukan untuk validasi patch.
- **CANDIDATE**: mekanisme dan failure scenario mempunyai dasar source, tetapi reproducer belum dijalankan atau kontrak perlu dipastikan.
- **OPTIMIZATION**: peluang untuk diukur; tidak dijanjikan lebih cepat.
- **DESIGN/CONTRACT**: trade-off atau dokumentasi yang perlu diselaraskan, bukan otomatis memory-safety bug.
- P0 = UB/corruption/unsafe aliasing terkonfirmasi; P1 = correctness/liveness/hard-budget contract penting; P2 = observability, semantic mismatch, latency/scalability; P3 = hygiene/maintenance. Prioritas kandidat bersifat provisional.

ID laporan ini (`R`, `B`, `O`, `Q`) adalah namespace audit baru, bukan ID B01–B23 dari corrective ledger M8.

## 2. Redundansi dan dead code

| ID | Prioritas | Status | Lokasi | Temuan |
|---|---|---|---|---|
| R01 | P2 | CONFIRMED-STATIC | [lib.rs:1–4, 101–118](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/lib.rs#L1-L118) | Crate-wide allow membuat module-level allow redundant dan menyembunyikan dead-code warnings. |
| R02 | P2 | CONFIRMED-STATIC | [request.rs:240–539](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/request.rs#L240-L539) | Registry alternatif hanya ditemukan dalam modulnya sendiri; tidak ada caller dari modul produksi lain. |
| R03 | P3 | CONFIRMED-STATIC | [object.rs:941–971](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/object.rs#L941-L971) | `acquire_read_shared` dan `acquire_write_shared` tidak memiliki pemanggil bernama dalam scan source. |
| R04 | P3 | CONFIRMED-STATIC | [coordination.rs:1009–1035](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L1009-L1035), [backend.rs:432–438](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/backend.rs#L432-L438), [dependency.rs:71–74](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/dependency.rs#L71-L74) | `object_effect_slots`, `RawOwned::take_and_free`, `node_count` tidak ditemukan dipanggil. |
| R05 | P2 | CONFIRMED-STATIC | [stream.rs:115–120, 199–228](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/stream.rs#L115-L228) | `mapping_version` ditulis pada create dan empat operasi struktural; hanya dibaca accessor yang tidak ditemukan caller-nya. |
| R06 | P2 | CONFIRMED-STATIC | [stream.rs:168–180](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/stream.rs#L168-L180), [stream.rs:824–835](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/stream.rs#L824-L835) | `active_ranges` diinisialisasi 0 dan tidak pernah dimutasi; dua guard yang membaca field ini selalu false. |
| R07 | P3 | CANDIDATE | [resource.rs:22–99](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/resource.rs#L22-L99), [resource.rs:588–645](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/resource.rs#L588-L645), [identity.rs:109–135](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/identity.rs#L109-L135) | `Registry`, typestate `Transaction`, dan `GenerationIssuer` tampak test/prototype-only. |
| R08 | P2 | CANDIDATE | [coordination.rs:283–284](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L283-L284), [coordination.rs:514–515](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L514-L515), [coordination.rs:2743–2802](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L2743-L2802) | `dirty_scan` dan `dep_priority` masih ditulis pada jalur produksi tetapi konsumen yang ditemukan berasal dari test/reference scan. |
| R09 | P3 | CANDIDATE | [coordination.rs:145–177](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L145-L177) | `EffectTarget::Page` dan `GraphNode` tidak ditemukan dibentuk pada jalur produksi; `RootGate` digunakan sebagai buffer placeholder pada batch dan di test. |
| R10 | P2 | CONFIRMED-STATIC | [backend.rs:36–65](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/backend.rs#L36-L65), [backend.rs:109–120](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/backend.rs#L109-L120) | Fault injection untuk test tetap ada di setiap alokasi produksi. |

### R01–R04 — Hapus penyembunyian, bukan langsung menghapus code

```rust
// Current
#![allow(dead_code)]
// ...
#[allow(dead_code)]
mod request;
```

`#![allow(dead_code)]` berlaku ke seluruh crate. Menghapus hanya atribut kedua tidak memperbaiki sistem deteksi. Lepaskan keduanya pada branch audit; gunakan `-D dead-code` untuk **library production** dan seluruh target. Hasil compiler adalah authority utama; scan nama fungsi dapat melewatkan macro expansion, method resolution dan konfigurasi target.

`request.rs` memiliki `RequestId` lokal berbeda dari `coordination::RequestId`, registry linked segments dengan empat slot per segmen, dan effect list terpisah. Public `RequestId` dire-export dari `coordination`, bukan `request`. Tidak ada referensi luar modul terhadap `EffectRegistry` atau `RequestRegistry` pada 19 file source. Test yang hanya menguji prototype tidak membuktikan production registry.

Tindakan: migrasikan hanya invariant test yang unik dan masih relevan ke production `CoordEngine`; jika prototype sengaja dipertahankan sebagai reference model, beri nama dan `#[cfg(test)]` eksplisit, serta differential tests. Jika tidak, hapus modul dan deklarasinya. Hindari menghapus seluruh `request.rs` sebelum inventory test. Jangan mengklaim 539 baris = penghematan ukuran binary; compiler/linker mungkin sudah membuang code yang tidak terpakai.

Untuk R03/R04, pastikan lint bersih, tidak ada macro/reference lain, kemudian hapus helper yang tidak terpakai. `acquire_*_shared` adalah duplikasi slow acquisition yang berbeda dari production fast path + provisional permission path; menghapusnya lebih aman daripada menggabungkan jalur secara paksa.

### R05–R06 — Stream descriptor state tanpa pemilik invariant

`mapping_version` ditulis dengan `wrapping_add(1)` pada [append](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/stream.rs#L460-L469), [insert](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/stream.rs#L629-L632), [remove](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/stream.rs#L713-L719), [resize](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/stream.rs#L818-L821). Tidak ada caller accessor `mapping_version` pada seluruh `src`. Ini adalah kandidat penghapusan field dan keempat update; jika versi hendak digunakan untuk proof di masa depan, tentukan non-wrapping/fail-closed semantics terlebih dahulu.

`active_ranges` memiliki seluruh referensi berikut: deklarasi, init 0, pembacaan `has_active_streams`, pemeriksaan `close_stream`. Tidak ada increment/decrement. Jangan sekadar menambah counter yang salah: production stream accesses sinkron melalui `directory.read()` + coordinator range effects; structural mutation menggunakan `directory.write()`. Buktikan bahwa lock+request status sepenuhnya melindungi mapping di local/shared/tx/close/conversion, kemudian hapus field dan guard atau implementasikan protokol active-range yang nyata jika diperlukan.

Keduanya bertipe 8 byte pada qualified x86_64 target (`u64`/`usize`); pengurangan logical field payload 16 byte/descriptor. Penghematan charged actual harus diukur dengan `size_of::<StreamDescriptor>()` dan `stats`, bukan diasumsikan, karena alignment/layout.

### R07–R09 — Artefak milestone awal/reference

Cross-reference menunjukkan `resource::Registry` hanya digunakan di resource module dan tests; `Transaction<Prepared/Granted/...>` muncul pada definisi dan test; `GenerationIssuer` hanya pada identity module/test. Jangan menghapus `Ledger`, `Reservation`, `Charge`, `ExtentIdIssuer`, `RawOwned`, `StagedRawOwned`, atau `SlotTable` sebagai konsekuensi otomatis; semuanya merupakan infrastruktur invariant yang berbeda. Gate `Page`/`Owned`/`SharedOwned` atau helper lain hanya setelah call graph/lint membuktikan kegunaan produksinya.

`dirty_scan` ditulis pada registration/cancellation/dependency update ([coordination.rs:875–890](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L875-L890), [2236–2238](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L2236-L2238), [3230–3234](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L3230-L3234)); konsumennya perlu dipetakan terhadap test-only full scan. `dep_priority` serupa. Jika hanya diperlukan reference scan, gate field dan assignment pada `cfg(test)` atau pisahkan model test. Jangan menghapus production handover dirty/claim state yang benar-benar aktif.

`Page`/`GraphNode` target variants mungkin placeholder blueprint. Jika belum ada kebutuhan, gate pada test atau dokumentasikan extension secara eksplisit; jangan menghapus `RootGate` sebelum membedakan placeholder buffer dari real effects. `EffectAccess` dan matching target masih bagian safety protocol.

### R10 — Fault injection bukan bagian hot path production

`FallibleBackend::alloc` selalu mengunci `calls`, menambah counter, lalu mengunci `schedule` untuk membandingkan `FailNth`. `set_schedule` dipakai oleh test regression dan test-only PageRoot fault hooks. Gate `FailSchedule`, field `calls`, `schedule`, setter, dan check dengan `#[cfg(test)]` jika tidak ada release feature/consumer yang membutuhkan injection. Normal backend failure dari `alloc::alloc` harus tetap diproses.

Ini menghilangkan dua mutex acquisition pada setiap backend allocation attempt di release build (bukan klaim 2x speedup), serta mencegah overflow counter test masuk production. Ukur `size_of::<FallibleBackend>()`, root bootstrap, throughput, CPU, dan latency sebelum/sesudah.

## 3. Correctness, concurrency dan contract defects

| ID | Prioritas | Status | Ringkasan |
|---|---|---|---|
| B01 | P2 | CONFIRMED-STATIC | `live_requests` sebenarnya 0/1. |
| B02 | P1 | CANDIDATE — tinggi | Transitive self-blocking melalui multi-effect predecessor, termasuk stream. |
| B03 | P1/P2 | CONFIRMED-STATIC contract mismatch | `close_poll` dapat menunggu lock/destructor pengguna. |
| B04 | P2 | CONFIRMED-STATIC contract mismatch | `try_*`/`poll_request` menggunakan blocking metadata locks. |
| B05 | P2 | CONFIRMED-STATIC heuristic mismatch | `lowest_fit_offset` sebenarnya best fit by size; compaction dapat melewatkan lower fit. |
| B06 | P2 | CANDIDATE | Compaction lintas page dapat churn dan batch berulang dapat melewatkan late slots. |
| B07 | P2 | CONFIRMED-STATIC contract mismatch | Dokumentasi conversion dan `active_ranges`/live stream tidak konsisten. |
| B08 | P1/P2 | CANDIDATE | Exceptional stabilization melampaui caller work budget. |
| B09 | P2 | CANDIDATE | Error/unwind setelah registration: cleanup ownership perlu ditutup per exit path. |
| B10 | P2 | CANDIDATE | Unwind destructor captured closure pada failed enqueue belum diisolasi seperti shutdown. |
| B11 | P2 | CANDIDATE | Credit path TOCTOU / false shortage dan concurrent drain semantics. |
| B12 | P3 | CONFIRMED-STATIC / CANDIDATE | Counter/test instrumentation overflow atau saturation masking invariant. |
| B13 | P2 | CONFIRMED-STATIC contract mismatch | `try_read` docs menyatakan already-held slot selalu Conflict, padahal compatible fast read sukses. |
| B14 | P2 | CANDIDATE | Transaction unwind: drop order manual bergantung pada non-panicking internal execution. |

### B01 — Diagnostics menghasilkan jumlah request salah

**Evidence:** [RootDiagnostics](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/object.rs#L244-L270), [SharedPace::diagnostics](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L1074-L1097), [CoordEngine::has_live_requests](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L2521-L2529).

```rust
// shared.rs
let coord_live = self.coord().lock()
    .map_or(0, |c| usize::from(c.has_live_requests()));
// ... live_requests: coord_live
```

`has_live_requests()` mengembalikan bool. Dengan 2 atau 200 pending/granted/accepted requests, `live_requests` tetap 1. Field didefinisikan sebagai “Number of live coordination requests”. Selain itu, poisoned coord lock dilaporkan sebagai 0 (tidak diketahui disamakan dengan tidak ada).

**RED test:** root berkapasitas cukup, insert dua objek, `submit_read` untuk keduanya; assert `diagnostics().live_requests == 2`, cancel/retire satu lalu assert 1, selesaikan sisanya lalu assert 0. Tambah accepted dan terminal-but-not-retired. Gunakan definisi live = non-terminal, sebagaimana predicate saat ini.

**Fix:** implementasikan `live_request_count()` dengan count aktual sebagai baseline. Gunakan read guard bila konsistensi yang dikehendaki memungkinkan; saat ini `.lock()` adalah write guard. Jika profiling menunjukkan scan O(n) mahal, tambahkan count invariant pada registration dan setiap terminal transition tepat sekali, diuji terhadap reference count. Jangan memakai approximate count tanpa mengubah kontrak. Pisahkan unknown/poisoned diagnostics dari zero jika API mengizinkan.

### B02 — Transitive self-blocking yang belum tertutup oleh direct target checks

**Evidence:** [reentrancy tracker](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/reentrancy.rs#L66-L115), [blocking single](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L1470-L1500), [batch prechecks](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L1720-L1757), [stream read](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L2918-L2985), [transaction](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L3180-L3237), [grant predecessor walk](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L1728-L1769), [blocker subscription](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L1164-L1215), [current_thread_batch_holds](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L2550-L2568). [Recovery contract](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/docs/recovery.md#L12-L23) dan [B08 historic closure](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/docs/engineering/corrective-ledger.md#L14-L14).

Contoh schedule yang perlu direproduksi:

```text
Thread A                            Thread B
--------                            --------
write(object X) -> lease A
                                    tx_delta_and_stream_overwrite(X, S)
                                    registered; waits on X permission
stream_read(S, overlapping range)
 -> pending behind B on stream S
 -> waits on B
                                    B still waits on A's lease X
A tidak dapat drop X karena stream_read belum return.
```

Tidak diperlukan Thread B untuk memegang user lease kedua; ia hanya memegang canonical pending request. Ini berbeda dari kasus sederhana AB–BA dengan dua external user locks. Direct `has_self_conflict` untuk X tidak dipanggil oleh `stream_read`; overflow false untuk satu lease. Predecessor scan mendeteksi konflik pada S, tetapi subscription tidak terlihat memeriksa apakah blocker membutuhkan resource yang dipegang thread pemanggil. Varian kedua: A memegang X; B mendaftarkan `borrow_many(write X, write Y)`; A melakukan blocking `read(Y)`. Reentrancy direct terhadap Y tidak menemukan lease X.

**Status:** high-priority candidate, bukan klaim reproducer sukses. M8 sudah memiliki regression reentrancy untuk target langsung dan multi-effect batch yang melibatkan held slot; schedule indirect ini harus diuji secara khusus. Konfirmasi apakah blueprint memang mengecualikan semua cross-thread waits-for cycles, termasuk predecessor engine-mediated ini. Public docs saat ini menjanjikan penolakan self-blocking stream yang lebih luas.

**Reproducer deterministik:** tambah unit hook setelah registration atau gunakan observable internal request state untuk memastikan B Pending sebelum nested operation A. Jangan mengandalkan `sleep` saja. Jalankan subprocess/watchdog timeout agar RED tidak menggantung CI. Assert A memperoleh `Error::Conflict`, A drop lease, B menyelesaikan request, ledger kembali baseline, writer barriers bersih, tidak ada pending request bocor. Test kedua arah dan 2-hop predecessor chain; uji compatible nested read masih lolos.

**Fix options:** (1) konservatif: jika operasi nested akan memasuki blocking slow path dengan held lease, tolak bila independence tidak dapat dibuktikan; fast independent acquisitions tetap diizinkan. (2) lebih presisi: blocker proof mengikuti actual conflicting predecessor/dependency/physical footprint dan cek thread-local held slots; bounded traversal, fail-closed saat proof budget habis, tidak mengambil lock out of order. Jangan memperkenalkan global waits-for graph sebelum kebutuhan dan biayanya terbukti. Jika kebijakan contract memang mengecualikan schedule ini, dokumentasikan secara konkret dan berikan nonblocking alternatif.

### B03 — Close progress report tidak benar-benar non-blocking

[API](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L2625-L2645), [close_internal](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L2647-L2803), [recovery guide](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/docs/recovery.md#L37-L49).

`close_progress` CAS memang membuat caller kedua fail fast. Tetapi caller pertama mengambil `directory.write()` dan `coord.lock()` secara blocking, lalu menjalankan `drop_object_outside_lock` secara sinkron pada thread pemanggil. Destructor pengguna boleh tidur, menunggu channel, atau tidak pernah kembali. `try_close` juga memanggil worker shutdown dan join bila relevan. Dengan demikian “non-blocking progress report” tidak dapat diartikan bounded wall-clock.

**RED:** object `Drop` mengirim sinyal entered lalu menunggu channel release. Jalankan close_poll di thread lain; buktikan belum return selama destructor tertahan, concurrent close_poll kedua tetap `IncompleteClose`. Test terpisah untuk lock held. Jangan membuat test deadlock permanen.

**Resolusi:** tentukan apakah API hanya tidak menunggu *retained obligations* atau benar-benar nonblocking. Pilihan A: dokumentasikan bahwa caller pertama dapat menjalankan destructor dan menunggu metadata locks, sedangkan close kedua fail fast. Pilihan B: state machine step-based close; destructor scheduling menggunakan worker/owner authority, budget kerja, tanpa duplikasi/drop replay dan tanpa memaksa thread-spawn pada root yang tidak membutuhkan worker. Pilihan B perubahan kontrak/arsitektur besar dan tidak boleh dilakukan otomatis.

### B04 — `try_*` dan polling: nonblocking semantic versus metadata lock

[try_read/write](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L1294-L1407), [try_fast_single](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L1410-L1445), [slow try](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L1601-L1658), [poll_request](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L2060-L2089), [concurrency guide](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/docs/concurrency.md#L28-L39).

`try_fast_single` memakai `RwLock::read()`. Slow try memperoleh `coord.lock()` (= `write()`), dan per-request state mutex dapat memblokir. `poll_request` memperoleh blocking read guards. CAS loops juga tidak menjamin wait-free completion. “Never waits” berlaku untuk tidak menunggu permission queue, bukan tidak pernah menunggu metadata lock.

Jika API benar-benar harus nonblocking, uji dengan unit hook yang menahan directory/registry lock dan assert try path segera kembali `Conflict`; gunakan `try_read`/`try_write` lock API, tangani poison berbeda dari `WouldBlock`, dan rancang cleanup registration yang tidak membutuhkan blocking reacquire atau membocorkan writer tag. Jangan hanya mengganti `lock()` menjadi `try_lock()` di tengah protokol. Alternatif aman: perjelas dokumentasi dan latency guarantee. `batch_isolated_deltas_i64` serta `try_accept_*` perlu kontrak konsisten.

### B05 — Lower-offset fit tidak benar-benar dicari

[PageCore::lowest_fit_offset](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/page.rs#L385-L393), [best_fit](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/page.rs#L665-L690), [relocation target](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/memory.rs#L686-L751).

Nama `lowest_fit_offset` menyiratkan alamat terendah yang dapat menampung object. Implementasi memakai `best_fit` pada size-index (smallest feasible length). Pada page yang memiliki hole A (offset 0, size 128) dan hole B (offset 256, size 32), object 32 byte di offset 192 akan memilih B. `compact` menolak karena 256 >= 192, padahal A adalah tujuan valid yang lebih rendah.

**RED:** fixture fragmented page dengan hole besar sebelum object dan hole kecil sesudah object; pastikan no other page fits. Verifikasi lower-fit predicate dan hasil compaction sesuai objective yang dipilih. Uji alignment dan boundary. Jika maksudnya best-fit offset, rename dan dokumentasikan. Jika maksudnya compaction ke kiri, gunakan offset-index traversal terbatas pada `< src.offset` lalu stage allocation terhadap **extent yang dipilih**, bukan memanggil unconstrained best-fit ulang. General allocation tetap best-fit.

### B06 — Relocation tidak dijamin meningkatkan packing

[allocate_relocation_target](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/memory.rs#L686-L751), [serial compact](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/object.rs#L1293-L1350), [parallel planner](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L2455-L2558).

Planner memilih page lain yang muat terlebih dahulu, tanpa memeriksa density relatif atau per-page evacuation objective; serial dan parallel mulai cursor dari 0 tiap call. Dua page nonempty dengan slack bisa saling menerima object. Repeated parallel calls dengan >16 eligible objects dapat terus memproses awal slot order jika early objects tetap punya tujuan. Ini risiko performance/progress, bukan bukti corrupt memory.

**Test:** konstruksi 2+ pages dengan live pinned-to-policy/movable objects, repeated compact selama 20 rounds; ukur `moved_objects`, `reclaimed_pages`, bytes moved, page count, largest free extent; fixture >16 late candidates; assert tidak ada churn tanpa gain jika kontrak baru mensyaratkannya. Verify handles/values, budget, disjointness. Fix pada O07: page evacuation objective, cursor yang dapat dilanjutkan, no-progress cutoff dan monotonic improvement.

### B07 — Conversion documentation berbeda dari implementasi

[LocalPace::try_into_shared](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/object.rs#L2414-L2487), [SharedPace::try_into_local](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L3555-L3622), [stream state](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/stream.rs#L115-L180).

Docs local conversion mengatakan preserving streams, tetapi daftar errors menyatakan `Conflict` jika “any stream is live”. Implementasi hanya mengecek `has_active_streams`, bukan `stream_count`, dan field active_ranges selalu nol (R06). Dua makna berbeda: stream yang masih dibuat versus stream yang sedang digunakan. Tetapkan bahwa idle live streams boleh dipertahankan jika memang itu kontrak. Test stream ID dan bytes sebelum/sesudah kedua conversion, stale ID, active operation, quarantine dan live coordination request. Jangan menolak semua stream sebagai side-effect cleanup.

### B08 — Bounded helper mempunyai exceptional unbounded-by-caller fallback

[help_pending](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L1222-L1257), [WorkBudget](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L19-L57), [local grant](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L1363-L1399), [stabilization](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L1570-L1629), [scanner](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L2624-L2734).

Ketika budget normal habis, dan versi saturated atau jumlah invalidasi mencapai threshold 3, `grant_with_stabilization` membuat `WorkBudget::new(effect_count * queue_nodes.len() + 1)` di bawah guards yang sama. Ini sengaja dirancang untuk liveness, tetapi budget aktual dapat lebih besar dari `help_pending(budget)` atau worker chunk 8/16. Tidak berarti infinite: charged queue footprint memberi bound, tetapi bukan caller bound. `service_release_events` juga mengulang scan chunk sampai tidak ada remaining work ketika worker belum aktif ([shared.rs:2283–2313](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L2283-L2313)).

**Test:** version saturation/invalidation hook + small helper budget, instrument total actual node visits termasuk fallback; ukur worst-case lock hold dan tail latency. Bedakan logical accounting units, hard visit cap, dan wall-clock. Jika contract menjanjikan strict work cap, gunakan resumable stabilized proof dengan bounded lock tenure / dedicated owner, atau parameter terpisah untuk exceptional fallback. Jika fallback perlu dipertahankan, dokumentasikan exception dan ukur batasnya. Jangan menghapus fallback sebelum pengganti punya progress proof.

### B09 — Cleanup on all exits setelah internal registration

[blocking single](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L1500-L1598), [try single](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L1601-L1658), [batch](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L1755-L1878), [stream read](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L2943-L2986), [structural stream](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L3078-L3120), [tx](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L3220-L3337).

Banyak jalur manual cancel/retire/reconcile; beberapa `?` setelah registration (grant/accept/wait/reacquire) dapat keluar tanpa melewati cleanup eksplisit. Sebagian error mungkin mustahil di bawah registry guards atau hanya terjadi pada poison/close; jangan menyebutnya leak pasti. Buat exit-path matrix: registered -> tag published -> granted -> provisional permission -> accepted -> terminal -> retired. Setiap failure harus retire/cancel, atau secara eksplisit mempertahankan kewajiban dengan recovery semantics; jangan menghapus Accepted request yang masih memegang referensi.

Uji fault injection pada transisi yang memang dapat gagal, cancellation vs wait, poisoned internal mutex, stale stream mapping dan error dari physical permission. Pertimbangkan RAII registration owner / state transition guard dengan eksplisit `disarm`, tetapi destructor guard tidak boleh reacquire lock yang sedang dipegang thread yang sama. Test ledger baseline, stale IDs, pending writers, lane notification, dan no double retirement.

### B10 — Failed worker submission dan panic pada captured destructor

[submit_job](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L1204-L1219), [enqueue](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/worker.rs#L277-L334), [RawJob cleanup guard](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/backend.rs#L747-L778), [shutdown panic isolation](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/worker.rs#L486-L503).

Jalur enqueue gagal menghapus captured closure di caller thread: `.map_err(|(e, _)| e)` atau `raw_job.drop_and_free(...)` langsung. Shutdown/worker execution membungkus user panic dalam `isolate_job_panic`. AllocationGuard pada RawJob membebaskan backing saat captured destructor panic, jadi ini bukan klaim leak/poison. Tetapi `submit_job` yang seharusnya mengembalikan `Err` dapat unwind jika drop capture panic, tergantung jalur. Tentukan contract untuk job yang tidak pernah diterima.

**Test:** capture `DropBomb` (non-ZST), fail backend, fail slot prepare, race close, assert no queue lock poison, no charged leak, dan hasil panic/Err sesuai contract. Jika ingin ownership-preserving error, pertimbangkan `SubmitError<F>` (API change), atau isolate captured destructor dengan jelas tanpa menyembunyikan failure. Jangan menjalankan user destructor saat memegang queue lock.

### B11 — Credit contention, false failure, dan drain snapshot

[PageRoot::reserve_budget](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/resource.rs#L145-L160), [Ledger::reserve](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/resource.rs#L320-L332), [CreditBank](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/resource.rs#L462-L585), [public credit API](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L1123-L1140).

Pemilihan direct/hybrid membaca shard dan ledger credit pada lock terpisah, kemudian reserve. Thread lain dapat memindahkan U -> C di antaranya, membuat direct reservation gagal meski credit bisa diambil via hybrid. Saat shortage, peer stealing mengunjungi tiap shard sekali; refill/drain bersamaan dapat mengubah keadaan. `reclaim_credits` juga drain satu per satu ketika root aktif. Hard budget tetap terlindungi oleh ledger mutex; masalah potensial adalah spurious `LimitExceeded`, starvation atau kontrak “reclaims all” di bawah concurrent refill, bukan overshoot yang terbukti.

**Test:** pause hook antara path selection dan reserve, refill dari thread lain, lalu resume. Uji apakah policy mewajibkan retry atas perubahan yang bisa diamati. Untuk drain, definisikan linearization atau snapshot semantics. Jangan menambah spin tak terbatas. Benchmark direct reserve + bounded fallback, dan drain dengan admission quiescence jika konsistensi all-at-once diwajibkan.

### B12 — Arithmetic guard dan invariant masking

- [backend.rs:113–118](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/backend.rs#L109-L120): `*calls += 1` tidak checked; practically jauh pada x86_64, tetapi test instrumentation tidak perlu di release (R10). Pada overflow build debug panic/release wrap bila overflow checks default. Test near-max hanya setelah hook; bukan blocker praktis yang terbukti.
- [backend.rs:152–153](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/backend.rs#L141-L155), [dependency.rs:327–329](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/dependency.rs#L325-L330), [coordination.rs:2236–2239](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L2234-L2242), [memory.rs:477](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/memory.rs#L465-L479): `saturating_sub` dapat menyembunyikan underflow accounting bila invariant upstream sudah dilanggar. Ini bukan bukti invariant benar-benar salah. Bedakan deliberate version saturation (sudah punya fallback) dan counter wajib exact; gunakan checked invariant assertion/error/quarantine sesuai ownership, bukan blindly panic sesudah unsafe state transition.
- [object.rs:905–938](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/object.rs#L905-L938) local ZST lease count memakai unchecked atomic increments dan `assert!` pada page count; shared fast path telah menggunakan checked update ([shared.rs:1426–1444](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L1426-L1444)). Uji injected saturation di local single/batch untuk konsistensi; pada x86_64 normal usage praktis tidak mencapai limit. Jangan menyamakan theoretical counter overflow dengan P0 confirmed.

### B13 — Compatible nested reads versus doc `try_read`

[try_read docs](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L1295-L1305), [fast path](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L1309-L1321), [read CAS](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/object.rs#L485-L513), [concurrency guide](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/docs/concurrency.md#L25-L36).

Doc `try_read` menyatakan `Conflict` jika thread sudah memegang slot, namun fast path memungkinkan nested compatible read ketika tidak ada writer/barrier. Ini perilaku yang memang diinginkan oleh reentrancy design. Perbaiki doc, bukan memblokir compatible reads. Tambah public API test: same-thread read/read, write/read, read/write, pending writer dan batch-held read.

### B14 — Transaction unwind ownership/drop order

[tx_delta_and_stream_overwrite](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L3271-L3330), [Overwrite::execute](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/stream.rs#L130-L152).

Transaction membuat temporary `SharedWriteLease` sambil masih memegang `dir.read()`, lalu secara manual `drop(dir)` sebelum `drop(lease)`. Jika internal `overwrite.execute()` panik karena invariant rusak, unwind menghancurkan temporary lease sebelum outer directory guard; lease release mengambil directory read lock lagi. Pada writer-preferential `RwLock` dan queued directory writer, ini bisa self-block. Selain itu counter sudah dimutasi sebelum copy stream selesai. Jalur public input normal sudah divalidasi dan tidak memanggil user callback, jadi belum ada safe API reproducer. Jangan menyatakan atomicity violation untuk normal bounds/overflow yang sudah ditangani. Uji test-only panic point sebelum/dalam execution, pastikan explicit drop order via guard/structured ownership dan define policy untuk internal invariant failure; jangan mencoba replay unknown partial write.

## 4. Advanced optimization backlog

Prinsip: pertama hapus biaya tanpa nilai; kedua ubah algoritma jika measurements mengidentifikasi bottleneck; ketiga ubah concurrency architecture hanya dengan proof. Tidak boleh mengorbankan hard charge, generation identity, pointer pinning, writer barriers, FIFO/required-success dependencies, quarantine atau shutdown.

### 4.1 Kandidat dan prioritas implementasi

| ID | Target | Mekanisme yang diusulkan | Gate/metric utama |
|---|---|---|---|
| O01 | [backend alloc](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/backend.rs#L109-L139) | Gate fault injection test-only (R10). | alloc/s, p99, lock acquisitions; no fault-test regression. |
| O02 | [thread_slot_hint](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L42-L46), [current_shard](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/resource.rs#L436-L446) | Reuse cached TLS hash untuk admission hint; pertahankan modulo per subsystem. | single-thread fast read/write ns/op, high thread count. |
| O03 | [diagnostics](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L1074-L1097), [has_live_requests](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L2521-L2529) | Exact live counter/short-circuit lookup dan read guard jika contract mengizinkan. | diag cost pada 1/64/4096 requests, count oracle. |
| O04 | [target buckets](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L131-L167), [find_target](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L589-L600) | Adaptive charged hash index / higher-fanout radix directory / bucket occupancy telemetry. | p50/p99 lookup, chain length, bytes/target, churn. |
| O05 | [ledger](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/resource.rs#L290-L399), [backend stats](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/backend.rs#L131-L154) | Hilangkan duplicate lock sampling; budget escrow/sharded refill atau measured atomic backend stats. | conservation, outstanding/peak semantics, contended alloc/s. |
| O06 | [reserve_budget](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/resource.rs#L145-L160), [credit stealing](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/resource.rs#L494-L584) | Direct-first bounded fallback / adaptive refill by observed contention. | U/C/R/A, false failures, lock wait, peer steals. |
| O07 | [relocation](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/memory.rs#L686-L751), [parallel planner](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L2455-L2558) | Evacuation-driven compaction, density, resumable cursor, actual lower-offset destination. | reclaimed bytes per moved byte, p99 pause, no churn. |
| O08 | [stream read/write](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/stream.rs#L130-L152), [read](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/stream.rs#L232-L282) | Charged sparse prefix index / augmented balanced rope for long streams. | random-offset p99, edit cost, metadata budget, failure rollback. |
| O09 | [stream insert](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/stream.rs#L524-L590) | Direct disjoint bulk copy ke staged right segment; hindari zero-fill kemudian copy via 256-byte scratch jika proof aman. | copy bytes, insert throughput, Miri, exact bytes. |
| O10 | [stream allocation](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/stream.rs#L384-L420), [remove](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/stream.rs#L680-L719) | Adaptive segment cap, reclaim internal slack, adjacent coalesce berbasis policy. | charged/live byte ratio, p99 edits, allocation failure. |
| O11 | [worker wake](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/worker.rs#L87-L91), [enqueue/scan](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/worker.rs#L328-L354) | Wake selected idle executor/scanner; wake-all tetap shutdown/fallback. | wakeups/job, CPU idle, queue latency, lost-wakeup proof. |
| O12 | [parallel group](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L3397-L3421), [move planning](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L2422-L2558) | Adaptive serial/parallel crossover; optionally caller-participating work. | task size/thread count, tiny latency, destructor overlap. |
| O13 | [admission](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/admission.rs#L79-L95), [permission word](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/object.rs#L485-L611) | Cache-line contention study; optional padding/Acquire-Release only after formal model. | perf c2c, multicore scaling, weak-memory model, bootstrap bytes. |
| O14 | [register](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L601-L875), [certificate](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L1773-L1922) | Reduce metadata footprint and redundant traversal: specialized single-effect records, fixed scratch, fused validated passes. | charged bytes/request, grant p99, all certificate mutation tests. |
| O15 | [service_release_events](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L2283-L2313), [worker scanner](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L2624-L2734) | Explicit release work budget with guaranteed continuation; avoid full synchronous drain on hot lease drop. | lease-drop p99/p999, starvation, progress with/without workers. |
| O16 | [page availability](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/memory.rs#L304-L373), [page best-fit](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/page.rs#L665-L690) | Alignment-aware class metadata / augmented tree where measured; avoid scanning many same-bucket pages. | pages/AVL nodes visited, mixed alignment, fragmentation, overhead. |
| O17 | [slot table](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/slab.rs#L1-L85) | Tune radix fanout/segment size; sparse retention reclamation only if generation proof maintained. | bytes per live slot, drain/refill, stale ID, upper-bound capacity. |
| O18 | [dependency graph](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/dependency.rs#L76-L91), [group scheduling](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L3450-L3498) | Adaptive degree-based membership/index and ready frontier; benchmark small/dense and sparse graphs separately. | edge ops, plan latency, retained bytes, exact ordering. |
| O19 | [shared directory/coord](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L1018-L1045), [slow paths](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/shared.rs#L1500-L1598) | Shard metadata ownership selectively if contention dominates; preserve canonical lock order, cross-shard atomic effects and certificate. | independent-target scalability vs same-target latency, proof complexity. |

### 4.2 Highest-leverage mechanisms

**O02 — repeated thread hash:** `thread_slot_hint()` constructs a `DefaultHasher` and hashes `thread::current().id()` on most shared admissions. `resource::current_shard()` already caches equivalent per-thread hash in `thread_local!`. Reuse an internal cached hint or consolidate helper; avoid changing worker affinity mapping accidentally. The cost is predictable and change small. Measure rather than assert improvement.

**O04 — target lookup:** coordination has 64 fixed buckets, chained via `next_in_bucket`. Expected chain length grows with number of simultaneously active distinct targets and worst-case lookup O(n) for collision-heavy sets. At 4,096 uniformly distributed targets, mean occupancy would be 64 per bucket (illustrative arithmetic, not measured). Registration, lookups, lifecycle and release queries use this index. Compare charged resizing (staged before publication), direct slot-key-derived indexing, or radix structures. Avoid introducing uncharged `HashMap` allocations. Preserve zero-allocation cancellation/release and old table on resize failure.

**O05/O06 — global ledger and backend locks:** `Ledger` serializes budget mutations for correctness; credits already implemented but `reserve_budget` consults both shard and ledger, and successful reservation still touches global ledger. Start with R10 and lock acquisition telemetry before redesign. Optional architecture: shard escrow blocks, local consumption, aggregate global conservation, coherent diagnostics, bounded steal, close drain. No direct uncoordinated atomics over `U/C/R/A`. `outstanding` and `peak` are explicitly separate diagnostics; if atomics replace mutex, ensure peak cannot underreport and document snapshot semantics. Consider only if profiling shows contention.

**O07 — compaction objective:** prefer evacuating low-density pages into higher-density destination pages with enough aligned free space. Compute actual improvement, e.g. reclaimed bytes / moved bytes and reduction in number of occupied pages or fragmentation. Same-page moves should strictly improve chosen offset objective. Carry a charged/inline bounded cursor across parallel calls or maintain candidate queue. Busy, pinned, quarantined and live-request objects remain immovable. All move plans reserve destinations and check disjointness before publish. Avoid unbounded scan under directory write lock; separate bounded planning and execution.

**O08–O10 — segmented streams:** linked segment traversal starts at head for arbitrary offset, O(number of segments traversed). A prefix-length tree provides O(log n) navigation with edit updates, but costs charged metadata. Start with small-stream flat list and switch only beyond measured threshold. For insert right split, code zero-fills staged right segment then reads/writes chunks via temporary `[u8; 256]`; audited raw bridge could copy directly between disjoint backing if exact initialization, aliasing, capacity and ownership proof holds. Compare against existing path and measure. Shrinking within a segment reduces `len` but retains `cap`; adjacent tiny segments may create pressure. Coalesce only when worth charged staging peak and without introducing partial mutation on failure. Do not assume `remove` must free all tail slack if contract explicitly allows retained capacity.

**O11 — worker wakeups:** `JobQueueState::wake_workers` unparks every handle. Request-lane targeted Condvars already reduce unrelated grant notifications, but worker scheduling still wakes all on enqueue/scan/batch events. Distinguish these mechanisms; do not claim production request-lane broadcast returned. Use idle bitmap or idle state under same queue lock, wake eligible worker(s) based on pending jobs/scan role; retain wake-all for shutdown. Prove park-token handshake around idle transitions, worker startup rollback, batch and shutdown. Compare tiny jobs, contention, park/unpark count, CPU idle, p99.

**O12 — adaptive execution:** documented benchmark shows parallel group destroy significantly slower on tiny destructors; preserve parallel overlap for blocking/expensive independent destructors. Avoid predicting cost of arbitrary Drop from object size alone. Introduce explicit policy or threshold chosen from workload distributions, perhaps caller executes one item while workers handle others; test reentrancy, nested worker behavior, panic and phase boundaries. Do not silently make `*_parallel` serial if observable overlap is part of contract.

**O13 — atomics and false sharing:** `AdmissionGate.slots` holds 32 adjacent `AtomicUsize`s, which may share cache lines across cores. Benchmark padding and shard selection independently. `SeqCst` is intentional for admission ordering and permission/lifecycle protocol. `Relaxed` is not automatically safe or faster; weaker order must have happens-before proof, bounded models and ARM/weak-memory evidence if portability is desired. Padding increases fixed bootstrap footprint; record cost. User controls budget excluding documented fixed root bootstrap; do not hide dynamic metadata padding in exclusions.

**O14/O19 — coordination footprint and sharding:** production request path stages multiple allocations and records with arrays sized for 16 effects. Single-effect common case can use compact representation or slab pools; retain all-or-none registration and no-allocation terminal transitions. A shared registry read lock allows disjoint grants but registration, cancellation and retirement are still exclusive, and directory RwLock can serialize structural operations. Profile lock wait/hold histograms, same-target vs disjoint targets and dependency fanout. Consider per-shard coordination authority only after low-risk optimizations; cross-shard effects, canonical ordering, saved prefix proof and retirement are difficult. Do not weaken `GrantCertificate`, pending writer barrier, or generation validation for throughput.

**O15 — release tail latency:** workers are lazy-started. When no consumer exists, `service_release_events` repeatedly runs exclusive registry scan chunks until drained; lease drop, cancel, and stream completion can inherit arbitrarily large work proportional to pending workload. A fixed per-call cap alone may strand waiters. Design guaranteed producer-owned continuation / idle-helper handoff or bounded work with next waiter as consumer; preserve progress for roots without worker pool and wakeup correctness. Benchmark latency as well as aggregate throughput.

**O16/O17/O18 — data structures:** existing page AVL/index and radix slab are valuable; optimize only adversarial workload classes. `available_page` traverses size-class chains and queries each page fit; high alignment can force many misses. `SlotTable` uses bounded radix depth, free list and generation high-water mark; do not reset generations when reclaiming leaves. Dependency graph `find_edge` linear in outgoing degree, which can benefit from charged degree-adaptive index only at high fanout. Test small graphs where linear path can be faster, and preserve multiplicity, exact in-degree, readiness, and non-allocating release.

### 4.3 Repository's recorded benchmark evidence (not reproduced)

Source: [optimization-map.md](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/docs/engineering/optimization-map.md#L5-L18). Values below are repository's medians or reported throughput, not new measurements.

| Existing mechanism | Reference -> production | Interpretation |
|---|---|---|
| Local coordination, disjoint | 80,706 -> 83,688 grants/s; batch p50 663 us -> 1.20 ms | modest throughput benefit, worse median batch latency |
| Local coordination, same target | 461,100 -> 415,345 grants/s | negative throughput in fixture |
| Credits, 300 ops | 2.92 -> 3.29 ms; same 6072 B charged peak | hybrid path not faster in fixture |
| Page availability index | 5.73 ms -> 195 us / 2048 queries | strong positive (~29x); retain |
| Target handover vs registry pass | 113 us -> 7.1 us (1 available, 128 unavailable) | strong positive; retain |
| Intrusive ready queue | 130 -> 118 us / 512 jobs | positive (~9% lower median) |
| Group destroy, n=64 | 61.9 -> 439 us (serial -> parallel) | tiny tasks overhead; no crossover in recorded range |
| Trim vs retain | 25.4 -> 34.1 us; 2304 -> 512 B retained | memory/latency trade-off |
| Target notification | 14,553 -> 1,717 ns/round | strong positive under no-parked-waiter fixture |
| Dependency ready frontier | 10.0 -> 19.2 us / n=64 plan | negative in ascending index-layered fixture; deterministic bounded scratch remains useful |

Do not remove mechanisms with negative microbenchmarks without measuring target workload and preserved semantics. Do not report the positive numbers as application-wide speedups.

## 5. Assurance, test and release hygiene

| ID | Status | Issue / action |
|---|---|---|
| Q01 | CONFIRMED-STATIC | [CI](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/.github/workflows/ci.yml#L23-L36) denies warnings but R01 suppresses dead_code; add production lint guard after removing blanket allowance. |
| Q02 | CONFIRMED-STATIC | [CI Miri job](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/.github/workflows/ci.yml#L77-L99) scheduled/manual only; exact snapshot push run skipped it. Add small PR smoke for unsafe-kernel/reentrancy and targeted heavier scheduled suite; separate normal leak checks from intentional retention exemption. |
| Q03 | CANDIDATE | [Toolchain file](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/rust-toolchain.toml#L1-L3) `stable` + minimal while CI/manifest qualify 1.100.1. CI succeeded, so not current failure. Explicit install rustfmt/clippy components and pin reproducible qualified toolchain or document stable-vs-qualified matrix. |
| Q04 | CONFIRMED-STATIC | [status docs](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/docs/engineering/status.md#L10-L22) mention 0.1.0 and `OWNER_RELEASE_CHECKLIST.md` absent from Git tree, not committed/published; [manifest](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/Cargo.toml#L1-L11) is alpha. Reconcile historical handoff versus actual release state. Codeberg canonical + GitHub mirror is documented, not inherently bug. |
| Q05 | CANDIDATE | Add production-equivalent test harness for scanner and metadata overhead; test-only full registry fallback in [coordination.rs](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/coordination.rs#L2735-L2802) can mask missing targeted producer events if tests exercise reference fallback instead of `targets_only()`. |
| Q06 | DESIGN/CONTRACT | [admission module comment](https://github.com/civitas-project/pace/blob/35fc96892d6fda7b877384cabca5fcf7a939f87e/src/admission.rs#L1-L8) mentions overflow counter although struct at lines 21–24 has only slots and state_epoch. Correct stale documentation; checked per-slot counts are actual mechanism. |

### 5.1 Invariant preservation checklist

Treat these as non-negotiable release gates:

- Hard ledger: `U + C + R + A == L` in every coherent snapshot; no uncharged dynamic engine allocation (respect documented exclusions); failure rollback exact; retained quarantine stays charged.
- Identity: foreign instance/stale generation rejected, ID exhaustion retires rather than wraps, conversion preserves valid object/stream identity and invalidates old request identities appropriately.
- Storage: no aliasing mutable references, aligned ZST, extent disjointness, pinned values do not move, movable types require Unpin; destructor exactly once or explicit retained quarantine.
- Concurrency: fast/slow permission authority agreement; writer barriers exact; no lost wakeups; canonical multi-effect all-or-none; grant proof version/dependency revalidation; same-thread nested cycles under agreed contract; cancellation cascades only required successors.
- Lifecycle: no new admission after permanent close; accepted work completes; blocked/quarantined ownership never forcibly freed; worker startup rollback/park/shutdown and conversion maintain accounting.
- Zero-allocation commit/terminal paths where promised. Failure during stage must not mutate existing published values/queues. Do not introduce unbounded temporary Vec/HashMap in engine without charge and contract update.

### 5.2 Minimum deterministic regression matrix

| Domain | Tests to add or re-run |
|---|---|
| Diagnostics | B01: 0/1/2/N pending/granted/accepted; terminal but unretired; cancellation cascade; snapshot policy under concurrent status change. |
| Reentrancy | B02: X-held -> queued tx(X,S) -> nested S read/write/structural; indirect X/Y batch predecessor; dependency chains; compatible fast reads; overflow 32/33; timeout-based RED watchdog. |
| Nonblocking | B03/B04: held metadata lock; blocking destructor; concurrent close callers; `try_*` registration cleanup and writer count; contract-specific expected results. |
| Compaction | B05/B06: lower hole larger than upper hole; high alignment; 2-page churn; >16 candidates; warm pages; busy/pinned/quarantined; near-limit staged relocation. |
| Streams | R05/R06/B07/B14: idle streams across conversion, stale IDs, bounds overflow, >64 segments, random differential model against Vec<u8> in tests, panic hook, concurrent disjoint/overlapping effects, all fault-injected allocation points. |
| Coordinator | B08/B09: budget 0/1/8/16/96; saturated versions; invalidation retries; cancellation during wait; fanout 127/128/129/256; required-success dependencies; exact charge and queue cleanup; production targeted-only scanning. |
| Backend & ledger | R10/B11/B12: fail each allocation attempt; real null allocation path if injectable; credit refill/steal/drain races; injected counter saturation; exact conservation and baseline; no new production fault mutexes. |
| Workers | B10/O11/O12/O15: spawn rollback, capture destructor panic, park-token handoff, no workers/1/2/16, nested batches, close poll, drop owner, saturation, wake selected workers. |
| Dependency / slots | O17/O18: duplicate edge multiplicity, dense/sparse graphs, cycle, failure cascade, generation exhaustion, trim then regrow, stale handles. |

### 5.3 Verification commands (execute in actual checkout, not executed here)

```bash
# Pin source; create branch or detached worktree for audit.
git rev-parse HEAD
rustup toolchain install 1.100.1 --profile minimal --component rustfmt --component clippy

# Baseline before changes; dead_code gate becomes meaningful after R01.
cargo +1.100.1 fmt --all --check
cargo +1.100.1 check --locked --offline --all-targets
cargo +1.100.1 clippy --locked --offline --lib -- -D warnings -D dead-code
cargo +1.100.1 clippy --locked --offline --all-targets -- -D warnings -D dead-code
cargo +1.100.1 test --locked --offline
cargo +1.100.1 test --locked --offline --release
cargo +1.100.1 test --locked --offline --doc
cargo +1.100.1 test --locked --offline --examples
RUSTDOCFLAGS='-D warnings' cargo +1.100.1 doc --locked --offline --no-deps

# Targeted Miri, keep normal leak checks for tests without intentional retention.
rustup toolchain install nightly --profile minimal --component miri --component rust-src
cargo +nightly miri test --locked --offline --lib <targeted_test_filter>
# For deliberately retained/quarantined scenarios only, document exact scope:
MIRIFLAGS='-Zmiri-ignore-leaks' cargo +nightly miri test --locked --offline --lib <intentional_retention_filter>

cargo +1.100.1 bench --locked --offline --bench pace_bench
cargo +1.100.1 test --locked --offline --release --lib -- --ignored
cargo +1.100.1 package --locked --offline --list
cargo +1.100.1 package --locked --offline
```

`<targeted_test_filter>` dan `<intentional_retention_filter>` adalah placeholder, bukan literal shell commands yang langsung bisa dipakai. Pilih nama test nyata. Miri tidak membuktikan semua schedule interleavings. Tambahkan bounded model (Loom atau model internal; dev-only dependencies terpisah bila zero dependency policy mengharuskan), sanitizer/stress native, dan fuzzing/model-based tests. Perluasan model/toolchain bersifat opsional, bukan diasumsikan sudah tersedia. Jangan menjalankan tes hang tanpa timeout subprocess. Jangan publish crate saat auditing.

### 5.4 Benchmark qualification protocol

- Same commit baseline vs one optimization change; same compiler, release flags, CPU, allocator, budget, workload seed, warmup; record machine and repetitions.
- Throughput and latency p50/p95/p99/p999; peak/retained/metadata bytes, fragmentation, bytes moved, allocations per op, retries, lock contention, wakeups and CPU time. Report workload size, actor count and contention ratio. Keep timing tests separate from correctness tests.
- Matrix: threads 1/2/4/8/16; disjoint/same-target/mixed, read/write ratios, request fanout 1/2/8/16, queue depth 1/64/256/4096 where budget permits, stream segment counts 1/64/1024+, random/sequential access, allocator churn, high alignment, destructor tiny vs blocking/expensive, near-budget and shutdown. Vary actual bounds based on supported Config and machine capacity.
- Linux profiling examples (if available): `perf stat` cycles/instructions/cache misses/context switches, `perf record`, lock/park telemetry. No numeric improvement targets imposed without owner guidance; first establish noise and baseline. Keep changed code only when semantic behavior preserved and benefit exceeds measurement noise for target workload, or document explicitly accepted trade-off (e.g. retention vs latency).

## 6. Suggested implementation order

```text
Stage A: Establish true baseline + enable dead-code lint
    |
Stage B: RED -> GREEN correctness / contract tests (B01, B02 first)
    |       do not claim P1 closed without evidence
Stage C: Remove proven dead/prototype state + test-only fault instrumentation
    |
Stage D: Low-risk optimization (TLS hint, diagnostics, backend hot path)
    |
Stage E: Compaction / stream / target index / worker wake policy
    |       matched benchmarks, evidence-based keep/revert
Stage F: High-risk sharding / credit / memory ordering only if justified
    |
Stage G: Independent qualification, release records, package checks
```

### 6.1 Definition of Done for remediation

- [ ] Every ID above has disposition: FIXED, CONFIRMED BY DESIGN, REJECTED WITH EVIDENCE, or DEFERRED WITH REASON (only permitted for noncritical opt/contract decisions). Separate static findings and runtime-confirmed bugs.
- [ ] B02 and other P1 candidates receive deterministic reproducer or counter-proof and explicit contract decision; unresolved safety/liveness claims block audit qualification.
- [ ] All confirmed defects have named regression tests; test fails on prior implementation where practical (RED), passes after correction (GREEN); mutation/negative-control verifies important invariant tests.
- [ ] No crate-wide `allow(dead_code)`; exceptions local and justified, and unused production modules do not survive as dead code solely for tests. Track deletion versus intentional reference models.
- [ ] All gate commands pass on final pinned source fingerprint, including Miri selection with separately documented exclusions; new tests count recorded. No weakening existing tests to make gates green.
- [ ] Benchmark evidence per implemented optimization, including negative results; no throughput claims beyond measured workload. Correctness qualification before memory ordering change.
- [ ] Final report includes commit SHA, changed files, invariant mapping, unresolved limits, before/after metric results, and release package verification. Do not label COMPLETE based solely on successful compilation or inherited M8 status.

### 6.2 Changes not authorized by this audit

No mandatory rewrite, no public API break without contract decision, no global allocator conversion, no removal of intentional quarantine, no forced cleanup of leaked/forgotten leases, no uncharged dynamic metadata, no weaker memory ordering without proof, no automatic GitHub commit/push or crate publication. Existing M8 evidence remains historical baseline; this audit opens a new review cycle instead of erasing it.

## 7. Conclusion

The most valuable immediate work is to restore compiler visibility, reproduce the transitive reentrancy scenario, correct diagnostics, clarify latency contracts, then eliminate test-only hot-path overhead. After that, prioritize compaction progress and targeted index/worker/stream improvements based on actual bottlenecks. This approach reduces complexity where it has no production role while preserving the sophisticated mechanisms that give PACE its correctness and identity.

Audit completion requires an actual checkout and executable evidence. This file is an actionable remediation and measurement ledger, not proof that every possible bug has been discovered or every proposed optimization is profitable.
