# Hardware Detection & Runtime Acceleration

SpeedyDB ships **one portable binary** (never `-C target-cpu=native`). At startup and during
`speedydb hw` / `speedydb tune`, [`src/hw.rs`](../src/hw.rs) probes the machine on **both Windows
and Linux** with zero extra crates, and [`src/spb/simd.rs`](../src/spb/simd.rs) dispatches hot
columnar loops at runtime using `is_x86_feature_detected!`.

## What `src/hw.rs` detects (Windows & Linux)

| Signal | Linux | Windows |
|---|---|---|
| SIMD extensions (`sse4.2`, `avx2`, `fma`, `bmi2`, `avx512f/bw/vl/vbmi/vbmi2`, `vpclmulqdq`, `vaes`, `sha`, `neon`, `sve`, `crc`) | `is_x86_feature_detected!` / `is_aarch64_feature_detected!` | Same |
| Real L1d / L2 / L3 cache sizes & cache-line size | `/sys/devices/system/cpu/cpu0/cache/index*` | `GetLogicalProcessorInformationEx` (`RelationCache`) — fixes the old hardcoded `512 KB` Windows fallback |
| Physical vs. logical cores | `/sys/devices/system/cpu/cpu*/topology/*` | `GetLogicalProcessorInformationEx` (`RelationProcessorCore`) |
| Hybrid P-core / E-core counts | `/sys/devices/system/cpu/cpu*/cpu_capacity` | `EfficiencyClass` (Intel 12th+/Core Ultra, AMD Zen 5/5c) |
| NUMA node count | `/sys/devices/system/node/node*` | `GetLogicalProcessorInformationEx` (`RelationNumaNode`) |
| RAM & huge/large page size | `/proc/meminfo` | `GlobalMemoryStatusEx`, `GetLargePageMinimum` |
| Storage class (`nvme`, `ssd`, `hdd`, `memory`) | `/proc/mounts` + `/sys/block/*/queue/{rotational,zoned}` | `CreateFileW` (query-only, no admin required) + `IOCTL_STORAGE_QUERY_PROPERTY` |
| CPU brand string | `/proc/cpuinfo` | CPUID `0x8000_0002..=0x8000_0004` |

`tune.rs` uses `hw::l2_bytes()`, `hw::l3_bytes()`, and `hw::recommended()` (`local_groups` sized
from real L2, `partitions` scaled with physical cores) even before `speedydb tune` runs, and
records `simd`, `l2_kb`, `l3_mb`, and `storage` in `settings.conf`.

## Runtime SIMD microbenchmark (`speedydb hw --bench`)

Measured on `desktop-5700x` (AMD Ryzen 7 5700X, Zen 3, `AVX2`, 512 KB L2, 32 MB L3, 65,536-row block, 2,000 iterations):

| Kernel | Linux scalar → AVX2 | Windows scalar → AVX2 | Status |
|---|---:|---:|---|
| `filter_gt_i64` (packed bitmask) | `46.69 → 6.81 µs` (**6.86x**) | `44.54 → 5.71 µs` (**7.81x**) | Kept |
| `minmax_f64` (NaN-checked) | `30.22 → 7.25 µs` (**4.17x**) | `37.58 → 8.19 µs` (**4.59x**) | Kept & wired into `src/spb/file.rs` (non-null `Float64`) |
| `minmax_i64` | `19.16 → 7.59 µs` (**2.52x**) | `20.02 → 8.03 µs` (**2.49x**) | Kept |
| `sum_i64` (wrapping) | `4.42 → 3.70 µs` (**1.19x**) | `7.44 → 4.24 µs` (**1.75x**) | Kept |
| `for_add_i64` (FOR base add) | `9.68 → 15.78 µs` (**0.61x**) | `10.23 → 13.13 µs` (**0.78x**) | **AVX2 dispatch dropped** (LLVM auto-vectorized scalar beats it on Zen 3) |

Windows storage detection verified without elevation:
- `C:\` → `nvme (C: Samsung SSD 960 EVO 250GB)`
- `D:\` → `hdd (D: ST4000DM004-2U9104)`
- `L2` → `512 KB (detected)`, `L3` → `32 MB`, `Cores` → `16 logical, 8 physical (8 P / 0 E), 1 NUMA`, `RAM` → `31.9 GiB`, `large page` → `2048 KB`.

## Status across CPU generations

- **Verified & measured locally (Zen 3, Linux + Windows):**
  - `hw.rs` detection (incl. `L1d`, `L2`, `L3`, physical cores, RAM, large pages, `C:` NVMe vs `D:` HDD, `dsa_wq`/`iaa_wq` device-node probe).
  - `tune.rs` auto-defaults from `hw::recommended()`.
  - `simd.rs` scalar & AVX2 kernels; `minmax_f64` wired into `src/spb/file.rs` and `minmax_i64` wired into `src/spb/ints.rs`.
  - `src/spb/aio.rs` runtime probe (`async_io=ioring` on Windows 11; `async_io=pread` fallback under Docker seccomp) + parallel `read_ranges`.
  - Linux `MADV_HUGEPAGE` hint (`hw::advise_hugepage`) wired into `src/spb/file.rs` mappings ≥ 2 MiB (WSL2 THP is `[madvise]`). **Off unless `SPEEDYDB_HUGEPAGE=on`** (review, 2 January 2027): on file mappings it makes Linux read 2-4 MB around each fault, not measured to help; measure cold on/off before turning it on by default.
  - Zero `clashing_extern_declarations` warnings from `hw.rs` (reuses `metrics::total_memory_mb` and matches `file.rs`'s `CloseHandle` signature).
- **Compiled & runtime-guarded (not yet benchmarked — requires target hardware):**
  - `AVX-512` (`F/BW/VL`) kernels for AMD Zen 4/5 (desktop Ryzen 7000/9000 & EPYC) and Intel server Xeons (Sapphire/Emerald/Granite Rapids).
  - Hybrid P-core / E-core detection & thread pinning (`hw::pin_current_to_p_cores`, `SPEEDYDB_PIN_PCORES=auto|on|off`) and multi-NUMA node detection.
  - Intel DSA/IAA workqueue detection (`/dev/dsa/wq*`, `/dev/iax/wq*`).
- **Measured & implemented (2 January 2027, `desktop-5700x`, `speedydb hw --bench-ioring` / `--bench-large-pages`):**
  - **Windows `IoRing` SQE/CQE queues (`src/spb/aio.rs`):** dynamically loaded from `kernelbase.dll` (`CreateIoRing` v3/v2/v1 + `BuildIoRingReadFile` + `SubmitIoRing` + `PopIoRingCompletion` + `CloseIoRing`) with automatic fallback to parallel `seek_read`/`read_at`. Verified live on Windows 11 (`ring_ok: true`, zero errors). Honest cached 32 MB benchmark (64 KB chunks, 512 ops, temp file deleted immediately):
    - `C:` NVMe (`Samsung SSD 960 EVO 250GB`): parallel `seek_read` `10.66 ms` (`3,001 MB/s`) vs. per-call single-thread `IoRing` `13.49 ms` (`2,372 MB/s`, `0.79×`).
    - `D:` HDD (`ST4000DM004-2U9104`): parallel `seek_read` `10.73 ms` (`2,982 MB/s`) vs. `IoRing` `13.71 ms` (`2,335 MB/s`, `0.78×`).
    - *Caveat:* 32 MB fits in Windows page cache; per-call ring creation/teardown loses slightly to cached parallel `seek_read`. Cold unbuffered (`FILE_FLAG_NO_BUFFERING`) NVMe testing with a persistent ring waits for the laptop.
  - **Opt-in `LargeAlloc` (`src/spb/large_alloc.rs`, `MEM_LARGE_PAGES` / `MAP_HUGETLB`):** zero-dep allocator with graceful `Vec<T>` fallback (`SPEEDYDB_LARGE_PAGES=on|off`). On this non-elevated Windows account (`SeLockMemoryPrivilege` absent), `used_large_pages: false`; 32 MB / 4M random probes measured `50.54 ms` (`Vec`) vs. `49.47 ms` (fallback, `1.02×`). Ready to test on Linux with reserved hugepages or Windows with `SeLockMemoryPrivilege`.
- **Still future work (not yet wired into full engine loops):**
  - Persistent ring handle + cold unbuffered NVMe `IoRing`/`io_uring` benchmark on the new Intel laptop (alongside `AVX-512` and P/E-core pinning).
  - NUMA-local radix partitions and actual Intel IAA/DSA hardware job submission (requires Xeon SPR+ hardware + `accel-config`).

## Running on a new AVX-512 / hybrid P+E-core laptop (Windows)

```powershell
powershell -ExecutionPolicy Bypass -File scripts/v2/hw_laptop_check.ps1
```

This runs `speedydb hw <path> --bench`, emits machine-readable `--json`, and compares
`SPEEDYDB_PIN_PCORES=on` vs `off`. Note: `minmax_i64`, `minmax_f64`, `sum_i64`,
`filter_gt_i64`, and `for_add_base_i64` all guard on `avx512f` (runtime-dispatched;
`minmax_i64_avx512` falls back to scalar for tails `< 8` rather than assuming AVX2).
