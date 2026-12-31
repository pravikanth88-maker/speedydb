# GPU probe on the home PC (27 December 2026)

A standalone program (`src/main.rs`, `src/probe.wgsl`, wgpu 24) asked one question: what could
the old Radeon RX 580 (Polaris, 2017, PCIe 3.0) do for SpeedyDB next to the Ryzen 7 5700X
(16 threads, DDR4-2133 with XMP off)? It is not part of SpeedyDB's build. Native Windows,
because Docker on Windows cannot reach the card through Vulkan.

Run: `cargo build --release`, then `WGPU_BACKEND=vulkan target/release/gpu_probe.exe`
(output in `vulkan.txt`; `dx12.txt` for DirectX 12). 100 million rows of u32.

| Test | RX 580 (Vulkan) | CPU, 16 threads |
|---|---:|---:|
| Upload to the card (381 MB) | 62.8 ms = 6.4 GB/s | |
| Download from the card | 154 ms = 2.6 GB/s | |
| Read 381 MB once | 2.2 ms = 184 GB/s (card memory) | 14.3 ms = 28 GB/s (RAM) |
| GROUP BY 1,000 groups, COUNT + SUM, columns already on the card | **4.0 ms** | 30.2 ms |
| Same, upload of both columns included | 148 ms | 30.2 ms |
| GROUP BY 10M groups, columns on the card | **280 ms** | 1,963 ms (the probe's simple version); about 890 ms in SpeedyDB's engine on the same kind of data |
| Same, upload included | 424 ms | |
| Reading the 512 MB result table back | 228 ms | |

All answers equal the CPU's. The first run of each kernel is slower (shader compile:
412 ms for the small GROUP BY).

DirectX 12 through wgpu is not usable here: reading the card's memory ran at 1 GB/s, and the
GROUP BY kernels did not compile (`HLSL: Unimplemented("atomic CompareExchange")`).

## What it says

- The card's own memory is 6.5x faster than RAM, and a GROUP BY on columns already on the card
  is 3-7x faster than the CPU.
- Moving data there costs more than it saves for one query: PCIe uploads ran at 6.4 GB/s, so
  sending two columns of 100M rows (150 ms) takes 5x longer than the CPU's whole 1,000-group
  query (30 ms). Reading large results back is slower still (2.6 GB/s).
- So a GPU path pays only for columns kept on the card across many queries (a dashboard
  refreshing the same table), compressed on the way (FOR bit-unpacking suits a GPU) to fit
  more of them and cross PCIe faster. hits is 15 GB compressed; the card holds a few columns.
- Real data changes the picture: SpeedyDB's GROUP BY UserID over hits (17M groups, keys that
  repeat in runs) takes about 150-170 ms, faster than the card's 280 ms on random keys.
- The laptop has no separate GPU, so none of this helps there.

## If it goes further

A next step would put one real query shape (filter + GROUP BY over SPB columns kept on the
card, decoded there) behind a switch, with a stop line of 1.5x on whole queries over hits
counting the first upload separately. It would change the "CPU only" rule, so the user
decides.
