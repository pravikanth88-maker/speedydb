//! GPU probe: what an old discrete GPU (here an RX 580 on PCIe 3.0) could do for SpeedyDB,
//! against the CPU on the same data. Standalone; not part of SpeedyDB's build.
//!
//!   1. transfer: upload and download over PCIe
//!   2. the card's memory speed (a kernel reading a large buffer once)
//!   3. GROUP BY with few groups (1,000: like RegionID), COUNT(*) and SUM
//!   4. GROUP BY with many groups (10 million: like UserID), COUNT(*) and SUM
//!
//! GPU times are given with the columns already on the card (kept there between queries) and
//! with their upload included. The CPU side is a parallel version on the same arrays. Both
//! answers are compared. `WGPU_BACKEND=vulkan|dx12` picks the API; `--rows N` the size.

use rayon::prelude::*;
use std::time::Instant;
use wgpu::util::DeviceExt;

const WG: u32 = 256;

struct Gpu {
    device: wgpu::Device,
    queue: wgpu::Queue,
    module: wgpu::ShaderModule,
}

fn best<T>(runs: usize, mut f: impl FnMut() -> (f64, T)) -> (f64, f64, T) {
    let (first, mut out) = f();
    let mut b = f64::MAX;
    for _ in 0..runs {
        let (ms, o) = f();
        if ms < b {
            b = ms;
            out = o;
        }
    }
    (first, b, out)
}

fn ms(t: Instant) -> f64 {
    t.elapsed().as_secs_f64() * 1e3
}

impl Gpu {
    fn open() -> (Gpu, wgpu::AdapterInfo, wgpu::Limits) {
        let instance = wgpu::Instance::new(&wgpu::InstanceDescriptor { backends: wgpu::Backends::from_env().unwrap_or(wgpu::Backends::PRIMARY), ..Default::default() });
        for a in instance.enumerate_adapters(wgpu::Backends::all()) {
            let i = a.get_info();
            println!("adapter seen: {} ({:?}, {:?}, driver {} {})", i.name, i.backend, i.device_type, i.driver, i.driver_info);
        }
        let adapter = pollster::block_on(instance.request_adapter(&wgpu::RequestAdapterOptions { power_preference: wgpu::PowerPreference::HighPerformance, compatible_surface: None, force_fallback_adapter: false })).expect("no GPU adapter");
        let info = adapter.get_info();
        let limits = adapter.limits();
        let (device, queue) = pollster::block_on(adapter.request_device(&wgpu::DeviceDescriptor { label: Some("probe"), required_features: wgpu::Features::empty(), required_limits: limits.clone(), memory_hints: wgpu::MemoryHints::Performance }, None)).expect("GPU device");
        device.on_uncaptured_error(Box::new(|e| panic!("GPU error: {e}")));
        let module = device.create_shader_module(wgpu::ShaderModuleDescriptor { label: Some("probe.wgsl"), source: wgpu::ShaderSource::Wgsl(include_str!("probe.wgsl").into()) });
        (Gpu { device, queue, module }, info, limits)
    }

    fn storage(&self, bytes: u64, extra: wgpu::BufferUsages) -> wgpu::Buffer {
        self.device.create_buffer(&wgpu::BufferDescriptor { label: None, size: bytes, usage: wgpu::BufferUsages::STORAGE | wgpu::BufferUsages::COPY_DST | wgpu::BufferUsages::COPY_SRC | extra, mapped_at_creation: false })
    }

    fn wait(&self) {
        self.device.poll(wgpu::Maintain::Wait);
    }

    /// Uploads `data` into `buf` and waits for it.
    fn upload(&self, buf: &wgpu::Buffer, data: &[u32]) {
        // in pieces: one write_buffer of a whole column would need a staging copy that large
        for (i, c) in data.chunks(16 << 20).enumerate() {
            self.queue.write_buffer(buf, (i * (16 << 20) * 4) as u64, bytemuck::cast_slice(c));
        }
        self.queue.submit(None);
        self.wait();
    }

    fn download(&self, buf: &wgpu::Buffer, bytes: u64) -> Vec<u32> {
        let back = self.device.create_buffer(&wgpu::BufferDescriptor { label: None, size: bytes, usage: wgpu::BufferUsages::MAP_READ | wgpu::BufferUsages::COPY_DST, mapped_at_creation: false });
        let mut enc = self.device.create_command_encoder(&Default::default());
        enc.copy_buffer_to_buffer(buf, 0, &back, 0, bytes);
        self.queue.submit(Some(enc.finish()));
        let slice = back.slice(..);
        slice.map_async(wgpu::MapMode::Read, |r| r.expect("map"));
        self.wait();
        let v = bytemuck::cast_slice(&slice.get_mapped_range()).to_vec();
        back.unmap();
        v
    }

    /// Runs kernel `entry` over `wgs` workgroups and waits for it.
    fn run(&self, entry: &str, params: [u32; 4], binds: &[(u32, &wgpu::Buffer)], wgs: u32) {
        let pipe = self.device.create_compute_pipeline(&wgpu::ComputePipelineDescriptor { label: Some(entry), layout: None, module: &self.module, entry_point: Some(entry), compilation_options: Default::default(), cache: None });
        let ub = self.device.create_buffer_init(&wgpu::util::BufferInitDescriptor { label: None, contents: bytemuck::cast_slice(&params), usage: wgpu::BufferUsages::UNIFORM });
        let mut entries = vec![wgpu::BindGroupEntry { binding: 0, resource: ub.as_entire_binding() }];
        entries.extend(binds.iter().map(|(b, buf)| wgpu::BindGroupEntry { binding: *b, resource: buf.as_entire_binding() }));
        let bg = self.device.create_bind_group(&wgpu::BindGroupDescriptor { label: None, layout: &pipe.get_bind_group_layout(0), entries: &entries });
        let mut enc = self.device.create_command_encoder(&Default::default());
        {
            let mut pass = enc.begin_compute_pass(&Default::default());
            pass.set_pipeline(&pipe);
            pass.set_bind_group(0, &bg, &[]);
            pass.dispatch_workgroups(wgs.min(65535), wgs.div_ceil(65535), 1);
        }
        self.queue.submit(Some(enc.finish()));
        self.wait();
    }

    fn clear(&self, buf: &wgpu::Buffer) {
        let mut enc = self.device.create_command_encoder(&Default::default());
        enc.clear_buffer(buf, 0, None);
        self.queue.submit(Some(enc.finish()));
        self.wait();
    }
}

/// Deterministic pseudo-random u32s (splitmix64), made in parallel.
fn make(n: usize, seed: u64, f: impl Fn(u64) -> u32 + Sync) -> Vec<u32> {
    (0..n)
        .into_par_iter()
        .map(|i| {
            let mut z = (i as u64).wrapping_add(seed).wrapping_mul(0x9E3779B97F4A7C15);
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
            f(z ^ (z >> 31))
        })
        .collect()
}

/// Order-independent fingerprint of (key, count, sum) groups.
fn fingerprint(groups: impl Iterator<Item = (u32, u64, u64)>) -> (usize, u64, u64, u64) {
    let (mut n, mut c, mut s, mut x) = (0usize, 0u64, 0u64, 0u64);
    for (k, cnt, sum) in groups {
        n += 1;
        c += cnt;
        s = s.wrapping_add(sum);
        let mut h = (k as u64) ^ cnt.rotate_left(21) ^ sum.rotate_left(42);
        h = (h ^ (h >> 33)).wrapping_mul(0xff51afd7ed558ccd);
        x ^= h ^ (h >> 33);
    }
    (n, c, s, x)
}

/// CPU: few groups, a dense array a thread, then added up.
fn cpu_small(keys: &[u32], vals: &[u32], k: usize) -> Vec<(u64, u64)> {
    keys.par_chunks(1 << 16)
        .zip(vals.par_chunks(1 << 16))
        .fold(|| vec![(0u64, 0u64); k], |mut acc, (ks, vs)| {
            for (&g, &v) in ks.iter().zip(vs) {
                let a = &mut acc[g as usize];
                a.0 += 1;
                a.1 += v as u64;
            }
            acc
        })
        .reduce(|| vec![(0u64, 0u64); k], |mut a, b| {
            a.iter_mut().zip(b).for_each(|(x, y)| {
                x.0 += y.0;
                x.1 += y.1;
            });
            a
        })
}

/// CPU: many groups, rows scattered into 1,024 partitions by hash (each thread its own
/// stretch), then one hash table a partition, partitions in parallel.
fn cpu_hash(keys: &[u32], vals: &[u32]) -> Vec<hashbrown::HashMap<u32, (u64, u64)>> {
    const P: usize = 1024;
    let mix = |k: u32| -> usize {
        let mut h = k;
        h ^= h >> 16;
        h = h.wrapping_mul(0x85eb_ca6b);
        h ^= h >> 13;
        h = h.wrapping_mul(0xc2b2_ae35);
        (h ^ (h >> 16)) as usize >> 22
    };
    let chunk = keys.len().div_ceil(rayon::current_num_threads() * 4).max(1);
    let parts: Vec<Vec<Vec<(u32, u32)>>> = keys
        .par_chunks(chunk)
        .zip(vals.par_chunks(chunk))
        .map(|(ks, vs)| {
            let mut p: Vec<Vec<(u32, u32)>> = (0..P).map(|_| Vec::with_capacity(ks.len() / P + 16)).collect();
            for (&k, &v) in ks.iter().zip(vs) {
                p[mix(k)].push((k, v));
            }
            p
        })
        .collect();
    (0..P)
        .into_par_iter()
        .map(|i| {
            let n: usize = parts.iter().map(|p| p[i].len()).sum();
            let mut m: hashbrown::HashMap<u32, (u64, u64)> = hashbrown::HashMap::with_capacity(n);
            for p in &parts {
                for &(k, v) in &p[i] {
                    let e = m.entry(k).or_insert((0, 0));
                    e.0 += 1;
                    e.1 += v as u64;
                }
            }
            m
        })
        .collect()
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let rows: usize = args.iter().position(|a| a == "--rows").and_then(|i| args.get(i + 1)).and_then(|v| v.parse().ok()).unwrap_or(100_000_000);
    let runs = 5;
    let (gpu, info, limits) = Gpu::open();
    println!("using: {} via {:?} ({:?}), driver {} {}", info.name, info.backend, info.device_type, info.driver, info.driver_info);
    println!("limits: max buffer {} MB, max storage binding {} MB, workgroup memory {} KB", limits.max_buffer_size >> 20, limits.max_storage_buffer_binding_size >> 20, limits.max_compute_workgroup_storage_size >> 10);
    let cap = (limits.max_storage_buffer_binding_size as u64).min(limits.max_buffer_size) / 4;
    let rows = rows.min(cap as usize);
    println!("rows: {rows}; CPU threads: {}\n", rayon::current_num_threads());

    // --- 1. transfer
    let col = make(rows, 1, |z| z as u32);
    let bytes = (rows * 4) as u64;
    let buf = gpu.storage(bytes, wgpu::BufferUsages::empty());
    let (f, b, _) = best(runs, || {
        let t = Instant::now();
        gpu.upload(&buf, &col);
        (ms(t), ())
    });
    println!("1. upload {} MB: first {f:.1} ms, best {b:.1} ms = {:.1} GB/s", bytes >> 20, bytes as f64 / b / 1e6);
    let (f, b, back) = best(runs, || {
        let t = Instant::now();
        let v = gpu.download(&buf, bytes);
        (ms(t), v)
    });
    assert!(back == col, "download differs from upload");
    println!("   download: first {f:.1} ms, best {b:.1} ms = {:.1} GB/s", bytes as f64 / b / 1e6);

    // --- 2. card memory: read the column once (as 16-byte words)
    let out = gpu.storage(64, wgpu::BufferUsages::empty());
    let wgs = 36 * 64; // the RX 580 has 36 compute units
    let (f, b, _) = best(runs, || {
        let t = Instant::now();
        gpu.run("bandwidth", [(rows / 4) as u32, 0, 0, 0], &[(3, &out), (4, &buf)], wgs);
        (ms(t), ())
    });
    println!("2. card memory, read {} MB: first {f:.1} ms, best {b:.2} ms = {:.0} GB/s (kernel launch and wait included)", bytes >> 20, bytes as f64 / b / 1e6);
    let t = Instant::now();
    let x = col.par_iter().fold(|| 0u32, |a, &v| a ^ v).reduce(|| 0, |a, b| a ^ b);
    let c = ms(t);
    let t = Instant::now();
    let x2 = col.par_iter().fold(|| 0u32, |a, &v| a ^ v).reduce(|| 0, |a, b| a ^ b);
    println!("   CPU reading the same array from RAM: {:.2} ms = {:.0} GB/s (first {c:.1} ms) [{}]\n", ms(t), bytes as f64 / ms(t) / 1e6, x == x2);
    drop(buf);

    // --- 3 and 4. GROUP BY
    let vals = make(rows, 2, |z| (z & 0x7fff) as u32);
    let vbuf = gpu.storage(bytes, wgpu::BufferUsages::empty());
    let kbuf = gpu.storage(bytes, wgpu::BufferUsages::empty());
    let t = Instant::now();
    gpu.upload(&vbuf, &vals);
    let up_vals = ms(t);

    // few groups: enough workgroups that each sees fewer than 2^16 rows
    let k = 1000usize;
    let keys = make(rows, 3, |z| (z % k as u64) as u32);
    let t = Instant::now();
    gpu.upload(&kbuf, &keys);
    let up_keys = ms(t);
    let cells = gpu.storage((k * 16) as u64, wgpu::BufferUsages::empty());
    let wgs_small = (rows.div_ceil(1 << 15) as u32).max(36 * 16);
    let (gf, gb, gout) = best(runs, || {
        gpu.clear(&cells);
        let t = Instant::now();
        gpu.run("small", [rows as u32, k as u32, 0, 0], &[(1, &kbuf), (2, &vbuf), (3, &cells)], wgs_small);
        let m = ms(t);
        (m, gpu.download(&cells, (k * 16) as u64))
    });
    let (cf, cb, cout) = best(runs, || {
        let t = Instant::now();
        let r = cpu_small(&keys, &vals, k);
        (ms(t), r)
    });
    let gfp = fingerprint((0..k).map(|g| (g as u32, gout[g * 4] as u64, gout[g * 4 + 1] as u64 | (gout[g * 4 + 2] as u64) << 32)).filter(|x| x.1 > 0));
    let cfp = fingerprint(cout.iter().enumerate().map(|(g, &(c, s))| (g as u32, c, s)).filter(|x| x.1 > 0));
    println!("3. GROUP BY {k} groups, COUNT + SUM over {rows} rows (keys and values on the card):");
    println!("   GPU kernel: first {gf:.1} ms, best {gb:.1} ms; with upload of both columns: {:.1} ms", gb + up_keys + up_vals);
    println!("   CPU:        first {cf:.1} ms, best {cb:.1} ms");
    println!("   answers {}\n", if gfp == cfp { "equal" } else { "DIFFER" });
    assert_eq!(gfp, cfp, "few groups: GPU and CPU differ");

    // many groups: 10M distinct keys, table of 32M slots (16 bytes each) on the card
    let kk = 10_000_000u64;
    let keys = make(rows, 4, |z| (z % kk) as u32);
    let t = Instant::now();
    gpu.upload(&kbuf, &keys);
    let up_keys = ms(t);
    let slots = (kk as usize * 3).next_power_of_two();
    let table = gpu.storage((slots * 16) as u64, wgpu::BufferUsages::empty());
    let (gf, gb, _) = best(runs, || {
        gpu.clear(&table);
        let t = Instant::now();
        gpu.run("hash", [rows as u32, (slots - 1) as u32, 0, 0], &[(1, &kbuf), (2, &vbuf), (3, &table)], 36 * 64);
        (ms(t), ())
    });
    let t = Instant::now();
    let words = gpu.download(&table, (slots * 16) as u64);
    let down = ms(t);
    let (cf, cb, cout) = best(runs, || {
        let t = Instant::now();
        let r = cpu_hash(&keys, &vals);
        (ms(t), r)
    });
    let gfp = fingerprint(words.chunks_exact(4).filter(|s| s[0] != 0).map(|s| (s[0] - 1, s[1] as u64, s[2] as u64 | (s[3] as u64) << 32)));
    let cfp = fingerprint(cout.iter().flat_map(|m| m.iter().map(|(&k, &(c, s))| (k, c, s))));
    println!("4. GROUP BY {} groups ({}M distinct keys), COUNT + SUM over {rows} rows:", gfp.0, kk / 1_000_000);
    println!("   GPU kernel: first {gf:.1} ms, best {gb:.1} ms; with upload of both columns: {:.1} ms; reading the {} MB table back: {down:.1} ms", gb + up_keys + up_vals, (slots * 16) >> 20);
    println!("   CPU:        first {cf:.1} ms, best {cb:.1} ms");
    println!("   answers {}", if gfp == cfp { "equal" } else { "DIFFER" });
    assert_eq!(gfp, cfp, "many groups: GPU and CPU differ");
}
