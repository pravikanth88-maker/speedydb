//! N4: grouped aggregation of `.dash` index rows on the GPU (wgpu: Vulkan, DX12, Metal).
//!
//! `index::agg` answers what it can from stored granule totals on the CPU. The granules it
//! would scan row by row (time slices, value filters, key filters, time buckets inside a
//! granule) can come here instead: their part's columns are uploaded once and stay in GPU
//! memory, since parts never change, under a byte budget (`SPEEDYDB_GPU_VRAM_MB`, least
//! recently used out first). One query runs two passes of `agg.wgsl` over all its granules and
//! reads the cells back. The tail (rows not folded yet) stays on the CPU.
//!
//! Results are exact where the CPU's are: counts, min and max (compared as ordered 64-bit
//! keys); sums are fixed-point at a scale picked per segment from its largest value, so they
//! differ from a CPU f64 sum only by rounding (both are within n x 2^-52 of the largest
//! magnitude).
//!
//! `SPEEDYDB_GPU`: `off` (default until benchmark runs on real hardware say otherwise),
//! `auto` (the GPU where a query scans at least `SPEEDYDB_GPU_MIN_ROWS` rows, default 1M;
//! the CPU when there is no GPU or the GPU fails), `required` (every eligible scan on the GPU;
//! the server will not start without one). Software rasterizers (llvmpipe, lavapipe, WARP)
//! are refused unless `SPEEDYDB_GPU_ALLOW_SOFTWARE=1`: they test correctness, they prove no
//! speed. `WGPU_BACKEND` picks the backend (vulkan, dx12, metal, gl).

use crate::gtable::index::{Acc, AggReq, DashPart, GRANULE};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use wgpu::util::DeviceExt;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Mode {
    Off,
    Auto,
    Required,
}

/// Cells a GPU aggregation may hold (16 words each).
pub const MAX_CELLS: usize = 1 << 20;
const WORDS: usize = 16;
const SLICE: u32 = 4096;
const LOCAL_MAX: usize = 128;

pub static QUERIES: AtomicU64 = AtomicU64::new(0);
pub static ROWS: AtomicU64 = AtomicU64::new(0);
pub static UPLOAD_BYTES: AtomicU64 = AtomicU64::new(0);
pub static GPU_US: AtomicU64 = AtomicU64::new(0);
pub static FALLBACKS: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy)]
struct Settings {
    mode: Mode,
    min_rows: u64,
    allow_software: bool,
}

fn env_settings() -> Settings {
    static S: OnceLock<Settings> = OnceLock::new();
    *S.get_or_init(|| {
        let mode = match std::env::var("SPEEDYDB_GPU").unwrap_or_default().to_ascii_lowercase().as_str() {
            "auto" | "on" => Mode::Auto,
            "required" | "require" => Mode::Required,
            _ => Mode::Off,
        };
        let min_rows = std::env::var("SPEEDYDB_GPU_MIN_ROWS").ok().and_then(|v| v.parse().ok()).unwrap_or(1_000_000);
        let allow_software = std::env::var("SPEEDYDB_GPU_ALLOW_SOFTWARE").is_ok_and(|v| v == "1");
        Settings { mode, min_rows, allow_software }
    })
}

thread_local! {
    static OVERRIDE: std::cell::Cell<Option<Settings>> = const { std::cell::Cell::new(None) };
}

/// Tests: run this thread's aggregations with `mode`, any row count, software adapters allowed.
#[cfg(test)]
pub fn force_for_this_thread(mode: Option<Mode>) {
    OVERRIDE.with(|o| o.set(mode.map(|mode| Settings { mode, min_rows: 0, allow_software: true })));
}

fn settings() -> Settings {
    OVERRIDE.with(|o| o.get()).unwrap_or_else(env_settings)
}

pub struct Gpu {
    device: wgpu::Device,
    queue: wgpu::Queue,
    pub info: wgpu::AdapterInfo,
    max_binding: u64,
    layout: wgpu::BindGroupLayout,
    pass1: wgpu::ComputePipeline,
    pass2: wgpu::ComputePipeline,
    dummy: wgpu::Buffer,
    cache: Mutex<Cache>,
}

#[derive(Default)]
struct Cache {
    cols: HashMap<(u64, u8, u32, u32), Col>,
    bytes: u64,
    clock: u64,
}

struct Col {
    buf: Arc<wgpu::Buffer>,
    bytes: u64,
    /// Fixed-point scale of a value column: values are stored times 2^e.
    e: i32,
    used: u64,
}

static G: OnceLock<Result<Gpu, String>> = OnceLock::new();

fn device() -> Result<&'static Gpu, String> {
    G.get_or_init(Gpu::open).as_ref().map_err(|e| e.clone())
}

/// `/metrics` field: mode, the adapter if it was opened (never opens it), and the counters.
pub fn metrics_json() -> String {
    let dev = match G.get() {
        Some(Ok(g)) => format!("\"{}\"", crate::server::json_escape(&format!("{} ({:?}, {:?})", g.info.name, g.info.backend, g.info.device_type))),
        Some(Err(e)) => format!("\"unavailable: {}\"", crate::server::json_escape(e)),
        None => "null".into(),
    };
    let l = |a: &AtomicU64| a.load(Ordering::Relaxed);
    format!(
        "{{\"mode\":\"{:?}\",\"adapter\":{dev},\"queries\":{},\"rows\":{},\"upload_mb\":{:.1},\"gpu_ms\":{:.1},\"fallbacks\":{}}}",
        settings().mode,
        l(&QUERIES),
        l(&ROWS),
        l(&UPLOAD_BYTES) as f64 / 1048576.0,
        l(&GPU_US) as f64 / 1000.0,
        l(&FALLBACKS)
    )
}

impl Gpu {
    fn open() -> Result<Gpu, String> {
        let instance = wgpu::Instance::new(&wgpu::InstanceDescriptor { backends: wgpu::Backends::from_env().unwrap_or_default(), ..Default::default() });
        let adapter = pollster::block_on(instance.request_adapter(&wgpu::RequestAdapterOptions {
            power_preference: wgpu::PowerPreference::HighPerformance,
            compatible_surface: None,
            force_fallback_adapter: false,
        }))
        .ok_or("no GPU adapter found")?;
        let info = adapter.get_info();
        let limits = adapter.limits();
        let (device, queue) = pollster::block_on(adapter.request_device(
            &wgpu::DeviceDescriptor { label: Some("speedydb"), required_features: wgpu::Features::empty(), required_limits: limits.clone(), memory_hints: wgpu::MemoryHints::Performance },
            None,
        ))
        .map_err(|e| format!("GPU device: {e}"))?;
        let max_binding = (limits.max_storage_buffer_binding_size as u64).min(limits.max_buffer_size);
        // Errors the scopes below do not catch are logged, never a panic in the server.
        device.on_uncaptured_error(Box::new(|e| eprintln!("gpu: {e}")));
        device.push_error_scope(wgpu::ErrorFilter::Validation);
        let entry = |binding: u32, ty: wgpu::BufferBindingType| wgpu::BindGroupLayoutEntry {
            binding,
            visibility: wgpu::ShaderStages::COMPUTE,
            ty: wgpu::BindingType::Buffer { ty, has_dynamic_offset: false, min_binding_size: None },
            count: None,
        };
        let ro = wgpu::BufferBindingType::Storage { read_only: true };
        let layout = device.create_bind_group_layout(&wgpu::BindGroupLayoutDescriptor {
            label: Some("agg"),
            entries: &[
                entry(0, wgpu::BufferBindingType::Uniform),
                entry(1, ro),
                entry(2, ro),
                entry(3, ro),
                entry(4, ro),
                entry(5, ro),
                entry(6, wgpu::BufferBindingType::Storage { read_only: false }),
            ],
        });
        let pl = device.create_pipeline_layout(&wgpu::PipelineLayoutDescriptor { label: Some("agg"), bind_group_layouts: &[&layout], push_constant_ranges: &[] });
        let module = device.create_shader_module(wgpu::ShaderModuleDescriptor { label: Some("agg.wgsl"), source: wgpu::ShaderSource::Wgsl(include_str!("agg.wgsl").into()) });
        let pipe = |entry: &str| {
            device.create_compute_pipeline(&wgpu::ComputePipelineDescriptor {
                label: Some(entry),
                layout: Some(&pl),
                module: &module,
                entry_point: Some(entry),
                compilation_options: Default::default(),
                cache: None,
            })
        };
        let (pass1, pass2) = (pipe("pass1"), pipe("pass2"));
        let dummy = device.create_buffer_init(&wgpu::util::BufferInitDescriptor { label: Some("dummy"), contents: &[0u8; 16], usage: wgpu::BufferUsages::STORAGE });
        if let Some(e) = pollster::block_on(device.pop_error_scope()) {
            return Err(format!("GPU kernels: {e}"));
        }
        Ok(Gpu { device, queue, info, max_binding, layout, pass1, pass2, dummy, cache: Mutex::new(Cache::default()) })
    }

    fn software(&self) -> bool {
        self.info.device_type == wgpu::DeviceType::Cpu
    }

    fn budget() -> u64 {
        (std::env::var("SPEEDYDB_GPU_VRAM_MB").ok().and_then(|v| v.parse().ok()).unwrap_or(4096u64)) << 20
    }

    /// Granules per segment of a part (a segment's widest column fits one binding).
    fn seg_granules(&self) -> usize {
        let n = ((self.max_binding / 16) as usize / GRANULE).max(1);
        // tests: parts of a few granules still span several segments
        if cfg!(test) { n.min(2) } else { n }
    }
}

/// One line on the device and what it did: `speedydb gpu`, the server's start-up log.
pub fn describe() -> String {
    let s = settings();
    let dev = match device() {
        Ok(g) => format!(
            "{} ({:?}, {:?}{}), max binding {} MB",
            g.info.name,
            g.info.backend,
            g.info.device_type,
            if g.software() { ", software: correctness only" } else { "" },
            g.max_binding >> 20
        ),
        Err(e) => format!("unavailable: {e}"),
    };
    format!(
        "gpu {:?}: {dev}; {} queries, {} rows, {:.1} MB uploaded, {:.1} ms on the GPU, {} fallbacks",
        s.mode,
        QUERIES.load(Ordering::Relaxed),
        ROWS.load(Ordering::Relaxed),
        UPLOAD_BYTES.load(Ordering::Relaxed) as f64 / 1048576.0,
        GPU_US.load(Ordering::Relaxed) as f64 / 1000.0,
        FALLBACKS.load(Ordering::Relaxed)
    )
}

/// Checked at server start: `required` without a usable GPU is an error.
pub fn startup() -> Result<(), String> {
    let s = settings();
    if s.mode == Mode::Off {
        return Ok(());
    }
    match device() {
        Ok(g) if g.software() && !s.allow_software => {
            if s.mode == Mode::Required {
                return Err(format!("SPEEDYDB_GPU=required, but the only adapter is a software rasterizer ({}); set SPEEDYDB_GPU_ALLOW_SOFTWARE=1 to test with it", g.info.name));
            }
            Ok(())
        }
        Ok(_) => Ok(()),
        Err(e) if s.mode == Mode::Required => Err(format!("SPEEDYDB_GPU=required: {e}")),
        Err(_) => Ok(()),
    }
}

/// Whether an aggregation scanning `rows` rows should use the GPU: Ok(None) for the CPU.
pub fn wanted(rows: u64) -> Result<Option<Mode>, String> {
    let s = settings();
    if s.mode == Mode::Off || rows == 0 || (s.mode == Mode::Auto && rows < s.min_rows) {
        return Ok(None);
    }
    match device() {
        Ok(g) if g.software() && !s.allow_software => match s.mode {
            Mode::Required => Err("SPEEDYDB_GPU=required with a software adapter".into()),
            _ => Ok(None),
        },
        Ok(_) => Ok(Some(s.mode)),
        Err(e) if s.mode == Mode::Required => Err(format!("SPEEDYDB_GPU=required: {e}")),
        Err(_) => Ok(None),
    }
}

/// The order-preserving 64-bit key of a value (NaN: the one reserved key; -0 as +0).
fn key(x: f64) -> u64 {
    if x.is_nan() {
        return u64::MAX;
    }
    let b = if x == 0.0 { 0u64 } else { x.to_bits() };
    if b >> 63 == 1 { !b } else { b | 1 << 63 }
}

fn unkey(k: u64) -> f64 {
    f64::from_bits(if k >> 63 == 1 { k ^ 1 << 63 } else { !k })
}

/// x times 2^e, in steps the f64 range allows.
fn ldexp(mut x: f64, mut e: i32) -> f64 {
    while e > 1000 {
        x *= 2f64.powi(1000);
        e -= 1000;
    }
    while e < -1000 {
        x *= 2f64.powi(-1000);
        e += 1000;
    }
    x * 2f64.powi(e)
}

/// The scale of a value segment: its largest finite magnitude times 2^e stays below 2^62.
fn scale_for(vals: &[f64]) -> i32 {
    let m = vals.iter().filter(|x| x.is_finite()).fold(0f64, |a, x| a.max(x.abs()));
    if m == 0.0 {
        return 0;
    }
    let exp = ((m.to_bits() >> 52) & 0x7ff) as i32 - 1023; // m < 2^(exp+1)
    62 - (exp + 1)
}

/// A part's granules to aggregate on the GPU.
pub struct Work<'a> {
    pub part: &'a DashPart,
    pub granules: Vec<usize>,
}

/// Grouped totals of `work`'s rows into `ngroups * nb` cells (index::Cells' dense order).
pub fn agg(work: &[Work], req: &AggReq, ngroups: usize, nb: usize) -> Result<Vec<Acc>, String> {
    let g = device()?;
    let t_start = std::time::Instant::now();
    let ncells = ngroups.max(1) * nb;
    if ncells > MAX_CELLS || req.buckets.len() > 4 || req.m2 {
        return Err("not a GPU aggregation".into());
    }
    let mut cache = g.cache.lock().unwrap();
    cache.clock += 1;
    let now = cache.clock;
    let gps = g.seg_granules();
    // segments with work: (part, segment, slices)
    let mut segs: Vec<(&DashPart, usize, Vec<[u32; 2]>)> = Vec::new();
    let mut rows = 0u64;
    for w in work {
        let mut by: std::collections::BTreeMap<usize, Vec<[u32; 2]>> = Default::default();
        for &gi in &w.granules {
            let seg = gi / gps;
            let base = w.part.granules[seg * gps].start;
            let gr = &w.part.granules[gi];
            let off = (gr.start - base) as u32;
            rows += gr.len as u64;
            let s = by.entry(seg).or_default();
            let mut a = 0;
            while a < gr.len {
                s.push([off + a, SLICE.min(gr.len - a)]);
                a += SLICE;
            }
        }
        segs.extend(by.into_iter().map(|(seg, sl)| (w.part, seg, sl)));
    }
    // columns resident (uploaded on first use)
    let count_only = req.count_only;
    let mut bound = Vec::with_capacity(segs.len());
    let mut e_min = i32::MAX;
    for (p, seg, _) in &segs {
        let t = resident(g, &mut cache, now, p, 0, 0, *seg)?;
        let v = if count_only { None } else { Some(resident(g, &mut cache, now, p, 1, req.v as u32, *seg)?) };
        let gc = match req.g {
            Some(j) => Some(resident(g, &mut cache, now, p, 2, j as u32, *seg)?.0),
            None => None,
        };
        if let Some((_, e)) = &v {
            e_min = e_min.min(*e);
        }
        bound.push((t.0, v, gc));
    }
    drop(cache);
    let e_q = if e_min == i32::MAX { 0 } else { e_min };
    // keys as a bitset
    // (keys filter group ids: without a group column there are none, as on the CPU's scans)
    let keys: Option<Vec<u32>> = req.keys.as_ref().filter(|_| req.g.is_some()).map(|k| {
        let n = k.iter().map(|&x| x as usize + 1).max().unwrap_or(0);
        let mut b = vec![0u32; n.div_ceil(32).max(1)];
        for &x in k {
            b[x as usize / 32] |= 1 << (x % 32);
        }
        b
    });
    let keys_buf = keys.as_ref().map(|b| g.device.create_buffer_init(&wgpu::util::BufferInitDescriptor { label: Some("keys"), contents: bytemuck::cast_slice(b), usage: wgpu::BufferUsages::STORAGE }));
    // cells, min words at their identity
    let mut init = vec![0u32; ncells * WORDS];
    for c in 0..ncells {
        init[c * WORDS + 12] = u32::MAX;
        init[c * WORDS + 13] = u32::MAX;
    }
    let cell_bytes = (ncells * WORDS * 4) as u64;
    let cells = g.device.create_buffer_init(&wgpu::util::BufferInitDescriptor {
        label: Some("cells"),
        contents: bytemuck::cast_slice(&init),
        usage: wgpu::BufferUsages::STORAGE | wgpu::BufferUsages::COPY_SRC,
    });
    let back = g.device.create_buffer(&wgpu::BufferDescriptor { label: Some("back"), size: cell_bytes, usage: wgpu::BufferUsages::MAP_READ | wgpu::BufferUsages::COPY_DST, mapped_at_creation: false });
    let biased = |t: i64| (t as u64) ^ (1 << 63);
    let mut groups = Vec::with_capacity(segs.len());
    for ((_, _, slices), (t, v, gc)) in segs.iter().zip(&bound) {
        let shift = v.as_ref().map_or(0, |(_, e)| (*e - e_q) as u32);
        let mut prm = Vec::with_capacity(192);
        let put64 = |b: &mut Vec<u8>, x: u64| b.extend_from_slice(&x.to_le_bytes());
        let put32 = |b: &mut Vec<u8>, x: u32| b.extend_from_slice(&x.to_le_bytes());
        put64(&mut prm, biased(req.t0.unwrap_or(i64::MIN)));
        put64(&mut prm, biased(req.t1.unwrap_or(i64::MAX)));
        put64(&mut prm, key(req.vmin.unwrap_or(0.0)));
        for x in [
            req.vmin.is_some() as u32,
            count_only as u32,
            req.g.is_some() as u32,
            keys.is_some() as u32,
            nb as u32,
            req.buckets.len() as u32,
            shift,
            ncells as u32,
            slices.len() as u32,
            if ncells <= LOCAL_MAX { ncells as u32 } else { 0 },
        ] {
            put32(&mut prm, x);
        }
        for k in 0..4 {
            match req.buckets.get(k) {
                Some(b) => {
                    put64(&mut prm, biased(b.o));
                    put64(&mut prm, b.w as u64);
                    put32(&mut prm, b.m as u32);
                }
                None => {
                    put64(&mut prm, 0);
                    put64(&mut prm, 1);
                    put32(&mut prm, 0);
                }
            }
            for _ in 0..3 {
                put32(&mut prm, 0);
            }
        }
        debug_assert_eq!(prm.len(), 192);
        let params = g.device.create_buffer_init(&wgpu::util::BufferInitDescriptor { label: Some("params"), contents: &prm, usage: wgpu::BufferUsages::UNIFORM });
        let sl = g.device.create_buffer_init(&wgpu::util::BufferInitDescriptor { label: Some("slices"), contents: bytemuck::cast_slice(slices), usage: wgpu::BufferUsages::STORAGE });
        let vb: &wgpu::Buffer = v.as_ref().map_or(&g.dummy, |(b, _)| b);
        let gb: &wgpu::Buffer = gc.as_deref().unwrap_or(&g.dummy);
        let kb: &wgpu::Buffer = keys_buf.as_ref().unwrap_or(&g.dummy);
        let bg = g.device.create_bind_group(&wgpu::BindGroupDescriptor {
            label: Some("agg"),
            layout: &g.layout,
            entries: &[
                wgpu::BindGroupEntry { binding: 0, resource: params.as_entire_binding() },
                wgpu::BindGroupEntry { binding: 1, resource: sl.as_entire_binding() },
                wgpu::BindGroupEntry { binding: 2, resource: t.as_entire_binding() },
                wgpu::BindGroupEntry { binding: 3, resource: vb.as_entire_binding() },
                wgpu::BindGroupEntry { binding: 4, resource: gb.as_entire_binding() },
                wgpu::BindGroupEntry { binding: 5, resource: kb.as_entire_binding() },
                wgpu::BindGroupEntry { binding: 6, resource: cells.as_entire_binding() },
            ],
        });
        groups.push((bg, slices.len() as u32));
    }
    g.device.push_error_scope(wgpu::ErrorFilter::OutOfMemory);
    g.device.push_error_scope(wgpu::ErrorFilter::Validation);
    let mut enc = g.device.create_command_encoder(&wgpu::CommandEncoderDescriptor { label: Some("agg") });
    let passes: &[&wgpu::ComputePipeline] = if count_only { &[&g.pass1] } else { &[&g.pass1, &g.pass2] };
    for pipe in passes {
        let mut pass = enc.begin_compute_pass(&wgpu::ComputePassDescriptor { label: Some("agg"), timestamp_writes: None });
        pass.set_pipeline(pipe);
        for (bg, n) in &groups {
            pass.set_bind_group(0, bg, &[]);
            pass.dispatch_workgroups((*n).min(65535), n.div_ceil(65535), 1);
        }
    }
    enc.copy_buffer_to_buffer(&cells, 0, &back, 0, cell_bytes);
    g.queue.submit(Some(enc.finish()));
    let slice = back.slice(..);
    let (tx, rx) = std::sync::mpsc::channel();
    slice.map_async(wgpu::MapMode::Read, move |r| {
        let _ = tx.send(r);
    });
    g.device.poll(wgpu::Maintain::Wait);
    let val = pollster::block_on(g.device.pop_error_scope());
    let oom = pollster::block_on(g.device.pop_error_scope());
    if let Some(e) = val.or(oom) {
        return Err(format!("GPU: {e}"));
    }
    rx.recv().map_err(|_| "GPU readback dropped")?.map_err(|e| format!("GPU readback: {e}"))?;
    let words: Vec<u32> = bytemuck::cast_slice(&slice.get_mapped_range()).to_vec();
    back.unmap();
    let out = (0..ncells)
        .map(|c| {
            let w = &words[c * WORDS..(c + 1) * WORDS];
            let u64_at = |i: usize| w[i] as u64 | (w[i + 1] as u64) << 32;
            let u96_at = |i: usize| w[i] as u128 | (w[i + 1] as u128) << 32 | (w[i + 2] as u128) << 64;
            let count = u64_at(0);
            if count_only {
                return Acc { count, vn: count, sum: 0.0, min: if count > 0 { 0.0 } else { f64::INFINITY }, max: if count > 0 { 0.0 } else { f64::NEG_INFINITY }, ..Acc::default() };
            }
            let vn = u64_at(2);
            let (pinf, ninf) = (w[10], w[11]);
            let sum = match (pinf > 0, ninf > 0) {
                (true, true) => f64::NAN,
                (true, false) => f64::INFINITY,
                (false, true) => f64::NEG_INFINITY,
                _ => ldexp((u96_at(4) as i128 - u96_at(7) as i128) as f64, -e_q),
            };
            let (min, max) = if vn == 0 { (f64::INFINITY, f64::NEG_INFINITY) } else { (unkey((w[12] as u64) << 32 | w[13] as u64), unkey((w[14] as u64) << 32 | w[15] as u64)) };
            Acc { count, vn, sum, min, max, ..Acc::default() }
        })
        .collect();
    QUERIES.fetch_add(1, Ordering::Relaxed);
    ROWS.fetch_add(rows, Ordering::Relaxed);
    GPU_US.fetch_add(t_start.elapsed().as_micros() as u64, Ordering::Relaxed);
    Ok(out)
}

/// Column `col` of `kind` (0 time, 1 value, 2 group) of segment `seg` of part `p` in GPU
/// memory, uploaded if it is not there; and its fixed-point scale (values).
fn resident(g: &Gpu, cache: &mut Cache, now: u64, p: &DashPart, kind: u8, col: u32, seg: usize) -> Result<(Arc<wgpu::Buffer>, i32), String> {
    let k = (p.cache_id(), kind, col, seg as u32);
    if let Some(c) = cache.cols.get_mut(&k) {
        c.used = now;
        return Ok((c.buf.clone(), c.e));
    }
    use rayon::prelude::*;
    let gps = g.seg_granules();
    let gis: Vec<usize> = (seg * gps..((seg + 1) * gps).min(p.granules.len())).collect();
    let (bytes, e): (Vec<u8>, i32) = match kind {
        0 => {
            let parts = gis
                .par_iter()
                .map(|&gi| -> Result<Vec<u64>, String> {
                    let (mut out, mut raw) = (Vec::<i64>::new(), Vec::new());
                    p.read_granule_into(gi, 0, &mut out, &mut raw)?;
                    Ok(out.into_iter().map(|t| (t as u64) ^ (1 << 63)).collect())
                })
                .collect::<Result<Vec<_>, _>>()?;
            (bytemuck::cast_slice(&parts.concat()).to_vec(), 0)
        }
        1 => {
            let vals = gis
                .par_iter()
                .map(|&gi| -> Result<Vec<f64>, String> {
                    let (mut out, mut raw) = (Vec::<f64>::new(), Vec::new());
                    p.read_granule_into(gi, 1 + col as usize, &mut out, &mut raw)?;
                    Ok(out)
                })
                .collect::<Result<Vec<_>, _>>()?
                .concat();
            let e = scale_for(&vals);
            let words: Vec<[u64; 2]> = vals.par_iter().map(|&x| [if x.is_finite() { ldexp(x, e).round() as i64 as u64 } else { 0 }, key(x)]).collect();
            (bytemuck::cast_slice(&words).to_vec(), e)
        }
        _ => {
            let parts = gis
                .par_iter()
                .map(|&gi| -> Result<Vec<u32>, String> {
                    let (mut out, mut raw) = (Vec::<u32>::new(), Vec::new());
                    p.read_granule_into(gi, 1 + p.nv + col as usize, &mut out, &mut raw)?;
                    Ok(out)
                })
                .collect::<Result<Vec<_>, _>>()?;
            (bytemuck::cast_slice(&parts.concat()).to_vec(), 0)
        }
    };
    let size = (bytes.len() as u64).max(16);
    let budget = Gpu::budget();
    if size > budget {
        return Err("column larger than the GPU memory budget".into());
    }
    // least recently used out (never what this query already holds)
    while cache.bytes + size > budget {
        let Some((&old, _)) = cache.cols.iter().filter(|(_, c)| c.used < now).min_by_key(|(_, c)| c.used) else {
            return Err("GPU memory budget full".into());
        };
        let c = cache.cols.remove(&old).unwrap();
        cache.bytes -= c.bytes;
    }
    let mut bytes = bytes;
    bytes.resize(size as usize, 0);
    let buf = Arc::new(g.device.create_buffer_init(&wgpu::util::BufferInitDescriptor { label: Some("col"), contents: &bytes, usage: wgpu::BufferUsages::STORAGE }));
    UPLOAD_BYTES.fetch_add(size, Ordering::Relaxed);
    cache.bytes += size;
    cache.cols.insert(k, Col { buf: buf.clone(), bytes: size, e, used: now });
    Ok((buf, e))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_order_like_f64() {
        let xs = [f64::NEG_INFINITY, -1e300, -2.5, -1e-300, -0.0, 0.0, 1e-310, 3.0, 1e300, f64::INFINITY];
        for w in xs.windows(2) {
            assert!(key(w[0]) <= key(w[1]), "{} {}", w[0], w[1]);
        }
        for &x in &xs {
            assert_eq!(unkey(key(x)), if x == 0.0 { 0.0 } else { x });
        }
        assert_eq!(key(f64::NAN), u64::MAX);
        assert_eq!(key(f64::INFINITY), 0xfff0_0000_0000_0000);
        assert_eq!(key(f64::NEG_INFINITY), 0x000f_ffff_ffff_ffff);
        assert!(key(f64::INFINITY) < u64::MAX);
    }

    #[test]
    fn scale_keeps_values_below_2_62() {
        for m in [1.0, 0.75, 1e-9, 123456.789, 1e18, 4e300] {
            let e = scale_for(&[m, -m / 3.0]);
            let f = ldexp(m, e);
            assert!(f < 2f64.powi(62) && f >= 2f64.powi(60), "{m} {e} {f}");
        }
        assert_eq!(scale_for(&[0.0, f64::NAN]), 0);
    }
}
