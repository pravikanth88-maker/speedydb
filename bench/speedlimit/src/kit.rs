//! Threads, timing, SIMD choice, number blocks and the partitioned GROUP BY used by both tests.
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::time::Instant;

pub static AVX2: AtomicBool = AtomicBool::new(false);

#[cfg(target_arch = "x86_64")]
pub fn has_avx2() -> bool {
    is_x86_feature_detected!("avx2")
}
#[cfg(not(target_arch = "x86_64"))]
pub fn has_avx2() -> bool {
    false
}

/// One loop, compiled twice: for any CPU (the reference) and with AVX2. Chosen at run time.
macro_rules! simd {
    ($name:ident, ($($a:ident: $t:ty),*) -> $r:ty, $body:block) => {
        pub fn $name($($a: $t),*) -> $r {
            #[inline(always)]
            fn plain($($a: $t),*) -> $r $body
            #[cfg(target_arch = "x86_64")]
            {
                #[target_feature(enable = "avx2,bmi2,popcnt")]
                fn wide($($a: $t),*) -> $r { plain($($a),*) }
                if AVX2.load(Relaxed) {
                    return unsafe { wide($($a),*) };
                }
            }
            plain($($a),*)
        }
    };
}

simd!(sum_i16, (v: &[i16]) -> i64, { v.chunks(32768).map(|c| c.iter().map(|&x| x as i32).sum::<i32>() as i64).sum() });
simd!(sum_u8, (v: &[u8]) -> u64, { v.chunks(1 << 20).map(|c| c.iter().map(|&x| x as u32).sum::<u32>() as u64).sum() });
simd!(sum_u16, (v: &[u16]) -> u64, { v.chunks(32768).map(|c| c.iter().map(|&x| x as u32).sum::<u32>() as u64).sum() });
simd!(sum_u32, (v: &[u32]) -> u64, { v.iter().map(|&x| x as u64).sum() });
// exact sum of i64 as (low halves, high halves of the sign-flipped value)
simd!(sum_i64_parts, (v: &[i64]) -> (u64, u64), {
    let (mut lo, mut hi) = (0u64, 0u64);
    for &x in v {
        let u = (x as u64) ^ (1 << 63);
        lo += u & 0xffff_ffff;
        hi += u >> 32;
    }
    (lo, hi)
});
simd!(count_ne_i16, (v: &[i16], k: i16) -> u64, { v.chunks(32768).map(|c| c.iter().map(|&x| (x != k) as u16).sum::<u16>() as u64).sum() });
simd!(count_eq_i64, (v: &[i64], k: i64) -> u64, { v.iter().map(|&x| (x == k) as u64).sum() });
simd!(min_i64, (v: &[i64]) -> i64, { v.iter().fold(i64::MAX, |a, &x| if x < a { x } else { a }) });

pub fn sum_i64(v: &[i64]) -> i128 {
    let (lo, hi) = sum_i64_parts(v);
    lo as i128 + ((hi as i128) << 32) - ((v.len() as i128) << 63)
}

// ---- threads --------------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
pub enum Split {
    /// Equal shares, fixed before the start.
    Equal,
    /// Small pieces from a shared queue; faster cores take more.
    Queue(usize),
}

/// Runs `f(thread, next_range)` on `threads` threads over `0..n`.
pub fn par<T: Send>(threads: usize, n: usize, split: Split, f: impl Fn(usize, &mut dyn FnMut() -> Option<Range<usize>>) -> T + Sync) -> Vec<T> {
    let at = AtomicUsize::new(0);
    std::thread::scope(|s| {
        let hs: Vec<_> = (0..threads)
            .map(|t| {
                let (f, at) = (&f, &at);
                s.spawn(move || {
                    let mut once = true;
                    f(t, &mut || match split {
                        Split::Equal => std::mem::take(&mut once).then(|| n * t / threads..n * (t + 1) / threads),
                        Split::Queue(c) => {
                            let a = at.fetch_add(c, Relaxed);
                            (a < n).then(|| a..(a + c).min(n))
                        }
                    })
                })
            })
            .collect();
        hs.into_iter().map(|h| h.join().unwrap()).collect()
    })
}

/// Best and worst of `reps` runs in ms, with the last answer.
pub fn best<T>(reps: usize, mut f: impl FnMut() -> T) -> (f64, f64, T) {
    let (mut lo, mut hi, mut out) = (f64::MAX, 0f64, None);
    for _ in 0..reps {
        let t = Instant::now();
        let r = std::hint::black_box(f());
        let ms = t.elapsed().as_secs_f64() * 1e3;
        lo = lo.min(ms);
        hi = hi.max(ms);
        out = Some(r);
    }
    (lo, hi, out.unwrap())
}

// ---- number blocks: distance from the block's minimum in 0, 1, 2, 4 or 8 whole bytes ---------

pub enum Enc {
    One,
    B1(Vec<u8>),
    B2(Vec<u16>),
    B4(Vec<u32>),
    B8(Vec<u64>),
}
pub struct Block {
    pub min: i64,
    pub max: i64,
    pub n: usize,
    pub enc: Enc,
}

pub fn encode(v: &[i64]) -> Block {
    let (min, max) = v.iter().fold((i64::MAX, i64::MIN), |(a, b), &x| (a.min(x), b.max(x)));
    let d = |x: i64| x.wrapping_sub(min) as u64;
    let enc = match d(max) {
        0 => Enc::One,
        r if r < 1 << 8 => Enc::B1(v.iter().map(|&x| d(x) as u8).collect()),
        r if r < 1 << 16 => Enc::B2(v.iter().map(|&x| d(x) as u16).collect()),
        r if r < 1 << 32 => Enc::B4(v.iter().map(|&x| d(x) as u32).collect()),
        _ => Enc::B8(v.iter().map(|&x| d(x)).collect()),
    };
    Block { min, max, n: v.len(), enc }
}

impl Block {
    pub fn bytes(&self) -> usize {
        self.n * match self.enc { Enc::One => 0, Enc::B1(_) => 1, Enc::B2(_) => 2, Enc::B4(_) => 4, Enc::B8(_) => 8 }
    }
    pub fn sum(&self) -> i128 {
        let base = self.min as i128 * self.n as i128;
        base + match &self.enc {
            Enc::One => 0,
            Enc::B1(v) => sum_u8(v) as i128,
            Enc::B2(v) => sum_u16(v) as i128,
            Enc::B4(v) => sum_u32(v) as i128,
            Enc::B8(v) => v.iter().map(|&x| x as i128).sum(),
        }
    }
    pub fn count_eq(&self, k: i64) -> u64 {
        if k < self.min || k > self.max {
            return 0;
        }
        let d = k.wrapping_sub(self.min) as u64;
        match &self.enc {
            Enc::One => self.n as u64,
            Enc::B1(v) => eq_u8(v, d as u8),
            Enc::B2(v) => eq_u16(v, d as u16),
            Enc::B4(v) => eq_u32(v, d as u32),
            Enc::B8(v) => eq_u64(v, d),
        }
    }
}
simd!(eq_u8, (v: &[u8], k: u8) -> u64, { v.chunks(255).map(|c| c.iter().map(|&x| (x == k) as u8).sum::<u8>() as u64).sum() });
simd!(eq_u16, (v: &[u16], k: u16) -> u64, { v.chunks(32768).map(|c| c.iter().map(|&x| (x == k) as u16).sum::<u16>() as u64).sum() });
simd!(eq_u32, (v: &[u32], k: u32) -> u64, { v.iter().map(|&x| (x == k) as u64).sum() });
simd!(eq_u64, (v: &[u64], k: u64) -> u64, { v.iter().map(|&x| (x == k) as u64).sum() });

// ---- GROUP BY key, COUNT(*) -----------------------------------------------------------------

pub trait Key: Copy + PartialEq + Send + Sync + Default {
    fn hash(self) -> u64;
}
#[inline(always)]
fn mix(x: u64) -> u64 {
    let m = (x as u128).wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835);
    (m as u64) ^ ((m >> 64) as u64)
}
impl Key for u64 {
    #[inline(always)]
    fn hash(self) -> u64 {
        mix(self ^ 0x5851_F42D_4C95_7F2D).wrapping_mul(0x9E37_79B9_7F4A_7C15)
    }
}
impl Key for u32 {
    #[inline(always)]
    fn hash(self) -> u64 {
        (self as u64).hash()
    }
}
/// A number and a text code, in 12 bytes.
#[derive(Clone, Copy, PartialEq, Default)]
#[repr(C, packed(4))]
pub struct Pair(pub u64, pub u32);
impl Key for Pair {
    #[inline(always)]
    fn hash(self) -> u64 {
        let (a, b) = (self.0, self.1);
        (a ^ mix(b as u64 + 1)).hash()
    }
}

#[derive(Clone, Copy, Default)]
#[repr(C)]
pub struct Rec<K> {
    pub k: K,
    pub c: u32,
}

pub struct Table<K> {
    pub slots: Vec<Rec<K>>,
    pub used: usize,
    skip: u32,
}
impl<K: Key> Table<K> {
    /// `skip`: leading hash bits already used to choose the partition.
    pub fn new(cap: usize, skip: u32) -> Self {
        Table { slots: vec![Rec::default(); cap.next_power_of_two().max(16)], used: 0, skip }
    }
    pub fn reset(&mut self, cap: usize) {
        self.slots.clear();
        self.slots.resize(cap.next_power_of_two().max(16), Rec::default());
        self.used = 0;
    }
    #[inline(always)]
    pub fn add(&mut self, k: K, c: u32) {
        let m = self.slots.len() - 1;
        let mut i = ((k.hash() << self.skip) >> 32) as usize & m;
        loop {
            let s = unsafe { self.slots.get_unchecked_mut(i) };
            if s.c == 0 {
                *s = Rec { k, c };
                self.used += 1;
                if self.used * 2 > m {
                    self.grow();
                }
                return;
            }
            if s.k == k {
                s.c += c;
                return;
            }
            i = (i + 1) & m;
        }
    }
    #[cold]
    fn grow(&mut self) {
        let old = std::mem::replace(&mut self.slots, Vec::new());
        self.reset(old.len() * 2);
        for r in old {
            if r.c > 0 {
                self.add(r.k, r.c);
            }
        }
    }
}

pub type Bufs<K> = Vec<Vec<Vec<Rec<K>>>>; // [thread][partition], kept between repeats
pub fn bufs<K: Key>(threads: usize, bits: u32) -> Bufs<K> {
    (0..threads).map(|_| (0..1usize << bits).map(|_| Vec::new()).collect()).collect()
}

/// Rows are spread over `2^bits` partitions by hash, then each partition is counted in a small
/// table. `runs`: equal neighbouring keys become one record. Returns (groups, ten largest).
pub fn group_top<K: Key>(threads: usize, n: usize, bits: u32, runs: bool, b: &mut Bufs<K>, get: impl Fn(usize) -> Option<K> + Sync) -> (u64, Vec<(u32, K)>) {
    let cells: Vec<std::sync::Mutex<&mut Vec<Vec<Rec<K>>>>> = b.iter_mut().map(std::sync::Mutex::new).collect();
    par(threads, n, Split::Queue(1 << 16), |t, next| {
        let mut parts = cells[t].lock().unwrap();
        parts.iter_mut().for_each(|p| p.clear());
        while let Some(r) = next() {
            let mut cur: Option<Rec<K>> = None;
            for i in r {
                let Some(k) = get(i) else { continue };
                match &mut cur {
                    Some(x) if runs && x.k == k => x.c += 1,
                    _ => {
                        if let Some(x) = cur.replace(Rec { k, c: 1 }) {
                            unsafe { parts.get_unchecked_mut((x.k.hash() >> (64 - bits)) as usize) }.push(x);
                        }
                    }
                }
            }
            if let Some(x) = cur {
                parts[(x.k.hash() >> (64 - bits)) as usize].push(x);
            }
        }
    });
    drop(cells);
    let b = &*b;
    let out = par(threads, 1 << bits, Split::Queue(1), |_, next| {
        let (mut tab, mut top, mut groups) = (Table::<K>::new(1 << 12, bits), Vec::<(u32, K)>::new(), 0u64);
        while let Some(r) = next() {
            for p in r {
                let rows: usize = b.iter().map(|x| x[p].len()).sum();
                tab.reset((rows / 2).max(1024)); // smaller tables grow once too often and slow some partition counts by 2x
                for x in b {
                    x[p].iter().for_each(|r| tab.add(r.k, r.c));
                }
                groups += tab.used as u64;
                let low = if top.len() < 10 { 0 } else { top[9].0 };
                top.extend(tab.slots.iter().filter(|r| r.c > low).map(|r| (r.c, r.k)));
                top.sort_unstable_by(|a, b| b.0.cmp(&a.0));
                top.truncate(10);
            }
        }
        (groups, top)
    });
    let mut top: Vec<_> = out.iter().flat_map(|o| o.1.iter().copied()).collect();
    top.sort_unstable_by(|a, b| b.0.cmp(&a.0));
    top.truncate(10);
    (out.iter().map(|o| o.0).sum(), top)
}

pub struct Rng(pub u64);
impl Rng {
    #[inline(always)]
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}
