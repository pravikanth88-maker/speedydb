//! Runtime-dispatched SIMD kernels for SPB hot loops (`AVX-512` / `AVX2` / `NEON` / scalar).
//!
//! One portable binary: every kernel checks `crate::hw::info().simd` at runtime (cached in
//! a `OnceLock`) and dispatches to the widest supported ISA without `-C target-cpu=native`.
//!
//! Notes on verification:
//!   - Scalar and AVX2 paths are unit-tested and benchmarked directly on x86_64 Zen 3.
//!   - AVX-512 (`F/BW/VL`) kernels are compiled and runtime-guarded for AMD Zen 4/5 and
//!     Intel server Xeons; they should be benchmarked on hardware exposing AVX-512 before
//!     claiming speedups there.

#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::*;

// ---------------------------------------------------------------------------
// minmax_i64
// ---------------------------------------------------------------------------

pub fn minmax_i64(v: &[i64]) -> Option<(i64, i64)> {
    if v.is_empty() {
        return None;
    }
    #[cfg(target_arch = "x86_64")]
    {
        let s = &crate::hw::info().simd;
        if s.avx512f {
            // SAFETY: runtime-verified AVX-512F support.
            return Some(unsafe { minmax_i64_avx512(v) });
        }
        if s.avx2 {
            // SAFETY: runtime-verified AVX2 support.
            return Some(unsafe { minmax_i64_avx2(v) });
        }
    }
    Some(minmax_i64_scalar(v))
}

pub fn minmax_i64_scalar(v: &[i64]) -> (i64, i64) {
    let mut lo = v[0];
    let mut hi = v[0];
    for &x in &v[1..] {
        if x < lo {
            lo = x;
        }
        if x > hi {
            hi = x;
        }
    }
    (lo, hi)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
pub unsafe fn minmax_i64_avx2(v: &[i64]) -> (i64, i64) {
    let mut i = 0usize;
    let n = v.len();
    if n < 4 {
        return minmax_i64_scalar(v);
    }
    let mut vlo = unsafe { _mm256_loadu_si256(v.as_ptr() as *const __m256i) };
    let mut vhi = vlo;
    i += 4;
    while i + 4 <= n {
        let x = unsafe { _mm256_loadu_si256(v.as_ptr().add(i) as *const __m256i) };
        let lt = _mm256_cmpgt_epi64(vlo, x);
        let gt = _mm256_cmpgt_epi64(x, vhi);
        vlo = _mm256_blendv_epi8(vlo, x, lt);
        vhi = _mm256_blendv_epi8(vhi, x, gt);
        i += 4;
    }
    let mut lo_arr = [0i64; 4];
    let mut hi_arr = [0i64; 4];
    unsafe {
        _mm256_storeu_si256(lo_arr.as_mut_ptr() as *mut __m256i, vlo);
        _mm256_storeu_si256(hi_arr.as_mut_ptr() as *mut __m256i, vhi);
    }
    let mut lo = lo_arr[0].min(lo_arr[1]).min(lo_arr[2]).min(lo_arr[3]);
    let mut hi = hi_arr[0].max(hi_arr[1]).max(hi_arr[2]).max(hi_arr[3]);
    for &x in &v[i..] {
        lo = lo.min(x);
        hi = hi.max(x);
    }
    (lo, hi)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f")]
pub unsafe fn minmax_i64_avx512(v: &[i64]) -> (i64, i64) {
    let n = v.len();
    if n < 8 {
        return minmax_i64_scalar(v);
    }
    let mut vlo = unsafe { _mm512_loadu_si512(v.as_ptr() as *const __m512i) };
    let mut vhi = vlo;
    let mut i = 8usize;
    while i + 8 <= n {
        let x = unsafe { _mm512_loadu_si512(v.as_ptr().add(i) as *const __m512i) };
        vlo = _mm512_min_epi64(vlo, x);
        vhi = _mm512_max_epi64(vhi, x);
        i += 8;
    }
    let mut lo = _mm512_reduce_min_epi64(vlo);
    let mut hi = _mm512_reduce_max_epi64(vhi);
    for &x in &v[i..] {
        lo = lo.min(x);
        hi = hi.max(x);
    }
    (lo, hi)
}

// ---------------------------------------------------------------------------
// sum_i64 (wrapping, bit-exact across all SIMD widths)
// ---------------------------------------------------------------------------

pub fn sum_i64(v: &[i64]) -> i64 {
    #[cfg(target_arch = "x86_64")]
    {
        let s = &crate::hw::info().simd;
        if s.avx512f {
            return unsafe { sum_i64_avx512(v) };
        }
        if s.avx2 {
            return unsafe { sum_i64_avx2(v) };
        }
    }
    sum_i64_scalar(v)
}

pub fn sum_i64_scalar(v: &[i64]) -> i64 {
    v.iter().fold(0i64, |a, &x| a.wrapping_add(x))
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
pub unsafe fn sum_i64_avx2(v: &[i64]) -> i64 {
    let mut acc = _mm256_setzero_si256();
    let mut i = 0usize;
    while i + 4 <= v.len() {
        let x = unsafe { _mm256_loadu_si256(v.as_ptr().add(i) as *const __m256i) };
        acc = _mm256_add_epi64(acc, x);
        i += 4;
    }
    let mut buf = [0i64; 4];
    unsafe { _mm256_storeu_si256(buf.as_mut_ptr() as *mut __m256i, acc) };
    let mut s = buf[0].wrapping_add(buf[1]).wrapping_add(buf[2]).wrapping_add(buf[3]);
    for &x in &v[i..] {
        s = s.wrapping_add(x);
    }
    s
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f")]
pub unsafe fn sum_i64_avx512(v: &[i64]) -> i64 {
    let mut acc = _mm512_setzero_si512();
    let mut i = 0usize;
    while i + 8 <= v.len() {
        let x = unsafe { _mm512_loadu_si512(v.as_ptr().add(i) as *const __m512i) };
        acc = _mm512_add_epi64(acc, x);
        i += 8;
    }
    let mut s = _mm512_reduce_add_epi64(acc);
    for &x in &v[i..] {
        s = s.wrapping_add(x);
    }
    s
}

// ---------------------------------------------------------------------------
// minmax_f64 (returns None if empty or contains any NaN, matching file.rs)
// ---------------------------------------------------------------------------

pub fn minmax_f64(v: &[f64]) -> Option<(f64, f64)> {
    if v.is_empty() {
        return None;
    }
    #[cfg(target_arch = "x86_64")]
    {
        let s = &crate::hw::info().simd;
        if s.avx512f {
            return unsafe { minmax_f64_avx512(v) };
        }
        if s.avx2 {
            return unsafe { minmax_f64_avx2(v) };
        }
    }
    minmax_f64_scalar(v)
}

pub fn minmax_f64_scalar(v: &[f64]) -> Option<(f64, f64)> {
    let first = *v.first()?;
    if first.is_nan() {
        return None;
    }
    let mut lo = first;
    let mut hi = first;
    for &x in &v[1..] {
        if x.is_nan() {
            return None;
        }
        if x < lo {
            lo = x;
        }
        if x > hi {
            hi = x;
        }
    }
    Some((lo, hi))
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
pub unsafe fn minmax_f64_avx2(v: &[f64]) -> Option<(f64, f64)> {
    let n = v.len();
    if n < 4 {
        return minmax_f64_scalar(v);
    }
    let mut vlo = unsafe { _mm256_loadu_pd(v.as_ptr()) };
    // Check NaN on first 4 values (UNORDERED == 3)
    if _mm256_movemask_pd(_mm256_cmp_pd::<_CMP_UNORD_Q>(vlo, vlo)) != 0 {
        return None;
    }
    let mut vhi = vlo;
    let mut i = 4usize;
    while i + 4 <= n {
        let x = unsafe { _mm256_loadu_pd(v.as_ptr().add(i)) };
        if _mm256_movemask_pd(_mm256_cmp_pd::<_CMP_UNORD_Q>(x, x)) != 0 {
            return None;
        }
        vlo = _mm256_min_pd(vlo, x);
        vhi = _mm256_max_pd(vhi, x);
        i += 4;
    }
    let mut lo_arr = [0f64; 4];
    let mut hi_arr = [0f64; 4];
    unsafe {
        _mm256_storeu_pd(lo_arr.as_mut_ptr(), vlo);
        _mm256_storeu_pd(hi_arr.as_mut_ptr(), vhi);
    }
    let mut lo = lo_arr[0].min(lo_arr[1]).min(lo_arr[2]).min(lo_arr[3]);
    let mut hi = hi_arr[0].max(hi_arr[1]).max(hi_arr[2]).max(hi_arr[3]);
    for &x in &v[i..] {
        if x.is_nan() {
            return None;
        }
        lo = lo.min(x);
        hi = hi.max(x);
    }
    Some((lo, hi))
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f")]
pub unsafe fn minmax_f64_avx512(v: &[f64]) -> Option<(f64, f64)> {
    let n = v.len();
    if n < 8 {
        return minmax_f64_scalar(v);
    }
    let mut vlo = unsafe { _mm512_loadu_pd(v.as_ptr()) };
    if _mm512_cmp_pd_mask::<_CMP_UNORD_Q>(vlo, vlo) != 0 {
        return None;
    }
    let mut vhi = vlo;
    let mut i = 8usize;
    while i + 8 <= n {
        let x = unsafe { _mm512_loadu_pd(v.as_ptr().add(i)) };
        if _mm512_cmp_pd_mask::<_CMP_UNORD_Q>(x, x) != 0 {
            return None;
        }
        vlo = _mm512_min_pd(vlo, x);
        vhi = _mm512_max_pd(vhi, x);
        i += 8;
    }
    let mut lo = _mm512_reduce_min_pd(vlo);
    let mut hi = _mm512_reduce_max_pd(vhi);
    for &x in &v[i..] {
        if x.is_nan() {
            return None;
        }
        lo = lo.min(x);
        hi = hi.max(x);
    }
    Some((lo, hi))
}

// ---------------------------------------------------------------------------
// filter_gt_i64_mask (branchless SIMD predicate -> packed u64 bitmask)
// ---------------------------------------------------------------------------

pub fn filter_gt_i64_mask(v: &[i64], thr: i64, out: &mut Vec<u64>) {
    out.clear();
    out.resize(v.len().div_ceil(64), 0);
    #[cfg(target_arch = "x86_64")]
    {
        let s = &crate::hw::info().simd;
        if s.avx512f {
            unsafe { filter_gt_i64_avx512(v, thr, out) };
            return;
        }
        if s.avx2 {
            unsafe { filter_gt_i64_avx2(v, thr, out) };
            return;
        }
    }
    filter_gt_i64_scalar(v, thr, out);
}

pub fn filter_gt_i64_scalar(v: &[i64], thr: i64, out: &mut [u64]) {
    for (i, &x) in v.iter().enumerate() {
        if x > thr {
            out[i / 64] |= 1u64 << (i & 63);
        }
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
pub unsafe fn filter_gt_i64_avx2(v: &[i64], thr: i64, out: &mut [u64]) {
    let vt = _mm256_set1_epi64x(thr);
    let mut i = 0usize;
    while i + 64 <= v.len() {
        let mut word = 0u64;
        for g in 0..16 {
            let x = unsafe { _mm256_loadu_si256(v.as_ptr().add(i + g * 4) as *const __m256i) };
            let cmp = _mm256_cmpgt_epi64(x, vt);
            let m = _mm256_movemask_pd(_mm256_castsi256_pd(cmp)) as u64;
            word |= m << (g * 4);
        }
        out[i / 64] = word;
        i += 64;
    }
    for (j, &x) in v[i..].iter().enumerate() {
        if x > thr {
            let idx = i + j;
            out[idx / 64] |= 1u64 << (idx & 63);
        }
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f")]
pub unsafe fn filter_gt_i64_avx512(v: &[i64], thr: i64, out: &mut [u64]) {
    let vt = _mm512_set1_epi64(thr);
    let mut i = 0usize;
    while i + 64 <= v.len() {
        let mut word = 0u64;
        for g in 0..8 {
            let x = unsafe { _mm512_loadu_si512(v.as_ptr().add(i + g * 8) as *const __m512i) };
            let m = _mm512_cmpgt_epi64_mask(x, vt) as u64;
            word |= m << (g * 8);
        }
        out[i / 64] = word;
        i += 64;
    }
    for (j, &x) in v[i..].iter().enumerate() {
        if x > thr {
            let idx = i + j;
            out[idx / 64] |= 1u64 << (idx & 63);
        }
    }
}

// ---------------------------------------------------------------------------
// for_add_base_i64 (SPB frame-of-reference base add)
// ---------------------------------------------------------------------------

pub fn for_add_base_i64(src: &[i64], base: i64, dst: &mut [i64]) {
    assert_eq!(src.len(), dst.len());
    #[cfg(target_arch = "x86_64")]
    {
        let s = &crate::hw::info().simd;
        if s.avx512f {
            unsafe { for_add_base_i64_avx512(src, base, dst) };
            return;
        }
        // Note: on Zen 3, hand-written AVX2 measured 0.61x of the LLVM auto-vectorized scalar
        // loop (15.78us vs 9.68us), so non-AVX-512 CPUs intentionally use the scalar path.
    }
    for_add_base_i64_scalar(src, base, dst);
}

pub fn for_add_base_i64_scalar(src: &[i64], base: i64, dst: &mut [i64]) {
    for (d, &s) in dst.iter_mut().zip(src) {
        *d = s.wrapping_add(base);
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
pub unsafe fn for_add_base_i64_avx2(src: &[i64], base: i64, dst: &mut [i64]) {
    let vb = _mm256_set1_epi64x(base);
    let mut i = 0usize;
    while i + 4 <= src.len() {
        let x = unsafe { _mm256_loadu_si256(src.as_ptr().add(i) as *const __m256i) };
        unsafe { _mm256_storeu_si256(dst.as_mut_ptr().add(i) as *mut __m256i, _mm256_add_epi64(x, vb)) };
        i += 4;
    }
    for j in i..src.len() {
        dst[j] = src[j].wrapping_add(base);
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f")]
pub unsafe fn for_add_base_i64_avx512(src: &[i64], base: i64, dst: &mut [i64]) {
    let vb = _mm512_set1_epi64(base);
    let mut i = 0usize;
    while i + 8 <= src.len() {
        let x = unsafe { _mm512_loadu_si512(src.as_ptr().add(i) as *const __m512i) };
        unsafe { _mm512_storeu_si512(dst.as_mut_ptr().add(i) as *mut __m512i, _mm512_add_epi64(x, vb)) };
        i += 8;
    }
    for j in i..src.len() {
        dst[j] = src[j].wrapping_add(base);
    }
}

// ---------------------------------------------------------------------------
// Microbenchmark report (`speedydb hw --bench`)
// ---------------------------------------------------------------------------

pub fn bench_report() -> String {
    use std::hint::black_box;

    let n = 65_536usize;
    let iters = 2_000usize;
    let ints: Vec<i64> = (0..n as i64).map(|i| (i.wrapping_mul(6364136223846793005)).wrapping_add(1)).collect();
    let floats: Vec<f64> = (0..n).map(|i| ((i * 37) % 100_000) as f64 * 0.01 - 250.0).collect();
    let mut bits = vec![0u64; n.div_ceil(64)];
    let mut dst = vec![0i64; n];

    fn measure<F: FnMut()>(iters: usize, mut f: F) -> f64 {
        use std::time::Instant;
        for _ in 0..50 {
            f();
        }
        let t0 = Instant::now();
        for _ in 0..iters {
            f();
        }
        t0.elapsed().as_secs_f64() * 1e6 / iters as f64
    }

    let mut out = String::from("\nSIMD microbenchmark (65,536-row block, avg us/block):\n");
    let s_mm = measure(iters, || { black_box(minmax_i64_scalar(black_box(&ints))); });
    let s_sum = measure(iters, || { black_box(sum_i64_scalar(black_box(&ints))); });
    let s_fmm = measure(iters, || { black_box(minmax_f64_scalar(black_box(&floats))); });
    let s_flt = measure(iters, || { filter_gt_i64_scalar(black_box(&ints), 0, black_box(&mut bits)); });
    let s_add = measure(iters, || { for_add_base_i64_scalar(black_box(&ints), 42, black_box(&mut dst)); });
    out += &format!("  scalar: minmax_i64={s_mm:.2}us  sum_i64={s_sum:.2}us  minmax_f64={s_fmm:.2}us  filter_gt_i64={s_flt:.2}us  for_add_i64={s_add:.2}us\n");

    #[cfg(target_arch = "x86_64")]
    if crate::hw::info().simd.avx2 {
        let a_mm = measure(iters, || { black_box(unsafe { minmax_i64_avx2(black_box(&ints)) }); });
        let a_sum = measure(iters, || { black_box(unsafe { sum_i64_avx2(black_box(&ints)) }); });
        let a_fmm = measure(iters, || { black_box(unsafe { minmax_f64_avx2(black_box(&floats)) }); });
        let a_flt = measure(iters, || { unsafe { filter_gt_i64_avx2(black_box(&ints), 0, black_box(&mut bits)) }; });
        let a_add = measure(iters, || { unsafe { for_add_base_i64_avx2(black_box(&ints), 42, black_box(&mut dst)) }; });
        out += &format!(
            "  avx2:   minmax_i64={a_mm:.2}us ({:.2}x)  sum_i64={a_sum:.2}us ({:.2}x)  minmax_f64={a_fmm:.2}us ({:.2}x)  filter_gt_i64={a_flt:.2}us ({:.2}x)  for_add_i64={a_add:.2}us ({:.2}x)\n",
            s_mm / a_mm, s_sum / a_sum, s_fmm / a_fmm, s_flt / a_flt, s_add / a_add
        );
    }
    #[cfg(target_arch = "x86_64")]
    if crate::hw::info().simd.avx512f {
        let z_mm = measure(iters, || { black_box(unsafe { minmax_i64_avx512(black_box(&ints)) }); });
        let z_sum = measure(iters, || { black_box(unsafe { sum_i64_avx512(black_box(&ints)) }); });
        let z_fmm = measure(iters, || { black_box(unsafe { minmax_f64_avx512(black_box(&floats)) }); });
        let z_flt = measure(iters, || { unsafe { filter_gt_i64_avx512(black_box(&ints), 0, black_box(&mut bits)) }; });
        let z_add = measure(iters, || { unsafe { for_add_base_i64_avx512(black_box(&ints), 42, black_box(&mut dst)) }; });
        out += &format!(
            "  avx512: minmax_i64={z_mm:.2}us ({:.2}x)  sum_i64={z_sum:.2}us ({:.2}x)  minmax_f64={z_fmm:.2}us ({:.2}x)  filter_gt_i64={z_flt:.2}us ({:.2}x)  for_add_i64={z_add:.2}us ({:.2}x)\n",
            s_mm / z_mm, s_sum / z_sum, s_fmm / z_fmm, s_flt / z_flt, s_add / z_add
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kernels_match_scalar_across_tails_and_extremes() {
        for n in [0usize, 1, 3, 4, 7, 8, 15, 63, 64, 65, 1029] {
            let ints: Vec<i64> = (0..n as i64)
                .map(|i| match i {
                    0 => i64::MIN,
                    1 => i64::MAX,
                    _ => i.wrapping_mul(1_140_071_481_932_319_848),
                })
                .collect();
            assert_eq!(minmax_i64(&ints), (!ints.is_empty()).then(|| minmax_i64_scalar(&ints)));
            assert_eq!(sum_i64(&ints), sum_i64_scalar(&ints));

            let mut b_simd = Vec::new();
            let mut b_ref = vec![0u64; n.div_ceil(64)];
            filter_gt_i64_mask(&ints, 0, &mut b_simd);
            filter_gt_i64_scalar(&ints, 0, &mut b_ref);
            assert_eq!(b_simd, b_ref, "filter_gt_i64 mismatch at n={n}");

            let mut d_simd = vec![0i64; n];
            let mut d_ref = vec![0i64; n];
            for_add_base_i64(&ints, -777, &mut d_simd);
            for_add_base_i64_scalar(&ints, -777, &mut d_ref);
            assert_eq!(d_simd, d_ref, "for_add_base_i64 mismatch at n={n}");

            let floats: Vec<f64> = (0..n).map(|i| if i % 2 == 0 { -(i as f64) * 1.5 } else { (i as f64) * 2.25 }).collect();
            assert_eq!(minmax_f64(&floats).map(|(a, b)| (a.to_bits(), b.to_bits())), minmax_f64_scalar(&floats).map(|(a, b)| (a.to_bits(), b.to_bits())));
            if n > 0 {
                let mut with_nan = floats.clone();
                with_nan[n - 1] = f64::NAN;
                assert_eq!(minmax_f64(&with_nan), None);
            }
        }
    }
}
