// SpeedyDB v0.5 — zone-skipped FILTER + GROUP BY region + 2D cube (portable WGSL)
// KEEP IN SYNC with the copy embedded in webgpu_proto.html (tests/test_shader_sync.py checks it).
//
// v0.5 correctness fixes vs v0.4:
//  * SUM is exact 96-bit signed two's-complement fixed-point integer arithmetic
//    (lo: u32, mid: u32, hi: u32) using direct IEEE-754 bit extraction (no float
//    multiplication or floor(v * 2^k) driver rounding!).
//  * Handles mixed-magnitude datasets like BLS (-7,202..181M, min nonzero 0.1) with
//    zero truncation error (94 magnitude bits => k=43 on BLS).
//  * When s < 0 (extreme dynamic range), right-shifts with round-to-nearest to avoid
//    systematic one-sided floor drift.
//  * Explicit double-carry handling when mid == 0xFFFFFFFFu and lo carries 1.
//  * No global atomics: each workgroup writes its own partial block (PSTRIDE = 768);
//    reduce.wgsl sums blocks with exact 96-bit carries.

const GRANULE: u32 = 8192u;
// Partial block per workgroup:
//   reg:  counts[64] | lo[64] | mid[64] | hi[64]       (256 words)
//   cube: counts[128] | lo[128] | mid[128] | hi[128]   (512 words)
const PSTRIDE: u32 = 768u;

struct Params {
    row_count: u32,     // rows in this chunk
    ts_lo: u32,
    ts_hi: u32,
    val_min_bits: u32,
    row_dim: u32,       // 0=band8 (r>>3), 1=year10 (time bucket), 2=region mod 16 (r&15)
    col_dim: u32,       // 0=year8 (time bucket), 1=band4 (r>>4), 2=none
    active_count: u32,  // active granules in this chunk
    partial_base: u32,  // first partial slot for this chunk
    ts_origin: u32,
    row_bucket_width: u32,
    col_bucket_width: u32,
    scale_exp: i32,     // signed exponent k for fixed-point unit 2^-k
}

@group(0) @binding(0) var<uniform> params: Params;
@group(0) @binding(1) var<storage, read> timestamps: array<u32>;
@group(0) @binding(2) var<storage, read> regions: array<u32>;
@group(0) @binding(3) var<storage, read> values: array<f32>;
@group(0) @binding(4) var<storage, read> active_zones: array<u32>;
@group(0) @binding(5) var<storage, read_write> partials: array<u32>;

var<workgroup> wg_reg_c: array<atomic<u32>, 64>;
var<workgroup> wg_reg_lo: array<atomic<u32>, 64>;
var<workgroup> wg_reg_mid: array<atomic<u32>, 64>;
var<workgroup> wg_reg_hi: array<atomic<u32>, 64>;
var<workgroup> wg_cube_c: array<atomic<u32>, 128>;
var<workgroup> wg_cube_lo: array<atomic<u32>, 128>;
var<workgroup> wg_cube_mid: array<atomic<u32>, 128>;
var<workgroup> wg_cube_hi: array<atomic<u32>, 128>;

// Convert finite f32 directly into signed 96-bit two's-complement (lo, mid, hi) in units of 2^-k.
fn to_fixed96(v: f32, k: i32) -> vec3<u32> {
    let bits = bitcast<u32>(v);
    let sign = bits >> 31u;
    let exp_bits = (bits >> 23u) & 0xFFu;
    // Skip zero, subnormals (exp_bits == 0), and non-finite values (exp_bits == 255).
    if (exp_bits == 0u || exp_bits == 255u) {
        return vec3<u32>(0u, 0u, 0u);
    }
    let mant = (bits & 0x7FFFFFu) | 0x800000u; // 24-bit integer significand
    let s = i32(exp_bits) - 150 + k;

    var lo = 0u;
    var mid = 0u;
    var hi = 0u;

    if (s >= 0) {
        let sh = u32(s);
        if (sh < 32u) {
            lo = mant << sh;
            if (sh > 0u) {
                mid = mant >> (32u - sh);
            }
        } else if (sh < 64u) {
            let sh2 = sh - 32u;
            mid = mant << sh2;
            if (sh2 > 0u) {
                hi = mant >> (32u - sh2);
            }
        } else if (sh < 96u) {
            let sh3 = sh - 64u;
            hi = mant << sh3;
        }
    } else {
        let r = u32(-s);
        if (r < 25u) {
            let half = 1u << (r - 1u);
            lo = (mant + half) >> r;
        }
    }

    if (sign == 1u && (lo | mid | hi) != 0u) {
        // Two's-complement negation of 96-bit unsigned magnitude.
        let nlo = (~lo) + 1u;
        let c1 = select(0u, 1u, nlo == 0u);
        let nmid = (~mid) + c1;
        let c2 = select(0u, 1u, c1 == 1u && nmid == 0u);
        let nhi = (~hi) + c2;
        return vec3<u32>(nlo, nmid, nhi);
    }
    return vec3<u32>(lo, mid, hi);
}

// 96-bit atomic add with explicit double-carry handling.
fn add_reg96(i: u32, q: vec3<u32>) {
    let old_lo = atomicAdd(&wg_reg_lo[i], q.x);
    let c1 = select(0u, 1u, old_lo + q.x < old_lo);
    let mid_sum = q.y + c1;
    let c2a = select(0u, 1u, mid_sum < q.y);
    let old_mid = atomicAdd(&wg_reg_mid[i], mid_sum);
    let c2b = select(0u, 1u, old_mid + mid_sum < old_mid);
    atomicAdd(&wg_reg_hi[i], q.z + c2a + c2b);
}

fn add_cube96(i: u32, q: vec3<u32>) {
    let old_lo = atomicAdd(&wg_cube_lo[i], q.x);
    let c1 = select(0u, 1u, old_lo + q.x < old_lo);
    let mid_sum = q.y + c1;
    let c2a = select(0u, 1u, mid_sum < q.y);
    let old_mid = atomicAdd(&wg_cube_mid[i], mid_sum);
    let c2b = select(0u, 1u, old_mid + mid_sum < old_mid);
    atomicAdd(&wg_cube_hi[i], q.z + c2a + c2b);
}

fn time_bucket(ts: u32, width: u32, max_idx: u32) -> u32 {
    if (ts < params.ts_origin) {
        return 0u;
    }
    return min((ts - params.ts_origin) / width, max_idx);
}

@compute @workgroup_size(256)
fn filter_groupby_region(
    @builtin(workgroup_id) wgid: vec3<u32>,
    @builtin(num_workgroups) nwg: vec3<u32>,
    @builtin(local_invocation_index) lid: u32,
) {
    if (lid < 64u) {
        atomicStore(&wg_reg_c[lid], 0u);
        atomicStore(&wg_reg_lo[lid], 0u);
        atomicStore(&wg_reg_mid[lid], 0u);
        atomicStore(&wg_reg_hi[lid], 0u);
    }
    if (lid < 128u) {
        atomicStore(&wg_cube_c[lid], 0u);
        atomicStore(&wg_cube_lo[lid], 0u);
        atomicStore(&wg_cube_mid[lid], 0u);
        atomicStore(&wg_cube_hi[lid], 0u);
    }
    workgroupBarrier();

    let wg_idx = wgid.x + wgid.y * nwg.x;
    let val_threshold = bitcast<f32>(params.val_min_bits);
    let k = params.scale_exp;
    if (wg_idx < params.active_count) {
        let z = active_zones[wg_idx];
        let g_start = z * GRANULE;
        let g_end = min(g_start + GRANULE, params.row_count);

        var i = g_start + lid;
        loop {
            if (i >= g_end) {
                break;
            }
            let ts = timestamps[i];
            let v = values[i];
            if (ts >= params.ts_lo && ts <= params.ts_hi && v >= val_threshold) {
                let r = regions[i] & 63u;
                let q = to_fixed96(v, k);
                atomicAdd(&wg_reg_c[r], 1u);
                add_reg96(r, q);

                var rd = 0u;
                if (params.row_dim == 0u) { rd = r >> 3u; }
                else if (params.row_dim == 1u) { rd = time_bucket(ts, params.row_bucket_width, 9u); }
                else { rd = r & 15u; }

                var cd = 0u;
                if (params.col_dim == 0u) { cd = time_bucket(ts, params.col_bucket_width, 7u); }
                else if (params.col_dim == 1u) { cd = r >> 4u; }

                let cell = (rd << 3u) + cd;
                atomicAdd(&wg_cube_c[cell], 1u);
                add_cube96(cell, q);
            }
            i = i + 256u;
        }
    }

    workgroupBarrier();

    if (wg_idx < params.active_count) {
        let base = (params.partial_base + wg_idx) * PSTRIDE;
        if (lid < 64u) {
            partials[base + lid] = atomicLoad(&wg_reg_c[lid]);
            partials[base + 64u + lid] = atomicLoad(&wg_reg_lo[lid]);
            partials[base + 128u + lid] = atomicLoad(&wg_reg_mid[lid]);
            partials[base + 192u + lid] = atomicLoad(&wg_reg_hi[lid]);
        }
        if (lid < 128u) {
            partials[base + 256u + lid] = atomicLoad(&wg_cube_c[lid]);
            partials[base + 384u + lid] = atomicLoad(&wg_cube_lo[lid]);
            partials[base + 512u + lid] = atomicLoad(&wg_cube_mid[lid]);
            partials[base + 640u + lid] = atomicLoad(&wg_cube_hi[lid]);
        }
    }
}
