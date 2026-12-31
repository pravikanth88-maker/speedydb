// SpeedyDB v0.5 — second pass: reduce per-workgroup partial blocks into final bins.
// KEEP IN SYNC with the copy embedded in webgpu_proto.html (tests/test_shader_sync.py checks it).
//
// One workgroup per output bin (64 region bins + 128 cube cells = 192).
// Counts are 64-bit (lo, hi); fixed-point sums are signed 96-bit two's-complement
// (lo, mid, hi) added with explicit double-carry handling: exact & deterministic.
// Output per bin (5 x u32): count_lo, count_hi, sum_lo, sum_mid, sum_hi.

const PSTRIDE: u32 = 768u; // must match shader.wgsl

struct ReduceParams {
    total_partials: u32,
    _p0: u32,
    _p1: u32,
    _p2: u32,
}

@group(0) @binding(0) var<uniform> rp: ReduceParams;
@group(0) @binding(1) var<storage, read> partials: array<u32>;
@group(0) @binding(2) var<storage, read_write> out_bins: array<u32>;

var<workgroup> sh_c: array<vec2<u32>, 256>;
var<workgroup> sh_s: array<vec3<u32>, 256>;

fn add64(a: vec2<u32>, b: vec2<u32>) -> vec2<u32> {
    let lo = a.x + b.x;
    let carry = select(0u, 1u, lo < a.x);
    return vec2<u32>(lo, a.y + b.y + carry);
}

fn add96(a: vec3<u32>, b: vec3<u32>) -> vec3<u32> {
    let lo = a.x + b.x;
    let c1 = select(0u, 1u, lo < a.x);
    let mid_t = a.y + b.y;
    let c2a = select(0u, 1u, mid_t < a.y);
    let mid = mid_t + c1;
    let c2b = select(0u, 1u, mid < mid_t);
    let hi = a.z + b.z + c2a + c2b;
    return vec3<u32>(lo, mid, hi);
}

@compute @workgroup_size(256)
fn reduce_partials(
    @builtin(workgroup_id) wgid: vec3<u32>,
    @builtin(local_invocation_index) lid: u32,
) {
    let bin = wgid.x;
    var count_off = 0u;
    var lo_off = 0u;
    var mid_off = 0u;
    var hi_off = 0u;
    if (bin < 64u) {
        count_off = bin;
        lo_off = 64u + bin;
        mid_off = 128u + bin;
        hi_off = 192u + bin;
    } else {
        let cb = bin - 64u;
        count_off = 256u + cb;
        lo_off = 384u + cb;
        mid_off = 512u + cb;
        hi_off = 640u + cb;
    }

    var c = vec2<u32>(0u, 0u);
    var s = vec3<u32>(0u, 0u, 0u);
    var p = lid;
    loop {
        if (p >= rp.total_partials) {
            break;
        }
        let base = p * PSTRIDE;
        c = add64(c, vec2<u32>(partials[base + count_off], 0u));
        s = add96(s, vec3<u32>(partials[base + lo_off], partials[base + mid_off], partials[base + hi_off]));
        p = p + 256u;
    }

    sh_c[lid] = c;
    sh_s[lid] = s;
    workgroupBarrier();

    for (var stride = 128u; stride > 0u; stride = stride >> 1u) {
        if (lid < stride) {
            sh_c[lid] = add64(sh_c[lid], sh_c[lid + stride]);
            sh_s[lid] = add96(sh_s[lid], sh_s[lid + stride]);
        }
        workgroupBarrier();
    }

    if (lid == 0u) {
        out_bins[bin * 5u + 0u] = sh_c[0].x;
        out_bins[bin * 5u + 1u] = sh_c[0].y;
        out_bins[bin * 5u + 2u] = sh_s[0].x;
        out_bins[bin * 5u + 3u] = sh_s[0].y;
        out_bins[bin * 5u + 4u] = sh_s[0].z;
    }
}
