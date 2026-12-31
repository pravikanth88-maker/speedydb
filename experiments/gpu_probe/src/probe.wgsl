// Kernels for the GPU probe. Every kernel walks its rows with a grid stride.

struct Params {
    n: u32,     // rows (or vec4 words for `bandwidth`)
    k: u32,     // groups (`small`), or table mask (`hash`)
    _a: u32,
    _b: u32,
}

@group(0) @binding(0) var<uniform> p: Params;
@group(0) @binding(1) var<storage, read> keys: array<u32>;
@group(0) @binding(2) var<storage, read> vals: array<u32>;
@group(0) @binding(3) var<storage, read_write> out: array<atomic<u32>>;
@group(0) @binding(4) var<storage, read> words: array<vec4<u32>>;

const WG: u32 = 256u;
const SMALL_MAX: u32 = 2048u;

var<workgroup> part: array<u32, 256>;
var<workgroup> wcount: array<atomic<u32>, 2048>;
var<workgroup> wsum: array<atomic<u32>, 2048>;

fn stride(nwg: vec3<u32>) -> u32 {
    return nwg.x * nwg.y * WG;
}

fn first(wid: vec3<u32>, nwg: vec3<u32>, lid: u32) -> u32 {
    return (wid.y * nwg.x + wid.x) * WG + lid;
}

// Reads every word of `words` once: the card's memory speed.
@compute @workgroup_size(256)
fn bandwidth(@builtin(local_invocation_index) lid: u32, @builtin(workgroup_id) wid: vec3<u32>, @builtin(num_workgroups) nwg: vec3<u32>) {
    var acc = vec4<u32>(0u);
    for (var i = first(wid, nwg, lid); i < p.n; i += stride(nwg)) {
        acc ^= words[i];
    }
    part[lid] = acc.x ^ acc.y ^ acc.z ^ acc.w;
    workgroupBarrier();
    for (var s = WG / 2u; s > 0u; s >>= 1u) {
        if (lid < s) {
            part[lid] ^= part[lid + s];
        }
        workgroupBarrier();
    }
    if (lid == 0u) {
        atomicXor(&out[0], part[0]);
    }
}

// 64-bit sum in two words: the high word takes the carry.
fn add64(lo: u32, v: u32) {
    let old = atomicAdd(&out[lo], v);
    if (old + v < old) {
        atomicAdd(&out[lo + 1u], 1u);
    }
}

// GROUP BY key < k <= 2048: COUNT(*), SUM(val) in workgroup memory, then into `out`
// (per group: count, sum low, sum high, unused). Values < 2^16 and fewer than 2^16 rows a
// workgroup keep the workgroup sums within 32 bits.
@compute @workgroup_size(256)
fn small(@builtin(local_invocation_index) lid: u32, @builtin(workgroup_id) wid: vec3<u32>, @builtin(num_workgroups) nwg: vec3<u32>) {
    for (var g = lid; g < p.k; g += WG) {
        atomicStore(&wcount[g], 0u);
        atomicStore(&wsum[g], 0u);
    }
    workgroupBarrier();
    for (var i = first(wid, nwg, lid); i < p.n; i += stride(nwg)) {
        let g = keys[i];
        atomicAdd(&wcount[g], 1u);
        atomicAdd(&wsum[g], vals[i]);
    }
    workgroupBarrier();
    for (var g = lid; g < p.k; g += WG) {
        let c = atomicLoad(&wcount[g]);
        if (c > 0u) {
            atomicAdd(&out[g * 4u], c);
            add64(g * 4u + 1u, atomicLoad(&wsum[g]));
        }
    }
}

fn mix(x: u32) -> u32 {
    var h = x;
    h ^= h >> 16u;
    h *= 0x85ebca6bu;
    h ^= h >> 13u;
    h *= 0xc2b2ae35u;
    h ^= h >> 16u;
    return h;
}

// GROUP BY any u32 key: an open-addressing table in card memory, linear probing, slot =
// (key + 1, count, sum low, sum high); 0 marks an empty slot. `p.k` is the slot mask.
@compute @workgroup_size(256)
fn hash(@builtin(local_invocation_index) lid: u32, @builtin(workgroup_id) wid: vec3<u32>, @builtin(num_workgroups) nwg: vec3<u32>) {
    for (var i = first(wid, nwg, lid); i < p.n; i += stride(nwg)) {
        let key = keys[i] + 1u;
        var s = mix(key) & p.k;
        loop {
            let at = s * 4u;
            let r = atomicCompareExchangeWeak(&out[at], 0u, key);
            if (r.exchanged || r.old_value == key) {
                atomicAdd(&out[at + 1u], 1u);
                add64(at + 2u, vals[i]);
                break;
            }
            if (r.old_value == 0u) {
                continue; // a spurious failure of the weak exchange: try the same slot
            }
            s = (s + 1u) & p.k;
        }
    }
}
