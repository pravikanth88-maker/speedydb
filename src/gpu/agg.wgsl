// SpeedyDB N4: grouped aggregation of `.dash` index rows (see src/gpu/mod.rs).
//
// One workgroup reads one slice (at most 4096 rows) of a part segment that is resident in GPU
// memory and adds its matching rows to the cells (group x time bucket). All 64-bit values are
// vec2<u32> (lo, hi):
//   time  biased (t ^ 1<<63), so unsigned order is i64 order;
//   value (fixed, key): `fixed` the value times 2^E as an i64 (E per segment, `shift` brings
//         it to the query's common scale), `key` the f64 bits in an order-preserving form (NaN
//         one reserved key), so min and max are exact.
// Sums add magnitudes into 96-bit positive and negative totals with carries: exact for any
// row count below 2^32 per cell. Min and max take two passes: the high word first, then the
// low word among rows whose high word is the minimum (maximum).

struct Bucket {
    o: vec2<u32>,
    w: vec2<u32>,
    m: u32,
    _p0: u32,
    _p1: u32,
    _p2: u32,
}

struct Params {
    t0: vec2<u32>,
    t1: vec2<u32>,
    vmin: vec2<u32>,
    has_vmin: u32,
    count_only: u32,
    has_g: u32,
    has_keys: u32,
    nb: u32,
    nbuckets: u32,
    shift: u32,
    ncells: u32,
    slices: u32,
    local_cells: u32,
    buckets: array<Bucket, 4>,
}

const W: u32 = 16u; // u32 words per cell
const NAN_KEY: vec2<u32> = vec2<u32>(0xffffffffu, 0xffffffffu);
const PINF_KEY: vec2<u32> = vec2<u32>(0u, 0xfff00000u);
const NINF_KEY: vec2<u32> = vec2<u32>(0xffffffffu, 0x000fffffu);
const LOCAL_MAX: u32 = 128u;

@group(0) @binding(0) var<uniform> p: Params;
@group(0) @binding(1) var<storage, read> slices: array<vec2<u32>>;
@group(0) @binding(2) var<storage, read> tcol: array<vec2<u32>>;
@group(0) @binding(3) var<storage, read> vcol: array<vec4<u32>>;
@group(0) @binding(4) var<storage, read> gcol: array<u32>;
@group(0) @binding(5) var<storage, read> keys: array<u32>;
@group(0) @binding(6) var<storage, read_write> cells: array<atomic<u32>>;

var<workgroup> loc: array<atomic<u32>, 2048>; // LOCAL_MAX * W

fn lt64(a: vec2<u32>, b: vec2<u32>) -> bool {
    return a.y < b.y || (a.y == b.y && a.x < b.x);
}

fn sub64(a: vec2<u32>, b: vec2<u32>) -> vec2<u32> {
    let lo = a.x - b.x;
    let borrow = select(0u, 1u, a.x < b.x);
    return vec2<u32>(lo, a.y - b.y - borrow);
}

fn shl1(a: vec2<u32>) -> vec2<u32> {
    return vec2<u32>(a.x << 1u, (a.y << 1u) | (a.x >> 31u));
}

// floor(n / d), d > 0 (bitwise long division; a 32-bit division when both fit)
fn div64(n: vec2<u32>, d: vec2<u32>) -> vec2<u32> {
    if (n.y == 0u && d.y == 0u) {
        return vec2<u32>(n.x / d.x, 0u);
    }
    var q = vec2<u32>(0u, 0u);
    var r = vec2<u32>(0u, 0u);
    for (var i = 63i; i >= 0; i--) {
        r = shl1(r);
        var bit = 0u;
        if (i >= 32) {
            bit = (n.y >> u32(i - 32)) & 1u;
        } else {
            bit = (n.x >> u32(i)) & 1u;
        }
        r.x = r.x | bit;
        q = shl1(q);
        if (!lt64(r, d)) {
            r = sub64(r, d);
            q.x = q.x | 1u;
        }
    }
    return q;
}

fn bucket_of(b: Bucket, t: vec2<u32>) -> u32 {
    if (lt64(t, b.o)) {
        return 0u;
    }
    let q = div64(sub64(t, b.o), b.w);
    if (q.y != 0u || q.x > b.m) {
        return b.m;
    }
    return q.x;
}

// The cell of row i, or 0xffffffff when the row does not match.
fn cell_of(i: u32) -> u32 {
    let t = tcol[i];
    if (lt64(t, p.t0) || lt64(p.t1, t)) {
        return 0xffffffffu;
    }
    if (p.has_vmin != 0u) {
        let k = vcol[i].zw;
        if (all(k == NAN_KEY) || lt64(k, p.vmin)) {
            return 0xffffffffu;
        }
    }
    var gid = 0u;
    if (p.has_g != 0u) {
        gid = gcol[i];
    }
    if (p.has_keys != 0u) {
        let wd = gid / 32u;
        if (wd >= arrayLength(&keys) || ((keys[wd] >> (gid % 32u)) & 1u) == 0u) {
            return 0xffffffffu;
        }
    }
    var c = 0u;
    for (var j = 0u; j < p.nbuckets; j++) {
        c = c * (p.buckets[j].m + 1u) + bucket_of(p.buckets[j], t);
    }
    let cell = gid * p.nb + c;
    if (cell >= p.ncells) {
        return 0xffffffffu;
    }
    return cell;
}

// |fixed| >> shift as an unsigned 64-bit magnitude, and whether fixed is negative
fn magnitude(f: vec2<u32>) -> vec3<u32> {
    var m = f;
    let neg = (f.y >> 31u) != 0u;
    if (neg) {
        m = sub64(vec2<u32>(0u, 0u), f);
    }
    let s = p.shift;
    if (s >= 64u) {
        m = vec2<u32>(0u, 0u);
    } else if (s >= 32u) {
        m = vec2<u32>(m.y >> (s - 32u), 0u);
    } else if (s > 0u) {
        m = vec2<u32>((m.x >> s) | (m.y << (32u - s)), m.y >> s);
    }
    return vec3<u32>(m.x, m.y, select(0u, 1u, neg));
}

// --- adds with carry, on the global cells and on the workgroup's local cells -------------

fn g_add64(i: u32, lo: u32, hi: u32) {
    let old = atomicAdd(&cells[i], lo);
    let c = select(0u, 1u, old + lo < old);
    if (hi + c != 0u) {
        atomicAdd(&cells[i + 1u], hi + c);
    }
}

fn g_add96(i: u32, x: u32, y: u32, z: u32) {
    let o1 = atomicAdd(&cells[i], x);
    var c2 = 0u;
    if (o1 + x < o1) {
        let o = atomicAdd(&cells[i + 1u], 1u);
        c2 += select(0u, 1u, o == 0xffffffffu);
    }
    if (y != 0u) {
        let o2 = atomicAdd(&cells[i + 1u], y);
        c2 += select(0u, 1u, o2 + y < o2);
    }
    if (z + c2 != 0u) {
        atomicAdd(&cells[i + 2u], z + c2);
    }
}

fn l_add64(i: u32, lo: u32, hi: u32) {
    let old = atomicAdd(&loc[i], lo);
    let c = select(0u, 1u, old + lo < old);
    if (hi + c != 0u) {
        atomicAdd(&loc[i + 1u], hi + c);
    }
}

fn l_add96(i: u32, x: u32, y: u32) {
    let o1 = atomicAdd(&loc[i], x);
    var c2 = 0u;
    if (o1 + x < o1) {
        let o = atomicAdd(&loc[i + 1u], 1u);
        c2 += select(0u, 1u, o == 0xffffffffu);
    }
    if (y != 0u) {
        let o2 = atomicAdd(&loc[i + 1u], y);
        c2 += select(0u, 1u, o2 + y < o2);
    }
    if (c2 != 0u) {
        atomicAdd(&loc[i + 2u], c2);
    }
}

fn slice_index(wg: vec3<u32>) -> u32 {
    return wg.x + wg.y * 65535u;
}

fn local_init(lid: u32, which: u32) {
    for (var k = lid; k < p.local_cells * W; k += 256u) {
        let w = k % W;
        var x = 0u;
        if (which == 1u && (w == 12u || w == 13u)) {
            x = 0xffffffffu;
        }
        if (which == 2u && w == 13u) {
            x = 0xffffffffu;
        }
        atomicStore(&loc[k], x);
    }
}

// Pass 1: counts, sums, infinities, and the high words of min and max.
@compute @workgroup_size(256)
fn pass1(@builtin(workgroup_id) wg: vec3<u32>, @builtin(local_invocation_index) lid: u32) {
    let s = slice_index(wg);
    if (s >= p.slices) {
        return;
    }
    let sl = slices[s];
    let local = p.local_cells != 0u;
    if (local) {
        local_init(lid, 1u);
    }
    workgroupBarrier();
    for (var i = sl.x + lid; i < sl.x + sl.y; i += 256u) {
        let c = cell_of(i);
        if (c == 0xffffffffu) {
            continue;
        }
        let b = c * W;
        if (local) {
            l_add64(b, 1u, 0u);
        } else {
            g_add64(b, 1u, 0u);
        }
        if (p.count_only != 0u) {
            continue;
        }
        let v = vcol[i];
        let k = v.zw;
        if (all(k == NAN_KEY)) {
            continue;
        }
        if (local) {
            l_add64(b + 2u, 1u, 0u);
            if (all(k == PINF_KEY)) {
                atomicAdd(&loc[b + 10u], 1u);
            } else if (all(k == NINF_KEY)) {
                atomicAdd(&loc[b + 11u], 1u);
            } else {
                let m = magnitude(v.xy);
                l_add96(b + select(4u, 7u, m.z != 0u), m.x, m.y);
            }
            atomicMin(&loc[b + 12u], k.y);
            atomicMax(&loc[b + 14u], k.y);
        } else {
            g_add64(b + 2u, 1u, 0u);
            if (all(k == PINF_KEY)) {
                atomicAdd(&cells[b + 10u], 1u);
            } else if (all(k == NINF_KEY)) {
                atomicAdd(&cells[b + 11u], 1u);
            } else {
                let m = magnitude(v.xy);
                g_add96(b + select(4u, 7u, m.z != 0u), m.x, m.y, 0u);
            }
            atomicMin(&cells[b + 12u], k.y);
            atomicMax(&cells[b + 14u], k.y);
        }
    }
    workgroupBarrier();
    if (local) {
        for (var c = lid; c < p.local_cells; c += 256u) {
            let b = c * W;
            let n0 = atomicLoad(&loc[b]);
            let n1 = atomicLoad(&loc[b + 1u]);
            if (n0 == 0u && n1 == 0u) {
                continue;
            }
            g_add64(b, n0, n1);
            g_add64(b + 2u, atomicLoad(&loc[b + 2u]), atomicLoad(&loc[b + 3u]));
            g_add96(b + 4u, atomicLoad(&loc[b + 4u]), atomicLoad(&loc[b + 5u]), atomicLoad(&loc[b + 6u]));
            g_add96(b + 7u, atomicLoad(&loc[b + 7u]), atomicLoad(&loc[b + 8u]), atomicLoad(&loc[b + 9u]));
            atomicAdd(&cells[b + 10u], atomicLoad(&loc[b + 10u]));
            atomicAdd(&cells[b + 11u], atomicLoad(&loc[b + 11u]));
            atomicMin(&cells[b + 12u], atomicLoad(&loc[b + 12u]));
            atomicMax(&cells[b + 14u], atomicLoad(&loc[b + 14u]));
        }
    }
}

// Pass 2: the low words of min and max, among rows whose high word is the cell's extreme.
@compute @workgroup_size(256)
fn pass2(@builtin(workgroup_id) wg: vec3<u32>, @builtin(local_invocation_index) lid: u32) {
    let s = slice_index(wg);
    if (s >= p.slices) {
        return;
    }
    let sl = slices[s];
    let local = p.local_cells != 0u;
    if (local) {
        local_init(lid, 2u);
    }
    workgroupBarrier();
    for (var i = sl.x + lid; i < sl.x + sl.y; i += 256u) {
        let c = cell_of(i);
        if (c == 0xffffffffu) {
            continue;
        }
        let b = c * W;
        let k = vcol[i].zw;
        if (all(k == NAN_KEY)) {
            continue;
        }
        let min_hi = atomicLoad(&cells[b + 12u]);
        let max_hi = atomicLoad(&cells[b + 14u]);
        if (local) {
            if (k.y == min_hi) {
                atomicMin(&loc[b + 13u], k.x);
            }
            if (k.y == max_hi) {
                atomicMax(&loc[b + 15u], k.x);
            }
        } else {
            if (k.y == min_hi) {
                atomicMin(&cells[b + 13u], k.x);
            }
            if (k.y == max_hi) {
                atomicMax(&cells[b + 15u], k.x);
            }
        }
    }
    workgroupBarrier();
    if (local) {
        for (var c = lid; c < p.local_cells; c += 256u) {
            let b = c * W;
            let lo = atomicLoad(&loc[b + 13u]);
            if (lo != 0xffffffffu) {
                atomicMin(&cells[b + 13u], lo);
            }
            let hi = atomicLoad(&loc[b + 15u]);
            if (hi != 0u) {
                atomicMax(&cells[b + 15u], hi);
            }
        }
    }
}
