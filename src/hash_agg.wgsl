// SpeedyDB Phase 2 — High-Cardinality GPU Hash Aggregation (> 65,536 groups)
// Open-addressing hash table with linear probing and exact 96-bit signed
// two's-complement integer atomic sums (lo, mid, hi) + 64-bit counts.
// Zero floating-point atomics!

struct HashParams {
    row_count: u32,
    ts_lo: u32,
    ts_hi: u32,
    val_min_bits: u32,
    table_mask: u32, // capacity - 1 (capacity is power of two)
    scale_exp: i32,
    _pad0: u32,
    _pad1: u32,
}

const EMPTY_KEY: u32 = 0xFFFFFFFFu;

@group(0) @binding(0) var<uniform> params: HashParams;
@group(0) @binding(1) var<storage, read> col_ts: array<u32>;
@group(0) @binding(2) var<storage, read> col_key: array<u32>;
@group(0) @binding(3) var<storage, read> col_val: array<f32>;
@group(0) @binding(4) var<storage, read_write> ht_keys: array<atomic<u32>>;
@group(0) @binding(5) var<storage, read_write> ht_cnt_lo: array<atomic<u32>>;
@group(0) @binding(6) var<storage, read_write> ht_cnt_hi: array<atomic<u32>>;
@group(0) @binding(7) var<storage, read_write> ht_sum_lo: array<atomic<u32>>;
@group(0) @binding(8) var<storage, read_write> ht_sum_mid: array<atomic<u32>>;
@group(0) @binding(9) var<storage, read_write> ht_sum_hi: array<atomic<u32>>;

fn hash32(x: u32) -> u32 {
    var h = x;
    h ^= h >> 16u;
    h *= 0x7FEB352Du;
    h ^= h >> 15u;
    h *= 0x846CA68Bu;
    h ^= h >> 16u;
    return h;
}

fn f32_to_i96(v: f32, k: i32) -> vec3<u32> {
    let bits = bitcast<u32>(v);
    let sign = bits >> 31u;
    let exp_bits = (bits >> 23u) & 0xFFu;
    if (exp_bits == 0u || exp_bits == 0xFFu) {
        return vec3<u32>(0u, 0u, 0u);
    }
    let mant = (bits & 0x7FFFFFu) | 0x800000u;
    let s = i32(exp_bits) - 150 + k;

    var lo = 0u;
    var mid = 0u;
    var hi = 0u;

    if (s >= 0) {
        let sh = u32(s);
        if (sh == 0u) {
            lo = mant;
        } else if (sh < 32u) {
            lo = mant << sh;
            mid = mant >> (32u - sh);
        } else if (sh == 32u) {
            mid = mant;
        } else if (sh < 64u) {
            let sh2 = sh - 32u;
            mid = mant << sh2;
            hi = mant >> (32u - sh2);
        } else if (sh < 96u) {
            hi = mant << (sh - 64u);
        }
    } else {
        let r = u32(-s);
        if (r < 25u) {
            let rnd = 1u << (r - 1u);
            lo = (mant + rnd) >> r;
        }
    }

    if (sign == 1u && (lo | mid | hi) != 0u) {
        let inv_lo = ~lo;
        let inv_mid = ~mid;
        let inv_hi = ~hi;
        let n_lo = inv_lo + 1u;
        let c1 = select(0u, 1u, n_lo == 0u);
        let n_mid = inv_mid + c1;
        let c2 = select(0u, 1u, n_mid < inv_mid);
        let n_hi = inv_hi + c2;
        return vec3<u32>(n_lo, n_mid, n_hi);
    }
    return vec3<u32>(lo, mid, hi);
}

fn find_or_insert_slot(key: u32) -> u32 {
    var slot = hash32(key) & params.table_mask;
    for (var probe = 0u; probe <= params.table_mask; probe++) {
        let cur = atomicLoad(&ht_keys[slot]);
        if (cur == key) {
            return slot;
        }
        if (cur == EMPTY_KEY) {
            let res = atomicCompareExchangeWeak(&ht_keys[slot], EMPTY_KEY, key);
            if (res.exchanged || res.old_value == key) {
                return slot;
            }
        }
        slot = (slot + 1u) & params.table_mask;
    }
    return slot;
}

@compute @workgroup_size(256)
fn main(@builtin(global_invocation_id) gid: vec3<u32>) {
    let i = gid.x;
    if (i >= params.row_count) {
        return;
    }
    let ts = col_ts[i];
    if (ts < params.ts_lo || ts > params.ts_hi) {
        return;
    }
    let v = col_val[i];
    let val_min = bitcast<f32>(params.val_min_bits);
    if (!(v >= val_min)) {
        return;
    }
    let slot = find_or_insert_slot(col_key[i]);
    let old_cnt = atomicAdd(&ht_cnt_lo[slot], 1u);
    if (old_cnt == 0xFFFFFFFFu) {
        atomicAdd(&ht_cnt_hi[slot], 1u);
    }

    let q = f32_to_i96(v, params.scale_exp);
    let old_lo = atomicAdd(&ht_sum_lo[slot], q.x);
    let c1 = select(0u, 1u, old_lo + q.x < old_lo);
    let mid_sum = q.y + c1;
    let c2a = select(0u, 1u, mid_sum < q.y);
    let old_mid = atomicAdd(&ht_sum_mid[slot], mid_sum);
    let c2b = select(0u, 1u, old_mid + mid_sum < old_mid);
    atomicAdd(&ht_sum_hi[slot], q.z + c2a + c2b);
}
