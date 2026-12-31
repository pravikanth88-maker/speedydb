// SpeedyDB — multi-level exclusive prefix scan over u32 (used by radix_sort.wgsl).
// `scan_block` scans 1,024-element blocks in place and writes each block's total to
// `block_sums`; the host scans `block_sums` recursively, then `add_offsets` adds each
// block's scanned offset back.

const SWG: u32 = 256u;
const SPER: u32 = 4u;
const SBLOCK: u32 = 1024u; // SWG * SPER

struct ScanParams {
    n: u32,
    groups_x: u32,
    _pad0: u32,
    _pad1: u32,
}

@group(0) @binding(0) var<uniform> sp: ScanParams;
@group(0) @binding(1) var<storage, read_write> data: array<u32>;
@group(0) @binding(2) var<storage, read_write> block_sums: array<u32>;

var<workgroup> s: array<u32, 256>;

@compute @workgroup_size(256)
fn scan_block(@builtin(workgroup_id) wid: vec3<u32>, @builtin(local_invocation_index) lid: u32) {
    let blk = wid.y * sp.groups_x + wid.x;
    let base = blk * SBLOCK + lid * SPER;
    var v: array<u32, 4>;
    var sum = 0u;
    for (var k = 0u; k < SPER; k++) {
        let i = base + k;
        var x = 0u;
        if (i < sp.n) {
            x = data[i];
        }
        v[k] = sum;
        sum = sum + x;
    }
    s[lid] = sum;
    workgroupBarrier();
    for (var off = 1u; off < SWG; off = off << 1u) {
        var t = 0u;
        if (lid >= off) {
            t = s[lid - off];
        }
        workgroupBarrier();
        s[lid] = s[lid] + t;
        workgroupBarrier();
    }
    let excl = s[lid] - sum;
    for (var k = 0u; k < SPER; k++) {
        let i = base + k;
        if (i < sp.n) {
            data[i] = v[k] + excl;
        }
    }
    if (lid == SWG - 1u && blk * SBLOCK < sp.n) {
        block_sums[blk] = s[lid];
    }
}

@compute @workgroup_size(256)
fn add_offsets(@builtin(workgroup_id) wid: vec3<u32>, @builtin(local_invocation_index) lid: u32) {
    let blk = wid.y * sp.groups_x + wid.x;
    if (blk * SBLOCK >= sp.n) {
        return;
    }
    let add = block_sums[blk];
    let base = blk * SBLOCK + lid * SPER;
    for (var k = 0u; k < SPER; k++) {
        let i = base + k;
        if (i < sp.n) {
            data[i] = data[i] + add;
        }
    }
}
