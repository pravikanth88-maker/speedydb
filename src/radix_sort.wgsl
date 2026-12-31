// SpeedyDB — GPU key-index LSD radix sort (stable), used for viewport sorting.
//
// 8 passes of 4 bits over 32-bit keys. Each pass:
//   1. `count_tiles`: per-tile digit histogram -> tile_hist[digit * num_tiles + tile]
//   2. exclusive prefix scan of tile_hist (radix_scan.wgsl), digit-major, so that
//      tile_hist[d * num_tiles + t] = #(rows with digit < d) + #(digit d rows in tiles < t)
//   3. `scatter`: each thread owns a contiguous chunk of the tile; a workgroup-wide
//      per-digit exclusive scan of the chunk counts gives each row a stable destination.
// Every dispatch touches at most TILE rows per workgroup, so no single invocation runs long
// (the previous version scattered every row from one thread and tripped GPU watchdogs).

const WG: u32 = 128u;
const PER: u32 = 16u;
const TILE: u32 = 2048u; // WG * PER
const RADIX: u32 = 16u;

struct SortParams {
    count: u32,
    shift: u32,
    num_tiles: u32,
    groups_x: u32,
}

@group(0) @binding(0) var<uniform> params: SortParams;
@group(0) @binding(1) var<storage, read> keys_in: array<u32>;
@group(0) @binding(2) var<storage, read> vals_in: array<u32>;
@group(0) @binding(3) var<storage, read_write> keys_out: array<u32>;
@group(0) @binding(4) var<storage, read_write> vals_out: array<u32>;
@group(0) @binding(5) var<storage, read_write> tile_hist: array<u32>;

var<workgroup> wg_hist: array<atomic<u32>, 16>;
var<workgroup> wg_pre: array<u32, 2048>; // [digit * WG + thread]

@compute @workgroup_size(128)
fn count_tiles(@builtin(workgroup_id) wid: vec3<u32>, @builtin(local_invocation_index) lid: u32) {
    let tile = wid.y * params.groups_x + wid.x;
    if (lid < RADIX) {
        atomicStore(&wg_hist[lid], 0u);
    }
    workgroupBarrier();
    if (tile < params.num_tiles) {
        let base = tile * TILE;
        for (var k = 0u; k < PER; k++) {
            let i = base + k * WG + lid;
            if (i < params.count) {
                atomicAdd(&wg_hist[(keys_in[i] >> params.shift) & 15u], 1u);
            }
        }
    }
    workgroupBarrier();
    if (tile < params.num_tiles && lid < RADIX) {
        tile_hist[lid * params.num_tiles + tile] = atomicLoad(&wg_hist[lid]);
    }
}

@compute @workgroup_size(128)
fn scatter(@builtin(workgroup_id) wid: vec3<u32>, @builtin(local_invocation_index) lid: u32) {
    let tile = wid.y * params.groups_x + wid.x;
    let valid = tile < params.num_tiles;
    let base = tile * TILE + lid * PER;

    var cnt: array<u32, 16>;
    for (var d = 0u; d < RADIX; d++) {
        cnt[d] = 0u;
    }
    if (valid) {
        for (var k = 0u; k < PER; k++) {
            let i = base + k;
            if (i < params.count) {
                let d = (keys_in[i] >> params.shift) & 15u;
                cnt[d] = cnt[d] + 1u;
            }
        }
    }
    for (var d = 0u; d < RADIX; d++) {
        wg_pre[d * WG + lid] = cnt[d];
    }
    workgroupBarrier();

    // Hillis-Steele inclusive scan across the 128 threads, for all 16 digits at once.
    for (var off = 1u; off < WG; off = off << 1u) {
        var tmp: array<u32, 16>;
        for (var d = 0u; d < RADIX; d++) {
            tmp[d] = 0u;
            if (lid >= off) {
                tmp[d] = wg_pre[d * WG + lid - off];
            }
        }
        workgroupBarrier();
        for (var d = 0u; d < RADIX; d++) {
            wg_pre[d * WG + lid] = wg_pre[d * WG + lid] + tmp[d];
        }
        workgroupBarrier();
    }

    if (valid) {
        var run: array<u32, 16>;
        for (var d = 0u; d < RADIX; d++) {
            run[d] = tile_hist[d * params.num_tiles + tile] + wg_pre[d * WG + lid] - cnt[d];
        }
        for (var k = 0u; k < PER; k++) {
            let i = base + k;
            if (i < params.count) {
                let key = keys_in[i];
                let d = (key >> params.shift) & 15u;
                let dst = run[d];
                run[d] = dst + 1u;
                keys_out[dst] = key;
                vals_out[dst] = vals_in[i];
            }
        }
    }
}
