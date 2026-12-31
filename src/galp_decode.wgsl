// SpeedyDB Phase 3 — In-Kernel GPU G-ALP Decoder (bit-exact IEEE-754 f32)
// Decodes 1,024-value sub-blocks compressed with Frame-of-Reference (FOR) bit-packing
// + decimal power-of-10 ALP scaling + exception patching directly on the GPU.
// Mode 0 = RAW (direct u32 IEEE-754 bits), Mode 1 = CONST, Mode 2 = FOR + ALP.

struct SubBlockMeta {
    mode: u32,
    count: u32,
    base: i32,
    width: u32,
    word_offset: u32,
    scale_inv: f32,
    exc_offset: u32,
    exc_count: u32,
}

@group(0) @binding(0) var<storage, read> metas: array<SubBlockMeta>;
@group(0) @binding(1) var<storage, read> packed_words: array<u32>;
@group(0) @binding(2) var<storage, read> exc_indices: array<u32>;
@group(0) @binding(3) var<storage, read> exc_bits: array<u32>;
@group(0) @binding(4) var<storage, read_write> out_bits: array<u32>;

fn unpack_u32(word_base: u32, idx: u32, width: u32) -> u32 {
    if (width == 0u) {
        return 0u;
    }
    if (width == 32u) {
        return packed_words[word_base + idx];
    }
    let bit_pos = idx * width;
    let wi = word_base + (bit_pos >> 5u);
    let bi = bit_pos & 31u;
    let mask = (1u << width) - 1u;
    let lo = packed_words[wi] >> bi;
    if (bi + width <= 32u) {
        return lo & mask;
    }
    let hi = packed_words[wi + 1u] << (32u - bi);
    return (lo | hi) & mask;
}

@compute @workgroup_size(256)
fn main(
    @builtin(workgroup_id) wg: vec3<u32>,
    @builtin(local_invocation_id) lid: vec3<u32>,
) {
    let block_idx = wg.x;
    let m = metas[block_idx];
    let out_base = block_idx * 1024u;

    for (var i = lid.x; i < m.count; i += 256u) {
        if (m.mode == 0u) {
            out_bits[out_base + i] = packed_words[m.word_offset + i];
        } else if (m.mode == 1u) {
            out_bits[out_base + i] = bitcast<u32>(m.base);
        } else {
            let delta = unpack_u32(m.word_offset, i, m.width);
            let q = m.base + i32(delta);
            let v = f32(q) * m.scale_inv;
            out_bits[out_base + i] = bitcast<u32>(v);
        }
    }

    workgroupBarrier();

    // Patch exact IEEE-754 bit patterns for any ALP exceptions in this sub-block.
    for (var e = lid.x; e < m.exc_count; e += 256u) {
        let local_i = exc_indices[m.exc_offset + e];
        out_bits[out_base + local_i] = exc_bits[m.exc_offset + e];
    }
}
