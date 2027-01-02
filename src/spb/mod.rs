// SPB: SpeedyDB's own part format (Phase 2, docs/PLAN_PHASE2_STORAGE.md, step S2).
//
// A part file holds rows in blocks of 65,536; each column of a block is encoded on its own
// (`ints` for integer-like columns, `text` for text and binary, raw for floats), with its
// minimum, maximum and NULL count in the footer, so scans skip blocks and simple aggregates
// read the encoded values (S3). `file` has the layout, the writer and the reader; `table`
// is the DataFusion table over a set of part files.

pub mod ints;
pub mod alp;
pub mod aio;
pub mod large_alloc;
pub mod simd;
pub mod text;
mod wide;
mod nested;
pub mod file;
mod share;
pub mod table;
pub mod agg;
pub mod calc;
pub mod groups;
#[cfg(feature = "probe")]
pub mod probe_group;
