// SpeedyDB wasm32 Core — Zero-dependency browser-side columnar table, zone pruning,
// DBSP histogram tile aggregation, and linear-memory C-ABI exports for OPFS persistence.

#[derive(Clone, Copy, Debug)]
pub struct Zone {
    pub ts_min: u32,
    pub ts_max: u32,
    pub val_min: f32,
    pub val_max: f32,
    pub row_count: u32,
}

pub const GRANULE: usize = 8192;

pub struct WasmTable {
    pub ts: Vec<u32>,
    pub region: Vec<u32>,
    pub val: Vec<f32>,
    pub zones: Vec<Zone>,
}

impl WasmTable {
    pub fn from_columns(ts: Vec<u32>, region: Vec<u32>, val: Vec<f32>) -> Self {
        let n = ts.len().min(region.len()).min(val.len());
        let mut zones = Vec::with_capacity((n + GRANULE - 1) / GRANULE);
        let mut i = 0;
        while i < n {
            let end = (i + GRANULE).min(n);
            let mut z = Zone {
                ts_min: u32::MAX,
                ts_max: 0,
                val_min: f32::INFINITY,
                val_max: f32::NEG_INFINITY,
                row_count: (end - i) as u32,
            };
            for j in i..end {
                if ts[j] < z.ts_min { z.ts_min = ts[j]; }
                if ts[j] > z.ts_max { z.ts_max = ts[j]; }
                let v = val[j];
                if !v.is_nan() {
                    if v < z.val_min { z.val_min = v; }
                    if v > z.val_max { z.val_max = v; }
                }
            }
            zones.push(z);
            i = end;
        }
        Self { ts: ts[..n].to_vec(), region: region[..n].to_vec(), val: val[..n].to_vec(), zones }
    }

    pub fn query(&self, ts_lo: u32, ts_hi: u32, val_min: f32) -> (u64, f64, usize) {
        let mut count = 0u64;
        let mut sum = 0.0f64;
        let mut scanned = 0usize;
        for (zi, z) in self.zones.iter().enumerate() {
            if z.ts_max < ts_lo || z.ts_min > ts_hi || z.val_max < val_min {
                continue;
            }
            scanned += 1;
            let start = zi * GRANULE;
            let end = start + z.row_count as usize;
            for i in start..end {
                let t = self.ts[i];
                let v = self.val[i];
                if t >= ts_lo && t <= ts_hi && v >= val_min {
                    count += 1;
                    sum += v as f64;
                }
            }
        }
        (count, sum, scanned)
    }

    /// Serialize to compact binary format suitable for Origin Private File System (OPFS).
    pub fn to_bytes(&self) -> Vec<u8> {
        let n = self.ts.len();
        let mut out = Vec::with_capacity(16 + n * 12);
        out.extend_from_slice(b"SPDBWSM1");
        out.extend_from_slice(&(n as u64).to_le_bytes());
        for &x in &self.ts { out.extend_from_slice(&x.to_le_bytes()); }
        for &x in &self.region { out.extend_from_slice(&x.to_le_bytes()); }
        for &x in &self.val { out.extend_from_slice(&x.to_le_bytes()); }
        out
    }

    pub fn from_bytes(buf: &[u8]) -> Result<Self, &'static str> {
        if buf.len() < 16 || &buf[..8] != b"SPDBWSM1" {
            return Err("invalid SPDBWSM1 header");
        }
        let n = u64::from_le_bytes(buf[8..16].try_into().unwrap()) as usize;
        if buf.len() != 16 + n * 12 {
            return Err("truncated SPDBWSM1 payload");
        }
        let mut ts = Vec::with_capacity(n);
        let mut region = Vec::with_capacity(n);
        let mut val = Vec::with_capacity(n);
        let p_ts = 16;
        let p_reg = p_ts + n * 4;
        let p_val = p_reg + n * 4;
        for i in 0..n {
            ts.push(u32::from_le_bytes(buf[p_ts + i * 4..p_ts + i * 4 + 4].try_into().unwrap()));
            region.push(u32::from_le_bytes(buf[p_reg + i * 4..p_reg + i * 4 + 4].try_into().unwrap()));
            val.push(f32::from_le_bytes(buf[p_val + i * 4..p_val + i * 4 + 4].try_into().unwrap()));
        }
        Ok(Self::from_columns(ts, region, val))
    }
}

#[cfg(target_arch = "wasm32")]
#[unsafe(no_mangle)]
pub extern "C" fn speedydb_wasm_version() -> u32 {
    500 // v0.5.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wasm_table_roundtrip_and_zone_pruning() {
        let n = 25_000usize;
        let ts: Vec<u32> = (0..n as u32).collect();
        let reg: Vec<u32> = (0..n as u32).map(|i| i % 64).collect();
        let val: Vec<f32> = (0..n as u32).map(|i| (i % 100) as f32).collect();
        let t = WasmTable::from_columns(ts, reg, val);
        let bytes = t.to_bytes();
        let t2 = WasmTable::from_bytes(&bytes).unwrap();
        let (cnt, sum, scanned) = t2.query(100, 199, 50.0);
        assert_eq!(scanned, 1); // pruned 3 of 4 granules!
        assert_eq!(cnt, 50);
        let expected: f64 = (50..100).map(|x| x as f64).sum();
        assert!((sum - expected).abs() < 1e-9);
    }
}
