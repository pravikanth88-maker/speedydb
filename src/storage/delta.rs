// The row batch of the old live store's WAL records (ts, series_id, region_id, val).
#![allow(dead_code)]

use crate::format::{ColumnTable, MAX_REGIONS};

#[derive(Clone, Debug)]
pub struct ColumnBatch {
    pub timestamp: Vec<u32>,
    pub series_id: Vec<u32>,
    pub region_id: Vec<u32>,
    pub value: Vec<f32>,
}

impl ColumnBatch {
    pub fn len(&self) -> usize {
        self.timestamp.len()
    }

    pub fn is_empty(&self) -> bool {
        self.timestamp.is_empty()
    }

    pub fn validate(&self) -> Result<(), String> {
        let n = self.timestamp.len();
        if self.series_id.len() != n || self.region_id.len() != n || self.value.len() != n {
            return Err("column batch length mismatch".into());
        }
        if let Some(&bad) = self.region_id.iter().find(|&&r| r >= MAX_REGIONS) {
            return Err(format!("region_id {bad} >= {MAX_REGIONS} rejected"));
        }
        Ok(())
    }

    pub fn from_table(table: &ColumnTable, start: usize, end: usize) -> Self {
        Self {
            timestamp: table.timestamp[start..end].to_vec(),
            series_id: table.series_id[start..end].to_vec(),
            region_id: table.region_id[start..end].to_vec(),
            value: table.value[start..end].to_vec(),
        }
    }
}
