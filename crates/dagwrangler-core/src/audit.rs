//! High-throughput join, pivot, and filter audit probes built on Arrow and rayon.

use std::collections::{BTreeSet, HashMap, HashSet};

use arrow_array::RecordBatch;

use crate::error::CoreError;
use crate::key::{extract_composite_keys, extract_key_value, CompositeKey};

const MAX_SAMPLES: usize = 10;

/// Supported join types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinHow {
    Inner,
    Left,
    Right,
    Outer,
}

impl JoinHow {
    /// Parses a join type string (`inner`, `left`, `right`, `outer`, `full`).
    pub fn parse(raw: &str) -> Result<Self, CoreError> {
        match raw.to_ascii_lowercase().as_str() {
            "inner" => Ok(Self::Inner),
            "left" => Ok(Self::Left),
            "right" => Ok(Self::Right),
            "outer" | "full" => Ok(Self::Outer),
            other => Err(CoreError::InvalidArgument(format!(
                "unsupported join type: {other}"
            ))),
        }
    }
}

/// Exact audit metrics computed for a join step.
#[derive(Debug, Clone, PartialEq)]
pub struct JoinAuditMetrics {
    pub left_rows: usize,
    pub right_rows: usize,
    pub output_rows: usize,
    pub row_expansion_ratio: f64,
    pub orphan_left_count: usize,
    pub orphan_left_ratio: f64,
    pub orphan_left_samples: Vec<String>,
    pub orphan_right_count: usize,
    pub orphan_right_ratio: f64,
    pub orphan_right_samples: Vec<String>,
    pub left_duplicate_key_count: usize,
    pub right_duplicate_key_count: usize,
    pub right_duplicate_samples: Vec<(String, usize)>,
    pub detected_cardinality: String,
    pub column_collisions: Vec<String>,
}

/// Exact audit metrics computed for a pivot step.
#[derive(Debug, Clone, PartialEq)]
pub struct PivotAuditMetrics {
    pub input_rows: usize,
    pub output_rows: usize,
    pub pivot_column_cardinality: usize,
    pub duplicate_cell_count: usize,
    pub total_cells: usize,
    pub duplicate_cell_ratio: f64,
    pub duplicate_cell_samples: Vec<(String, usize)>,
    pub null_pivot_key_count: usize,
}

/// Exact audit metrics computed for a filter step.
#[derive(Debug, Clone, PartialEq)]
pub struct FilterAuditMetrics {
    pub input_rows: usize,
    pub output_rows: usize,
    pub dropped_rows: usize,
    pub drop_ratio: f64,
}

fn build_key_counts(keys: &[CompositeKey]) -> (HashMap<&CompositeKey, usize>, usize) {
    let mut counts: HashMap<&CompositeKey, usize> = HashMap::new();
    let mut null_rows = 0usize;
    for key in keys {
        if key.has_null() {
            null_rows += 1;
        } else {
            *counts.entry(key).or_insert(0) += 1;
        }
    }
    (counts, null_rows)
}

/// Computes exact join audit diagnostics without materializing exploded output rows.
pub fn audit_join(
    left: &RecordBatch,
    right: &RecordBatch,
    left_on: &[String],
    right_on: &[String],
    how: JoinHow,
) -> Result<JoinAuditMetrics, CoreError> {
    if left_on.len() != right_on.len() {
        return Err(CoreError::InvalidArgument(format!(
            "left_on length ({}) must match right_on length ({})",
            left_on.len(),
            right_on.len()
        )));
    }

    let (left_keys_res, right_keys_res) = rayon::join(
        || extract_composite_keys(left, left_on),
        || extract_composite_keys(right, right_on),
    );
    let left_keys = left_keys_res?;
    let right_keys = right_keys_res?;

    let ((left_counts, left_nulls), (right_counts, right_nulls)) = rayon::join(
        || build_key_counts(&left_keys),
        || build_key_counts(&right_keys),
    );

    let left_rows = left.num_rows();
    let right_rows = right.num_rows();

    let mut matched_rows = 0usize;
    let mut orphan_left_count = left_nulls;
    let mut orphan_left_set: BTreeSet<String> = BTreeSet::new();
    if left_nulls > 0 {
        orphan_left_set.insert("NULL".to_string());
    }

    for (key, &l_cnt) in &left_counts {
        if let Some(&r_cnt) = right_counts.get(key) {
            matched_rows += l_cnt * r_cnt;
        } else {
            orphan_left_count += l_cnt;
            orphan_left_set.insert(key.display_key());
        }
    }

    let mut orphan_right_count = right_nulls;
    let mut orphan_right_set: BTreeSet<String> = BTreeSet::new();
    if right_nulls > 0 {
        orphan_right_set.insert("NULL".to_string());
    }

    for (key, &r_cnt) in &right_counts {
        if !left_counts.contains_key(key) {
            orphan_right_count += r_cnt;
            orphan_right_set.insert(key.display_key());
        }
    }

    let output_rows = match how {
        JoinHow::Inner => matched_rows,
        JoinHow::Left => matched_rows + orphan_left_count,
        JoinHow::Right => matched_rows + orphan_right_count,
        JoinHow::Outer => matched_rows + orphan_left_count + orphan_right_count,
    };

    let row_expansion_ratio = if left_rows > 0 {
        output_rows as f64 / left_rows as f64
    } else {
        1.0
    };
    let orphan_left_ratio = if left_rows > 0 {
        orphan_left_count as f64 / left_rows as f64
    } else {
        0.0
    };
    let orphan_right_ratio = if right_rows > 0 {
        orphan_right_count as f64 / right_rows as f64
    } else {
        0.0
    };

    let left_duplicate_key_count = left_counts.values().filter(|&&c| c > 1).count();
    let mut right_dups: Vec<(String, usize)> = right_counts
        .iter()
        .filter(|(_, &c)| c > 1)
        .map(|(k, &c)| (k.display_key(), c))
        .collect();
    let right_duplicate_key_count = right_dups.len();
    right_dups.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    right_dups.truncate(MAX_SAMPLES);

    let detected_cardinality =
        match (left_duplicate_key_count > 0, right_duplicate_key_count > 0) {
            (false, false) => "1:1",
            (true, false) => "m:1",
            (false, true) => "1:m",
            (true, true) => "m:m",
        }
        .to_string();

    let same_keys = left_on == right_on;
    let right_key_set: HashSet<&str> = right_on.iter().map(String::as_str).collect();
    let left_schema = left.schema();
    let right_schema = right.schema();
    let left_col_set: HashSet<&str> = left_schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();

    let mut column_collisions: Vec<String> = right_schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .filter(|name| {
            if same_keys && right_key_set.contains(name) {
                return false;
            }
            left_col_set.contains(name)
        })
        .map(str::to_string)
        .collect();
    column_collisions.sort();

    Ok(JoinAuditMetrics {
        left_rows,
        right_rows,
        output_rows,
        row_expansion_ratio,
        orphan_left_count,
        orphan_left_ratio,
        orphan_left_samples: orphan_left_set.into_iter().take(MAX_SAMPLES).collect(),
        orphan_right_count,
        orphan_right_ratio,
        orphan_right_samples: orphan_right_set.into_iter().take(MAX_SAMPLES).collect(),
        left_duplicate_key_count,
        right_duplicate_key_count,
        right_duplicate_samples: right_dups,
        detected_cardinality,
        column_collisions,
    })
}

/// Computes exact pivot audit diagnostics, surfacing duplicate `(index, pivot_col)` cells.
pub fn audit_pivot(
    batch: &RecordBatch,
    index_cols: &[String],
    pivot_col: &str,
    value_col: &str,
) -> Result<PivotAuditMetrics, CoreError> {
    if batch.schema().index_of(value_col).is_err() {
        return Err(CoreError::MissingColumn(value_col.to_string()));
    }
    let pivot_idx = batch
        .schema()
        .index_of(pivot_col)
        .map_err(|_| CoreError::MissingColumn(pivot_col.to_string()))?;
    let pivot_arr = batch.column(pivot_idx).as_ref();
    let index_keys = extract_composite_keys(batch, index_cols)?;

    let mut distinct_indices = HashSet::new();
    let mut distinct_pivot_vals = HashSet::new();
    let mut cell_counts: HashMap<(CompositeKey, String), usize> = HashMap::new();
    let mut null_pivot_key_count = 0usize;

    for (row, idx_key) in index_keys.into_iter().enumerate() {
        distinct_indices.insert(idx_key.clone());
        let pval = extract_key_value(pivot_arr, row)?;
        if pval.is_null() {
            null_pivot_key_count += 1;
            continue;
        }
        let plabel = pval.display_value();
        distinct_pivot_vals.insert(plabel.clone());
        *cell_counts.entry((idx_key, plabel)).or_insert(0) += 1;
    }

    let total_cells = cell_counts.len();
    let mut dup_cells: Vec<(String, usize)> = cell_counts
        .into_iter()
        .filter(|(_, count)| *count > 1)
        .map(|((idx_key, plabel), count)| {
            (format!("{} | {}", idx_key.display_key(), plabel), count)
        })
        .collect();
    let duplicate_cell_count = dup_cells.len();
    dup_cells.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    dup_cells.truncate(MAX_SAMPLES);

    let duplicate_cell_ratio = if total_cells > 0 {
        duplicate_cell_count as f64 / total_cells as f64
    } else {
        0.0
    };

    Ok(PivotAuditMetrics {
        input_rows: batch.num_rows(),
        output_rows: distinct_indices.len(),
        pivot_column_cardinality: distinct_pivot_vals.len(),
        duplicate_cell_count,
        total_cells,
        duplicate_cell_ratio,
        duplicate_cell_samples: dup_cells,
        null_pivot_key_count,
    })
}
