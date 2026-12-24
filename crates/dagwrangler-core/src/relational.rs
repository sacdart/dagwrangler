//! Relational operators for Phase 3B: Union, Deduplicate (with non-determinism audit), and Sort.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use arrow_array::builder::UInt32Builder;
use arrow_array::{new_null_array, ArrayRef, RecordBatch};
use arrow_cast::cast;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use arrow_select::concat::concat_batches;
use arrow_select::take::take;

use crate::error::CoreError;
use crate::key::{extract_composite_keys, extract_key_value, CompositeKey};

const MAX_SAMPLES: usize = 10;

/// Audit metrics produced by `execute_union`.
#[derive(Debug, Clone, PartialEq)]
pub struct UnionAuditMetrics {
    pub input_tables: usize,
    pub input_row_counts: Vec<usize>,
    pub output_rows: usize,
    pub missing_columns: Vec<String>,
    pub dtype_mismatches: Vec<String>,
}

/// Audit metrics produced by `execute_deduplicate`.
#[derive(Debug, Clone, PartialEq)]
pub struct DeduplicateAuditMetrics {
    pub input_rows: usize,
    pub output_rows: usize,
    pub dropped_rows: usize,
    pub drop_ratio: f64,
    pub duplicate_key_groups: usize,
    pub nondeterministic_group_count: usize,
    pub nondeterministic_row_count: usize,
    pub nondeterministic_ratio: f64,
    pub conflict_samples: Vec<String>,
}

fn is_int(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    )
}

fn is_float(dt: &DataType) -> bool {
    matches!(dt, DataType::Float32 | DataType::Float64)
}

fn is_temporal(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
    )
}

fn resolve_common_dtype(types: &[DataType]) -> DataType {
    if types.is_empty() {
        return DataType::Utf8;
    }
    let first = &types[0];
    if types.iter().all(|t| t == first) {
        return first.clone();
    }
    if types.iter().all(|t| is_int(t) || is_float(t)) {
        if types.iter().all(is_int) {
            return DataType::Int64;
        }
        return DataType::Float64;
    }
    if types.iter().all(is_temporal) {
        return DataType::Timestamp(TimeUnit::Microsecond, None);
    }
    DataType::Utf8
}

/// Concatenates two or more batches vertically (`strict` or `diagonal`), reporting schema and dtype drift.
pub fn execute_union(
    batches: &[RecordBatch],
    mode: &str,
) -> Result<(RecordBatch, UnionAuditMetrics), CoreError> {
    if batches.len() < 2 {
        return Err(CoreError::InvalidArgument(
            "union requires at least 2 input tables".into(),
        ));
    }
    let lowered = mode.to_ascii_lowercase();
    if lowered != "strict" && lowered != "diagonal" {
        return Err(CoreError::InvalidArgument(format!(
            "unsupported union mode '{mode}'; expected 'strict' or 'diagonal'"
        )));
    }

    let input_row_counts: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
    let mut ordered_cols: Vec<String> = Vec::new();
    let mut seen_cols: BTreeSet<String> = BTreeSet::new();

    for batch in batches {
        for field in batch.schema().fields() {
            if seen_cols.insert(field.name().clone()) {
                ordered_cols.push(field.name().clone());
            }
        }
    }

    let mut missing_columns: Vec<String> = Vec::new();
    let mut dtype_mismatches: Vec<String> = Vec::new();
    let mut target_fields: Vec<Field> = Vec::with_capacity(ordered_cols.len());

    for col_name in &ordered_cols {
        let mut present_types: Vec<DataType> = Vec::new();
        let mut absent = false;
        let mut nullable = false;

        for batch in batches {
            match batch.schema().field_with_name(col_name) {
                Ok(field) => {
                    present_types.push(field.data_type().clone());
                    if field.is_nullable() {
                        nullable = true;
                    }
                }
                Err(_) => {
                    absent = true;
                    nullable = true;
                }
            }
        }

        if absent {
            missing_columns.push(col_name.clone());
        }

        let unique_types: Vec<String> = {
            let mut set = Vec::new();
            for dt in &present_types {
                let s = format!("{dt:?}");
                if !set.contains(&s) {
                    set.push(s);
                }
            }
            set
        };
        if unique_types.len() > 1 {
            dtype_mismatches.push(format!("{col_name}: {}", unique_types.join(" vs ")));
        }

        let resolved = resolve_common_dtype(&present_types);
        target_fields.push(Field::new(col_name, resolved, nullable));
    }

    let target_schema = Arc::new(Schema::new(target_fields));
    let mut aligned: Vec<RecordBatch> = Vec::with_capacity(batches.len());

    for batch in batches {
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(target_schema.fields().len());
        for field in target_schema.fields() {
            match batch.schema().index_of(field.name()) {
                Ok(idx) => {
                    let arr = batch.column(idx);
                    if arr.data_type() == field.data_type() {
                        cols.push(Arc::clone(arr));
                    } else {
                        cols.push(cast(arr.as_ref(), field.data_type())?);
                    }
                }
                Err(_) => {
                    cols.push(new_null_array(field.data_type(), batch.num_rows()));
                }
            }
        }
        aligned.push(RecordBatch::try_new(Arc::clone(&target_schema), cols)?);
    }

    let merged = concat_batches(&target_schema, &aligned)?;
    let output_rows = merged.num_rows();
    Ok((
        merged,
        UnionAuditMetrics {
            input_tables: batches.len(),
            input_row_counts,
            output_rows,
            missing_columns,
            dtype_mismatches,
        },
    ))
}

fn compare_composite(
    a: &CompositeKey,
    b: &CompositeKey,
    descending: &[bool],
    nulls_last: bool,
) -> Ordering {
    for ((ka, kb), &desc) in a.0.iter().zip(b.0.iter()).zip(descending.iter()) {
        let ord = match (ka.is_null(), kb.is_null()) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if nulls_last {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, true) => {
                if nulls_last {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, false) => {
                let raw = ka.cmp(kb);
                if desc {
                    raw.reverse()
                } else {
                    raw
                }
            }
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

/// Stably sorts `batch` by `by` columns with explicit per-column direction and `nulls_last`.
pub fn execute_sort(
    batch: &RecordBatch,
    by: &[String],
    descending: &[bool],
    nulls_last: bool,
) -> Result<RecordBatch, CoreError> {
    if by.is_empty() {
        return Err(CoreError::InvalidArgument(
            "sort requires at least one column".into(),
        ));
    }
    if by.len() != descending.len() {
        return Err(CoreError::InvalidArgument(
            "sort 'by' and 'descending' lengths must match".into(),
        ));
    }

    let num_rows = batch.num_rows();
    if num_rows <= 1 {
        return Ok(batch.clone());
    }

    let keys = extract_composite_keys(batch, by)?;
    let mut indices: Vec<usize> = (0..num_rows).collect();
    indices.sort_by(|&i, &j| {
        compare_composite(&keys[i], &keys[j], descending, nulls_last).then_with(|| i.cmp(&j))
    });

    let mut take_builder = UInt32Builder::with_capacity(num_rows);
    for idx in indices {
        take_builder.append_value(idx as u32);
    }
    let take_idx = take_builder.finish();
    let cols: Result<Vec<ArrayRef>, _> = batch
        .columns()
        .iter()
        .map(|c| take(c.as_ref(), &take_idx, None))
        .collect();
    Ok(RecordBatch::try_new(batch.schema(), cols?)?)
}

/// Deduplicates `batch` by `subset` (optionally ordered by `order_by`), auditing drops and tie conflicts.
pub fn execute_deduplicate(
    batch: &RecordBatch,
    subset: &[String],
    order_by: &[String],
    descending: bool,
    keep: &str,
) -> Result<(RecordBatch, DeduplicateAuditMetrics), CoreError> {
    if subset.is_empty() {
        return Err(CoreError::InvalidArgument(
            "deduplicate requires at least one subset column".into(),
        ));
    }
    let lowered_keep = keep.to_ascii_lowercase();
    if lowered_keep != "first" && lowered_keep != "last" {
        return Err(CoreError::InvalidArgument(format!(
            "unsupported deduplicate keep '{keep}'; expected 'first' or 'last'"
        )));
    }

    let input_rows = batch.num_rows();
    if input_rows == 0 {
        return Ok((
            batch.clone(),
            DeduplicateAuditMetrics {
                input_rows: 0,
                output_rows: 0,
                dropped_rows: 0,
                drop_ratio: 0.0,
                duplicate_key_groups: 0,
                nondeterministic_group_count: 0,
                nondeterministic_row_count: 0,
                nondeterministic_ratio: 0.0,
                conflict_samples: Vec::new(),
            },
        ));
    }

    let subset_keys = extract_composite_keys(batch, subset)?;
    let order_keys = if order_by.is_empty() {
        None
    } else {
        Some(extract_composite_keys(batch, order_by)?)
    };

    let mut ordered_indices: Vec<usize> = (0..input_rows).collect();
    if let Some(ref ok) = order_keys {
        let desc_flags = vec![descending; order_by.len()];
        ordered_indices.sort_by(|&i, &j| {
            compare_composite(&ok[i], &ok[j], &desc_flags, true).then_with(|| i.cmp(&j))
        });
    }

    let mut groups: HashMap<CompositeKey, Vec<usize>> = HashMap::new();
    for &row_idx in &ordered_indices {
        groups
            .entry(subset_keys[row_idx].clone())
            .or_default()
            .push(row_idx);
    }

    let subset_set: BTreeSet<&str> = subset.iter().map(String::as_str).collect();
    let schema = batch.schema();
    let payload_cols: Vec<(usize, String)> = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| !subset_set.contains(f.name().as_str()))
        .map(|(i, f)| (i, f.name().clone()))
        .collect();

    let mut winners: BTreeSet<usize> = BTreeSet::new();
    let mut dup_group_count = 0usize;
    let mut nondet_group_count = 0usize;
    let mut nondet_row_count = 0usize;
    let mut conflict_map: BTreeMap<String, String> = BTreeMap::new();

    for (key, group_rows) in &groups {
        let winner = if lowered_keep == "first" {
            group_rows[0]
        } else {
            group_rows[group_rows.len() - 1]
        };
        winners.insert(winner);

        if group_rows.len() <= 1 {
            continue;
        }
        dup_group_count += 1;

        let tied_rows: Vec<usize> = match order_keys {
            None => group_rows.clone(),
            Some(ref ok) => {
                let win_ord = &ok[winner];
                group_rows
                    .iter()
                    .copied()
                    .filter(|&r| &ok[r] == win_ord)
                    .collect()
            }
        };

        if tied_rows.len() <= 1 {
            continue;
        }

        // Check whether tied winning candidates differ on any non-subset column.
        let mut first_conflict: Option<String> = None;
        for (col_idx, col_name) in &payload_cols {
            let col = batch.column(*col_idx).as_ref();
            let base_val = extract_key_value(col, tied_rows[0])?;
            for &other_row in &tied_rows[1..] {
                let other_val = extract_key_value(col, other_row)?;
                if other_val != base_val {
                    first_conflict = Some(format!(
                        "{} ({col_name}: {} vs {})",
                        key.display_key(),
                        base_val.display_value(),
                        other_val.display_value()
                    ));
                    break;
                }
            }
            if first_conflict.is_some() {
                break;
            }
        }

        if let Some(sample) = first_conflict {
            nondet_group_count += 1;
            nondet_row_count += tied_rows.len();
            if conflict_map.len() < MAX_SAMPLES {
                conflict_map.insert(key.display_key(), sample);
            }
        }
    }

    let mut take_builder = UInt32Builder::with_capacity(winners.len());
    for row_idx in ordered_indices {
        if winners.contains(&row_idx) {
            take_builder.append_value(row_idx as u32);
        }
    }
    let take_idx = take_builder.finish();
    let cols: Result<Vec<ArrayRef>, _> = batch
        .columns()
        .iter()
        .map(|c| take(c.as_ref(), &take_idx, None))
        .collect();
    let out_batch = RecordBatch::try_new(schema, cols?)?;

    let output_rows = out_batch.num_rows();
    let dropped_rows = input_rows.saturating_sub(output_rows);
    let drop_ratio = dropped_rows as f64 / input_rows as f64;
    let nondeterministic_ratio = nondet_row_count as f64 / input_rows as f64;

    Ok((
        out_batch,
        DeduplicateAuditMetrics {
            input_rows,
            output_rows,
            dropped_rows,
            drop_ratio,
            duplicate_key_groups: dup_group_count,
            nondeterministic_group_count: nondet_group_count,
            nondeterministic_row_count: nondet_row_count,
            nondeterministic_ratio,
            conflict_samples: conflict_map.into_values().collect(),
        },
    ))
}
