//! Phase 2A cleaning operators and built-in silent-bug audits:
//! Cast, FillNA, Regex, Derive, Unpivot, and Window.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use arrow_array::builder::{
    BooleanBuilder, Date32Builder, Float64Builder, Int64Builder, StringBuilder,
    TimestampMicrosecondBuilder, UInt32Builder,
};
use arrow_array::{
    Array, ArrayRef, Float64Array, LargeStringArray, RecordBatch, StringArray, StringViewArray,
};
use arrow_cast::cast;
use arrow_schema::{DataType, Field, Schema};
use arrow_select::concat::concat;
use arrow_select::take::take;
use regex::Regex;
use serde::Deserialize;
use serde_json::Value;

use crate::error::CoreError;
use crate::expr::{eval_expression, parse_expression, referenced_columns};
use crate::key::{extract_composite_keys, extract_key_value, CompositeKey, KeyValue};

const MAX_SAMPLES: usize = 10;

/// Audit metrics for type-casting conversions.
#[derive(Debug, Clone, PartialEq)]
pub struct CastAuditMetrics {
    pub input_rows: usize,
    pub non_null_input_count: usize,
    pub new_null_count: usize,
    pub new_null_ratio: f64,
    pub failed_samples: Vec<String>,
    pub truncated_count: usize,
    pub truncated_ratio: f64,
    pub truncated_samples: Vec<String>,
}

/// Audit metrics for missing-value imputation.
#[derive(Debug, Clone, PartialEq)]
pub struct FillNaAuditMetrics {
    pub input_rows: usize,
    pub filled_count: usize,
    pub fill_ratio: f64,
    pub fill_value_display: String,
    pub mean_before: Option<f64>,
    pub mean_after: Option<f64>,
    pub std_before: Option<f64>,
    pub std_after: Option<f64>,
    pub std_shift_ratio: f64,
}

/// Audit metrics for regex extract/replace steps.
#[derive(Debug, Clone, PartialEq)]
pub struct RegexAuditMetrics {
    pub input_rows: usize,
    pub non_null_input_count: usize,
    pub matched_count: usize,
    pub unmatched_count: usize,
    pub non_match_ratio: f64,
    pub all_null_output: bool,
    pub unmatched_samples: Vec<String>,
}

/// Audit metrics for controlled derived-expression columns.
#[derive(Debug, Clone, PartialEq)]
pub struct DeriveAuditMetrics {
    pub input_rows: usize,
    pub null_count: usize,
    pub null_ratio: f64,
    pub referenced_columns: Vec<String>,
}

/// Audit metrics for window function sort-key ties.
#[derive(Debug, Clone, PartialEq)]
pub struct WindowAuditMetrics {
    pub input_rows: usize,
    pub tie_group_count: usize,
    pub tied_row_count: usize,
    pub tie_row_ratio: f64,
    pub tie_samples: Vec<(String, usize)>,
}

/// Specification deserialized from JSON for window execution.
#[derive(Debug, Clone, Deserialize)]
pub struct WindowSpec {
    pub output_column: String,
    pub func: String,
    #[serde(default)]
    pub column: Option<String>,
    #[serde(default)]
    pub partition_by: Vec<String>,
    pub order_by: Vec<String>,
    #[serde(default)]
    pub descending: bool,
    #[serde(default = "default_offset")]
    pub offset: usize,
    #[serde(default = "default_window_size")]
    pub window_size: usize,
}

fn default_offset() -> usize {
    1
}

fn default_window_size() -> usize {
    3
}

fn replace_or_append_column(
    batch: &RecordBatch,
    output_column: &str,
    array: ArrayRef,
    nullable: bool,
) -> Result<RecordBatch, CoreError> {
    let schema = batch.schema();
    let new_field = Field::new(output_column, array.data_type().clone(), nullable);
    let mut fields = Vec::with_capacity(schema.fields().len() + 1);
    let mut columns = Vec::with_capacity(batch.num_columns() + 1);
    let mut replaced = false;

    for (idx, field) in schema.fields().iter().enumerate() {
        if field.name() == output_column {
            fields.push(new_field.clone());
            columns.push(Arc::clone(&array));
            replaced = true;
        } else {
            fields.push(field.as_ref().clone());
            columns.push(Arc::clone(batch.column(idx)));
        }
    }
    if !replaced {
        fields.push(new_field);
        columns.push(array);
    }

    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns,
    )?)
}

fn get_str_value(array: &dyn Array, row: usize) -> Result<String, CoreError> {
    match array.data_type() {
        DataType::Utf8 => Ok(array
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| CoreError::UnsupportedDataType("Utf8".into()))?
            .value(row)
            .to_string()),
        DataType::LargeUtf8 => Ok(array
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .ok_or_else(|| CoreError::UnsupportedDataType("LargeUtf8".into()))?
            .value(row)
            .to_string()),
        DataType::Utf8View => Ok(array
            .as_any()
            .downcast_ref::<StringViewArray>()
            .ok_or_else(|| CoreError::UnsupportedDataType("Utf8View".into()))?
            .value(row)
            .to_string()),
        _ => Ok(extract_key_value(array, row)?.display_value()),
    }
}

fn parse_f64_from_key(kv: &KeyValue) -> Option<f64> {
    match kv {
        KeyValue::Int(i) => Some(*i as f64),
        KeyValue::Float(b) => Some(f64::from_bits(*b)).filter(|v| v.is_finite()),
        KeyValue::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
        KeyValue::Str(s) => s.trim().parse::<f64>().ok().filter(|v| v.is_finite()),
        KeyValue::Date(_) | KeyValue::Timestamp(_) | KeyValue::Null => None,
    }
}

/// Casts `column` to `target_type` (`int64`, `float64`, `string`, `bool`, `date`, `timestamp`)
/// while auditing new nulls and truncation.
pub fn execute_cast(
    batch: &RecordBatch,
    column: &str,
    target_type: &str,
    output_column: Option<&str>,
) -> Result<(RecordBatch, CastAuditMetrics), CoreError> {
    let col_idx = batch
        .schema()
        .index_of(column)
        .map_err(|_| CoreError::MissingColumn(column.to_string()))?;
    let col = batch.column(col_idx).as_ref();
    let num_rows = batch.num_rows();
    let out_name = output_column.unwrap_or(column);

    let mut non_null_input = 0usize;
    let mut new_null_count = 0usize;
    let mut failed_set = BTreeSet::new();
    let mut truncated_count = 0usize;
    let mut truncated_set = BTreeSet::new();

    let out_array: ArrayRef = match target_type.to_ascii_lowercase().as_str() {
        "float64" => {
            let mut b = Float64Builder::with_capacity(num_rows);
            for row in 0..num_rows {
                let kv = extract_key_value(col, row)?;
                if kv.is_null() {
                    b.append_null();
                    continue;
                }
                non_null_input += 1;
                if let Some(f) = parse_f64_from_key(&kv) {
                    b.append_value(f);
                } else {
                    new_null_count += 1;
                    failed_set.insert(kv.display_value());
                    b.append_null();
                }
            }
            Arc::new(b.finish())
        }
        "int64" => {
            let mut b = Int64Builder::with_capacity(num_rows);
            for row in 0..num_rows {
                let kv = extract_key_value(col, row)?;
                if kv.is_null() {
                    b.append_null();
                    continue;
                }
                non_null_input += 1;
                if let Some(f) = parse_f64_from_key(&kv) {
                    let trunc = f.trunc();
                    if f.fract() != 0.0 {
                        truncated_count += 1;
                        truncated_set.insert(format!("{} -> {}", kv.display_value(), trunc as i64));
                    }
                    b.append_value(trunc as i64);
                } else {
                    new_null_count += 1;
                    failed_set.insert(kv.display_value());
                    b.append_null();
                }
            }
            Arc::new(b.finish())
        }
        "string" => {
            for row in 0..num_rows {
                if !col.is_null(row) {
                    non_null_input += 1;
                }
            }
            cast(col, &DataType::Utf8)?
        }
        "bool" => {
            let mut b = BooleanBuilder::with_capacity(num_rows);
            for row in 0..num_rows {
                let kv = extract_key_value(col, row)?;
                if kv.is_null() {
                    b.append_null();
                    continue;
                }
                non_null_input += 1;
                let parsed = match &kv {
                    KeyValue::Bool(v) => Some(*v),
                    KeyValue::Int(i) => Some(*i != 0),
                    KeyValue::Float(bits) => Some(f64::from_bits(*bits) != 0.0),
                    KeyValue::Str(s) => match s.trim().to_ascii_lowercase().as_str() {
                        "true" | "1" | "yes" => Some(true),
                        "false" | "0" | "no" => Some(false),
                        _ => None,
                    },
                    KeyValue::Date(_) | KeyValue::Timestamp(_) | KeyValue::Null => None,
                };
                if let Some(flag) = parsed {
                    b.append_value(flag);
                } else {
                    new_null_count += 1;
                    failed_set.insert(kv.display_value());
                    b.append_null();
                }
            }
            Arc::new(b.finish())
        }
        "date" => {
            let mut b = Date32Builder::with_capacity(num_rows);
            for row in 0..num_rows {
                let kv = extract_key_value(col, row)?;
                if kv.is_null() {
                    b.append_null();
                    continue;
                }
                non_null_input += 1;
                let parsed = match &kv {
                    KeyValue::Date(d) => Some(*d),
                    KeyValue::Timestamp(us) => {
                        Some(us.div_euclid(crate::temporal::MICROS_PER_DAY) as i32)
                    }
                    KeyValue::Str(s) => crate::temporal::parse_date_str(s, None),
                    _ => None,
                };
                if let Some(days) = parsed {
                    b.append_value(days);
                } else {
                    new_null_count += 1;
                    failed_set.insert(kv.display_value());
                    b.append_null();
                }
            }
            Arc::new(b.finish())
        }
        "timestamp" => {
            let mut b = TimestampMicrosecondBuilder::with_capacity(num_rows);
            for row in 0..num_rows {
                let kv = extract_key_value(col, row)?;
                if kv.is_null() {
                    b.append_null();
                    continue;
                }
                non_null_input += 1;
                let parsed = match &kv {
                    KeyValue::Timestamp(us) => Some(*us),
                    KeyValue::Date(d) => Some(i64::from(*d) * crate::temporal::MICROS_PER_DAY),
                    KeyValue::Str(s) => crate::temporal::parse_timestamp_str(s),
                    _ => None,
                };
                if let Some(us) = parsed {
                    b.append_value(us);
                } else {
                    new_null_count += 1;
                    failed_set.insert(kv.display_value());
                    b.append_null();
                }
            }
            Arc::new(b.finish())
        }
        other => {
            return Err(CoreError::InvalidArgument(format!(
                "unsupported cast target type: {other}"
            )))
        }
    };

    let denom = non_null_input as f64;
    let metrics = CastAuditMetrics {
        input_rows: num_rows,
        non_null_input_count: non_null_input,
        new_null_count,
        new_null_ratio: if non_null_input > 0 {
            new_null_count as f64 / denom
        } else {
            0.0
        },
        failed_samples: failed_set.into_iter().take(MAX_SAMPLES).collect(),
        truncated_count,
        truncated_ratio: if non_null_input > 0 {
            truncated_count as f64 / denom
        } else {
            0.0
        },
        truncated_samples: truncated_set.into_iter().take(MAX_SAMPLES).collect(),
    };

    let out_batch = replace_or_append_column(batch, out_name, out_array, true)?;
    Ok((out_batch, metrics))
}

fn mean_and_std(values: &[f64]) -> (Option<f64>, Option<f64>) {
    if values.is_empty() {
        return (None, None);
    }
    let n = values.len() as f64;
    let mean = values.iter().sum::<f64>() / n;
    let var = values.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / n;
    (Some(mean), Some(var.sqrt()))
}

fn is_numeric_type(dtype: &DataType) -> bool {
    matches!(
        dtype,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
    )
}

/// Fills missing values in `column` using `strategy` and audits imputation ratio and std shift.
pub fn execute_fillna(
    batch: &RecordBatch,
    column: &str,
    strategy: &str,
    constant_value: Option<&Value>,
) -> Result<(RecordBatch, FillNaAuditMetrics), CoreError> {
    let col_idx = batch
        .schema()
        .index_of(column)
        .map_err(|_| CoreError::MissingColumn(column.to_string()))?;
    let col = batch.column(col_idx).as_ref();
    let num_rows = batch.num_rows();
    let strat = strategy.to_ascii_lowercase();

    if is_numeric_type(col.data_type()) {
        let cast_arr = cast(col, &DataType::Float64)?;
        let f64_arr = cast_arr
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| CoreError::UnsupportedDataType(format!("{:?}", col.data_type())))?;
        let mut before_vals = Vec::with_capacity(num_rows);
        for row in 0..num_rows {
            if !f64_arr.is_null(row) {
                let v = f64_arr.value(row);
                if !v.is_nan() {
                    before_vals.push(v);
                }
            }
        }
        let (mean_before, std_before) = mean_and_std(&before_vals);

        let fill_val = match strat.as_str() {
            "zero" => 0.0,
            "constant" => constant_value.and_then(Value::as_f64).ok_or_else(|| {
                CoreError::InvalidArgument("constant numeric fillna requires numeric value".into())
            })?,
            "mean" => mean_before.unwrap_or(0.0),
            "median" => {
                if before_vals.is_empty() {
                    0.0
                } else {
                    let mut sorted = before_vals.clone();
                    sorted.sort_by(f64::total_cmp);
                    let mid = sorted.len() / 2;
                    if sorted.len() % 2 == 1 {
                        sorted[mid]
                    } else {
                        (sorted[mid - 1] + sorted[mid]) / 2.0
                    }
                }
            }
            "mode" => {
                if before_vals.is_empty() {
                    0.0
                } else {
                    let mut counts: BTreeMap<KeyValue, usize> = BTreeMap::new();
                    for &v in &before_vals {
                        *counts.entry(KeyValue::from_f64(v)).or_insert(0) += 1;
                    }
                    let best = counts
                        .into_iter()
                        .max_by(|(ka, ca), (kb, cb)| ca.cmp(cb).then_with(|| kb.cmp(ka)))
                        .map(|(k, _)| k);
                    match best {
                        Some(KeyValue::Float(bits)) => f64::from_bits(bits),
                        _ => 0.0,
                    }
                }
            }
            other => {
                return Err(CoreError::InvalidArgument(format!(
                    "unsupported fillna strategy: {other}"
                )))
            }
        };

        let mut b = Float64Builder::with_capacity(num_rows);
        let mut after_vals = Vec::with_capacity(num_rows);
        let mut filled_count = 0usize;
        for row in 0..num_rows {
            if f64_arr.is_null(row) || f64_arr.value(row).is_nan() {
                filled_count += 1;
                b.append_value(fill_val);
                after_vals.push(fill_val);
            } else {
                let v = f64_arr.value(row);
                b.append_value(v);
                after_vals.push(v);
            }
        }
        let (mean_after, std_after) = mean_and_std(&after_vals);
        let std_shift_ratio = match (std_before, std_after) {
            (Some(sb), Some(sa)) if sb > 0.0 => (sa - sb).abs() / sb,
            _ => 0.0,
        };
        let out_batch = replace_or_append_column(batch, column, Arc::new(b.finish()), false)?;
        let metrics = FillNaAuditMetrics {
            input_rows: num_rows,
            filled_count,
            fill_ratio: if num_rows > 0 {
                filled_count as f64 / num_rows as f64
            } else {
                0.0
            },
            fill_value_display: fill_val.to_string(),
            mean_before,
            mean_after,
            std_before,
            std_after,
            std_shift_ratio,
        };
        return Ok((out_batch, metrics));
    }

    // String / general fallback supporting constant and mode strategies.
    let fill_str = match strat.as_str() {
        "constant" => constant_value
            .and_then(|v| {
                v.as_str()
                    .map(str::to_string)
                    .or_else(|| Some(v.to_string()))
            })
            .ok_or_else(|| CoreError::InvalidArgument("constant fillna requires a value".into()))?,
        "mode" => {
            let mut counts: BTreeMap<String, usize> = BTreeMap::new();
            for row in 0..num_rows {
                if !col.is_null(row) {
                    *counts.entry(get_str_value(col, row)?).or_insert(0) += 1;
                }
            }
            counts
                .into_iter()
                .max_by(|(ka, ca), (kb, cb)| ca.cmp(cb).then_with(|| kb.cmp(ka)))
                .map(|(k, _)| k)
                .unwrap_or_default()
        }
        other => {
            return Err(CoreError::InvalidArgument(format!(
                "fillna strategy '{other}' is only supported on numeric columns"
            )))
        }
    };

    let mut b = StringBuilder::with_capacity(num_rows, num_rows * 8);
    let mut filled_count = 0usize;
    for row in 0..num_rows {
        if col.is_null(row) {
            filled_count += 1;
            b.append_value(&fill_str);
        } else {
            b.append_value(get_str_value(col, row)?);
        }
    }
    let out_batch = replace_or_append_column(batch, column, Arc::new(b.finish()), false)?;
    Ok((
        out_batch,
        FillNaAuditMetrics {
            input_rows: num_rows,
            filled_count,
            fill_ratio: if num_rows > 0 {
                filled_count as f64 / num_rows as f64
            } else {
                0.0
            },
            fill_value_display: fill_str,
            mean_before: None,
            mean_after: None,
            std_before: None,
            std_after: None,
            std_shift_ratio: 0.0,
        },
    ))
}

/// Applies regex extract or replace on `column` while auditing non-match rate and all-null output.
pub fn execute_regex(
    batch: &RecordBatch,
    column: &str,
    mode: &str,
    pattern: &str,
    replacement: &str,
    group: usize,
    output_column: Option<&str>,
) -> Result<(RecordBatch, RegexAuditMetrics), CoreError> {
    let col_idx = batch
        .schema()
        .index_of(column)
        .map_err(|_| CoreError::MissingColumn(column.to_string()))?;
    let col = batch.column(col_idx).as_ref();
    let num_rows = batch.num_rows();
    let out_name = output_column.unwrap_or(column);
    let re = Regex::new(pattern)
        .map_err(|err| CoreError::InvalidArgument(format!("invalid regex pattern: {err}")))?;
    let is_extract = match mode.to_ascii_lowercase().as_str() {
        "extract" => true,
        "replace" => false,
        other => {
            return Err(CoreError::InvalidArgument(format!(
                "unsupported regex mode: {other}"
            )))
        }
    };

    let mut b = StringBuilder::with_capacity(num_rows, num_rows * 8);
    let mut non_null_input = 0usize;
    let mut matched = 0usize;
    let mut unmatched = 0usize;
    let mut unmatched_set = BTreeSet::new();

    for row in 0..num_rows {
        if col.is_null(row) {
            b.append_null();
            continue;
        }
        non_null_input += 1;
        let s = get_str_value(col, row)?;
        if is_extract {
            if let Some(m) = re.captures(&s).and_then(|c| c.get(group)) {
                matched += 1;
                b.append_value(m.as_str());
            } else {
                unmatched += 1;
                unmatched_set.insert(s);
                b.append_null();
            }
        } else {
            if re.is_match(&s) {
                matched += 1;
            } else {
                unmatched += 1;
                unmatched_set.insert(s.clone());
            }
            let replaced = re.replace_all(&s, replacement);
            b.append_value(replaced);
        }
    }

    let out_batch = replace_or_append_column(batch, out_name, Arc::new(b.finish()), true)?;
    let metrics = RegexAuditMetrics {
        input_rows: num_rows,
        non_null_input_count: non_null_input,
        matched_count: matched,
        unmatched_count: unmatched,
        non_match_ratio: if non_null_input > 0 {
            unmatched as f64 / non_null_input as f64
        } else {
            0.0
        },
        all_null_output: is_extract && non_null_input > 0 && matched == 0,
        unmatched_samples: unmatched_set.into_iter().take(MAX_SAMPLES).collect(),
    };
    Ok((out_batch, metrics))
}

/// Evaluates a safe controlled expression and writes the result to `output_column`.
pub fn execute_derive(
    batch: &RecordBatch,
    output_column: &str,
    expression: &str,
) -> Result<(RecordBatch, DeriveAuditMetrics), CoreError> {
    let expr = parse_expression(expression)?;
    let refs = referenced_columns(&expr);
    let arr = eval_expression(batch, &expr)?;
    let num_rows = batch.num_rows();
    let null_count = arr.null_count();
    let out_batch = replace_or_append_column(batch, output_column, arr, true)?;
    Ok((
        out_batch,
        DeriveAuditMetrics {
            input_rows: num_rows,
            null_count,
            null_ratio: if num_rows > 0 {
                null_count as f64 / num_rows as f64
            } else {
                0.0
            },
            referenced_columns: refs,
        },
    ))
}

fn unify_value_dtype(types: &[DataType]) -> DataType {
    if types.iter().all(|t| t == &types[0]) {
        return types[0].clone();
    }
    if types.iter().all(is_numeric_type) {
        return DataType::Float64;
    }
    DataType::Utf8
}

/// Unpivots `value_vars` into long format and sorts deterministically by `[id_vars..., var_name]`.
pub fn execute_unpivot(
    batch: &RecordBatch,
    id_vars: &[String],
    value_vars: &[String],
    var_name: &str,
    value_name: &str,
) -> Result<RecordBatch, CoreError> {
    if value_vars.is_empty() {
        return Err(CoreError::InvalidArgument(
            "unpivot requires at least one value_var".into(),
        ));
    }
    let schema = batch.schema();
    for col in id_vars {
        if schema.index_of(col).is_err() {
            return Err(CoreError::MissingColumn(col.clone()));
        }
    }
    let mut val_types = Vec::with_capacity(value_vars.len());
    for col in value_vars {
        let idx = schema
            .index_of(col)
            .map_err(|_| CoreError::MissingColumn(col.clone()))?;
        val_types.push(schema.field(idx).data_type().clone());
    }
    let target_val_dtype = unify_value_dtype(&val_types);
    let n_rows = batch.num_rows();

    let mut fields = Vec::with_capacity(id_vars.len() + 2);
    let mut arrays = Vec::with_capacity(id_vars.len() + 2);

    for col_name in id_vars {
        let idx = schema.index_of(col_name)?;
        let f = schema.field(idx);
        let chunks: Vec<&dyn Array> = (0..value_vars.len())
            .map(|_| batch.column(idx).as_ref())
            .collect();
        fields.push(f.clone());
        arrays.push(concat(&chunks)?);
    }

    let mut var_builder = StringBuilder::with_capacity(n_rows * value_vars.len(), 16 * n_rows);
    let mut cast_val_chunks: Vec<ArrayRef> = Vec::with_capacity(value_vars.len());
    for vname in value_vars {
        for _ in 0..n_rows {
            var_builder.append_value(vname);
        }
        let idx = schema.index_of(vname)?;
        let col = batch.column(idx);
        if col.data_type() == &target_val_dtype {
            cast_val_chunks.push(Arc::clone(col));
        } else {
            cast_val_chunks.push(cast(col.as_ref(), &target_val_dtype)?);
        }
    }
    let val_refs: Vec<&dyn Array> = cast_val_chunks.iter().map(ArrayRef::as_ref).collect();
    fields.push(Field::new(var_name, DataType::Utf8, false));
    arrays.push(Arc::new(var_builder.finish()));
    fields.push(Field::new(value_name, target_val_dtype, true));
    arrays.push(concat(&val_refs)?);

    let unsorted = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?;
    let mut sort_cols: Vec<String> = id_vars.to_vec();
    sort_cols.push(var_name.to_string());
    let sort_keys = extract_composite_keys(&unsorted, &sort_cols)?;
    let mut order: Vec<usize> = (0..unsorted.num_rows()).collect();
    order.sort_by(|&a, &b| sort_keys[a].cmp(&sort_keys[b]).then_with(|| a.cmp(&b)));

    let mut idx_builder = UInt32Builder::with_capacity(order.len());
    for row in order {
        idx_builder.append_value(row as u32);
    }
    let take_idx = idx_builder.finish();
    let sorted_cols: Result<Vec<ArrayRef>, CoreError> = unsorted
        .columns()
        .iter()
        .map(|c| Ok(take(c.as_ref(), &take_idx, None)?))
        .collect();
    Ok(RecordBatch::try_new(unsorted.schema(), sorted_cols?)?)
}

fn cmp_order_keys(a: &CompositeKey, b: &CompositeKey, descending: bool) -> Ordering {
    for (ka, kb) in a.0.iter().zip(b.0.iter()) {
        if ka.is_null() && kb.is_null() {
            continue;
        }
        // NULLs always sort last regardless of ascending/descending.
        if ka.is_null() {
            return Ordering::Greater;
        }
        if kb.is_null() {
            return Ordering::Less;
        }
        let ord = if descending { kb.cmp(ka) } else { ka.cmp(kb) };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

/// Executes a deterministic window function and audits sort-key ties per `(partition, order_by)`.
pub fn execute_window(
    batch: &RecordBatch,
    spec: &WindowSpec,
) -> Result<(RecordBatch, WindowAuditMetrics), CoreError> {
    if spec.order_by.is_empty() {
        return Err(CoreError::InvalidArgument(
            "window requires at least one order_by column".into(),
        ));
    }
    let func = spec.func.to_ascii_lowercase();
    let needs_col = matches!(
        func.as_str(),
        "lag" | "lead" | "cumsum" | "rolling_sum" | "rolling_mean"
    );
    let num_rows = batch.num_rows();

    let val_f64_arr: Option<ArrayRef> = if needs_col {
        let cname = spec.column.as_deref().ok_or_else(|| {
            CoreError::InvalidArgument(format!("window function '{func}' requires a column"))
        })?;
        let idx = batch
            .schema()
            .index_of(cname)
            .map_err(|_| CoreError::MissingColumn(cname.to_string()))?;
        Some(cast(batch.column(idx).as_ref(), &DataType::Float64)?)
    } else {
        None
    };
    let val_f64 = val_f64_arr
        .as_ref()
        .map(|a| {
            a.as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| CoreError::UnsupportedDataType("Float64".into()))
        })
        .transpose()?;

    let part_keys: Vec<CompositeKey> = if spec.partition_by.is_empty() {
        vec![CompositeKey(vec![KeyValue::Int(0)]); num_rows]
    } else {
        extract_composite_keys(batch, &spec.partition_by)?
    };
    let order_keys = extract_composite_keys(batch, &spec.order_by)?;

    // Group rows by partition key sorted ascending (NULLs last).
    let mut partitions: BTreeMap<CompositeKey, Vec<usize>> = BTreeMap::new();
    for (row, pk) in part_keys.iter().enumerate() {
        partitions.entry(pk.clone()).or_default().push(row);
    }

    let mut tie_group_count = 0usize;
    let mut tied_row_count = 0usize;
    let mut tie_samples: Vec<(String, usize)> = Vec::new();

    let is_int_out = matches!(func.as_str(), "row_number" | "rank" | "dense_rank");
    let mut sorted_row_indices: Vec<usize> = Vec::with_capacity(num_rows);
    let mut out_int: Vec<i64> = Vec::with_capacity(num_rows);
    let mut out_float: Vec<Option<f64>> = Vec::with_capacity(num_rows);

    for (pkey, mut rows) in partitions {
        rows.sort_by(|&a, &b| {
            cmp_order_keys(&order_keys[a], &order_keys[b], spec.descending).then_with(|| a.cmp(&b))
        });

        // Audit order-key ties within this partition.
        let mut order_counts: HashMap<&CompositeKey, usize> = HashMap::new();
        for &r in &rows {
            *order_counts.entry(&order_keys[r]).or_insert(0) += 1;
        }
        for (ok, cnt) in order_counts {
            if cnt > 1 {
                tie_group_count += 1;
                tied_row_count += cnt;
                let label = if spec.partition_by.is_empty() {
                    ok.display_key()
                } else {
                    format!("{} | {}", pkey.display_key(), ok.display_key())
                };
                tie_samples.push((label, cnt));
            }
        }

        let part_vals: Vec<Option<f64>> = if let Some(arr) = val_f64 {
            rows.iter()
                .map(|&r| {
                    if arr.is_null(r) {
                        None
                    } else {
                        let v = arr.value(r);
                        if v.is_nan() {
                            None
                        } else {
                            Some(v)
                        }
                    }
                })
                .collect()
        } else {
            Vec::new()
        };

        let mut cur_rank = 1i64;
        let mut cur_dense = 1i64;
        let mut running_sum = 0.0f64;
        let mut seen_non_null = false;

        for (pos, &row_idx) in rows.iter().enumerate() {
            sorted_row_indices.push(row_idx);
            if pos > 0 && order_keys[row_idx] != order_keys[rows[pos - 1]] {
                cur_rank = (pos + 1) as i64;
                cur_dense += 1;
            }
            match func.as_str() {
                "row_number" => out_int.push((pos + 1) as i64),
                "rank" => out_int.push(cur_rank),
                "dense_rank" => out_int.push(cur_dense),
                "lag" => {
                    if pos >= spec.offset {
                        out_float.push(part_vals[pos - spec.offset]);
                    } else {
                        out_float.push(None);
                    }
                }
                "lead" => {
                    if pos + spec.offset < part_vals.len() {
                        out_float.push(part_vals[pos + spec.offset]);
                    } else {
                        out_float.push(None);
                    }
                }
                "cumsum" => {
                    if let Some(v) = part_vals[pos] {
                        running_sum += v;
                        seen_non_null = true;
                    }
                    out_float.push(if seen_non_null {
                        Some(running_sum)
                    } else {
                        None
                    });
                }
                "rolling_sum" | "rolling_mean" => {
                    let win = spec.window_size.max(1);
                    let start = (pos + 1).saturating_sub(win);
                    let mut sum = 0.0f64;
                    let mut cnt = 0usize;
                    for &item in &part_vals[start..=pos] {
                        if let Some(v) = item {
                            sum += v;
                            cnt += 1;
                        }
                    }
                    if cnt == 0 {
                        out_float.push(None);
                    } else if func == "rolling_sum" {
                        out_float.push(Some(sum));
                    } else {
                        out_float.push(Some(sum / cnt as f64));
                    }
                }
                other => {
                    return Err(CoreError::InvalidArgument(format!(
                        "unsupported window function: {other}"
                    )))
                }
            }
        }
    }

    tie_samples.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    tie_samples.truncate(MAX_SAMPLES);

    let mut idx_builder = UInt32Builder::with_capacity(num_rows);
    for r in sorted_row_indices {
        idx_builder.append_value(r as u32);
    }
    let take_idx = idx_builder.finish();
    let reordered_cols: Result<Vec<ArrayRef>, CoreError> = batch
        .columns()
        .iter()
        .map(|c| Ok(take(c.as_ref(), &take_idx, None)?))
        .collect();
    let sorted_batch = RecordBatch::try_new(batch.schema(), reordered_cols?)?;

    let (win_arr, nullable): (ArrayRef, bool) = if is_int_out {
        let mut b = Int64Builder::with_capacity(num_rows);
        for v in out_int {
            b.append_value(v);
        }
        (Arc::new(b.finish()), false)
    } else {
        let mut b = Float64Builder::with_capacity(num_rows);
        for v in out_float {
            match v {
                Some(x) => b.append_value(x),
                None => b.append_null(),
            }
        }
        (Arc::new(b.finish()), true)
    };

    let out_batch =
        replace_or_append_column(&sorted_batch, &spec.output_column, win_arr, nullable)?;
    let metrics = WindowAuditMetrics {
        input_rows: num_rows,
        tie_group_count,
        tied_row_count,
        tie_row_ratio: if num_rows > 0 {
            tied_row_count as f64 / num_rows as f64
        } else {
            0.0
        },
        tie_samples,
    };
    Ok((out_batch, metrics))
}
