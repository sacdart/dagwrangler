//! Parallel Arrow column profiler powering Data Wrangler header histograms and summary stats.

use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};

use arrow_array::{
    Array, BooleanArray, Decimal128Array, Float32Array, Float64Array, Int16Array, Int32Array,
    Int64Array, Int8Array, LargeStringArray, RecordBatch, StringArray, StringViewArray,
    UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_cast::display::array_value_to_string;
use arrow_schema::DataType;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};

use crate::error::CoreError;
use crate::key::{extract_key_value, KeyValue};
use crate::temporal::{format_date_days, format_timestamp_micros, MICROS_PER_DAY};

/// Single equal-width numeric or temporal histogram bucket.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HistogramBin {
    pub start: f64,
    pub end: f64,
    pub count: usize,
}

/// Top categorical value occurrence summary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TopValueCount {
    pub value: String,
    pub count: usize,
    pub ratio: f64,
}

/// Statistical profile computed for a single Arrow column.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnProfile {
    pub name: String,
    pub dtype: String,
    pub kind: String,
    pub total_rows: usize,
    pub null_count: usize,
    pub null_ratio: f64,
    pub distinct_count: usize,
    pub distinct_ratio: f64,
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub min_display: Option<String>,
    pub max_display: Option<String>,
    pub mean: Option<f64>,
    pub median: Option<f64>,
    pub std: Option<f64>,
    pub histogram: Vec<HistogramBin>,
    pub top_values: Vec<TopValueCount>,
}

/// Profiles every column of `batch` in parallel using `rayon`.
pub fn profile_batch(
    batch: &RecordBatch,
    max_bins: usize,
    top_k: usize,
) -> Result<Vec<ColumnProfile>, CoreError> {
    let schema = batch.schema();
    let num_cols = batch.num_columns();
    let bins = max_bins.clamp(1, 32);
    let limit = top_k.max(1);

    (0..num_cols)
        .into_par_iter()
        .map(|idx| {
            let field = schema.field(idx);
            let array = batch.column(idx);
            profile_column(field.name(), array.as_ref(), bins, limit)
        })
        .collect()
}

fn friendly_dtype(dt: &DataType) -> String {
    match dt {
        DataType::Int8 => "int8".to_string(),
        DataType::Int16 => "int16".to_string(),
        DataType::Int32 => "int32".to_string(),
        DataType::Int64 => "int64".to_string(),
        DataType::UInt8 => "uint8".to_string(),
        DataType::UInt16 => "uint16".to_string(),
        DataType::UInt32 => "uint32".to_string(),
        DataType::UInt64 => "uint64".to_string(),
        DataType::Float32 => "float32".to_string(),
        DataType::Float64 => "float64".to_string(),
        DataType::Boolean => "bool".to_string(),
        DataType::Date32 | DataType::Date64 => "date".to_string(),
        DataType::Timestamp(_, _) => "timestamp".to_string(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string".to_string(),
        DataType::Decimal128(p, s) => format!("decimal({p},{s})"),
        other => format!("{other}").to_lowercase(),
    }
}

fn is_numeric_type(dt: &DataType) -> bool {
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
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
    )
}

fn is_temporal_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
    )
}

fn normalize_float_bits(value: f64) -> u64 {
    if value == 0.0 {
        0.0_f64.to_bits()
    } else {
        value.to_bits()
    }
}

fn profile_column(
    name: &str,
    array: &dyn Array,
    max_bins: usize,
    top_k: usize,
) -> Result<ColumnProfile, CoreError> {
    let dt = array.data_type();
    let dtype = friendly_dtype(dt);
    let total_rows = array.len();

    if is_numeric_type(dt) {
        return profile_numeric_column(name, dtype, array, total_rows, max_bins);
    }

    if is_temporal_type(dt) {
        return profile_temporal_column(name, dtype, array, total_rows, max_bins);
    }

    let kind = match dt {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string",
        DataType::Boolean => "bool",
        _ => "other",
    };
    profile_categorical_column(name, dtype, kind, array, total_rows, top_k)
}

fn extract_numeric_f64(array: &dyn Array, row: usize) -> Result<Option<f64>, CoreError> {
    if array.is_null(row) {
        return Ok(None);
    }
    let val = match array.data_type() {
        DataType::Int8 => f64::from(downcast::<Int8Array>(array)?.value(row)),
        DataType::Int16 => f64::from(downcast::<Int16Array>(array)?.value(row)),
        DataType::Int32 => f64::from(downcast::<Int32Array>(array)?.value(row)),
        DataType::Int64 => downcast::<Int64Array>(array)?.value(row) as f64,
        DataType::UInt8 => f64::from(downcast::<UInt8Array>(array)?.value(row)),
        DataType::UInt16 => f64::from(downcast::<UInt16Array>(array)?.value(row)),
        DataType::UInt32 => f64::from(downcast::<UInt32Array>(array)?.value(row)),
        DataType::UInt64 => downcast::<UInt64Array>(array)?.value(row) as f64,
        DataType::Float32 => f64::from(downcast::<Float32Array>(array)?.value(row)),
        DataType::Float64 => downcast::<Float64Array>(array)?.value(row),
        DataType::Decimal128(_, scale) => {
            let raw = downcast::<Decimal128Array>(array)?.value(row);
            if *scale <= 0 {
                let factor = 10_f64.powi(i32::from(*scale).abs());
                raw as f64 * factor
            } else {
                let divisor = 10_f64.powi(i32::from(*scale));
                raw as f64 / divisor
            }
        }
        other => return Err(CoreError::UnsupportedDataType(format!("{other:?}"))),
    };
    if val.is_finite() {
        Ok(Some(val))
    } else {
        Ok(None)
    }
}

fn empty_profile(
    name: &str,
    dtype: String,
    kind: &str,
    total_rows: usize,
    null_count: usize,
) -> ColumnProfile {
    let null_ratio = if total_rows == 0 {
        0.0
    } else {
        null_count as f64 / total_rows as f64
    };
    ColumnProfile {
        name: name.to_string(),
        dtype,
        kind: kind.to_string(),
        total_rows,
        null_count,
        null_ratio,
        distinct_count: 0,
        distinct_ratio: 0.0,
        min: None,
        max: None,
        min_display: None,
        max_display: None,
        mean: None,
        median: None,
        std: None,
        histogram: Vec::new(),
        top_values: Vec::new(),
    }
}

fn profile_numeric_column(
    name: &str,
    dtype: String,
    array: &dyn Array,
    total_rows: usize,
    max_bins: usize,
) -> Result<ColumnProfile, CoreError> {
    if total_rows == 0 {
        return Ok(empty_profile(name, dtype, "numeric", 0, 0));
    }

    let mut values: Vec<f64> = Vec::with_capacity(total_rows);
    let mut distinct: HashSet<u64> = HashSet::new();
    let mut null_count = 0usize;

    for row in 0..total_rows {
        match extract_numeric_f64(array, row)? {
            Some(v) => {
                distinct.insert(normalize_float_bits(v));
                values.push(v);
            }
            None => {
                null_count += 1;
            }
        }
    }

    if values.is_empty() {
        return Ok(empty_profile(
            name, dtype, "numeric", total_rows, null_count,
        ));
    }

    let null_ratio = null_count as f64 / total_rows as f64;
    let distinct_count = distinct.len();
    let distinct_ratio = distinct_count as f64 / total_rows as f64;

    values.sort_by(f64::total_cmp);
    let count = values.len() as f64;
    let min = values[0];
    let max = values[values.len() - 1];
    let sum: f64 = values.iter().copied().sum();
    let mean = sum / count;
    let variance: f64 = values
        .iter()
        .map(|v| {
            let d = v - mean;
            d * d
        })
        .sum::<f64>()
        / count;
    let std = variance.sqrt();
    let mid = values.len() / 2;
    let median = if values.len() % 2 == 0 {
        (values[mid - 1] + values[mid]) / 2.0
    } else {
        values[mid]
    };

    let histogram = build_histogram(&values, min, max, max_bins);

    Ok(ColumnProfile {
        name: name.to_string(),
        dtype,
        kind: "numeric".to_string(),
        total_rows,
        null_count,
        null_ratio,
        distinct_count,
        distinct_ratio,
        min: Some(min),
        max: Some(max),
        min_display: None,
        max_display: None,
        mean: Some(mean),
        median: Some(median),
        std: Some(std),
        histogram,
        top_values: Vec::new(),
    })
}

fn profile_temporal_column(
    name: &str,
    dtype: String,
    array: &dyn Array,
    total_rows: usize,
    max_bins: usize,
) -> Result<ColumnProfile, CoreError> {
    if total_rows == 0 {
        return Ok(empty_profile(name, dtype, "temporal", 0, 0));
    }

    let is_date = matches!(array.data_type(), DataType::Date32 | DataType::Date64);
    let mut epoch_ms: Vec<f64> = Vec::with_capacity(total_rows);
    let mut distinct: HashSet<KeyValue> = HashSet::new();
    let mut null_count = 0usize;

    for row in 0..total_rows {
        let kv = extract_key_value(array, row)?;
        match kv {
            KeyValue::Date(d) => {
                distinct.insert(kv);
                epoch_ms.push((i64::from(d) * 86_400_000) as f64);
            }
            KeyValue::Timestamp(us) => {
                distinct.insert(kv);
                epoch_ms.push((us / 1_000) as f64);
            }
            _ => {
                null_count += 1;
            }
        }
    }

    if epoch_ms.is_empty() {
        return Ok(empty_profile(
            name, dtype, "temporal", total_rows, null_count,
        ));
    }

    epoch_ms.sort_by(f64::total_cmp);
    let min_ms = epoch_ms[0];
    let max_ms = epoch_ms[epoch_ms.len() - 1];
    let histogram = build_histogram(&epoch_ms, min_ms, max_ms, max_bins);

    let (min_display, max_display) = if is_date {
        let min_d = (min_ms / 86_400_000.0).round() as i32;
        let max_d = (max_ms / 86_400_000.0).round() as i32;
        (Some(format_date_days(min_d)), Some(format_date_days(max_d)))
    } else {
        let min_us = (min_ms * 1_000.0).round() as i64;
        let max_us = (max_ms * 1_000.0).round() as i64;
        let _ = MICROS_PER_DAY;
        (
            Some(format_timestamp_micros(min_us)),
            Some(format_timestamp_micros(max_us)),
        )
    };

    let null_ratio = null_count as f64 / total_rows as f64;
    let distinct_count = distinct.len();
    let distinct_ratio = distinct_count as f64 / total_rows as f64;

    Ok(ColumnProfile {
        name: name.to_string(),
        dtype,
        kind: "temporal".to_string(),
        total_rows,
        null_count,
        null_ratio,
        distinct_count,
        distinct_ratio,
        min: Some(min_ms),
        max: Some(max_ms),
        min_display,
        max_display,
        mean: None,
        median: None,
        std: None,
        histogram,
        top_values: Vec::new(),
    })
}

fn build_histogram(
    sorted_values: &[f64],
    min: f64,
    max: f64,
    max_bins: usize,
) -> Vec<HistogramBin> {
    if sorted_values.is_empty() {
        return Vec::new();
    }
    let span = max - min;
    if span.abs() <= f64::EPSILON || !span.is_finite() {
        return vec![HistogramBin {
            start: min,
            end: max,
            count: sorted_values.len(),
        }];
    }

    let bins = max_bins.max(1);
    let width = span / bins as f64;
    let mut counts = vec![0usize; bins];
    for &v in sorted_values {
        let raw_idx = ((v - min) / width).floor();
        let idx = if raw_idx.is_finite() && raw_idx >= 0.0 {
            (raw_idx as usize).min(bins - 1)
        } else {
            0
        };
        counts[idx] += 1;
    }

    counts
        .into_iter()
        .enumerate()
        .map(|(i, count)| HistogramBin {
            start: min + i as f64 * width,
            end: if i + 1 == bins {
                max
            } else {
                min + (i + 1) as f64 * width
            },
            count,
        })
        .collect()
}

fn extract_display_string(array: &dyn Array, row: usize) -> Result<String, CoreError> {
    match array.data_type() {
        DataType::Utf8 => Ok(downcast::<StringArray>(array)?.value(row).to_string()),
        DataType::LargeUtf8 => Ok(downcast::<LargeStringArray>(array)?.value(row).to_string()),
        DataType::Utf8View => Ok(downcast::<StringViewArray>(array)?.value(row).to_string()),
        DataType::Boolean => Ok(downcast::<BooleanArray>(array)?.value(row).to_string()),
        _ => Ok(array_value_to_string(array, row)?),
    }
}

fn profile_categorical_column(
    name: &str,
    dtype: String,
    kind: &str,
    array: &dyn Array,
    total_rows: usize,
    top_k: usize,
) -> Result<ColumnProfile, CoreError> {
    if total_rows == 0 {
        return Ok(empty_profile(name, dtype, kind, 0, 0));
    }

    let mut counts: HashMap<String, usize> = HashMap::new();
    let mut null_count = 0usize;

    for row in 0..total_rows {
        if array.is_null(row) {
            null_count += 1;
            continue;
        }
        let value = extract_display_string(array, row)?;
        *counts.entry(value).or_insert(0) += 1;
    }

    let distinct_count = counts.len();
    let null_ratio = null_count as f64 / total_rows as f64;
    let distinct_ratio = distinct_count as f64 / total_rows as f64;

    let mut entries: Vec<(String, usize)> = counts.into_iter().collect();
    entries.sort_by(|a, b| Reverse(a.1).cmp(&Reverse(b.1)).then_with(|| a.0.cmp(&b.0)));

    let top_values = entries
        .into_iter()
        .take(top_k)
        .map(|(value, count)| TopValueCount {
            value,
            count,
            ratio: count as f64 / total_rows as f64,
        })
        .collect();

    Ok(ColumnProfile {
        name: name.to_string(),
        dtype,
        kind: kind.to_string(),
        total_rows,
        null_count,
        null_ratio,
        distinct_count,
        distinct_ratio,
        min: None,
        max: None,
        min_display: None,
        max_display: None,
        mean: None,
        median: None,
        std: None,
        histogram: Vec::new(),
        top_values,
    })
}

fn downcast<T: Array + 'static>(array: &dyn Array) -> Result<&T, CoreError> {
    array
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| CoreError::UnsupportedDataType(format!("{:?}", array.data_type())))
}
