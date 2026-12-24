//! Canonical hashable and orderable key representation over Arrow arrays.

use std::cmp::Ordering;

use arrow_array::{
    Array, BooleanArray, Date32Array, Date64Array, Decimal128Array, Float32Array, Float64Array,
    Int16Array, Int32Array, Int64Array, Int8Array, LargeStringArray, RecordBatch, StringArray,
    StringViewArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array,
    UInt8Array,
};
use arrow_schema::{DataType, TimeUnit};

use crate::error::CoreError;
use crate::temporal::{
    format_date_days, format_timestamp_micros, MICROS_PER_DAY, MICROS_PER_SECOND,
};

/// Canonical value used for hashing, equality, and deterministic sorting across Arrow types.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum KeyValue {
    Bool(bool),
    Int(i128),
    Float(u64),
    Date(i32),
    Timestamp(i64),
    Str(String),
    Null,
}

impl KeyValue {
    /// Creates a normalized float key (collapses `-0.0` to `0.0` and maps `NaN` to `Null`).
    pub fn from_f64(value: f64) -> Self {
        if value.is_nan() {
            Self::Null
        } else if value == 0.0 {
            Self::Float(0.0_f64.to_bits())
        } else {
            Self::Float(value.to_bits())
        }
    }

    /// Returns `true` if this key value is null.
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// Formats the key value for human-readable audit samples and pivot column labels.
    pub fn display_value(&self) -> String {
        match self {
            Self::Null => "NULL".to_string(),
            Self::Bool(v) => v.to_string(),
            Self::Int(v) => v.to_string(),
            Self::Float(bits) => {
                let v = f64::from_bits(*bits);
                if v.fract() == 0.0 {
                    format!("{v:.1}")
                } else {
                    v.to_string()
                }
            }
            Self::Date(days) => format_date_days(*days),
            Self::Timestamp(us) => format_timestamp_micros(*us),
            Self::Str(s) => s.clone(),
        }
    }

    fn type_rank(&self) -> u8 {
        match self {
            Self::Bool(_) => 0,
            Self::Int(_) => 1,
            Self::Float(_) => 2,
            Self::Date(_) | Self::Timestamp(_) => 3,
            Self::Str(_) => 4,
            Self::Null => 5,
        }
    }
}

impl PartialOrd for KeyValue {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for KeyValue {
    /// Deterministic total ordering with `Null` sorted last (matching SQL/pandas/polars).
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Null, _) => Ordering::Greater,
            (_, Self::Null) => Ordering::Less,
            (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
            (Self::Int(a), Self::Int(b)) => a.cmp(b),
            (Self::Float(a), Self::Float(b)) => f64::from_bits(*a).total_cmp(&f64::from_bits(*b)),
            (Self::Date(a), Self::Date(b)) => a.cmp(b),
            (Self::Timestamp(a), Self::Timestamp(b)) => a.cmp(b),
            (Self::Date(d), Self::Timestamp(us)) => (i64::from(*d) * MICROS_PER_DAY).cmp(us),
            (Self::Timestamp(us), Self::Date(d)) => us.cmp(&(i64::from(*d) * MICROS_PER_DAY)),
            (Self::Str(a), Self::Str(b)) => a.cmp(b),
            _ => self.type_rank().cmp(&other.type_rank()),
        }
    }
}

/// Composite key over one or more Arrow columns.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CompositeKey(pub Vec<KeyValue>);

impl CompositeKey {
    /// Returns `true` if any component of this key is `NULL`.
    pub fn has_null(&self) -> bool {
        self.0.iter().any(KeyValue::is_null)
    }

    /// Formats the key for human-readable diagnostics (single key or `"a | b"`).
    pub fn display_key(&self) -> String {
        if self.0.len() == 1 {
            self.0[0].display_value()
        } else {
            self.0
                .iter()
                .map(KeyValue::display_value)
                .collect::<Vec<_>>()
                .join(" | ")
        }
    }
}

/// Extracts a canonical [`KeyValue`] from an Arrow array at `row`.
pub fn extract_key_value(array: &dyn Array, row: usize) -> Result<KeyValue, CoreError> {
    if array.is_null(row) {
        return Ok(KeyValue::Null);
    }

    match array.data_type() {
        DataType::Boolean => Ok(KeyValue::Bool(downcast::<BooleanArray>(array)?.value(row))),
        DataType::Int8 => Ok(KeyValue::Int(i128::from(
            downcast::<Int8Array>(array)?.value(row),
        ))),
        DataType::Int16 => Ok(KeyValue::Int(i128::from(
            downcast::<Int16Array>(array)?.value(row),
        ))),
        DataType::Int32 => Ok(KeyValue::Int(i128::from(
            downcast::<Int32Array>(array)?.value(row),
        ))),
        DataType::Int64 => Ok(KeyValue::Int(i128::from(
            downcast::<Int64Array>(array)?.value(row),
        ))),
        DataType::UInt8 => Ok(KeyValue::Int(i128::from(
            downcast::<UInt8Array>(array)?.value(row),
        ))),
        DataType::UInt16 => Ok(KeyValue::Int(i128::from(
            downcast::<UInt16Array>(array)?.value(row),
        ))),
        DataType::UInt32 => Ok(KeyValue::Int(i128::from(
            downcast::<UInt32Array>(array)?.value(row),
        ))),
        DataType::UInt64 => Ok(KeyValue::Int(i128::from(
            downcast::<UInt64Array>(array)?.value(row),
        ))),
        DataType::Float32 => Ok(KeyValue::from_f64(f64::from(
            downcast::<Float32Array>(array)?.value(row),
        ))),
        DataType::Float64 => Ok(KeyValue::from_f64(
            downcast::<Float64Array>(array)?.value(row),
        )),
        DataType::Decimal128(_, scale) => {
            let raw = downcast::<Decimal128Array>(array)?.value(row);
            if *scale <= 0 {
                let factor = 10_i128.pow(u32::from(scale.unsigned_abs()));
                Ok(KeyValue::Int(raw.saturating_mul(factor)))
            } else {
                let divisor = 10_f64.powi(i32::from(*scale));
                Ok(KeyValue::from_f64(raw as f64 / divisor))
            }
        }
        DataType::Date32 => Ok(KeyValue::Date(downcast::<Date32Array>(array)?.value(row))),
        DataType::Date64 => {
            let ms = downcast::<Date64Array>(array)?.value(row);
            Ok(KeyValue::Date(ms.div_euclid(86_400_000) as i32))
        }
        DataType::Timestamp(unit, _) => {
            let us = match unit {
                TimeUnit::Second => downcast::<TimestampSecondArray>(array)?
                    .value(row)
                    .saturating_mul(MICROS_PER_SECOND),
                TimeUnit::Millisecond => downcast::<TimestampMillisecondArray>(array)?
                    .value(row)
                    .saturating_mul(1_000),
                TimeUnit::Microsecond => downcast::<TimestampMicrosecondArray>(array)?.value(row),
                TimeUnit::Nanosecond => downcast::<TimestampNanosecondArray>(array)?
                    .value(row)
                    .div_euclid(1_000),
            };
            Ok(KeyValue::Timestamp(us))
        }
        DataType::Utf8 => Ok(KeyValue::Str(
            downcast::<StringArray>(array)?.value(row).to_string(),
        )),
        DataType::LargeUtf8 => Ok(KeyValue::Str(
            downcast::<LargeStringArray>(array)?.value(row).to_string(),
        )),
        DataType::Utf8View => Ok(KeyValue::Str(
            downcast::<StringViewArray>(array)?.value(row).to_string(),
        )),
        other => Err(CoreError::UnsupportedDataType(format!("{other:?}"))),
    }
}

/// Extracts one [`CompositeKey`] per row across `col_names` in `batch`.
pub fn extract_composite_keys(
    batch: &RecordBatch,
    col_names: &[String],
) -> Result<Vec<CompositeKey>, CoreError> {
    if col_names.is_empty() {
        return Err(CoreError::InvalidArgument(
            "at least one key column is required".to_string(),
        ));
    }

    let mut columns = Vec::with_capacity(col_names.len());
    for name in col_names {
        let idx = batch
            .schema()
            .index_of(name)
            .map_err(|_| CoreError::MissingColumn(name.clone()))?;
        columns.push(batch.column(idx).as_ref());
    }

    let num_rows = batch.num_rows();
    let mut keys = Vec::with_capacity(num_rows);
    for row in 0..num_rows {
        let mut parts = Vec::with_capacity(columns.len());
        for col in &columns {
            parts.push(extract_key_value(*col, row)?);
        }
        keys.push(CompositeKey(parts));
    }
    Ok(keys)
}

fn downcast<T: Array + 'static>(array: &dyn Array) -> Result<&T, CoreError> {
    array
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| CoreError::UnsupportedDataType(format!("{:?}", array.data_type())))
}
