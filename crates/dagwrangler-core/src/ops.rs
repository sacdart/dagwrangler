//! Arrow-native transformation operators for `dagwrangler-core`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use arrow_array::builder::{BooleanBuilder, Float64Builder, Int64Builder, UInt32Builder};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, LargeStringArray, RecordBatch, StringArray,
    StringViewArray, UInt32Array,
};
use arrow_cast::cast;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use arrow_select::filter::filter_record_batch;
use arrow_select::take::take;
use arrow_select::zip::zip;
use rayon::prelude::*;
use serde::Deserialize;
use serde_json::Value;

use crate::audit::{FilterAuditMetrics, JoinHow};
use crate::error::CoreError;
use crate::key::{extract_composite_keys, extract_key_value, CompositeKey};

/// Aggregation functions supported by pivot and groupby operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggFunc {
    Sum,
    Mean,
    Min,
    Max,
    Count,
    First,
}

impl AggFunc {
    pub fn parse(raw: &str) -> Result<Self, CoreError> {
        match raw.to_ascii_lowercase().as_str() {
            "sum" => Ok(Self::Sum),
            "mean" | "avg" => Ok(Self::Mean),
            "min" => Ok(Self::Min),
            "max" => Ok(Self::Max),
            "count" => Ok(Self::Count),
            "first" => Ok(Self::First),
            other => Err(CoreError::InvalidArgument(format!(
                "unsupported aggregation function: {other}"
            ))),
        }
    }
}

/// Structured filter condition deserialized from JSON across the FFI boundary.
#[derive(Debug, Clone, Deserialize)]
pub struct FilterConditionSpec {
    pub column: String,
    pub op: String,
    #[serde(default)]
    pub value: Option<Value>,
}

/// Group-by aggregation request `(column, aggfunc, alias)`.
#[derive(Debug, Clone)]
pub struct GroupAggSpec {
    pub column: String,
    pub agg: AggFunc,
    pub alias: String,
}

/// Concatenates Arrow record batches into a single batch, returning an empty batch if none exist.
pub fn concat_table_batches(
    schema: SchemaRef,
    batches: &[RecordBatch],
) -> Result<RecordBatch, CoreError> {
    if batches.is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }
    if batches.len() == 1 {
        return Ok(batches[0].clone());
    }
    Ok(concat_batches(&schema, batches)?)
}

/// Executes a hash join over `left` and `right`, marking unmatched sides nullable in Arrow schema.
pub fn execute_join(
    left: &RecordBatch,
    right: &RecordBatch,
    left_on: &[String],
    right_on: &[String],
    how: JoinHow,
    left_suffix: &str,
    right_suffix: &str,
) -> Result<RecordBatch, CoreError> {
    if left_on.len() != right_on.len() {
        return Err(CoreError::InvalidArgument(format!(
            "left_on length ({}) must match right_on length ({})",
            left_on.len(),
            right_on.len()
        )));
    }

    let left_keys = extract_composite_keys(left, left_on)?;
    let right_keys = extract_composite_keys(right, right_on)?;

    let mut right_index: HashMap<&CompositeKey, Vec<u32>> = HashMap::new();
    for (r_row, key) in right_keys.iter().enumerate() {
        if !key.has_null() {
            right_index.entry(key).or_default().push(r_row as u32);
        }
    }

    let mut matched_right = vec![false; right.num_rows()];
    let mut left_indices: Vec<Option<u32>> = Vec::new();
    let mut right_indices: Vec<Option<u32>> = Vec::new();

    for (l_row, key) in left_keys.iter().enumerate() {
        if !key.has_null() {
            if let Some(r_rows) = right_index.get(key) {
                for &r_row in r_rows {
                    matched_right[r_row as usize] = true;
                    left_indices.push(Some(l_row as u32));
                    right_indices.push(Some(r_row));
                }
                continue;
            }
        }
        if matches!(how, JoinHow::Left | JoinHow::Outer) {
            left_indices.push(Some(l_row as u32));
            right_indices.push(None);
        }
    }

    if matches!(how, JoinHow::Right | JoinHow::Outer) {
        for (r_row, &was_matched) in matched_right.iter().enumerate() {
            if !was_matched {
                left_indices.push(None);
                right_indices.push(Some(r_row as u32));
            }
        }
    }

    let left_take = UInt32Array::from(left_indices.clone());
    let right_take = UInt32Array::from(right_indices.clone());
    let left_nullable = matches!(how, JoinHow::Right | JoinHow::Outer);
    let right_nullable = matches!(how, JoinHow::Left | JoinHow::Outer);

    let same_keys = left_on == right_on;
    let key_set: HashSet<&str> = if same_keys {
        right_on.iter().map(String::as_str).collect()
    } else {
        HashSet::new()
    };
    let left_schema = left.schema();
    let right_schema = right.schema();
    let left_col_names: HashSet<&str> = left_schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    let right_non_key_names: HashSet<&str> = right_schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .filter(|name| !key_set.contains(name))
        .collect();

    enum ColPlan {
        Left {
            src_idx: usize,
            field: Field,
        },
        Right {
            src_idx: usize,
            field: Field,
        },
        CoalesceKey {
            left_idx: usize,
            right_idx: usize,
            field: Field,
        },
    }

    let mut plans: Vec<ColPlan> = Vec::new();
    for (idx, field) in left.schema().fields().iter().enumerate() {
        let name = field.name().as_str();
        if same_keys && key_set.contains(name) {
            match how {
                JoinHow::Right => {
                    let r_idx = right.schema().index_of(name)?;
                    let r_field = right.schema().field(r_idx).clone();
                    plans.push(ColPlan::Right {
                        src_idx: r_idx,
                        field: r_field,
                    });
                }
                JoinHow::Outer => {
                    let r_idx = right.schema().index_of(name)?;
                    let out_dtype =
                        common_dtype(field.data_type(), right.schema().field(r_idx).data_type());
                    plans.push(ColPlan::CoalesceKey {
                        left_idx: idx,
                        right_idx: r_idx,
                        field: Field::new(
                            name,
                            out_dtype,
                            field.is_nullable() || right.schema().field(r_idx).is_nullable(),
                        ),
                    });
                }
                JoinHow::Inner | JoinHow::Left => {
                    plans.push(ColPlan::Left {
                        src_idx: idx,
                        field: field.as_ref().clone(),
                    });
                }
            }
        } else {
            let out_name = if right_non_key_names.contains(name) {
                format!("{name}{left_suffix}")
            } else {
                name.to_string()
            };
            plans.push(ColPlan::Left {
                src_idx: idx,
                field: Field::new(
                    out_name,
                    field.data_type().clone(),
                    field.is_nullable() || left_nullable,
                ),
            });
        }
    }

    for (idx, field) in right.schema().fields().iter().enumerate() {
        let name = field.name().as_str();
        if same_keys && key_set.contains(name) {
            continue;
        }
        let out_name = if left_col_names.contains(name) {
            format!("{name}{right_suffix}")
        } else {
            name.to_string()
        };
        plans.push(ColPlan::Right {
            src_idx: idx,
            field: Field::new(
                out_name,
                field.data_type().clone(),
                field.is_nullable() || right_nullable,
            ),
        });
    }

    let left_present_mask: Option<BooleanArray> = if matches!(how, JoinHow::Outer) && same_keys {
        Some(BooleanArray::from(
            left_indices.iter().map(Option::is_some).collect::<Vec<_>>(),
        ))
    } else {
        None
    };

    let cols_res: Result<Vec<(Field, ArrayRef)>, CoreError> = plans
        .into_par_iter()
        .map(|plan| match plan {
            ColPlan::Left { src_idx, field } => {
                let arr = take(left.column(src_idx).as_ref(), &left_take, None)?;
                Ok((field, arr))
            }
            ColPlan::Right { src_idx, field } => {
                let arr = take(right.column(src_idx).as_ref(), &right_take, None)?;
                Ok((field, arr))
            }
            ColPlan::CoalesceKey {
                left_idx,
                right_idx,
                field,
            } => {
                let l_raw = take(left.column(left_idx).as_ref(), &left_take, None)?;
                let r_raw = take(right.column(right_idx).as_ref(), &right_take, None)?;
                let l_cast = if l_raw.data_type() == field.data_type() {
                    l_raw
                } else {
                    cast(l_raw.as_ref(), field.data_type())?
                };
                let r_cast = if r_raw.data_type() == field.data_type() {
                    r_raw
                } else {
                    cast(r_raw.as_ref(), field.data_type())?
                };
                let mask = left_present_mask
                    .as_ref()
                    .expect("outer same-key join sets left_present_mask");
                let combined = zip(mask, &l_cast, &r_cast)?;
                Ok((field, combined))
            }
        })
        .collect();

    let cols = cols_res?;
    let fields = cols.iter().map(|(f, _)| f.clone()).collect::<Vec<_>>();
    let arrays = cols.into_iter().map(|(_, a)| a).collect::<Vec<_>>();
    let schema = Arc::new(Schema::new(fields));
    Ok(RecordBatch::try_new(schema, arrays)?)
}

fn common_dtype(left: &DataType, right: &DataType) -> DataType {
    if left == right {
        return left.clone();
    }
    match (left, right) {
        (DataType::Float64, _) | (_, DataType::Float64) => DataType::Float64,
        (DataType::Int64, DataType::Int32) | (DataType::Int32, DataType::Int64) => DataType::Int64,
        (DataType::Utf8View, DataType::Utf8) | (DataType::Utf8, DataType::Utf8View) => {
            DataType::Utf8
        }
        (DataType::LargeUtf8, DataType::Utf8) | (DataType::Utf8, DataType::LargeUtf8) => {
            DataType::LargeUtf8
        }
        _ => DataType::Utf8,
    }
}

#[derive(Default)]
struct AggState {
    sum: f64,
    count: i64,
    non_null_count: i64,
    min: Option<f64>,
    max: Option<f64>,
    first: Option<f64>,
}

impl AggState {
    fn push(&mut self, value: Option<f64>) {
        if let Some(v) = value {
            if !v.is_nan() {
                self.sum += v;
                self.count += 1;
                self.non_null_count += 1;
                self.min = Some(match self.min {
                    Some(cur) => cur.min(v),
                    None => v,
                });
                self.max = Some(match self.max {
                    Some(cur) => cur.max(v),
                    None => v,
                });
                if self.first.is_none() {
                    self.first = Some(v);
                }
            }
        }
    }

    fn finalize_f64(&self, agg: AggFunc) -> Option<f64> {
        if self.non_null_count == 0 {
            return None;
        }
        match agg {
            AggFunc::Sum => Some(self.sum),
            AggFunc::Mean => Some(self.sum / self.non_null_count as f64),
            AggFunc::Min => self.min,
            AggFunc::Max => self.max,
            AggFunc::First => self.first,
            AggFunc::Count => Some(self.count as f64),
        }
    }
}

/// Executes a deterministic pivot table aggregation with sorted index rows and sorted pivot columns.
pub fn execute_pivot(
    batch: &RecordBatch,
    index_cols: &[String],
    pivot_col: &str,
    value_col: &str,
    aggfunc: AggFunc,
    fill_value: Option<f64>,
) -> Result<RecordBatch, CoreError> {
    let pivot_idx = batch
        .schema()
        .index_of(pivot_col)
        .map_err(|_| CoreError::MissingColumn(pivot_col.to_string()))?;
    let val_idx = batch
        .schema()
        .index_of(value_col)
        .map_err(|_| CoreError::MissingColumn(value_col.to_string()))?;

    let index_keys = extract_composite_keys(batch, index_cols)?;
    let pivot_arr = batch.column(pivot_idx).as_ref();
    let val_raw = batch.column(val_idx);

    let val_f64_arr: Option<ArrayRef> = if aggfunc == AggFunc::Count {
        None
    } else {
        Some(cast(val_raw.as_ref(), &DataType::Float64)?)
    };
    let val_f64 = val_f64_arr
        .as_ref()
        .map(|a| {
            a.as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| CoreError::UnsupportedDataType(format!("{:?}", val_raw.data_type())))
        })
        .transpose()?;

    let mut rep_rows: BTreeMap<CompositeKey, u32> = BTreeMap::new();
    let mut pivot_labels: BTreeSet<String> = BTreeSet::new();
    let mut states: HashMap<(CompositeKey, String), AggState> = HashMap::new();

    for (row, idx_key) in index_keys.into_iter().enumerate() {
        rep_rows.entry(idx_key.clone()).or_insert(row as u32);
        let pval = extract_key_value(pivot_arr, row)?;
        if pval.is_null() {
            continue;
        }
        let plabel = pval.display_value();
        pivot_labels.insert(plabel.clone());
        let state = states.entry((idx_key, plabel)).or_default();
        if aggfunc == AggFunc::Count {
            if !val_raw.is_null(row) {
                state.count += 1;
                state.non_null_count += 1;
            }
        } else if let Some(arr) = val_f64 {
            let v = if arr.is_null(row) {
                None
            } else {
                Some(arr.value(row))
            };
            state.push(v);
        }
    }

    let ordered_keys: Vec<CompositeKey> = rep_rows.keys().cloned().collect();
    let mut idx_builder = UInt32Builder::with_capacity(ordered_keys.len());
    for key in &ordered_keys {
        idx_builder.append_value(rep_rows[key]);
    }
    let idx_take = idx_builder.finish();

    let mut fields: Vec<Field> = Vec::with_capacity(index_cols.len() + pivot_labels.len());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(index_cols.len() + pivot_labels.len());

    for name in index_cols {
        let src_idx = batch.schema().index_of(name)?;
        fields.push(batch.schema().field(src_idx).clone());
        arrays.push(take(batch.column(src_idx).as_ref(), &idx_take, None)?);
    }

    for plabel in &pivot_labels {
        if aggfunc == AggFunc::Count {
            let mut builder = Int64Builder::with_capacity(ordered_keys.len());
            for key in &ordered_keys {
                match states.get(&(key.clone(), plabel.clone())) {
                    Some(st) if st.count > 0 => builder.append_value(st.count),
                    _ => match fill_value {
                        Some(fv) => builder.append_value(fv as i64),
                        None => builder.append_null(),
                    },
                }
            }
            fields.push(Field::new(plabel, DataType::Int64, fill_value.is_none()));
            arrays.push(Arc::new(builder.finish()));
        } else {
            let mut builder = Float64Builder::with_capacity(ordered_keys.len());
            for key in &ordered_keys {
                let value = states
                    .get(&(key.clone(), plabel.clone()))
                    .and_then(|st| st.finalize_f64(aggfunc))
                    .or(fill_value);
                match value {
                    Some(v) => builder.append_value(v),
                    None => builder.append_null(),
                }
            }
            fields.push(Field::new(plabel, DataType::Float64, fill_value.is_none()));
            arrays.push(Arc::new(builder.finish()));
        }
    }

    let schema = Arc::new(Schema::new(fields));
    Ok(RecordBatch::try_new(schema, arrays)?)
}

/// Projects and optionally renames columns from `batch`.
pub fn execute_select(
    batch: &RecordBatch,
    columns: &[String],
    renames: &[(String, String)],
) -> Result<RecordBatch, CoreError> {
    if columns.is_empty() {
        return Err(CoreError::InvalidArgument(
            "select requires at least one column".to_string(),
        ));
    }
    let rename_map: HashMap<&str, &str> = renames
        .iter()
        .map(|(old, new)| (old.as_str(), new.as_str()))
        .collect();

    let mut fields = Vec::with_capacity(columns.len());
    let mut arrays = Vec::with_capacity(columns.len());

    let schema = batch.schema();
    for name in columns {
        let idx = schema
            .index_of(name)
            .map_err(|_| CoreError::MissingColumn(name.clone()))?;
        let src_field = schema.field(idx);
        let out_name = rename_map.get(name.as_str()).copied().unwrap_or(name);
        fields.push(Field::new(
            out_name,
            src_field.data_type().clone(),
            src_field.is_nullable(),
        ));
        arrays.push(Arc::clone(batch.column(idx)));
    }

    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
}

/// Evaluates conjunctive filter conditions and returns the filtered batch plus drop metrics.
pub fn execute_filter(
    batch: &RecordBatch,
    conditions: &[FilterConditionSpec],
) -> Result<(RecordBatch, FilterAuditMetrics), CoreError> {
    let input_rows = batch.num_rows();
    if conditions.is_empty() {
        return Ok((
            batch.clone(),
            FilterAuditMetrics {
                input_rows,
                output_rows: input_rows,
                dropped_rows: 0,
                drop_ratio: 0.0,
            },
        ));
    }

    let mut mask = vec![true; input_rows];
    for cond in conditions {
        let col_idx = batch
            .schema()
            .index_of(&cond.column)
            .map_err(|_| CoreError::MissingColumn(cond.column.clone()))?;
        let col = batch.column(col_idx).as_ref();
        apply_condition(col, &cond.op, cond.value.as_ref(), &mut mask)?;
    }

    let mut bool_builder = BooleanBuilder::with_capacity(input_rows);
    for flag in mask {
        bool_builder.append_value(flag);
    }
    let bool_mask = bool_builder.finish();
    let filtered = filter_record_batch(batch, &bool_mask)?;
    let output_rows = filtered.num_rows();
    let dropped_rows = input_rows.saturating_sub(output_rows);
    let drop_ratio = if input_rows > 0 {
        dropped_rows as f64 / input_rows as f64
    } else {
        0.0
    };

    Ok((
        filtered,
        FilterAuditMetrics {
            input_rows,
            output_rows,
            dropped_rows,
            drop_ratio,
        },
    ))
}

fn apply_condition(
    array: &dyn Array,
    op: &str,
    value: Option<&Value>,
    mask: &mut [bool],
) -> Result<(), CoreError> {
    match op {
        "is_null" => {
            for (row, keep) in mask.iter_mut().enumerate() {
                if *keep && !array.is_null(row) {
                    *keep = false;
                }
            }
            return Ok(());
        }
        "not_null" => {
            for (row, keep) in mask.iter_mut().enumerate() {
                if *keep && array.is_null(row) {
                    *keep = false;
                }
            }
            return Ok(());
        }
        _ => {}
    }

    let val = value.ok_or_else(|| {
        CoreError::InvalidArgument(format!("filter operator '{op}' requires a value"))
    })?;

    if op == "in" {
        let items = val
            .as_array()
            .ok_or_else(|| CoreError::InvalidArgument("'in' operator requires a list".into()))?;
        for (row, keep) in mask.iter_mut().enumerate() {
            if !*keep {
                continue;
            }
            if array.is_null(row) {
                *keep = false;
                continue;
            }
            let mut matched = false;
            for item in items {
                if eval_row_cmp(array, row, "==", item)? {
                    matched = true;
                    break;
                }
            }
            *keep = matched;
        }
        return Ok(());
    }

    // Fast path for numeric columns when comparing to JSON numbers.
    if is_numeric_dtype(array.data_type()) {
        let target = val.as_f64().ok_or_else(|| {
            CoreError::InvalidArgument(format!(
                "numeric filter '{op}' requires numeric value, got {val}"
            ))
        })?;
        let cast_arr = cast(array, &DataType::Float64)?;
        let f64_arr = cast_arr
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| CoreError::UnsupportedDataType(format!("{:?}", array.data_type())))?;
        for (row, keep) in mask.iter_mut().enumerate() {
            if !*keep {
                continue;
            }
            if f64_arr.is_null(row) {
                *keep = false;
                continue;
            }
            let cur = f64_arr.value(row);
            *keep = match op {
                "==" => cur == target,
                "!=" => cur != target,
                ">" => cur > target,
                ">=" => cur >= target,
                "<" => cur < target,
                "<=" => cur <= target,
                other => {
                    return Err(CoreError::InvalidArgument(format!(
                        "unsupported filter operator: {other}"
                    )))
                }
            };
        }
        return Ok(());
    }

    for (row, keep) in mask.iter_mut().enumerate() {
        if !*keep {
            continue;
        }
        if array.is_null(row) {
            *keep = false;
            continue;
        }
        *keep = eval_row_cmp(array, row, op, val)?;
    }
    Ok(())
}

fn eval_row_cmp(array: &dyn Array, row: usize, op: &str, val: &Value) -> Result<bool, CoreError> {
    if is_numeric_dtype(array.data_type()) {
        let target = val.as_f64().ok_or_else(|| {
            CoreError::InvalidArgument(format!("numeric filter requires number, got {val}"))
        })?;
        let key = extract_key_value(array, row)?;
        let cur = match key {
            crate::key::KeyValue::Int(i) => i as f64,
            crate::key::KeyValue::Float(b) => f64::from_bits(b),
            _ => return Ok(false),
        };
        return match op {
            "==" => Ok(cur == target),
            "!=" => Ok(cur != target),
            ">" => Ok(cur > target),
            ">=" => Ok(cur >= target),
            "<" => Ok(cur < target),
            "<=" => Ok(cur <= target),
            other => Err(CoreError::InvalidArgument(format!(
                "unsupported filter operator: {other}"
            ))),
        };
    }

    match array.data_type() {
        DataType::Boolean => {
            let target = val.as_bool().ok_or_else(|| {
                CoreError::InvalidArgument(format!("boolean filter requires bool, got {val}"))
            })?;
            let cur = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| CoreError::UnsupportedDataType("Boolean".to_string()))?
                .value(row);
            match op {
                "==" => Ok(cur == target),
                "!=" => Ok(cur != target),
                other => Err(CoreError::InvalidArgument(format!(
                    "unsupported boolean filter operator: {other}"
                ))),
            }
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let target = val.as_str().ok_or_else(|| {
                CoreError::InvalidArgument(format!("string filter requires string, got {val}"))
            })?;
            let cur = get_str(array, row)?;
            match op {
                "==" => Ok(cur == target),
                "!=" => Ok(cur != target),
                ">" => Ok(cur > target),
                ">=" => Ok(cur >= target),
                "<" => Ok(cur < target),
                "<=" => Ok(cur <= target),
                other => Err(CoreError::InvalidArgument(format!(
                    "unsupported string filter operator: {other}"
                ))),
            }
        }
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => {
            let target_str = val.as_str().ok_or_else(|| {
                CoreError::InvalidArgument(format!(
                    "temporal filter requires ISO string, got {val}"
                ))
            })?;
            let cur = extract_key_value(array, row)?;
            let target = if matches!(array.data_type(), DataType::Date32 | DataType::Date64) {
                let days = crate::temporal::parse_date_str(target_str, None).ok_or_else(|| {
                    CoreError::InvalidArgument(format!("invalid date literal '{target_str}'"))
                })?;
                crate::key::KeyValue::Date(days)
            } else {
                let us = crate::temporal::parse_timestamp_str(target_str).ok_or_else(|| {
                    CoreError::InvalidArgument(format!("invalid timestamp literal '{target_str}'"))
                })?;
                crate::key::KeyValue::Timestamp(us)
            };
            let ord = cur.cmp(&target);
            match op {
                "==" => Ok(ord.is_eq()),
                "!=" => Ok(ord.is_ne()),
                ">" => Ok(ord.is_gt()),
                ">=" => Ok(ord.is_ge()),
                "<" => Ok(ord.is_lt()),
                "<=" => Ok(ord.is_le()),
                other => Err(CoreError::InvalidArgument(format!(
                    "unsupported temporal filter operator: {other}"
                ))),
            }
        }
        other => Err(CoreError::UnsupportedDataType(format!("{other:?}"))),
    }
}

fn get_str(array: &dyn Array, row: usize) -> Result<&str, CoreError> {
    match array.data_type() {
        DataType::Utf8 => Ok(array
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| CoreError::UnsupportedDataType("Utf8".into()))?
            .value(row)),
        DataType::LargeUtf8 => Ok(array
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .ok_or_else(|| CoreError::UnsupportedDataType("LargeUtf8".into()))?
            .value(row)),
        DataType::Utf8View => Ok(array
            .as_any()
            .downcast_ref::<StringViewArray>()
            .ok_or_else(|| CoreError::UnsupportedDataType("Utf8View".into()))?
            .value(row)),
        other => Err(CoreError::UnsupportedDataType(format!("{other:?}"))),
    }
}

fn is_numeric_dtype(dtype: &DataType) -> bool {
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

/// Executes deterministic group-by aggregations sorted by `by_cols` with NULLs last.
pub fn execute_groupby(
    batch: &RecordBatch,
    by_cols: &[String],
    aggs: &[GroupAggSpec],
) -> Result<RecordBatch, CoreError> {
    if aggs.is_empty() {
        return Err(CoreError::InvalidArgument(
            "groupby requires at least one aggregation".to_string(),
        ));
    }

    let group_keys = extract_composite_keys(batch, by_cols)?;

    let mut agg_cols_raw: Vec<ArrayRef> = Vec::with_capacity(aggs.len());
    let mut agg_cols_f64: Vec<Option<ArrayRef>> = Vec::with_capacity(aggs.len());
    for spec in aggs {
        let idx = batch
            .schema()
            .index_of(&spec.column)
            .map_err(|_| CoreError::MissingColumn(spec.column.clone()))?;
        let raw = Arc::clone(batch.column(idx));
        if spec.agg == AggFunc::Count {
            agg_cols_f64.push(None);
        } else {
            agg_cols_f64.push(Some(cast(raw.as_ref(), &DataType::Float64)?));
        }
        agg_cols_raw.push(raw);
    }

    let mut groups: BTreeMap<CompositeKey, (u32, Vec<AggState>)> = BTreeMap::new();
    for (row, gkey) in group_keys.into_iter().enumerate() {
        let entry = groups.entry(gkey).or_insert_with(|| {
            (
                row as u32,
                (0..aggs.len()).map(|_| AggState::default()).collect(),
            )
        });
        for (i, spec) in aggs.iter().enumerate() {
            if spec.agg == AggFunc::Count {
                if !agg_cols_raw[i].is_null(row) {
                    entry.1[i].count += 1;
                    entry.1[i].non_null_count += 1;
                }
            } else if let Some(cast_arr) = &agg_cols_f64[i] {
                let f64_arr = cast_arr
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| {
                        CoreError::UnsupportedDataType(format!("{:?}", agg_cols_raw[i].data_type()))
                    })?;
                let val = if f64_arr.is_null(row) {
                    None
                } else {
                    Some(f64_arr.value(row))
                };
                entry.1[i].push(val);
            }
        }
    }

    let mut idx_builder = UInt32Builder::with_capacity(groups.len());
    for &(rep_row, _) in groups.values() {
        idx_builder.append_value(rep_row);
    }
    let idx_take = idx_builder.finish();

    let mut fields = Vec::with_capacity(by_cols.len() + aggs.len());
    let mut arrays = Vec::with_capacity(by_cols.len() + aggs.len());

    for name in by_cols {
        let src_idx = batch.schema().index_of(name)?;
        fields.push(batch.schema().field(src_idx).clone());
        arrays.push(take(batch.column(src_idx).as_ref(), &idx_take, None)?);
    }

    for (i, spec) in aggs.iter().enumerate() {
        if spec.agg == AggFunc::Count {
            let mut builder = Int64Builder::with_capacity(groups.len());
            for (_, states) in groups.values() {
                builder.append_value(states[i].count);
            }
            fields.push(Field::new(&spec.alias, DataType::Int64, false));
            arrays.push(Arc::new(builder.finish()));
        } else {
            let mut builder = Float64Builder::with_capacity(groups.len());
            for (_, states) in groups.values() {
                match states[i].finalize_f64(spec.agg) {
                    Some(v) => builder.append_value(v),
                    None => builder.append_null(),
                }
            }
            fields.push(Field::new(&spec.alias, DataType::Float64, true));
            arrays.push(Arc::new(builder.finish()));
        }
    }

    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
}
