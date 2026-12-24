//! PyO3 bindings exposing `dagwrangler-core` to Python via the Arrow C Data Interface.

use dagwrangler_core::audit::{
    audit_join as core_audit_join, audit_pivot as core_audit_pivot, JoinHow,
};
use dagwrangler_core::error::CoreError;
use dagwrangler_core::ops::{
    concat_table_batches, execute_filter as core_execute_filter,
    execute_groupby as core_execute_groupby, execute_join as core_execute_join,
    execute_pivot as core_execute_pivot, execute_select as core_execute_select, AggFunc,
    FilterConditionSpec, GroupAggSpec,
};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use pyo3_arrow::PyTable;

fn to_py_err(err: CoreError) -> PyErr {
    PyValueError::new_err(err.to_string())
}

fn table_to_batch(table: PyTable) -> PyResult<arrow_array::RecordBatch> {
    let (batches, schema) = table.into_inner();
    concat_table_batches(schema, &batches).map_err(to_py_err)
}

fn batch_to_pyarrow(py: Python<'_>, batch: arrow_array::RecordBatch) -> PyResult<Bound<'_, PyAny>> {
    let schema = batch.schema();
    PyTable::try_new(vec![batch], schema)?.into_pyarrow(py)
}

#[pyfunction]
fn core_version() -> &'static str {
    dagwrangler_core::core_version()
}

#[pyfunction]
fn summarize_table(table: PyTable) -> PyResult<(usize, usize, Vec<String>)> {
    let (batches, schema) = table.into_inner();
    let summary = dagwrangler_core::summarize_batches(schema.as_ref(), &batches);
    Ok((summary.num_rows, summary.num_columns, summary.column_names))
}

#[pyfunction]
fn audit_join<'py>(
    py: Python<'py>,
    left: PyTable,
    right: PyTable,
    left_on: Vec<String>,
    right_on: Vec<String>,
    how: &str,
) -> PyResult<Bound<'py, PyDict>> {
    let left_batch = table_to_batch(left)?;
    let right_batch = table_to_batch(right)?;
    let join_how = JoinHow::parse(how).map_err(to_py_err)?;
    let metrics = core_audit_join(&left_batch, &right_batch, &left_on, &right_on, join_how)
        .map_err(to_py_err)?;

    let out = PyDict::new(py);
    out.set_item("left_rows", metrics.left_rows)?;
    out.set_item("right_rows", metrics.right_rows)?;
    out.set_item("output_rows", metrics.output_rows)?;
    out.set_item("row_expansion_ratio", metrics.row_expansion_ratio)?;
    out.set_item("orphan_left_count", metrics.orphan_left_count)?;
    out.set_item("orphan_left_ratio", metrics.orphan_left_ratio)?;
    out.set_item("orphan_left_samples", metrics.orphan_left_samples)?;
    out.set_item("orphan_right_count", metrics.orphan_right_count)?;
    out.set_item("orphan_right_ratio", metrics.orphan_right_ratio)?;
    out.set_item("orphan_right_samples", metrics.orphan_right_samples)?;
    out.set_item("left_duplicate_key_count", metrics.left_duplicate_key_count)?;
    out.set_item(
        "right_duplicate_key_count",
        metrics.right_duplicate_key_count,
    )?;
    out.set_item("right_duplicate_samples", metrics.right_duplicate_samples)?;
    out.set_item("detected_cardinality", metrics.detected_cardinality)?;
    out.set_item("column_collisions", metrics.column_collisions)?;
    Ok(out)
}

#[pyfunction]
#[allow(clippy::too_many_arguments)]
fn execute_join<'py>(
    py: Python<'py>,
    left: PyTable,
    right: PyTable,
    left_on: Vec<String>,
    right_on: Vec<String>,
    how: &str,
    left_suffix: &str,
    right_suffix: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let left_batch = table_to_batch(left)?;
    let right_batch = table_to_batch(right)?;
    let join_how = JoinHow::parse(how).map_err(to_py_err)?;
    let joined = core_execute_join(
        &left_batch,
        &right_batch,
        &left_on,
        &right_on,
        join_how,
        left_suffix,
        right_suffix,
    )
    .map_err(to_py_err)?;
    batch_to_pyarrow(py, joined)
}

#[pyfunction]
fn audit_pivot<'py>(
    py: Python<'py>,
    table: PyTable,
    index_cols: Vec<String>,
    pivot_col: &str,
    value_col: &str,
) -> PyResult<Bound<'py, PyDict>> {
    let batch = table_to_batch(table)?;
    let metrics = core_audit_pivot(&batch, &index_cols, pivot_col, value_col).map_err(to_py_err)?;

    let out = PyDict::new(py);
    out.set_item("input_rows", metrics.input_rows)?;
    out.set_item("output_rows", metrics.output_rows)?;
    out.set_item("pivot_column_cardinality", metrics.pivot_column_cardinality)?;
    out.set_item("duplicate_cell_count", metrics.duplicate_cell_count)?;
    out.set_item("total_cells", metrics.total_cells)?;
    out.set_item("duplicate_cell_ratio", metrics.duplicate_cell_ratio)?;
    out.set_item("duplicate_cell_samples", metrics.duplicate_cell_samples)?;
    out.set_item("null_pivot_key_count", metrics.null_pivot_key_count)?;
    Ok(out)
}

#[pyfunction]
#[allow(clippy::too_many_arguments)]
fn execute_pivot<'py>(
    py: Python<'py>,
    table: PyTable,
    index_cols: Vec<String>,
    pivot_col: &str,
    value_col: &str,
    aggfunc: &str,
    fill_value: Option<f64>,
) -> PyResult<Bound<'py, PyAny>> {
    let batch = table_to_batch(table)?;
    let agg = AggFunc::parse(aggfunc).map_err(to_py_err)?;
    let pivoted = core_execute_pivot(&batch, &index_cols, pivot_col, value_col, agg, fill_value)
        .map_err(to_py_err)?;
    batch_to_pyarrow(py, pivoted)
}

#[pyfunction]
fn execute_select<'py>(
    py: Python<'py>,
    table: PyTable,
    columns: Vec<String>,
    renames: Vec<(String, String)>,
) -> PyResult<Bound<'py, PyAny>> {
    let batch = table_to_batch(table)?;
    let selected = core_execute_select(&batch, &columns, &renames).map_err(to_py_err)?;
    batch_to_pyarrow(py, selected)
}

#[pyfunction]
fn execute_filter<'py>(
    py: Python<'py>,
    table: PyTable,
    conditions_json: &str,
) -> PyResult<(Bound<'py, PyAny>, Bound<'py, PyDict>)> {
    let batch = table_to_batch(table)?;
    let conditions: Vec<FilterConditionSpec> = serde_json::from_str(conditions_json)
        .map_err(|err| PyValueError::new_err(err.to_string()))?;
    let (filtered, metrics) = core_execute_filter(&batch, &conditions).map_err(to_py_err)?;
    let out = PyDict::new(py);
    out.set_item("input_rows", metrics.input_rows)?;
    out.set_item("output_rows", metrics.output_rows)?;
    out.set_item("dropped_rows", metrics.dropped_rows)?;
    out.set_item("drop_ratio", metrics.drop_ratio)?;
    Ok((batch_to_pyarrow(py, filtered)?, out))
}

#[pyfunction]
fn execute_groupby<'py>(
    py: Python<'py>,
    table: PyTable,
    by_cols: Vec<String>,
    aggs: Vec<(String, String, String)>,
) -> PyResult<Bound<'py, PyAny>> {
    let batch = table_to_batch(table)?;
    let mut specs = Vec::with_capacity(aggs.len());
    for (column, agg_name, alias) in aggs {
        specs.push(GroupAggSpec {
            column,
            agg: AggFunc::parse(&agg_name).map_err(to_py_err)?,
            alias,
        });
    }
    let grouped = core_execute_groupby(&batch, &by_cols, &specs).map_err(to_py_err)?;
    batch_to_pyarrow(py, grouped)
}

#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(core_version, m)?)?;
    m.add_function(wrap_pyfunction!(summarize_table, m)?)?;
    m.add_function(wrap_pyfunction!(audit_join, m)?)?;
    m.add_function(wrap_pyfunction!(execute_join, m)?)?;
    m.add_function(wrap_pyfunction!(audit_pivot, m)?)?;
    m.add_function(wrap_pyfunction!(execute_pivot, m)?)?;
    m.add_function(wrap_pyfunction!(execute_select, m)?)?;
    m.add_function(wrap_pyfunction!(execute_filter, m)?)?;
    m.add_function(wrap_pyfunction!(execute_groupby, m)?)?;
    Ok(())
}
