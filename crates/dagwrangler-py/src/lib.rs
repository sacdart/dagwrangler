//! PyO3 bindings exposing `dagwrangler-core` to Python via the Arrow C Data Interface.

use dagwrangler_core::audit::{
    audit_join as core_audit_join, audit_pivot as core_audit_pivot, JoinHow,
};
use dagwrangler_core::cleaning::{
    execute_cast as core_execute_cast, execute_derive as core_execute_derive,
    execute_fillna as core_execute_fillna, execute_regex as core_execute_regex,
    execute_unpivot as core_execute_unpivot, execute_window as core_execute_window, WindowSpec,
};
use dagwrangler_core::error::CoreError;
use dagwrangler_core::expr::{
    parse_expression as core_parse_expression, validate_expression as core_validate_expression,
};
use dagwrangler_core::ops::{
    concat_table_batches, execute_filter as core_execute_filter,
    execute_groupby as core_execute_groupby, execute_join as core_execute_join,
    execute_pivot as core_execute_pivot, execute_select as core_execute_select, AggFunc,
    FilterConditionSpec, GroupAggSpec,
};
use dagwrangler_core::profile::profile_batch as core_profile_batch;
use dagwrangler_core::relational::{
    execute_deduplicate as core_execute_deduplicate, execute_sort as core_execute_sort,
    execute_union as core_execute_union,
};
use dagwrangler_core::sampling::filter_by_key_set as core_filter_by_key_set;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};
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
#[pyo3(signature = (table, max_bins=12, top_k=5))]
fn profile_table<'py>(
    py: Python<'py>,
    table: PyTable,
    max_bins: usize,
    top_k: usize,
) -> PyResult<Bound<'py, PyList>> {
    let batch = table_to_batch(table)?;
    let profiles = core_profile_batch(&batch, max_bins, top_k).map_err(to_py_err)?;
    let out_list = PyList::empty(py);
    for col in profiles {
        let d = PyDict::new(py);
        d.set_item("name", col.name)?;
        d.set_item("dtype", col.dtype)?;
        d.set_item("kind", col.kind)?;
        d.set_item("total_rows", col.total_rows)?;
        d.set_item("null_count", col.null_count)?;
        d.set_item("null_ratio", col.null_ratio)?;
        d.set_item("distinct_count", col.distinct_count)?;
        d.set_item("distinct_ratio", col.distinct_ratio)?;
        d.set_item("min", col.min)?;
        d.set_item("max", col.max)?;
        d.set_item("min_display", col.min_display)?;
        d.set_item("max_display", col.max_display)?;
        d.set_item("mean", col.mean)?;
        d.set_item("median", col.median)?;
        d.set_item("std", col.std)?;

        let hist_list = PyList::empty(py);
        for bin in col.histogram {
            let bd = PyDict::new(py);
            bd.set_item("start", bin.start)?;
            bd.set_item("end", bin.end)?;
            bd.set_item("count", bin.count)?;
            hist_list.append(bd)?;
        }
        d.set_item("histogram", hist_list)?;

        let top_list = PyList::empty(py);
        for item in col.top_values {
            let td = PyDict::new(py);
            td.set_item("value", item.value)?;
            td.set_item("count", item.count)?;
            td.set_item("ratio", item.ratio)?;
            top_list.append(td)?;
        }
        d.set_item("top_values", top_list)?;

        out_list.append(d)?;
    }
    Ok(out_list)
}

#[pyfunction]
fn validate_expression<'py>(
    py: Python<'py>,
    expression: &str,
    available_columns: Vec<String>,
) -> PyResult<Bound<'py, PyDict>> {
    let res = core_validate_expression(expression, &available_columns);
    let out = PyDict::new(py);
    out.set_item("valid", res.valid)?;
    out.set_item("referenced_columns", res.referenced_columns)?;
    out.set_item("ast_json", res.ast_json)?;
    out.set_item("error", res.error)?;
    Ok(out)
}

#[pyfunction]
fn parse_expression_json(expression: &str) -> PyResult<String> {
    let expr = core_parse_expression(expression).map_err(to_py_err)?;
    serde_json::to_string(&expr).map_err(|err| PyValueError::new_err(err.to_string()))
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
fn execute_unpivot<'py>(
    py: Python<'py>,
    table: PyTable,
    id_vars: Vec<String>,
    value_vars: Vec<String>,
    var_name: &str,
    value_name: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let batch = table_to_batch(table)?;
    let out = core_execute_unpivot(&batch, &id_vars, &value_vars, var_name, value_name)
        .map_err(to_py_err)?;
    batch_to_pyarrow(py, out)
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

#[pyfunction]
#[pyo3(signature = (table, column, target_type, output_column=None))]
fn execute_cast<'py>(
    py: Python<'py>,
    table: PyTable,
    column: &str,
    target_type: &str,
    output_column: Option<&str>,
) -> PyResult<(Bound<'py, PyAny>, Bound<'py, PyDict>)> {
    let batch = table_to_batch(table)?;
    let (out_batch, metrics) =
        core_execute_cast(&batch, column, target_type, output_column).map_err(to_py_err)?;
    let out = PyDict::new(py);
    out.set_item("input_rows", metrics.input_rows)?;
    out.set_item("non_null_input_count", metrics.non_null_input_count)?;
    out.set_item("new_null_count", metrics.new_null_count)?;
    out.set_item("new_null_ratio", metrics.new_null_ratio)?;
    out.set_item("failed_samples", metrics.failed_samples)?;
    out.set_item("truncated_count", metrics.truncated_count)?;
    out.set_item("truncated_ratio", metrics.truncated_ratio)?;
    out.set_item("truncated_samples", metrics.truncated_samples)?;
    Ok((batch_to_pyarrow(py, out_batch)?, out))
}

#[pyfunction]
#[pyo3(signature = (table, column, strategy, value_json=None))]
fn execute_fillna<'py>(
    py: Python<'py>,
    table: PyTable,
    column: &str,
    strategy: &str,
    value_json: Option<&str>,
) -> PyResult<(Bound<'py, PyAny>, Bound<'py, PyDict>)> {
    let batch = table_to_batch(table)?;
    let parsed_val: Option<serde_json::Value> = match value_json {
        Some(raw) => {
            Some(serde_json::from_str(raw).map_err(|err| PyValueError::new_err(err.to_string()))?)
        }
        None => None,
    };
    let (out_batch, metrics) =
        core_execute_fillna(&batch, column, strategy, parsed_val.as_ref()).map_err(to_py_err)?;
    let out = PyDict::new(py);
    out.set_item("input_rows", metrics.input_rows)?;
    out.set_item("filled_count", metrics.filled_count)?;
    out.set_item("fill_ratio", metrics.fill_ratio)?;
    out.set_item("fill_value_display", metrics.fill_value_display)?;
    out.set_item("mean_before", metrics.mean_before)?;
    out.set_item("mean_after", metrics.mean_after)?;
    out.set_item("std_before", metrics.std_before)?;
    out.set_item("std_after", metrics.std_after)?;
    out.set_item("std_shift_ratio", metrics.std_shift_ratio)?;
    Ok((batch_to_pyarrow(py, out_batch)?, out))
}

#[pyfunction]
#[allow(clippy::too_many_arguments)]
#[pyo3(signature = (table, column, mode, pattern, replacement="", group=1, output_column=None))]
fn execute_regex<'py>(
    py: Python<'py>,
    table: PyTable,
    column: &str,
    mode: &str,
    pattern: &str,
    replacement: &str,
    group: usize,
    output_column: Option<&str>,
) -> PyResult<(Bound<'py, PyAny>, Bound<'py, PyDict>)> {
    let batch = table_to_batch(table)?;
    let (out_batch, metrics) = core_execute_regex(
        &batch,
        column,
        mode,
        pattern,
        replacement,
        group,
        output_column,
    )
    .map_err(to_py_err)?;
    let out = PyDict::new(py);
    out.set_item("input_rows", metrics.input_rows)?;
    out.set_item("non_null_input_count", metrics.non_null_input_count)?;
    out.set_item("matched_count", metrics.matched_count)?;
    out.set_item("unmatched_count", metrics.unmatched_count)?;
    out.set_item("non_match_ratio", metrics.non_match_ratio)?;
    out.set_item("all_null_output", metrics.all_null_output)?;
    out.set_item("unmatched_samples", metrics.unmatched_samples)?;
    Ok((batch_to_pyarrow(py, out_batch)?, out))
}

#[pyfunction]
fn execute_derive<'py>(
    py: Python<'py>,
    table: PyTable,
    output_column: &str,
    expression: &str,
) -> PyResult<(Bound<'py, PyAny>, Bound<'py, PyDict>)> {
    let batch = table_to_batch(table)?;
    let (out_batch, metrics) =
        core_execute_derive(&batch, output_column, expression).map_err(to_py_err)?;
    let out = PyDict::new(py);
    out.set_item("input_rows", metrics.input_rows)?;
    out.set_item("null_count", metrics.null_count)?;
    out.set_item("null_ratio", metrics.null_ratio)?;
    out.set_item("referenced_columns", metrics.referenced_columns)?;
    Ok((batch_to_pyarrow(py, out_batch)?, out))
}

#[pyfunction]
fn execute_window<'py>(
    py: Python<'py>,
    table: PyTable,
    spec_json: &str,
) -> PyResult<(Bound<'py, PyAny>, Bound<'py, PyDict>)> {
    let batch = table_to_batch(table)?;
    let spec: WindowSpec =
        serde_json::from_str(spec_json).map_err(|err| PyValueError::new_err(err.to_string()))?;
    let (out_batch, metrics) = core_execute_window(&batch, &spec).map_err(to_py_err)?;
    let out = PyDict::new(py);
    out.set_item("input_rows", metrics.input_rows)?;
    out.set_item("tie_group_count", metrics.tie_group_count)?;
    out.set_item("tied_row_count", metrics.tied_row_count)?;
    out.set_item("tie_row_ratio", metrics.tie_row_ratio)?;
    out.set_item("tie_samples", metrics.tie_samples)?;
    Ok((batch_to_pyarrow(py, out_batch)?, out))
}

#[pyfunction]
#[pyo3(signature = (tables, mode="strict"))]
fn execute_union<'py>(
    py: Python<'py>,
    tables: Vec<PyTable>,
    mode: &str,
) -> PyResult<(Bound<'py, PyAny>, Bound<'py, PyDict>)> {
    let mut batches = Vec::with_capacity(tables.len());
    for tbl in tables {
        batches.push(table_to_batch(tbl)?);
    }
    let (out_batch, metrics) = core_execute_union(&batches, mode).map_err(to_py_err)?;
    let out = PyDict::new(py);
    out.set_item("input_tables", metrics.input_tables)?;
    out.set_item("input_row_counts", metrics.input_row_counts)?;
    out.set_item("output_rows", metrics.output_rows)?;
    out.set_item("missing_columns", metrics.missing_columns)?;
    out.set_item("dtype_mismatches", metrics.dtype_mismatches)?;
    Ok((batch_to_pyarrow(py, out_batch)?, out))
}

#[pyfunction]
#[pyo3(signature = (table, subset, order_by, descending=false, keep="first"))]
fn execute_deduplicate<'py>(
    py: Python<'py>,
    table: PyTable,
    subset: Vec<String>,
    order_by: Vec<String>,
    descending: bool,
    keep: &str,
) -> PyResult<(Bound<'py, PyAny>, Bound<'py, PyDict>)> {
    let batch = table_to_batch(table)?;
    let (out_batch, metrics) =
        core_execute_deduplicate(&batch, &subset, &order_by, descending, keep)
            .map_err(to_py_err)?;
    let out = PyDict::new(py);
    out.set_item("input_rows", metrics.input_rows)?;
    out.set_item("output_rows", metrics.output_rows)?;
    out.set_item("dropped_rows", metrics.dropped_rows)?;
    out.set_item("drop_ratio", metrics.drop_ratio)?;
    out.set_item("duplicate_key_groups", metrics.duplicate_key_groups)?;
    out.set_item(
        "nondeterministic_group_count",
        metrics.nondeterministic_group_count,
    )?;
    out.set_item(
        "nondeterministic_row_count",
        metrics.nondeterministic_row_count,
    )?;
    out.set_item("nondeterministic_ratio", metrics.nondeterministic_ratio)?;
    out.set_item("conflict_samples", metrics.conflict_samples)?;
    Ok((batch_to_pyarrow(py, out_batch)?, out))
}

#[pyfunction]
#[pyo3(signature = (table, by, descending, nulls_last=true))]
fn execute_sort<'py>(
    py: Python<'py>,
    table: PyTable,
    by: Vec<String>,
    descending: Vec<bool>,
    nulls_last: bool,
) -> PyResult<Bound<'py, PyAny>> {
    let batch = table_to_batch(table)?;
    let out_batch = core_execute_sort(&batch, &by, &descending, nulls_last).map_err(to_py_err)?;
    batch_to_pyarrow(py, out_batch)
}

#[pyfunction]
#[pyo3(signature = (target, key_source, target_key_cols, source_key_cols, unmatched_sample_rows=200, max_rows=None))]
fn filter_by_key_set<'py>(
    py: Python<'py>,
    target: PyTable,
    key_source: PyTable,
    target_key_cols: Vec<String>,
    source_key_cols: Vec<String>,
    unmatched_sample_rows: usize,
    max_rows: Option<usize>,
) -> PyResult<(Bound<'py, PyAny>, Bound<'py, PyDict>)> {
    let target_batch = table_to_batch(target)?;
    let source_batch = table_to_batch(key_source)?;
    let (out_batch, stats) = core_filter_by_key_set(
        &target_batch,
        &source_batch,
        &target_key_cols,
        &source_key_cols,
        unmatched_sample_rows,
        max_rows,
    )
    .map_err(to_py_err)?;
    let out = PyDict::new(py);
    out.set_item("raw_rows", stats.raw_rows)?;
    out.set_item("matched_rows", stats.matched_rows)?;
    out.set_item("unmatched_retained", stats.unmatched_retained)?;
    out.set_item("output_rows", stats.output_rows)?;
    Ok((batch_to_pyarrow(py, out_batch)?, out))
}

#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(core_version, m)?)?;
    m.add_function(wrap_pyfunction!(summarize_table, m)?)?;
    m.add_function(wrap_pyfunction!(profile_table, m)?)?;
    m.add_function(wrap_pyfunction!(validate_expression, m)?)?;
    m.add_function(wrap_pyfunction!(parse_expression_json, m)?)?;
    m.add_function(wrap_pyfunction!(audit_join, m)?)?;
    m.add_function(wrap_pyfunction!(execute_join, m)?)?;
    m.add_function(wrap_pyfunction!(audit_pivot, m)?)?;
    m.add_function(wrap_pyfunction!(execute_pivot, m)?)?;
    m.add_function(wrap_pyfunction!(execute_unpivot, m)?)?;
    m.add_function(wrap_pyfunction!(execute_select, m)?)?;
    m.add_function(wrap_pyfunction!(execute_filter, m)?)?;
    m.add_function(wrap_pyfunction!(execute_groupby, m)?)?;
    m.add_function(wrap_pyfunction!(execute_cast, m)?)?;
    m.add_function(wrap_pyfunction!(execute_fillna, m)?)?;
    m.add_function(wrap_pyfunction!(execute_regex, m)?)?;
    m.add_function(wrap_pyfunction!(execute_derive, m)?)?;
    m.add_function(wrap_pyfunction!(execute_window, m)?)?;
    m.add_function(wrap_pyfunction!(execute_union, m)?)?;
    m.add_function(wrap_pyfunction!(execute_deduplicate, m)?)?;
    m.add_function(wrap_pyfunction!(execute_sort, m)?)?;
    m.add_function(wrap_pyfunction!(filter_by_key_set, m)?)?;
    Ok(())
}
