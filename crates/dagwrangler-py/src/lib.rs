//! PyO3 bindings exposing `dagwrangler-core` to Python via the Arrow C Data Interface.

use pyo3::prelude::*;
use pyo3_arrow::PyTable;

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

#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(core_version, m)?)?;
    m.add_function(wrap_pyfunction!(summarize_table, m)?)?;
    Ok(())
}
