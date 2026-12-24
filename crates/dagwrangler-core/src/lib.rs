//! Core Arrow-native execution, profiling, and auditing primitives for `dagwrangler`.

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use rayon::prelude::*;

/// Returns the version of the `dagwrangler-core` crate.
pub fn core_version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

/// Lightweight structural summary of an Arrow table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableSummary {
    pub num_rows: usize,
    pub num_columns: usize,
    pub column_names: Vec<String>,
}

/// Computes row count, column count, and column names across Arrow record batches in parallel.
pub fn summarize_batches(schema: &Schema, batches: &[RecordBatch]) -> TableSummary {
    let num_rows = batches.par_iter().map(RecordBatch::num_rows).sum();
    let column_names = schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    TableSummary {
        num_rows,
        num_columns: column_names.len(),
        column_names,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field};
    use std::sync::Arc;

    #[test]
    fn reports_core_version() {
        assert_eq!(core_version(), "0.1.0");
    }

    #[test]
    fn summarizes_record_batches() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
        )
        .expect("valid batch");

        let summary = summarize_batches(schema.as_ref(), &[batch]);
        assert_eq!(
            summary,
            TableSummary {
                num_rows: 3,
                num_columns: 2,
                column_names: vec!["id".to_string(), "name".to_string()],
            }
        );
    }
}
