//! Error types for `dagwrangler-core`.

use arrow_schema::ArrowError;
use thiserror::Error;

/// Unified error type returned by core execution and auditing primitives.
#[derive(Debug, Error)]
pub enum CoreError {
    #[error("missing column: {0}")]
    MissingColumn(String),

    #[error("unsupported data type: {0}")]
    UnsupportedDataType(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("arrow error: {0}")]
    Arrow(#[from] ArrowError),
}
