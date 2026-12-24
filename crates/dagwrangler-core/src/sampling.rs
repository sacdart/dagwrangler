//! DAG-aware semi-join sampling primitive over Arrow record batches.

use std::collections::HashSet;

use arrow_array::{ArrayRef, RecordBatch, UInt32Array};
use arrow_select::take::take;

use crate::error::CoreError;
use crate::key::{extract_composite_keys, CompositeKey};

/// Summary statistics emitted by [`filter_by_key_set`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SemiJoinSampleStats {
    pub raw_rows: usize,
    pub matched_rows: usize,
    pub unmatched_retained: usize,
    pub output_rows: usize,
}

/// Filters `target` in a single pass to rows matching keys from `key_source`,
/// retaining up to `unmatched_sample_rows` unmatched rows for right-orphan visibility.
///
/// Row ordering from `target` is preserved. Null keys in `key_source` are excluded
/// from the lookup set; null keys in `target` are treated as unmatched.
pub fn filter_by_key_set(
    target: &RecordBatch,
    key_source: &RecordBatch,
    target_key_cols: &[String],
    source_key_cols: &[String],
    unmatched_sample_rows: usize,
    max_rows: Option<usize>,
) -> Result<(RecordBatch, SemiJoinSampleStats), CoreError> {
    if target_key_cols.is_empty() {
        return Err(CoreError::InvalidArgument(
            "at least one key column is required for semi-join sampling".into(),
        ));
    }
    if target_key_cols.len() != source_key_cols.len() {
        return Err(CoreError::InvalidArgument(format!(
            "target_key_cols length ({}) must match source_key_cols length ({})",
            target_key_cols.len(),
            source_key_cols.len()
        )));
    }

    let source_keys = extract_composite_keys(key_source, source_key_cols)?;
    let key_set: HashSet<CompositeKey> = source_keys
        .into_iter()
        .filter(|key| !key.has_null())
        .collect();

    let target_keys = extract_composite_keys(target, target_key_cols)?;
    let raw_rows = target.num_rows();
    let mut matched_indices: Vec<u32> = Vec::new();
    let mut unmatched_indices: Vec<u32> = Vec::new();

    for (row_idx, key) in target_keys.iter().enumerate() {
        if !key.has_null() && key_set.contains(key) {
            if max_rows.is_none_or(|cap| matched_indices.len() < cap) {
                matched_indices.push(row_idx as u32);
            }
        } else if unmatched_indices.len() < unmatched_sample_rows {
            unmatched_indices.push(row_idx as u32);
        }
    }

    let matched_rows = matched_indices.len();
    let unmatched_retained = unmatched_indices.len();

    let mut selected = Vec::with_capacity(matched_rows + unmatched_retained);
    selected.extend(matched_indices);
    selected.extend(unmatched_indices);
    selected.sort_unstable();

    let output_rows = selected.len();
    let out_batch = if output_rows == 0 {
        RecordBatch::new_empty(target.schema())
    } else {
        let take_idx = UInt32Array::from(selected);
        let cols: Result<Vec<ArrayRef>, _> = target
            .columns()
            .iter()
            .map(|col| take(col.as_ref(), &take_idx, None))
            .collect();
        RecordBatch::try_new(target.schema(), cols?)?
    };

    Ok((
        out_batch,
        SemiJoinSampleStats {
            raw_rows,
            matched_rows,
            unmatched_retained,
            output_rows,
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::audit::{audit_join, JoinHow};
    use arrow_array::{Array, Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    fn make_users_batch(ids: Vec<Option<&str>>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("user_id", DataType::Utf8, true),
            Field::new("idx", DataType::Int64, false),
        ]));
        let idxs: Vec<i64> = (0..ids.len() as i64).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(ids)),
                Arc::new(Int64Array::from(idxs)),
            ],
        )
        .expect("valid users batch")
    }

    fn make_orders_batch(ids: Vec<Option<&str>>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, false),
            Field::new("user_id", DataType::Utf8, true),
        ]));
        let oids: Vec<i64> = (1..=ids.len() as i64).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(oids)),
                Arc::new(StringArray::from(ids)),
            ],
        )
        .expect("valid orders batch")
    }

    #[test]
    fn reverse_sorted_right_table_yields_zero_false_left_orphans() {
        let orders = make_orders_batch(vec![Some("u0"), Some("u1"), Some("u2")]);
        // Users are sorted in reverse so naive head(3) would miss u0..u2 completely.
        let users = make_users_batch(vec![
            Some("u9"),
            Some("u8"),
            Some("u7"),
            Some("u6"),
            Some("u2"),
            Some("u1"),
            Some("u0"),
        ]);

        let (sampled_users, stats) = filter_by_key_set(
            &users,
            &orders,
            &["user_id".into()],
            &["user_id".into()],
            2,
            None,
        )
        .expect("semi-join sample succeeds");

        assert_eq!(stats.raw_rows, 7);
        assert_eq!(stats.matched_rows, 3);
        assert_eq!(stats.unmatched_retained, 2);
        assert_eq!(stats.output_rows, 5);

        let audit = audit_join(
            &orders,
            &sampled_users,
            &["user_id".into()],
            &["user_id".into()],
            JoinHow::Left,
        )
        .expect("audit join succeeds");
        assert_eq!(audit.orphan_left_count, 0);
        assert_eq!(audit.orphan_right_count, 2);
    }

    #[test]
    fn supports_composite_key_matching() {
        let left_schema = Arc::new(Schema::new(vec![
            Field::new("tenant_id", DataType::Utf8, false),
            Field::new("user_id", DataType::Int64, false),
        ]));
        let left = RecordBatch::try_new(
            left_schema,
            vec![
                Arc::new(StringArray::from(vec!["t1", "t2"])),
                Arc::new(Int64Array::from(vec![10, 20])),
            ],
        )
        .expect("left");

        let right_schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, false),
            Field::new("uid", DataType::Int64, false),
        ]));
        let right = RecordBatch::try_new(
            right_schema,
            vec![
                Arc::new(StringArray::from(vec!["t1", "t1", "t2"])),
                Arc::new(Int64Array::from(vec![20, 10, 20])),
            ],
        )
        .expect("right");

        let (filtered, stats) = filter_by_key_set(
            &right,
            &left,
            &["tenant".into(), "uid".into()],
            &["tenant_id".into(), "user_id".into()],
            0,
            None,
        )
        .expect("composite semi-join");

        assert_eq!(stats.matched_rows, 2);
        assert_eq!(stats.unmatched_retained, 0);
        assert_eq!(filtered.num_rows(), 2);
        let tenants = filtered
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("utf8");
        assert_eq!(tenants.value(0), "t1");
        assert_eq!(tenants.value(1), "t2");
    }

    #[test]
    fn excludes_null_source_keys_and_treats_null_target_as_unmatched() {
        let orders = make_orders_batch(vec![Some("u1"), None]);
        let users = make_users_batch(vec![None, Some("u1"), Some("u2")]);

        let (filtered, stats) = filter_by_key_set(
            &users,
            &orders,
            &["user_id".into()],
            &["user_id".into()],
            5,
            None,
        )
        .expect("null-safe semi-join");

        assert_eq!(stats.matched_rows, 1);
        assert_eq!(stats.unmatched_retained, 2);
        assert_eq!(filtered.num_rows(), 3);
        assert!(filtered.column(0).is_null(0));
    }

    #[test]
    fn caps_matched_rows_while_keeping_unmatched_sample() {
        let orders = make_orders_batch(vec![Some("u1")]);
        let users = make_users_batch(vec![
            Some("u1"),
            Some("u1"),
            Some("u1"),
            Some("u1"),
            Some("orphan_a"),
            Some("orphan_b"),
        ]);

        let (filtered, stats) = filter_by_key_set(
            &users,
            &orders,
            &["user_id".into()],
            &["user_id".into()],
            1,
            Some(2),
        )
        .expect("capped semi-join");

        assert_eq!(stats.matched_rows, 2);
        assert_eq!(stats.unmatched_retained, 1);
        assert_eq!(stats.output_rows, 3);
        assert_eq!(filtered.num_rows(), 3);
        let idxs = filtered
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64");
        assert_eq!(idxs.values(), &[0, 1, 4]);
    }
}
