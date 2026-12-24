//! Core Arrow-native execution, profiling, and auditing primitives for `dagwrangler`.

pub mod audit;
pub mod cleaning;
pub mod error;
pub mod expr;
pub mod key;
pub mod ops;
pub mod profile;
pub mod relational;
pub mod sampling;
pub mod temporal;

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
    use crate::audit::{audit_join, audit_pivot, JoinHow};
    use crate::ops::{
        execute_filter, execute_groupby, execute_join, execute_pivot, execute_select, AggFunc,
        FilterConditionSpec, GroupAggSpec,
    };
    use arrow_array::{Float64Array, Int64Array, StringArray};
    use arrow_schema::{DataType, Field};
    use serde_json::json;
    use std::sync::Arc;

    fn sample_orders() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, false),
            Field::new("user_id", DataType::Utf8, true),
            Field::new("region", DataType::Utf8, false),
            Field::new("amount", DataType::Float64, false),
            Field::new("created_at", DataType::Utf8, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
                Arc::new(StringArray::from(vec![
                    Some("u1"),
                    Some("u1"),
                    Some("u2"),
                    Some("guest_1"),
                    None,
                ])),
                Arc::new(StringArray::from(vec!["US", "EU", "US", "US", "EU"])),
                Arc::new(Float64Array::from(vec![10.0, 20.0, 30.0, 40.0, 5.0])),
                Arc::new(StringArray::from(vec!["d1", "d2", "d3", "d4", "d5"])),
            ],
        )
        .expect("valid orders")
    }

    fn sample_users(duplicate_u1: bool) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("user_id", DataType::Utf8, false),
            Field::new("tier", DataType::Utf8, false),
            Field::new("created_at", DataType::Utf8, false),
        ]));
        if duplicate_u1 {
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(vec!["u1", "u1", "u2"])),
                    Arc::new(StringArray::from(vec!["pro", "vip", "free"])),
                    Arc::new(StringArray::from(vec!["u_d1", "u_d1b", "u_d2"])),
                ],
            )
            .expect("valid users dup")
        } else {
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(vec!["u1", "u2", "u3"])),
                    Arc::new(StringArray::from(vec!["pro", "free", "ent"])),
                    Arc::new(StringArray::from(vec!["u_d1", "u_d2", "u_d3"])),
                ],
            )
            .expect("valid users")
        }
    }

    #[test]
    fn reports_core_version() {
        assert_eq!(core_version(), "0.1.0");
    }

    #[test]
    fn summarizes_record_batches() {
        let batch = sample_orders();
        let summary = summarize_batches(batch.schema().as_ref(), &[batch]);
        assert_eq!(summary.num_rows, 5);
        assert_eq!(summary.num_columns, 5);
    }

    #[test]
    fn audits_join_orphans_collisions_and_expansion() {
        let orders = sample_orders();
        let users = sample_users(false);
        let keys = vec!["user_id".to_string()];

        let clean = audit_join(&orders, &users, &keys, &keys, JoinHow::Left).expect("audit");
        assert_eq!(clean.left_rows, 5);
        assert_eq!(clean.output_rows, 5);
        assert!((clean.row_expansion_ratio - 1.0).abs() < 1e-9);
        assert_eq!(clean.orphan_left_count, 2);
        assert_eq!(clean.orphan_left_samples, vec!["NULL", "guest_1"]);
        assert_eq!(clean.orphan_right_count, 1);
        assert_eq!(clean.orphan_right_samples, vec!["u3"]);
        assert_eq!(clean.detected_cardinality, "m:1");
        assert_eq!(clean.column_collisions, vec!["created_at"]);

        let dup_users = sample_users(true);
        let exploded =
            audit_join(&orders, &dup_users, &keys, &keys, JoinHow::Left).expect("audit dup");
        assert_eq!(exploded.output_rows, 7);
        assert!((exploded.row_expansion_ratio - 1.4).abs() < 1e-9);
        assert_eq!(exploded.detected_cardinality, "m:m");
        assert_eq!(exploded.right_duplicate_key_count, 1);
        assert_eq!(
            exploded.right_duplicate_samples,
            vec![("u1".to_string(), 2)]
        );
    }

    #[test]
    fn executes_join_modes_with_suffixes_and_nullability() {
        let orders = sample_orders();
        let users = sample_users(false);
        let keys = vec!["user_id".to_string()];

        let left_joined =
            execute_join(&orders, &users, &keys, &keys, JoinHow::Left, "_ord", "_usr")
                .expect("left join");
        assert_eq!(left_joined.num_rows(), 5);
        assert!(left_joined.schema().index_of("created_at_ord").is_ok());
        assert!(left_joined.schema().index_of("created_at_usr").is_ok());
        assert!(left_joined
            .schema()
            .field_with_name("tier")
            .unwrap()
            .is_nullable());

        let inner_joined = execute_join(
            &orders,
            &users,
            &keys,
            &keys,
            JoinHow::Inner,
            "_ord",
            "_usr",
        )
        .expect("inner join");
        assert_eq!(inner_joined.num_rows(), 3);

        let right_joined = execute_join(
            &orders,
            &users,
            &keys,
            &keys,
            JoinHow::Right,
            "_ord",
            "_usr",
        )
        .expect("right join");
        assert_eq!(right_joined.num_rows(), 4);

        let outer_joined = execute_join(
            &orders,
            &users,
            &keys,
            &keys,
            JoinHow::Outer,
            "_ord",
            "_usr",
        )
        .expect("outer join");
        assert_eq!(outer_joined.num_rows(), 6);
    }

    #[test]
    fn audits_and_executes_pivot() {
        let orders = sample_orders();
        let schema = Arc::new(Schema::new(vec![
            Field::new("tier", DataType::Utf8, false),
            Field::new("region", DataType::Utf8, false),
            Field::new("amount", DataType::Float64, false),
        ]));
        let dup_batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["pro", "pro", "free"])),
                Arc::new(StringArray::from(vec!["US", "US", "EU"])),
                Arc::new(Float64Array::from(vec![10.0, 15.0, 20.0])),
            ],
        )
        .expect("valid batch");

        let paudit = audit_pivot(&dup_batch, &["tier".into()], "region", "amount").expect("audit");
        assert_eq!(paudit.duplicate_cell_count, 1);
        assert_eq!(
            paudit.duplicate_cell_samples,
            vec![("pro | US".to_string(), 2)]
        );

        let pivoted = execute_pivot(
            &dup_batch,
            &["tier".into()],
            "region",
            "amount",
            AggFunc::Sum,
            Some(0.0),
        )
        .expect("pivot");
        assert_eq!(pivoted.num_rows(), 2);
        assert_eq!(
            pivoted
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            vec!["tier", "EU", "US"]
        );
        let us_col = pivoted
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(us_col.value(0), 0.0);
        assert_eq!(us_col.value(1), 25.0);

        // Sanity check pivot audit on sample_orders
        let o_audit = audit_pivot(&orders, &["user_id".into()], "region", "amount").expect("ok");
        assert_eq!(o_audit.duplicate_cell_count, 0);
    }

    #[test]
    fn executes_filter_select_and_groupby() {
        let orders = sample_orders();
        let (filtered, fmetrics) = execute_filter(
            &orders,
            &[FilterConditionSpec {
                column: "amount".into(),
                op: ">=".into(),
                value: Some(json!(20.0)),
            }],
        )
        .expect("filter");
        assert_eq!(fmetrics.input_rows, 5);
        assert_eq!(fmetrics.output_rows, 3);
        assert_eq!(fmetrics.dropped_rows, 2);
        assert!((fmetrics.drop_ratio - 0.4).abs() < 1e-9);

        let selected = execute_select(
            &filtered,
            &["region".into(), "amount".into()],
            &[("amount".into(), "gross_amount".into())],
        )
        .expect("select");
        assert_eq!(selected.num_columns(), 2);
        assert!(selected.schema().index_of("gross_amount").is_ok());

        let grouped = execute_groupby(
            &orders,
            &["region".into()],
            &[
                GroupAggSpec {
                    column: "amount".into(),
                    agg: AggFunc::Sum,
                    alias: "total_amount".into(),
                },
                GroupAggSpec {
                    column: "order_id".into(),
                    agg: AggFunc::Count,
                    alias: "order_count".into(),
                },
            ],
        )
        .expect("groupby");
        assert_eq!(grouped.num_rows(), 2);
        let total_col = grouped
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(total_col.value(0), 25.0);
        assert_eq!(total_col.value(1), 80.0);
    }

    #[test]
    fn validates_and_evaluates_controlled_expressions() {
        use crate::expr::validate_expression;
        use arrow_array::Array;
        use serde_json::json;

        let cols = vec!["raw_phone".to_string(), "amount".to_string()];
        let ok = validate_expression(
            r#"coalesce(regex_extract(raw_phone, r"(\d{3}-\d{4})"), "UNKNOWN")"#,
            &cols,
        );
        assert!(ok.valid, "expected valid: {:?}", ok.error);
        assert_eq!(ok.referenced_columns, vec!["raw_phone"]);
        assert!(!ok.ast_json.is_empty());

        let missing_col = validate_expression("unknown_col + 1", &cols);
        assert!(!missing_col.valid);
        assert!(missing_col.error.unwrap().contains("unknown column"));

        let bad_regex = validate_expression(r#"regex_extract(raw_phone, r"([unclosed")"#, &cols);
        assert!(!bad_regex.valid);
        assert!(bad_regex.error.unwrap().contains("invalid regex"));

        let bad_fn = validate_expression("eval('1+1')", &cols);
        assert!(!bad_fn.valid);
        assert!(bad_fn.error.unwrap().contains("unsupported function"));

        let schema = Arc::new(Schema::new(vec![
            Field::new("raw_phone", DataType::Utf8, true),
            Field::new("amount", DataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![
                    Some("call 555-1234"),
                    Some("no phone"),
                    None,
                ])),
                Arc::new(Float64Array::from(vec![Some(10.0), Some(0.0), Some(5.0)])),
            ],
        )
        .expect("valid batch");

        let (derived, dmetrics) = crate::cleaning::execute_derive(
            &batch,
            "phone_clean",
            r#"coalesce(regex_extract(raw_phone, r"(\d{3}-\d{4})"), "UNKNOWN")"#,
        )
        .expect("derive");
        assert_eq!(dmetrics.null_count, 0);
        let phone_col = derived
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(phone_col.value(0), "555-1234");
        assert_eq!(phone_col.value(1), "UNKNOWN");
        assert_eq!(phone_col.value(2), "UNKNOWN");

        // Division by zero yields NULL rather than inf/panic.
        let (ratio_batch, rmetrics) =
            crate::cleaning::execute_derive(&batch, "safe_div", "10 / amount").expect("div");
        assert_eq!(rmetrics.null_count, 1);
        let div_col = ratio_batch
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!(div_col.is_null(1));
        assert_eq!(div_col.value(0), 1.0);
        assert_eq!(json!(div_col.value(2)), json!(2.0));
    }

    #[test]
    fn executes_cast_fillna_regex_unpivot_and_window_with_audits() {
        use crate::cleaning::{
            execute_cast, execute_fillna, execute_regex, execute_unpivot, execute_window,
            WindowSpec,
        };
        use arrow_array::Array;
        use serde_json::json;

        let schema = Arc::new(Schema::new(vec![
            Field::new("grp", DataType::Utf8, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("amt_str", DataType::Utf8, true),
            Field::new("score", DataType::Float64, true),
            Field::new("phone", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "a", "a", "b"])),
                Arc::new(Int64Array::from(vec![2, 1, 1, 1])),
                Arc::new(StringArray::from(vec![
                    Some("12.7"),
                    Some("N/A"),
                    Some("20.0"),
                    Some("30.0"),
                ])),
                Arc::new(Float64Array::from(vec![
                    Some(10.0),
                    None,
                    Some(20.0),
                    Some(30.0),
                ])),
                Arc::new(StringArray::from(vec![
                    Some("p-111"),
                    Some("invalid"),
                    Some("p-222"),
                    None,
                ])),
            ],
        )
        .expect("valid cleaning batch");

        let (casted_f, cf_metrics) =
            execute_cast(&batch, "amt_str", "float64", Some("amt_f")).expect("cast float");
        assert_eq!(cf_metrics.new_null_count, 1);
        assert_eq!(cf_metrics.failed_samples, vec!["N/A"]);

        let (casted_i, ci_metrics) =
            execute_cast(&casted_f, "amt_f", "int64", Some("amt_i")).expect("cast int");
        assert_eq!(ci_metrics.truncated_count, 1);
        assert_eq!(ci_metrics.truncated_samples, vec!["12.7 -> 12"]);
        let i_col = casted_i
            .column(casted_i.schema().index_of("amt_i").unwrap())
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(i_col.value(0), 12);

        let (filled, f_metrics) =
            execute_fillna(&casted_i, "score", "constant", Some(&json!(100.0))).expect("fillna");
        assert_eq!(f_metrics.filled_count, 1);
        assert!((f_metrics.fill_ratio - 0.25).abs() < 1e-9);
        assert!(f_metrics.std_shift_ratio > 0.5);

        let (reg, r_metrics) =
            execute_regex(&filled, "phone", "extract", r"p-(\d+)", "", 1, Some("code"))
                .expect("regex");
        assert_eq!(r_metrics.matched_count, 2);
        assert_eq!(r_metrics.unmatched_count, 1);
        assert!(!r_metrics.all_null_output);
        assert_eq!(r_metrics.unmatched_samples, vec!["invalid"]);

        let (win, w_metrics) = execute_window(
            &reg,
            &WindowSpec {
                output_column: "rn".into(),
                func: "row_number".into(),
                column: None,
                partition_by: vec!["grp".into()],
                order_by: vec!["ts".into()],
                descending: false,
                offset: 1,
                window_size: 2,
            },
        )
        .expect("window");
        assert_eq!(w_metrics.tie_group_count, 1);
        assert_eq!(w_metrics.tied_row_count, 2);
        assert!((w_metrics.tie_row_ratio - 0.5).abs() < 1e-9);
        assert_eq!(w_metrics.tie_samples, vec![("a | 1".to_string(), 2)]);
        assert_eq!(win.num_rows(), 4);

        let unpivoted = execute_unpivot(
            &batch,
            &["grp".into(), "ts".into()],
            &["score".into(), "ts".into()],
            "metric",
            "val",
        )
        .expect("unpivot");
        assert_eq!(unpivoted.num_rows(), 8);
    }

    #[test]
    fn profiles_numeric_categorical_bool_and_empty_batches() {
        use crate::profile::profile_batch;
        use arrow_array::BooleanArray;

        let schema = Arc::new(Schema::new(vec![
            Field::new("amount", DataType::Float64, true),
            Field::new("constant", DataType::Int64, false),
            Field::new("region", DataType::Utf8, true),
            Field::new("active", DataType::Boolean, true),
            Field::new("all_null", DataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Float64Array::from(vec![
                    Some(10.0),
                    Some(20.0),
                    Some(30.0),
                    Some(40.0),
                    None,
                    Some(f64::NAN),
                ])),
                Arc::new(Int64Array::from(vec![7, 7, 7, 7, 7, 7])),
                Arc::new(StringArray::from(vec![
                    Some("US"),
                    Some("US"),
                    Some("EU"),
                    Some("APAC"),
                    Some("US"),
                    None,
                ])),
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(true),
                    Some(false),
                    Some(true),
                    None,
                    Some(false),
                ])),
                Arc::new(Float64Array::from(vec![None, None, None, None, None, None])),
            ],
        )
        .expect("valid profile batch");

        let profiles = profile_batch(&batch, 4, 2).expect("profile");
        assert_eq!(profiles.len(), 5);

        let amount = &profiles[0];
        assert_eq!(amount.name, "amount");
        assert_eq!(amount.dtype, "float64");
        assert_eq!(amount.kind, "numeric");
        assert_eq!(amount.total_rows, 6);
        assert_eq!(amount.null_count, 2);
        assert_eq!(amount.distinct_count, 4);
        assert_eq!(amount.min, Some(10.0));
        assert_eq!(amount.max, Some(40.0));
        assert!((amount.mean.unwrap() - 25.0).abs() < 1e-9);
        assert!((amount.median.unwrap() - 25.0).abs() < 1e-9);
        let expected_std = (125.0_f64).sqrt();
        assert!((amount.std.unwrap() - expected_std).abs() < 1e-9);
        let hist_total: usize = amount.histogram.iter().map(|b| b.count).sum();
        assert_eq!(hist_total, 4);

        let constant = &profiles[1];
        assert_eq!(constant.histogram.len(), 1);
        assert_eq!(constant.histogram[0].count, 6);
        assert_eq!(constant.std, Some(0.0));

        let region = &profiles[2];
        assert_eq!(region.kind, "string");
        assert_eq!(region.null_count, 1);
        assert_eq!(region.distinct_count, 3);
        assert_eq!(region.top_values.len(), 2);
        assert_eq!(region.top_values[0].value, "US");
        assert_eq!(region.top_values[0].count, 3);
        assert_eq!(region.top_values[1].value, "APAC");
        assert_eq!(region.top_values[1].count, 1);

        let active = &profiles[3];
        assert_eq!(active.kind, "bool");
        assert_eq!(active.dtype, "bool");
        assert_eq!(active.top_values[0].value, "true");
        assert_eq!(active.top_values[0].count, 3);

        let all_null = &profiles[4];
        assert_eq!(all_null.null_count, 6);
        assert_eq!(all_null.distinct_count, 0);
        assert_eq!(all_null.mean, None);
        assert!(all_null.histogram.is_empty());

        let empty = RecordBatch::new_empty(schema);
        let empty_profiles = profile_batch(&empty, 8, 5).expect("empty profile");
        assert_eq!(empty_profiles.len(), 5);
        assert_eq!(empty_profiles[0].total_rows, 0);
        assert_eq!(empty_profiles[0].null_ratio, 0.0);
        assert!(empty_profiles[0].histogram.is_empty());
    }

    #[test]
    fn supports_temporal_keys_profiling_casting_filter_and_date_expressions() {
        use crate::cleaning::{execute_cast, execute_derive};
        use crate::profile::profile_batch;
        use arrow_array::{Array, Date32Array, TimestampMicrosecondArray};

        let schema = Arc::new(Schema::new(vec![
            Field::new("raw_date", DataType::Utf8, true),
            Field::new("raw_ts", DataType::Utf8, true),
            Field::new("end_date", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![
                    Some("2026-01-15"),
                    Some("2026-02-20"),
                    Some("bad-date"),
                    Some("2026-04-05"),
                ])),
                Arc::new(StringArray::from(vec![
                    Some("2026-01-15 10:30:00"),
                    Some("2026-02-20 14:45:00"),
                    None,
                    Some("2026-04-05 08:00:00"),
                ])),
                Arc::new(StringArray::from(vec![
                    Some("2026-01-20"),
                    Some("2026-03-02"),
                    Some("2026-04-01"),
                    Some("2026-04-10"),
                ])),
            ],
        )
        .expect("valid temporal batch");

        let (b1, cmetrics) =
            execute_cast(&batch, "raw_date", "date", Some("order_date")).expect("cast date");
        assert_eq!(cmetrics.new_null_count, 1);
        assert_eq!(cmetrics.failed_samples, vec!["bad-date"]);

        let (b2, tmetrics) =
            execute_cast(&b1, "raw_ts", "timestamp", Some("order_ts")).expect("cast ts");
        assert_eq!(tmetrics.new_null_count, 0);

        let profiles = profile_batch(&b2, 4, 3).expect("profile temporal");
        let date_prof = profiles.iter().find(|p| p.name == "order_date").unwrap();
        assert_eq!(date_prof.kind, "temporal");
        assert_eq!(date_prof.dtype, "date");
        assert_eq!(date_prof.min_display.as_deref(), Some("2026-01-15"));
        assert_eq!(date_prof.max_display.as_deref(), Some("2026-04-05"));
        assert_eq!(
            date_prof.histogram.iter().map(|b| b.count).sum::<usize>(),
            3
        );

        let (filtered, _) = execute_filter(
            &b2,
            &[FilterConditionSpec {
                column: "order_date".into(),
                op: ">=".into(),
                value: Some(json!("2026-02-01")),
            }],
        )
        .expect("filter date");
        assert_eq!(filtered.num_rows(), 2);

        let (b3, _) = execute_derive(&b2, "month_start", r#"date_trunc(order_date, "month")"#)
            .expect("trunc");
        let month_col = b3
            .column(b3.schema().index_of("month_start").unwrap())
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();
        assert!(month_col.is_null(2));
        assert_eq!(
            crate::temporal::format_date_days(month_col.value(0)),
            "2026-01-01"
        );

        let (b4, _) =
            execute_derive(&b3, "qtr", r#"date_part(order_ts, "quarter")"#).expect("part");
        let qtr_col = b4
            .column(b4.schema().index_of("qtr").unwrap())
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(qtr_col.value(0), 1);
        assert_eq!(qtr_col.value(3), 2);

        let (b5, _) = execute_derive(
            &b4,
            "days_to_end",
            r#"date_diff(parse_date(end_date), order_date, "day")"#,
        )
        .expect("diff");
        let diff_col = b5
            .column(b5.schema().index_of("days_to_end").unwrap())
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(diff_col.value(0), 5);
        assert_eq!(diff_col.value(1), 10);
        assert!(diff_col.is_null(2));

        let (b6, _) =
            execute_derive(&b5, "ym", r#"format_date(order_date, "%Y/%m")"#).expect("format");
        let ym_col = b6
            .column(b6.schema().index_of("ym").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(ym_col.value(0), "2026/01");
        assert!(b6
            .column(b6.schema().index_of("order_ts").unwrap())
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .is_some());
    }

    #[test]
    fn executes_union_deduplicate_and_sort_with_audits() {
        use crate::relational::{execute_deduplicate, execute_sort, execute_union};
        use arrow_array::Array;

        let s1 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Int64, true),
        ]));
        let b1 = RecordBatch::try_new(
            s1,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(Int64Array::from(vec![Some(10), None])),
            ],
        )
        .unwrap();

        let s2 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Float64, true),
            Field::new("note", DataType::Utf8, true),
        ]));
        let b2 = RecordBatch::try_new(
            s2,
            vec![
                Arc::new(Int64Array::from(vec![3])),
                Arc::new(Float64Array::from(vec![Some(2.5)])),
                Arc::new(StringArray::from(vec![Some("extra")])),
            ],
        )
        .unwrap();

        let (merged, umetrics) = execute_union(&[b1, b2], "diagonal").expect("union");
        assert_eq!(umetrics.output_rows, 3);
        assert_eq!(umetrics.missing_columns, vec!["note"]);
        assert_eq!(umetrics.dtype_mismatches.len(), 1);
        assert_eq!(merged.num_columns(), 3);

        let sorted =
            execute_sort(&merged, &["val".into()], &[true], true).expect("sort desc nulls_last");
        let val_col = sorted
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(val_col.value(0), 10.0);
        assert_eq!(val_col.value(1), 2.5);
        assert!(val_col.is_null(2));

        let dschema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("v", DataType::Utf8, false),
        ]));
        let dbatch = RecordBatch::try_new(
            dschema,
            vec![
                Arc::new(StringArray::from(vec!["a", "a", "b", "b"])),
                Arc::new(Int64Array::from(vec![1, 1, 1, 2])),
                Arc::new(StringArray::from(vec!["x", "y", "old", "new"])),
            ],
        )
        .unwrap();
        let (deduped, dmetrics) =
            execute_deduplicate(&dbatch, &["k".into()], &["ts".into()], true, "first")
                .expect("dedup");
        assert_eq!(deduped.num_rows(), 2);
        assert_eq!(dmetrics.dropped_rows, 2);
        assert_eq!(dmetrics.duplicate_key_groups, 2);
        assert_eq!(dmetrics.nondeterministic_group_count, 1);
        assert_eq!(dmetrics.nondeterministic_row_count, 2);
        assert!(!dmetrics.conflict_samples.is_empty());
    }
}
