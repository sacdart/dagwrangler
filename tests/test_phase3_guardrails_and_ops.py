"""Tests for Phase 3A (standalone guardrails, CLI audit/signoff, MCP) and Phase 3B ops."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import duckdb
import pandas as pd
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import dagwrangler as dw
from dagwrangler.cli import main as cli_main
from dagwrangler.mcp_server import handle_mcp_request
from dagwrangler.spec import load_spec


def _orders_users() -> tuple[pd.DataFrame, pd.DataFrame]:
    orders = pd.DataFrame(
        {
            "order_id": [1, 2, 3, 4, 5],
            "user_id": ["u1", "u1", "u2", "guest_1", "u2"],
            "amount": [10.0, 20.0, 30.0, 40.0, 50.0],
            "region": ["US", "EU", "US", "US", "EU"],
        }
    )
    users = pd.DataFrame(
        {
            "user_id": ["u1", "u2"],
            "tier": ["pro", "free"],
        }
    )
    return orders, users


def test_standalone_guardrails_across_engines() -> None:
    orders_pd, users_pd = _orders_users()
    orders_pl = pl.from_pandas(orders_pd)
    users_pl = pl.from_pandas(users_pd)
    orders_pa = pa.Table.from_pandas(orders_pd, preserve_index=False)
    users_ddb = duckdb.sql(
        "SELECT * FROM (VALUES ('u1', 'pro'), ('u2', 'free')) AS u(user_id, tier)"
    )

    for left_in, right_in in (
        (orders_pd, users_pd),
        (orders_pl, users_pl),
        (orders_pa, users_ddb),
    ):
        report = dw.audit_join(left_in, right_in, left_on="user_id", how="left")
        assert report.status == "warn"
        assert not report.is_ok
        assert report.suggested_fixes
        assert "orphan_keys_left" in report.to_markdown()
        assert json.loads(report.to_json())["status"] == "warn"
        with pytest.raises(dw.AuditGateError):
            report.raise_for_status()

    # Pass case with higher threshold
    ok_join = dw.audit_join(
        orders_pd,
        users_pd,
        left_on="user_id",
        how="left",
        max_orphan_left_warn=0.25,
    )
    assert ok_join.is_ok
    assert ok_join.raise_for_status() is ok_join

    # Pivot duplicate cells
    dup_pivot = pd.DataFrame(
        {"tier": ["pro", "pro"], "region": ["US", "US"], "amount": [10.0, 15.0]}
    )
    piv_report = dw.audit_pivot(dup_pivot, index="tier", columns="region", values="amount")
    assert piv_report.status == "warn"
    assert any(f.check == "duplicate_key_aggregation" for f in piv_report.blocking_findings())
    assert piv_report.suggested_fixes

    # Cast to date catches invalid strings
    dates_df = pd.DataFrame({"d": ["2026-01-01", "not-a-date", "2026-03-01"]})
    cast_report = dw.audit_cast(dates_df, column="d", target_type="date")
    assert cast_report.status == "warn"
    assert cast_report.metrics["new_null_count"] == 1

    # FillNA shift & regex all-null fail
    na_df = pd.DataFrame({"score": [10.0, 12.0, 11.0, None]})
    fill_report = dw.audit_fillna(na_df, column="score", strategy="constant", value=100.0)
    assert fill_report.status == "warn"

    rx_df = pd.DataFrame({"email": ["alice@example.com", "bob@example.com"]})
    rx_report = dw.audit_regex(rx_df, column="email", pattern=r"ZZZ_NO_MATCH_(\d+)")
    assert rx_report.status == "fail"
    assert rx_report.suggested_fixes

    # Window ties
    win_df = pd.DataFrame({"grp": ["a", "a"], "ts": [1, 1], "val": [10, 20]})
    win_report = dw.audit_window(win_df, func="row_number", partition_by=["grp"], order_by=["ts"])
    assert win_report.status == "warn"

    # Union schema mismatch & dtype drift
    t1 = pd.DataFrame({"id": [1], "val": [10]})
    t2 = pd.DataFrame({"id": [2], "val": [2.5], "extra": ["x"]})
    union_report = dw.audit_union([t1, t2], mode="strict")
    assert union_report.status == "fail"
    assert {f.check for f in union_report.blocking_findings()} == {
        "union_schema_mismatch",
        "union_dtype_drift",
    }

    # Deduplicate non-deterministic tie audit
    dedup_df = pd.DataFrame({"k": ["a", "a", "b"], "ts": [1, 1, 2], "val": ["x", "y", "z"]})
    dedup_report = dw.audit_deduplicate(dedup_df, subset=["k"], order_by=["ts"])
    assert dedup_report.status == "warn"
    assert any(f.check == "dedup_nondeterministic_ties" for f in dedup_report.blocking_findings())


def test_audit_transform_detects_regressions() -> None:
    before = pd.DataFrame(
        {
            "order_id": [1, 2, 3, 4],
            "amount": [10.0, 20.0, 30.0, 40.0],
            "note": ["a", "b", "c", "d"],
        }
    )
    after = pd.DataFrame(
        {
            "order_id": [1, 1, 2, 3, 4],
            "amount": [10.0, 10.0, 500.0, None, 40.0],
        }
    )
    report = dw.audit_transform(before, after, keys=["order_id"], allow_dropped_columns=False)
    checks = {f.check: f.status for f in report.findings}
    assert checks["transform_row_expansion"] == "warn"
    assert checks["transform_key_uniqueness"] == "fail"
    assert checks["transform_dropped_columns"] == "warn"
    assert checks["transform_new_nulls:amount"] == "warn"
    assert checks["transform_std_shift:amount"] == "warn"
    assert report.suggested_fixes


def test_temporal_profile_table() -> None:
    tbl = pa.table(
        {
            "order_date": pa.array(
                [date(2026, 1, 1), date(2026, 2, 1), date(2026, 4, 1), None],
                type=pa.date32(),
            ),
            "order_ts": pd.to_datetime(pd.Series(["2026-01-01", "2026-02-01", "2026-04-01", None])),
            "amount": [10.0, 20.0, 30.0, 40.0],
        }
    )
    profiles = {p["name"]: p for p in dw.profile_table(tbl, max_bins=3, top_k=3)}
    dp = profiles["order_date"]
    assert dp["kind"] == "temporal"
    assert dp["dtype"] == "date"
    assert dp["min_display"] == "2026-01-01"
    assert dp["max_display"] == "2026-04-01"
    assert dp["null_count"] == 1
    assert sum(b["count"] for b in dp["histogram"]) == 3

    tp = profiles["order_ts"]
    assert tp["kind"] == "temporal"
    assert tp["dtype"] == "timestamp"
    assert tp["min_display"] == "2026-01-01 00:00:00"
    assert tp["max_display"] == "2026-04-01 00:00:00"
    assert tp["null_count"] == 1


def test_cli_audit_signoff_and_exit_codes(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    orders, users = _orders_users()
    orders_pq = tmp_path / "orders.parquet"
    users_pq = tmp_path / "users.parquet"
    pq.write_table(pa.Table.from_pandas(orders, preserve_index=False), orders_pq)
    pq.write_table(pa.Table.from_pandas(users, preserve_index=False), users_pq)

    warn_spec = tmp_path / "warn.yaml"
    warn_spec.write_text(
        """name: warn_pipe
version: 1
nodes:
  - id: orders
    op: source
  - id: users
    op: source
  - id: joined
    op: join
    left: orders
    right: users
    left_on: [user_id]
    right_on: [user_id]
    how: left
    suffixes: [_l, _r]
output: joined
""",
        encoding="utf-8",
    )

    # Warn -> exit code 2, JSON output includes suggested_fixes
    rc_warn = cli_main(
        [
            "audit",
            str(warn_spec),
            "--source",
            f"orders={orders_pq}",
            "--source",
            f"users={users_pq}",
            "--format",
            "json",
        ]
    )
    assert rc_warn == 2
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "warn"
    assert payload["suggested_fixes"]

    # Markdown format check
    rc_md = cli_main(
        [
            "audit",
            str(warn_spec),
            "--source",
            f"orders={orders_pq}",
            "--source",
            f"users={users_pq}",
            "--format",
            "markdown",
        ]
    )
    assert rc_md == 2
    assert "# dagwrangler Audit:" in capsys.readouterr().out

    # Sign off -> exit code 0, then audit -> exit code 0
    rc_sign = cli_main(
        [
            "signoff",
            str(warn_spec),
            "--source",
            f"orders={orders_pq}",
            "--source",
            f"users={users_pq}",
            "--node",
            "joined",
            "--check",
            "orphan_keys_left",
            "--max-allowed",
            "0.25",
            "--reason",
            "Guest checkout order",
        ]
    )
    assert rc_sign == 0
    assert load_spec(warn_spec).node_map()["joined"].audit_signoffs

    rc_ok = cli_main(
        [
            "audit",
            str(warn_spec),
            "--source",
            f"orders={orders_pq}",
            "--source",
            f"users={users_pq}",
        ]
    )
    assert rc_ok == 0

    # Fail spec -> exit code 3
    fail_spec = tmp_path / "fail.yaml"
    fail_spec.write_text(
        """name: fail_pipe
version: 1
nodes:
  - id: orders
    op: source
  - id: users
    op: source
  - id: bad_union
    op: union
    tables: [orders, users]
    mode: strict
output: bad_union
""",
        encoding="utf-8",
    )
    rc_fail = cli_main(
        [
            "audit",
            str(fail_spec),
            "--source",
            f"orders={orders_pq}",
            "--source",
            f"users={users_pq}",
        ]
    )
    assert rc_fail == 3


def test_mcp_server_protocol_and_all_tools(tmp_path: Path) -> None:
    orders, users = _orders_users()
    orders_pq = tmp_path / "orders.parquet"
    users_pq = tmp_path / "users.parquet"
    pq.write_table(pa.Table.from_pandas(orders, preserve_index=False), orders_pq)
    pq.write_table(pa.Table.from_pandas(users, preserve_index=False), users_pq)

    spec_path = tmp_path / "mcp_pipe.yaml"
    spec_yaml = """name: mcp_pipe
version: 1
nodes:
  - id: orders
    op: source
  - id: users
    op: source
  - id: joined
    op: join
    left: orders
    right: users
    left_on: [user_id]
    right_on: [user_id]
    how: left
    suffixes: [_l, _r]
output: joined
"""
    spec_path.write_text(spec_yaml, encoding="utf-8")

    init_resp = handle_mcp_request({"jsonrpc": "2.0", "id": 1, "method": "initialize"})
    assert init_resp is not None
    assert init_resp["result"]["serverInfo"]["name"] == "dagwrangler"

    assert handle_mcp_request({"jsonrpc": "2.0", "method": "notifications/initialized"}) is None

    list_resp = handle_mcp_request({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
    assert list_resp is not None
    tool_names = {t["name"] for t in list_resp["result"]["tools"]}
    assert tool_names == {
        "profile_tables",
        "validate_spec",
        "audit_pipeline",
        "record_signoff",
        "compile_pipeline",
    }

    # 1. profile_tables
    prof_resp = handle_mcp_request(
        {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "profile_tables",
                "arguments": {"sources": {"orders": str(orders_pq)}},
            },
        }
    )
    assert prof_resp is not None and not prof_resp["result"]["isError"]
    prof_data = json.loads(prof_resp["result"]["content"][0]["text"])
    assert len(prof_data["orders"]) == 4

    # 2. validate_spec
    val_resp = handle_mcp_request(
        {
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "validate_spec",
                "arguments": {
                    "spec_yaml": spec_yaml,
                    "expression": "amount * 1.1",
                    "available_columns": ["amount"],
                },
            },
        }
    )
    assert val_resp is not None and not val_resp["result"]["isError"]
    val_data = json.loads(val_resp["result"]["content"][0]["text"])
    assert val_data["valid"] is True
    assert val_data["expression_validation"]["valid"] is True

    # 3. audit_pipeline
    aud_resp = handle_mcp_request(
        {
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "name": "audit_pipeline",
                "arguments": {
                    "spec_path": str(spec_path),
                    "sources": {"orders": str(orders_pq), "users": str(users_pq)},
                },
            },
        }
    )
    assert aud_resp is not None and not aud_resp["result"]["isError"]
    aud_data = json.loads(aud_resp["result"]["content"][0]["text"])
    assert aud_data["status"] == "warn"
    assert aud_data["suggested_fixes"]

    # compile_pipeline blocked before signoff
    blocked_resp = handle_mcp_request(
        {
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {
                "name": "compile_pipeline",
                "arguments": {
                    "spec_path": str(spec_path),
                    "sources": {"orders": str(orders_pq), "users": str(users_pq)},
                    "target": "polars",
                },
            },
        }
    )
    assert blocked_resp is not None and blocked_resp["result"]["isError"] is True

    # 4. record_signoff
    sign_resp = handle_mcp_request(
        {
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": {
                "name": "record_signoff",
                "arguments": {
                    "spec_path": str(spec_path),
                    "sources": {"orders": str(orders_pq), "users": str(users_pq)},
                    "node_id": "joined",
                    "check": "orphan_keys_left",
                    "max_allowed": 0.25,
                    "reason": "Expected guest order",
                },
            },
        }
    )
    assert sign_resp is not None and not sign_resp["result"]["isError"]
    sign_data = json.loads(sign_resp["result"]["content"][0]["text"])
    assert sign_data["audit"]["is_verified"] is True

    # 5. compile_pipeline succeeds after signoff
    out_py = tmp_path / "mcp_out.py"
    comp_resp = handle_mcp_request(
        {
            "jsonrpc": "2.0",
            "id": 8,
            "method": "tools/call",
            "params": {
                "name": "compile_pipeline",
                "arguments": {
                    "spec_path": str(spec_path),
                    "sources": {"orders": str(orders_pq), "users": str(users_pq)},
                    "target": "polars",
                    "output_path": str(out_py),
                },
            },
        }
    )
    assert comp_resp is not None and not comp_resp["result"]["isError"]
    assert out_py.is_file()
    comp_data = json.loads(comp_resp["result"]["content"][0]["text"])
    assert comp_data["target"] == "polars"
