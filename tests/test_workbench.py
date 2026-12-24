"""End-to-end tests for Phase 2B: Rust profiling, WorkbenchSession, widget RPC, server, and CLI."""

from __future__ import annotations

import json
import urllib.request
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import dagwrangler as dw
from dagwrangler.cli import main as cli_main
from dagwrangler.compiler import UnverifiedPipelineError, verify_sync
from dagwrangler.spec import load_spec


def _sample_tables() -> tuple[pd.DataFrame, pd.DataFrame]:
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


def test_profile_table_across_arrow_engines() -> None:
    data = {
        "amount": [10.0, 20.0, 30.0, None],
        "region": ["US", "US", "EU", None],
        "flag": [True, False, True, True],
    }
    inputs = [
        pd.DataFrame(data),
        pl.DataFrame(data),
        pa.table(data),
        duckdb.sql(
            "SELECT * FROM (VALUES "
            "(10.0, 'US', true), (20.0, 'US', false), (30.0, 'EU', true), (NULL, NULL, true)"
            ") AS t(amount, region, flag)"
        ),
    ]
    for tbl in inputs:
        profiles = dw.profile_table(tbl, max_bins=3, top_k=2)
        by_name = {p["name"]: p for p in profiles}
        amount = by_name["amount"]
        assert amount["kind"] == "numeric"
        assert amount["total_rows"] == 4
        assert amount["null_count"] == 1
        assert amount["distinct_count"] == 3
        assert amount["min"] == pytest.approx(10.0)
        assert amount["max"] == pytest.approx(30.0)
        assert amount["mean"] == pytest.approx(20.0)
        assert amount["median"] == pytest.approx(20.0)
        assert sum(b["count"] for b in amount["histogram"]) == 3

        region = by_name["region"]
        assert region["kind"] == "string"
        assert region["null_count"] == 1
        assert region["top_values"][0]["value"] == "US"
        assert region["top_values"][0]["count"] == 2

        flag = by_name["flag"]
        assert flag["kind"] == "bool"
        assert flag["top_values"][0]["value"] == "true"
        assert flag["top_values"][0]["count"] == 3


def test_workbench_session_full_lifecycle(tmp_path: Path) -> None:
    orders, users = _sample_tables()
    spec_path = tmp_path / "orders_workbench.yaml"

    session = dw.WorkbenchSession(
        {"orders": orders, "users": users},
        spec=spec_path,
        sample_threshold=3,
        sample_size=3,
    )

    state = session.snapshot()
    assert state["sampled"] is True
    assert state["is_verified"] is False
    assert [n["id"] for n in state["nodes"]] == ["orders", "users"]
    assert state["grid"]["total_rows"] == 3

    # Pagination & target switch
    res = session.handle_action({"type": "set_page", "page": 0, "page_size": 10})
    assert res["ok"] is True
    res = session.handle_action({"type": "set_target", "target": "polars"})
    assert res["ok"] is True
    assert res["state"]["code_preview"]["target"] == "polars"

    # Controlled expression validation via Rust AST
    ok_expr = session.handle_action(
        {"type": "validate_expression", "expression": "amount * 2", "node_id": "orders"}
    )
    assert ok_expr["ok"] is True
    assert ok_expr["validation"]["valid"] is True
    bad_expr = session.handle_action(
        {"type": "validate_expression", "expression": "eval('1+1')", "node_id": "orders"}
    )
    assert bad_expr["ok"] is True
    assert bad_expr["validation"]["valid"] is False

    # Preview step does not mutate committed spec
    prev = session.handle_action(
        {
            "type": "preview_step",
            "node": {
                "id": "derive_gross",
                "op": "derive",
                "input": "orders",
                "output_column": "gross",
                "expression": "amount * 1.1",
            },
        }
    )
    assert prev["ok"] is True
    assert prev["state"]["preview"]["added_columns"] == ["gross"]
    assert "derive_gross" not in session.spec.node_map()

    disc = session.handle_action({"type": "discard_preview"})
    assert disc["ok"] is True
    assert disc["state"]["preview"] is None

    # Apply join step producing orphan_keys_left warning on full data (1/5 = 0.2)
    join_res = session.handle_action(
        {
            "type": "apply_step",
            "node": {
                "id": "join_orders_users",
                "op": "join",
                "left": "orders",
                "right": "users",
                "left_on": ["user_id"],
                "right_on": ["user_id"],
                "how": "left",
            },
        }
    )
    assert join_res["ok"] is True
    assert "join_orders_users" in session.spec.node_map()

    # Export blocked while sampled & unaddressed warning exists
    blocked = session.handle_action({"type": "export_code", "target": "pandas"})
    assert blocked["ok"] is False

    # Add downstream derive step and verify delete guard without cascade
    apply_d = session.handle_action(
        {
            "type": "apply_step",
            "node": {
                "id": "derive_net",
                "op": "derive",
                "input": "join_orders_users",
                "output_column": "net",
                "expression": "amount * 0.9",
            },
        }
    )
    assert apply_d["ok"] is True
    deny_del = session.handle_action({"type": "delete_step", "node_id": "join_orders_users"})
    assert deny_del["ok"] is False
    assert "referenced by downstream nodes" in deny_del["error"]

    # Record sign-off automatically runs full audit (sampled -> False)
    sign_res = session.handle_action(
        {
            "type": "record_signoff",
            "node_id": "join_orders_users",
            "check": "orphan_keys_left",
            "max_allowed": 0.25,
            "reason": "Expected guest checkout row",
        }
    )
    assert sign_res["ok"] is True
    assert sign_res["state"]["sampled"] is False
    assert sign_res["state"]["is_verified"] is True

    # Save spec & export verified code
    save_res = session.handle_action({"type": "save_spec"})
    assert save_res["ok"] is True
    assert spec_path.is_file()

    out_py = tmp_path / "pipeline_out.py"
    export_res = session.handle_action(
        {"type": "export_code", "target": "pandas", "path": str(out_py)}
    )
    assert export_res["ok"] is True
    assert out_py.is_file()
    assert verify_sync(load_spec(spec_path), out_py.read_text(encoding="utf-8"))

    # Drift invalidation when orphan rate rises past max_allowed (0.25 -> 0.60)
    drifted_orders = orders.copy()
    drifted_orders["user_id"] = ["guest_1", "guest_2", "guest_3", "u1", "u2"]
    drifted_session = dw.WorkbenchSession(
        {"orders": drifted_orders, "users": users},
        spec=spec_path,
    )
    drifted_report = drifted_session.run_full_audit()
    join_findings = {f.check: f for f in drifted_report.node_map()["join_orders_users"].findings}
    assert join_findings["orphan_keys_left"].signoff_invalidated is True
    assert join_findings["orphan_keys_left"].status == "warn"
    with pytest.raises(UnverifiedPipelineError):
        drifted_session.export_code("pandas")


def test_widget_rpc_and_programmatic_methods(tmp_path: Path) -> None:
    orders, users = _sample_tables()
    widget = dw.open({"orders": orders, "users": users}, pipeline_name="widget_demo")
    assert isinstance(widget, dw.DAGWranglerWidget)
    assert widget.workbench_state != "{}"
    assert widget.pipeline_spec != "{}"

    sent: list[dict[str, Any]] = []
    widget.send = lambda content, buffers=None: sent.append(content)

    widget._on_custom_msg(
        widget,
        {
            "request_id": "req-1",
            "action": {
                "type": "apply_step",
                "node": {
                    "id": "filtered",
                    "op": "filter",
                    "input": "orders",
                    "conditions": [{"column": "amount", "op": ">=", "value": 20.0}],
                },
            },
        },
        [],
    )
    assert len(sent) == 1
    assert sent[0]["request_id"] == "req-1"
    assert sent[0]["payload"]["ok"] is True

    df_out = widget.result("pandas")
    assert len(df_out) == 4
    pl_out = widget.result("polars")
    assert pl_out.height == 4
    pa_out = widget.result("arrow")
    assert pa_out.num_rows == 4

    spec_file = widget.save_spec(tmp_path / "widget_demo.yaml")
    assert spec_file.is_file()
    code = widget.export_py(tmp_path / "widget_demo.py")
    assert verify_sync(widget.spec, code)


def test_standalone_browser_server_routes() -> None:
    orders, users = _sample_tables()
    with dw.open(
        {"orders": orders, "users": users},
        mode="browser",
        port=0,
        open_browser=False,
    ) as wb:
        assert isinstance(wb, dw.BrowserWorkbench)
        assert wb.url.startswith("http://127.0.0.1:")

        with urllib.request.urlopen(f"{wb.url}/") as resp:
            html = resp.read().decode("utf-8")
            assert "mountStandalone" in html

        with urllib.request.urlopen(f"{wb.url}/static/widget.js") as resp:
            assert resp.status == 200
            assert len(resp.read()) > 0

        with urllib.request.urlopen(f"{wb.url}/static/widget.css") as resp:
            assert resp.status == 200
            assert len(resp.read()) > 0

        with urllib.request.urlopen(f"{wb.url}/api/state") as resp:
            data = json.loads(resp.read().decode("utf-8"))
            assert data["ok"] is True
            assert data["state"]["selected_node_id"] == "orders"

        req = urllib.request.Request(
            f"{wb.url}/api/action",
            data=json.dumps({"type": "set_target", "target": "duckdb-sql"}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req) as resp:
            action_data = json.loads(resp.read().decode("utf-8"))
            assert action_data["ok"] is True
            assert action_data["state"]["code_preview"]["target"] == "duckdb-sql"

        val_req = urllib.request.Request(
            f"{wb.url}/api/action",
            data=json.dumps(
                {"type": "validate_expression", "expression": "amount + 5", "node_id": "orders"}
            ).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(val_req) as resp:
            val_data = json.loads(resp.read().decode("utf-8"))
            assert val_data["ok"] is True
            assert val_data["validation"]["valid"] is True


def test_cli_compile_and_check_sync(tmp_path: Path) -> None:
    orders, users = _sample_tables()
    orders_pq = tmp_path / "orders.parquet"
    users_pq = tmp_path / "users.parquet"
    pq.write_table(pa.Table.from_pandas(orders, preserve_index=False), orders_pq)
    pq.write_table(pa.Table.from_pandas(users, preserve_index=False), users_pq)

    spec_path = tmp_path / "cli_pipeline.yaml"
    spec_path.write_text(
        """name: cli_pipeline
version: 1
nodes:
  - id: orders
    op: source
  - id: filter_high
    op: filter
    input: orders
    conditions:
      - column: amount
        op: ">="
        value: 20
output: filter_high
""",
        encoding="utf-8",
    )

    out_py = tmp_path / "compiled.py"
    rc = cli_main(
        [
            "compile",
            str(spec_path),
            "--source",
            f"orders={orders_pq}",
            "--target",
            "pandas",
            "--out",
            str(out_py),
        ]
    )
    assert rc == 0
    assert out_py.is_file()

    assert cli_main(["check", str(spec_path), str(out_py)]) == 0

    # Tampering the spec hash header fails `dagwrangler check`
    out_py.write_text(out_py.read_text(encoding="utf-8").replace("sha256: ", "sha256: 000"))
    assert cli_main(["check", str(spec_path), str(out_py)]) == 1
