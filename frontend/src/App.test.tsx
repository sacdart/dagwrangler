import { fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { App } from "./App";
import { MockTransport } from "./transport";

describe("Data Wrangler 3-column workbench", () => {
  it("renders toolbar, operations, cleaning steps, data grid, code drawer, and audit inspector", async () => {
    const transport = new MockTransport(true);
    render(<App transport={transport} />);

    expect(await screen.findByTestId("dw-toolbar")).toBeInTheDocument();
    expect(screen.getByText("dagwrangler")).toBeInTheDocument();
    expect(screen.getByText(/Sampled · Run Full Audit/)).toBeInTheDocument();
    expect(screen.getByTestId("dw-sampling-summary")).toHaveTextContent(/semi_join/);
    expect(screen.getByText("OPERATIONS")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Union" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Deduplicate" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Sort" })).toBeInTheDocument();
    expect(screen.getByText("CLEANING STEPS")).toBeInTheDocument();
    expect(screen.getByTestId("dw-data-grid")).toBeInTheDocument();
    expect(screen.getByTestId("dw-code-drawer")).toBeInTheDocument();
    const inspector = screen.getByTestId("dw-right-inspector");
    expect(inspector).toBeInTheDocument();
    expect(within(inspector).getByText("orphan_keys_left")).toBeInTheDocument();
    expect(within(inspector).getByText("guest_9012")).toBeInTheDocument();
  });

  it("switches between Data Grid and DAG Diagram tabs", async () => {
    render(<App transport={new MockTransport()} />);
    await screen.findByTestId("dw-data-grid");

    fireEvent.click(screen.getByRole("button", { name: /DAG Diagram/i }));
    expect(await screen.findByTestId("dw-dag-diagram")).toBeInTheDocument();
    expect(await screen.findByTestId("dag-node-join_orders_users")).toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: /Data Grid/i }));
    expect(await screen.findByTestId("dw-data-grid")).toBeInTheDocument();
  });

  it("filters operations, validates a Derive expression, previews, and applies a step", async () => {
    render(<App transport={new MockTransport()} />);
    await screen.findByTestId("dw-left-sidebar");

    const search = screen.getByLabelText("Search operations");
    fireEvent.change(search, { target: { value: "derive" } });
    fireEvent.click(screen.getByRole("button", { name: "Derive" }));

    expect(await screen.findByTestId("dw-op-form")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Validate in Rust AST" }));
    expect(await screen.findByText(/Valid Rust AST/)).toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "Preview" }));
    expect(await screen.findByTestId("dw-preview-bar")).toBeInTheDocument();
    expect(screen.getByText("NEW")).toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "Apply" }));
    await waitFor(() => {
      expect(screen.queryByTestId("dw-preview-bar")).not.toBeInTheDocument();
    });
    expect(screen.getByText(/Applied derive step/)).toBeInTheDocument();
  });

  it("opens column Summary when clicking a column header and records YAML sign-off", async () => {
    render(<App transport={new MockTransport()} />);
    await screen.findByTestId("dw-data-grid");

    // Click column header to switch inspector to Summary tab
    fireEvent.click(screen.getByRole("button", { name: /amount/i }));
    expect(await screen.findByTestId("dw-summary-pane")).toBeInTheDocument();
    expect(screen.getByText("Mean")).toBeInTheDocument();

    // Switch back to Audit and submit sign-off
    fireEvent.click(screen.getByRole("tab", { name: /Audit/i }));
    const reason = await screen.findByPlaceholderText(/Document why this risk is acceptable/i);
    fireEvent.change(reason, { target: { value: "Guest checkout orders are expected" } });
    fireEvent.click(screen.getByRole("button", { name: /Sign Off & Approve Step/i }));

    const inspector = screen.getByTestId("dw-right-inspector");
    expect(await within(inspector).findByText("Signed Off")).toBeInTheDocument();
    expect(screen.getByText("Verified")).toBeInTheDocument();
  });

  it("switches Code Preview targets, execution backend, and cycles theme mode", async () => {
    render(<App transport={new MockTransport()} />);
    await screen.findByTestId("dw-code-drawer");

    fireEvent.change(screen.getByLabelText("Execution backend"), { target: { value: "duckdb" } });
    expect(await screen.findByText(/DuckDB ·/)).toBeInTheDocument();

    fireEvent.click(screen.getByRole("tab", { name: "polars" }));
    expect(await screen.findByText(/import polars as pl/)).toBeInTheDocument();

    fireEvent.click(screen.getByRole("tab", { name: "duckdb-sql" }));
    expect(await screen.findByText(/WITH join_orders_users AS/)).toBeInTheDocument();

    fireEvent.click(screen.getByRole("tab", { name: "duckdb-py" }));
    expect(await screen.findByText(/import duckdb/)).toBeInTheDocument();

    const root = screen.getByTestId("dagwrangler-root");
    expect(root).toHaveAttribute("data-theme", "auto");
    fireEvent.click(screen.getByTestId("theme-toggle"));
    expect(root).toHaveAttribute("data-theme", "light");
    fireEvent.click(screen.getByTestId("theme-toggle"));
    expect(root).toHaveAttribute("data-theme", "dark");
  });
});
