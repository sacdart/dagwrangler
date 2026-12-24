import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { App } from "./App";

describe("App shell", () => {
  it("renders header, audit gate badges, and placeholder DAG nodes", () => {
    render(<App />);

    expect(screen.getByText("dagwrangler")).toBeInTheDocument();
    expect(screen.getByText("Pass")).toBeInTheDocument();
    expect(screen.getByText("Warn")).toBeInTheDocument();
    expect(screen.getByText("Fail")).toBeInTheDocument();
    expect(screen.getByText("source: orders")).toBeInTheDocument();
    expect(screen.getByText("join: orders × users")).toBeInTheDocument();
  });
});
