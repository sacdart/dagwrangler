import type { AnyWidgetModel } from "../types/anywidget";
import type {
  AuditFinding,
  ColumnProfile,
  NodeAuditReport,
  NodeSummary,
  TargetName,
  WorkbenchAction,
  WorkbenchActionResponse,
  WorkbenchState,
  WorkbenchTransport,
} from "../types/workbench";

export class AnyWidgetTransport implements WorkbenchTransport {
  private readonly model: AnyWidgetModel;
  private readonly pending = new Map<
    string,
    (response: WorkbenchActionResponse) => void
  >();
  private readonly listeners = new Set<(state: WorkbenchState) => void>();
  private reqCounter = 0;

  constructor(model: AnyWidgetModel) {
    this.model = model;
    this.model.on("change:workbench_state", () => {
      const next = this.readModelState();
      if (next) {
        this.emit(next);
      }
    });
    this.model.on("msg:custom", (msg: unknown) => {
      if (!msg || typeof msg !== "object") {
        return;
      }
      const record = msg as { request_id?: unknown; payload?: WorkbenchActionResponse };
      if (typeof record.request_id === "string" && record.payload) {
        const resolver = this.pending.get(record.request_id);
        if (resolver) {
          this.pending.delete(record.request_id);
          resolver(record.payload);
        }
        if (record.payload.state) {
          this.emit(record.payload.state);
        }
      }
    });
  }

  private readModelState(): WorkbenchState | null {
    const raw = this.model.get("workbench_state");
    if (typeof raw !== "string" || raw === "{}" || raw.trim() === "") {
      return null;
    }
    try {
      return JSON.parse(raw) as WorkbenchState;
    } catch {
      return null;
    }
  }

  private emit(state: WorkbenchState): void {
    for (const listener of this.listeners) {
      listener(state);
    }
  }

  async getInitialState(): Promise<WorkbenchState> {
    const existing = this.readModelState();
    if (existing) {
      return existing;
    }
    const response = await this.dispatch({ type: "get_state" });
    if (response.state) {
      return response.state;
    }
    throw new Error(response.error ?? "No workbench state available from notebook kernel.");
  }

  dispatch(action: WorkbenchAction): Promise<WorkbenchActionResponse> {
    this.reqCounter += 1;
    const requestId = `dw-${Date.now()}-${this.reqCounter}`;
    return new Promise((resolve) => {
      this.pending.set(requestId, resolve);
      this.model.send({ request_id: requestId, action });
    });
  }

  subscribe(listener: (state: WorkbenchState) => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }
}

export class HttpTransport implements WorkbenchTransport {
  private readonly baseUrl: string;
  private readonly listeners = new Set<(state: WorkbenchState) => void>();

  constructor(baseUrl = "") {
    this.baseUrl = baseUrl.replace(/\/+$/, "");
  }

  private emit(state: WorkbenchState): void {
    for (const listener of this.listeners) {
      listener(state);
    }
  }

  async getInitialState(): Promise<WorkbenchState> {
    const res = await fetch(`${this.baseUrl}/api/state`, { cache: "no-store" });
    const data = (await res.json()) as WorkbenchActionResponse;
    if (!res.ok || !data.state) {
      throw new Error(data.error ?? "Failed to fetch initial workbench state.");
    }
    return data.state;
  }

  async dispatch(action: WorkbenchAction): Promise<WorkbenchActionResponse> {
    const res = await fetch(`${this.baseUrl}/api/action`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(action),
    });
    const data = (await res.json()) as WorkbenchActionResponse;
    if (data.state) {
      this.emit(data.state);
    }
    return data;
  }

  subscribe(listener: (state: WorkbenchState) => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }
}

const DEMO_COLUMNS: Record<string, ColumnProfile[]> = {
  orders: [
    {
      name: "order_id",
      dtype: "int64",
      kind: "numeric",
      total_rows: 124800,
      null_count: 0,
      null_ratio: 0,
      distinct_count: 124800,
      distinct_ratio: 1,
      min: 100001,
      max: 224800,
      mean: 162400.5,
      median: 162400.5,
      std: 36026.7,
      histogram: [
        { start: 100001, end: 112481, count: 12480 },
        { start: 112481, end: 124961, count: 12480 },
        { start: 124961, end: 137441, count: 12480 },
        { start: 137441, end: 149921, count: 12480 },
        { start: 149921, end: 162401, count: 12480 },
        { start: 162401, end: 174881, count: 12480 },
        { start: 174881, end: 187361, count: 12480 },
        { start: 187361, end: 199841, count: 12480 },
        { start: 199841, end: 212321, count: 12480 },
        { start: 212321, end: 224800, count: 12480 },
      ],
      top_values: [],
    },
    {
      name: "user_id",
      dtype: "string",
      kind: "string",
      total_rows: 124800,
      null_count: 0,
      null_ratio: 0,
      distinct_count: 114500,
      distinct_ratio: 0.917,
      min: null,
      max: null,
      mean: null,
      median: null,
      std: null,
      histogram: [],
      top_values: [
        { value: "usr_8192", count: 42, ratio: 0.0003 },
        { value: "usr_4021", count: 31, ratio: 0.0002 },
        { value: "guest_9012", count: 18, ratio: 0.0001 },
      ],
    },
    {
      name: "amount",
      dtype: "float64",
      kind: "numeric",
      total_rows: 124800,
      null_count: 0,
      null_ratio: 0,
      distinct_count: 42100,
      distinct_ratio: 0.337,
      min: 12.0,
      max: 1299.0,
      mean: 168.4,
      median: 149.0,
      std: 122.6,
      histogram: [
        { start: 12, end: 140, count: 29000 },
        { start: 140, end: 268, count: 52000 },
        { start: 268, end: 396, count: 21000 },
        { start: 396, end: 524, count: 11500 },
        { start: 524, end: 652, count: 6200 },
        { start: 652, end: 780, count: 2900 },
        { start: 780, end: 908, count: 1300 },
        { start: 908, end: 1299, count: 900 },
      ],
      top_values: [],
    },
    {
      name: "email",
      dtype: "string",
      kind: "string",
      total_rows: 124800,
      null_count: 0,
      null_ratio: 0,
      distinct_count: 98200,
      distinct_ratio: 0.787,
      min: null,
      max: null,
      mean: null,
      median: null,
      std: null,
      histogram: [],
      top_values: [
        { value: "sarah.j@acme.com", count: 21, ratio: 0.0002 },
        { value: "d.smith@gmail.com", count: 17, ratio: 0.0001 },
        { value: "anonymous@guest.com", count: 15, ratio: 0.0001 },
      ],
    },
  ],
  users: [
    {
      name: "user_id",
      dtype: "string",
      kind: "string",
      total_rows: 48200,
      null_count: 0,
      null_ratio: 0,
      distinct_count: 48200,
      distinct_ratio: 1,
      min: null,
      max: null,
      mean: null,
      median: null,
      std: null,
      histogram: [],
      top_values: [
        { value: "usr_8192", count: 1, ratio: 0.00002 },
        { value: "usr_4021", count: 1, ratio: 0.00002 },
      ],
    },
    {
      name: "tier",
      dtype: "string",
      kind: "string",
      total_rows: 48200,
      null_count: 0,
      null_ratio: 0,
      distinct_count: 3,
      distinct_ratio: 0.00006,
      min: null,
      max: null,
      mean: null,
      median: null,
      std: null,
      histogram: [],
      top_values: [
        { value: "Enterprise", count: 19280, ratio: 0.4 },
        { value: "Pro", count: 16870, ratio: 0.35 },
        { value: "Free", count: 12050, ratio: 0.25 },
      ],
    },
  ],
};

const DEMO_TIER_COL: ColumnProfile = {
  name: "tier",
  dtype: "string",
  kind: "string",
  total_rows: 124800,
  null_count: 10234,
  null_ratio: 0.082,
  distinct_count: 3,
  distinct_ratio: 0.00002,
  min: null,
  max: null,
  mean: null,
  median: null,
  std: null,
  histogram: [],
  top_values: [
    { value: "Enterprise", count: 52000, ratio: 0.417 },
    { value: "Pro", count: 38200, ratio: 0.306 },
    { value: "Free", count: 24366, ratio: 0.195 },
  ],
};

const DEMO_ROWS: Record<string, unknown>[] = [
  { order_id: 100482, user_id: "usr_8192", amount: 149.0, tier: "Enterprise", email: "sarah.j@acme.com" },
  { order_id: 100483, user_id: "usr_4021", amount: 24.5, tier: "Pro", email: "d.smith@gmail.com" },
  { order_id: 100484, user_id: "guest_9012", amount: 89.99, tier: null, email: "anonymous@guest.com" },
  { order_id: 100485, user_id: "usr_1105", amount: 599.0, tier: "Enterprise", email: "tech@stripe.com" },
  { order_id: 100486, user_id: "usr_7293", amount: 12.0, tier: "Free", email: "user7293@outlook.com" },
  { order_id: 100487, user_id: "usr_9041", amount: 149.0, tier: "Pro", email: "m.garcia@verizon.net" },
  { order_id: 100488, user_id: "guest_9013", amount: 35.0, tier: null, email: "guest9013@mail.com" },
];

function mockCode(target: TargetName, activeNodeId: string): string {
  if (target === "polars") {
    return `# dagwrangler-spec-sha256: 9f4d2e8a1b7c
import polars as pl

def step_join_orders_users(orders: pl.DataFrame, users: pl.DataFrame) -> pl.DataFrame:
    # Active step: ${activeNodeId}
    return orders.join(users, on="user_id", how="left")

def run_pipeline(sources: dict[str, pl.DataFrame]) -> pl.DataFrame:
    orders = sources["orders"]
    users = sources["users"]
    return step_join_orders_users(orders, users)
`;
  }
  if (target === "duckdb-sql") {
    return `-- dagwrangler-spec-sha256: 9f4d2e8a1b7c
-- Active step: ${activeNodeId}
WITH join_orders_users AS (
    SELECT l.*, r.tier
    FROM orders AS l
    LEFT JOIN users AS r ON l.user_id = r.user_id
)
SELECT * FROM join_orders_users;
`;
  }
  if (target === "duckdb-py") {
    return `# dagwrangler-spec-sha256: 9f4d2e8a1b7c
import duckdb

def run_pipeline(sources: dict[str, object]):
    con = duckdb.connect()
    # Active step: ${activeNodeId}
    con.register("orders", sources["orders"])
    con.register("users", sources["users"])
    con.execute("CREATE OR REPLACE TEMP TABLE join_orders_users AS SELECT l.*, r.tier FROM orders l LEFT JOIN users r ON l.user_id = r.user_id")
    return con.execute("SELECT * FROM join_orders_users").arrow().read_all()
`;
  }
  return `# dagwrangler-spec-sha256: 9f4d2e8a1b7c
import pandas as pd

def step_join_orders_users(orders: pd.DataFrame, users: pd.DataFrame) -> pd.DataFrame:
    # Active step: ${activeNodeId}
    merged = orders.merge(
        users, on="user_id", how="left", validate="m:1"
    )
    return merged

def run_pipeline(sources: dict[str, pd.DataFrame]) -> pd.DataFrame:
    return step_join_orders_users(sources["orders"], sources["users"])
`;
}

export class MockTransport implements WorkbenchTransport {
  private readonly listeners = new Set<(state: WorkbenchState) => void>();
  private state: WorkbenchState;
  private findingsByNode: Record<string, AuditFinding[]>;

  constructor(initialSampled = false) {
    this.findingsByNode = {
      orders: [],
      users: [],
      join_orders_users: [
        {
          check: "row_expansion_ratio",
          status: "pass",
          message: "Row expansion ratio 1.00x is within threshold",
          observed: 1.0,
          threshold: 1.05,
          samples: [],
          signoff_applied: null,
          signoff_invalidated: false,
        },
        {
          check: "orphan_keys_left",
          status: "warn",
          message: "8.2% of left join keys had no match in users",
          observed: 0.082,
          threshold: 0.0,
          samples: ["guest_9012", "guest_9013", "NULL"],
          signoff_applied: null,
          signoff_invalidated: false,
        },
        {
          check: "column_collisions",
          status: "pass",
          message: "No overlapping non-key column names detected",
          observed: 0,
          threshold: 0,
          samples: [],
          signoff_applied: null,
          signoff_invalidated: false,
        },
      ],
      clean_regex: [
        {
          check: "regex_non_match_ratio",
          status: "pass",
          message: "All email domains extracted cleanly",
          observed: 0.01,
          threshold: 0.05,
          samples: [],
          signoff_applied: null,
          signoff_invalidated: false,
        },
      ],
      pivot_revenue: [
        {
          check: "duplicate_cell_ratio",
          status: "pass",
          message: "No duplicate cells in pivot aggregation",
          observed: 0.0,
          threshold: 0.0,
          samples: [],
          signoff_applied: null,
          signoff_invalidated: false,
        },
      ],
    };

    const nodes: NodeSummary[] = [
      { id: "orders", op: "source", inputs: [], rows: 124800, cols: 4, status: "pass", warn_count: 0, fail_count: 0, metrics: { rows: 124800, columns: 4 }, spec: { id: "orders", op: "source" } },
      { id: "users", op: "source", inputs: [], rows: 48200, cols: 2, status: "pass", warn_count: 0, fail_count: 0, metrics: { rows: 48200, columns: 2 }, spec: { id: "users", op: "source" } },
      { id: "join_orders_users", op: "join", inputs: ["orders", "users"], rows: 124800, cols: 5, status: "warn", warn_count: 1, fail_count: 0, metrics: { row_expansion_ratio: 1.0, orphan_left_count: 10234, orphan_left_ratio: 0.082 }, spec: { id: "join_orders_users", op: "join", left: "orders", right: "users", left_on: ["user_id"], right_on: ["user_id"], how: "left" } },
      { id: "clean_regex", op: "regex", inputs: ["join_orders_users"], rows: 124800, cols: 5, status: "pass", warn_count: 0, fail_count: 0, metrics: { non_match_ratio: 0.01 }, spec: { id: "clean_regex", op: "regex", input: "join_orders_users", column: "email", mode: "extract", pattern: "@(.+)$" } },
      { id: "pivot_revenue", op: "pivot", inputs: ["clean_regex"], rows: 3, cols: 4, status: "pass", warn_count: 0, fail_count: 0, metrics: { duplicate_cell_ratio: 0.0 }, spec: { id: "pivot_revenue", op: "pivot", input: "clean_regex", index: ["tier"], columns: "region", values: "amount", aggfunc: "sum" } },
    ];

    this.state = {
      pipeline_name: "orders_enrichment",
      spec_path: "examples/orders_enrichment.yaml",
      spec_hash: "9f4d2e8a1b7c00001111222233334444",
      spec: { name: "orders_enrichment", version: 1, nodes: nodes.map((n) => n.spec), output: "pivot_revenue" },
      spec_yaml: "name: orders_enrichment\nversion: 1\noutput: pivot_revenue\n",
      selected_node_id: "join_orders_users",
      active_target: "pandas",
      backend: "rust",
      requested_backend: "auto",
      sampled: initialSampled,
      sampling_summary: initialSampled
        ? {
            orders: {
              source_id: "orders",
              strategy: "head",
              raw_rows: 124800,
              sampled_rows: 100000,
              aligned_with: null,
              matched_rows: null,
              unmatched_retained: null,
            },
            users: {
              source_id: "users",
              strategy: "semi_join",
              raw_rows: 48200,
              sampled_rows: 44200,
              aligned_with: "orders",
              matched_rows: 44000,
              unmatched_retained: 200,
            },
          }
        : {
            orders: {
              source_id: "orders",
              strategy: "full",
              raw_rows: 124800,
              sampled_rows: 124800,
              aligned_with: null,
              matched_rows: null,
              unmatched_retained: null,
            },
            users: {
              source_id: "users",
              strategy: "full",
              raw_rows: 48200,
              sampled_rows: 48200,
              aligned_with: null,
              matched_rows: null,
              unmatched_retained: null,
            },
          },
      is_verified: false,
      elapsed_ms: 14.2,
      summary_counts: { pass: 4, warn: 1, fail: 0, signed_off: 0 },
      nodes,
      edges: [
        { id: "e-orders-join", source: "orders", target: "join_orders_users" },
        { id: "e-users-join", source: "users", target: "join_orders_users" },
        { id: "e-join-regex", source: "join_orders_users", target: "clean_regex" },
        { id: "e-regex-pivot", source: "clean_regex", target: "pivot_revenue" },
      ],
      grid: this.buildGrid("join_orders_users", 0, 50),
      selected_audit: this.buildAuditReport("join_orders_users"),
      code_preview: {
        target: "pandas",
        code: mockCode("pandas", "join_orders_users"),
        file_extension: ".py",
        is_verified: false,
        active_node_id: "join_orders_users",
      },
      preview: null,
      error: null,
      notice: null,
    };
  }

  private buildGrid(nodeId: string, page: number, pageSize: number) {
    if (nodeId === "users") {
      return {
        node_id: nodeId,
        total_rows: 48200,
        total_cols: 2,
        page,
        page_size: pageSize,
        columns: DEMO_COLUMNS.users,
        rows: [
          { user_id: "usr_8192", tier: "Enterprise" },
          { user_id: "usr_4021", tier: "Pro" },
          { user_id: "usr_1105", tier: "Enterprise" },
        ],
      };
    }
    const baseCols = [...DEMO_COLUMNS.orders];
    if (nodeId !== "orders") {
      baseCols.splice(3, 0, DEMO_TIER_COL);
    }
    return {
      node_id: nodeId,
      total_rows: DEMO_ROWS.length,
      total_cols: baseCols.length,
      page,
      page_size: pageSize,
      columns: baseCols,
      rows: DEMO_ROWS,
    };
  }

  private buildAuditReport(nodeId: string): NodeAuditReport {
    const findings = this.findingsByNode[nodeId] ?? [];
    const node = this.state?.nodes.find((n) => n.id === nodeId);
    const statuses = new Set(findings.map((f) => f.status));
    const status = statuses.has("fail")
      ? "fail"
      : statuses.has("warn")
        ? "warn"
        : statuses.has("signed_off")
          ? "signed_off"
          : "pass";
    return {
      node_id: nodeId,
      op: node?.op ?? "source",
      status,
      findings,
      metrics: node?.metrics ?? {},
      output_columns: (nodeId === "orders" ? DEMO_COLUMNS.orders : [...DEMO_COLUMNS.orders, DEMO_TIER_COL]).map((c) => c.name),
    };
  }

  private recomputeCounts(): void {
    const counts = { pass: 0, warn: 0, fail: 0, signed_off: 0 };
    for (const node of this.state.nodes) {
      const report = this.buildAuditReport(node.id);
      node.status = report.status;
      node.warn_count = report.findings.filter((f) => f.status === "warn").length;
      node.fail_count = report.findings.filter((f) => f.status === "fail").length;
      counts[report.status] += 1;
    }
    this.state.summary_counts = counts;
    this.state.is_verified =
      !this.state.sampled && counts.warn === 0 && counts.fail === 0 && !this.state.preview;
    this.state.code_preview.is_verified = this.state.is_verified;
  }

  private emit(): void {
    const snapshot = structuredClone(this.state);
    for (const listener of this.listeners) {
      listener(snapshot);
    }
  }

  async getInitialState(): Promise<WorkbenchState> {
    return structuredClone(this.state);
  }

  subscribe(listener: (state: WorkbenchState) => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  async dispatch(action: WorkbenchAction): Promise<WorkbenchActionResponse> {
    this.state.error = null;
    this.state.notice = null;

    if (action.type === "get_state") {
      return { ok: true, state: structuredClone(this.state) };
    }

    if (action.type === "select_node") {
      this.state.selected_node_id = action.node_id;
      this.state.preview = null;
      this.state.grid = this.buildGrid(action.node_id, action.page ?? 0, action.page_size ?? 50);
      this.state.selected_audit = this.buildAuditReport(action.node_id);
      this.state.code_preview = {
        ...this.state.code_preview,
        active_node_id: action.node_id,
        code: mockCode(this.state.active_target, action.node_id),
      };
      this.emit();
      return { ok: true, state: structuredClone(this.state) };
    }

    if (action.type === "set_page") {
      this.state.grid = this.buildGrid(
        this.state.selected_node_id,
        action.page,
        action.page_size ?? this.state.grid.page_size,
      );
      this.emit();
      return { ok: true, state: structuredClone(this.state) };
    }

    if (action.type === "set_target") {
      this.state.active_target = action.target;
      this.state.code_preview = {
        ...this.state.code_preview,
        target: action.target,
        file_extension: action.target === "duckdb-sql" ? ".sql" : ".py",
        code: mockCode(action.target, this.state.selected_node_id),
      };
      this.emit();
      return { ok: true, state: structuredClone(this.state) };
    }

    if (action.type === "set_backend") {
      this.state.requested_backend = action.backend;
      this.state.backend = action.backend === "duckdb" ? "duckdb" : "rust";
      this.state.notice = `Switched execution backend to ${this.state.backend}`;
      this.emit();
      return { ok: true, state: structuredClone(this.state) };
    }

    if (action.type === "validate_expression") {
      const expr = action.expression.trim();
      const valid = expr.length > 0 && !expr.includes("eval(") && !expr.includes("unknown_col");
      return {
        ok: true,
        validation: {
          valid,
          referenced_columns: expr.includes("amount") ? ["amount"] : [],
          ast_json: valid ? `{"expr":"${expr.replaceAll('"', '\\"')}"}` : "",
          error: valid ? null : "Expression validation error: unknown column or unsupported call",
          elapsed_ms: 0.4,
        },
      };
    }

    if (action.type === "preview_step") {
      const nodeId = String(action.node.id ?? "preview_step");
      const op = String(action.node.op ?? "derive");
      const addedCol =
        typeof action.node.output_column === "string" ? action.node.output_column : "preview_col";
      this.state.preview = {
        node_id: nodeId,
        op,
        added_columns: [addedCol],
        modified_columns: [],
        dropped_columns: [],
        row_delta: 0,
      };
      this.state.notice = `Previewing ${op} step '${nodeId}'`;
      this.state.grid = {
        ...this.state.grid,
        columns: [
          ...this.state.grid.columns.filter((c) => c.name !== addedCol),
          {
            name: addedCol,
            dtype: "float64",
            kind: "numeric",
            total_rows: DEMO_ROWS.length,
            null_count: 0,
            null_ratio: 0,
            distinct_count: DEMO_ROWS.length,
            distinct_ratio: 1,
            min: 1,
            max: 100,
            mean: 42,
            median: 40,
            std: 20,
            histogram: [{ start: 1, end: 100, count: DEMO_ROWS.length }],
            top_values: [],
          },
        ],
        rows: this.state.grid.rows.map((r) => ({ ...r, [addedCol]: Number(r.amount ?? 0) * 1.1 })),
      };
      this.recomputeCounts();
      this.emit();
      return { ok: true, state: structuredClone(this.state) };
    }

    if (action.type === "discard_preview") {
      this.state.preview = null;
      this.state.grid = this.buildGrid(this.state.selected_node_id, 0, this.state.grid.page_size);
      this.recomputeCounts();
      this.emit();
      return { ok: true, state: structuredClone(this.state) };
    }

    if (action.type === "apply_step") {
      const nodeId = String(action.node.id ?? `step_${this.state.nodes.length + 1}`);
      const op = String(action.node.op ?? "derive");
      const upstream =
        typeof action.node.input === "string"
          ? action.node.input
          : this.state.selected_node_id;
      if (!this.state.nodes.some((n) => n.id === nodeId)) {
        this.state.nodes.push({
          id: nodeId,
          op,
          inputs: [upstream],
          rows: this.state.grid.total_rows,
          cols: this.state.grid.total_cols + (op === "derive" ? 1 : 0),
          status: "pass",
          warn_count: 0,
          fail_count: 0,
          metrics: { rows: this.state.grid.total_rows },
          spec: action.node,
        });
        this.state.edges.push({
          id: `e-${upstream}-${nodeId}`,
          source: upstream,
          target: nodeId,
        });
        this.findingsByNode[nodeId] = [];
      }
      this.state.preview = null;
      this.state.selected_node_id = nodeId;
      this.state.selected_audit = this.buildAuditReport(nodeId);
      this.state.notice = `Applied ${op} step '${nodeId}'`;
      this.recomputeCounts();
      this.emit();
      return { ok: true, state: structuredClone(this.state) };
    }

    if (action.type === "delete_step") {
      const idx = this.state.nodes.findIndex((n) => n.id === action.node_id);
      if (idx >= 0) {
        this.state.nodes.splice(idx, 1);
        this.state.edges = this.state.edges.filter(
          (e) => e.source !== action.node_id && e.target !== action.node_id,
        );
        this.state.selected_node_id = this.state.nodes[this.state.nodes.length - 1]?.id ?? "orders";
        this.state.grid = this.buildGrid(this.state.selected_node_id, 0, this.state.grid.page_size);
        this.state.selected_audit = this.buildAuditReport(this.state.selected_node_id);
        this.state.notice = `Deleted step '${action.node_id}'`;
        this.recomputeCounts();
        this.emit();
      }
      return { ok: true, state: structuredClone(this.state) };
    }

    if (action.type === "record_signoff") {
      this.state.sampled = false;
      const list = this.findingsByNode[action.node_id] ?? [];
      this.findingsByNode[action.node_id] = list.map((f) => {
        if (f.check !== action.check) {
          return f;
        }
        const observed = f.observed ?? 0;
        const ok = observed <= action.max_allowed;
        return {
          ...f,
          status: ok ? "signed_off" : "warn",
          signoff_invalidated: !ok,
          signoff_applied: {
            check: action.check,
            observed,
            max_allowed: action.max_allowed,
            reason: action.reason,
            signed_at: "2026-12-24T03:00:00Z",
          },
        };
      });
      this.state.selected_audit = this.buildAuditReport(this.state.selected_node_id);
      this.recomputeCounts();
      this.state.notice = `Recorded sign-off for ${action.node_id}.${action.check} (<= ${action.max_allowed})`;
      this.emit();
      return { ok: true, state: structuredClone(this.state) };
    }

    if (action.type === "run_full_audit") {
      this.state.sampled = false;
      this.recomputeCounts();
      this.state.notice = this.state.is_verified
        ? "Full audit passed and verified"
        : "Full audit completed (1 blocking finding)";
      this.emit();
      return { ok: true, state: structuredClone(this.state) };
    }

    if (action.type === "save_spec") {
      const path = action.path ?? this.state.spec_path ?? "pipeline.yaml";
      this.state.spec_path = path;
      this.state.notice = `Saved YAML spec to ${path}`;
      this.emit();
      return { ok: true, path, state: structuredClone(this.state) };
    }

    if (action.type === "export_code") {
      if (!this.state.is_verified) {
        const msg = "Pipeline has unaddressed audit findings blocking export";
        this.state.error = msg;
        this.emit();
        return { ok: false, error: msg, state: structuredClone(this.state) };
      }
      const ext = action.target === "duckdb-sql" ? ".sql" : ".py";
      const path = action.path ?? `${this.state.pipeline_name}_${action.target}${ext}`;
      this.state.notice = `Exported verified ${action.target} code to ${path}`;
      this.emit();
      return {
        ok: true,
        path,
        code: mockCode(action.target, this.state.selected_node_id),
        state: structuredClone(this.state),
      };
    }

    return { ok: false, error: "Unsupported mock action" };
  }
}
