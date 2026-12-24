export type TargetName = "pandas" | "polars" | "duckdb-sql" | "duckdb-py";
export type BackendPreference = "auto" | "rust" | "duckdb";
export type ResolvedBackend = "rust" | "duckdb";
export type SamplingStrategy = "full" | "head" | "semi_join";
export type AuditStatus = "pass" | "warn" | "fail" | "signed_off";
export type ThemeMode = "auto" | "light" | "dark";
export type CenterView = "grid" | "diagram";
export type InspectorTab = "audit" | "summary";

export interface SourceSamplingSummary {
  source_id: string;
  strategy: SamplingStrategy;
  raw_rows: number;
  sampled_rows: number;
  aligned_with: string | null;
  matched_rows: number | null;
  unmatched_retained: number | null;
}

export interface HistogramBin {
  start: number;
  end: number;
  count: number;
}

export interface TopValueCount {
  value: string;
  count: number;
  ratio: number;
}

export interface ColumnProfile {
  name: string;
  dtype: string;
  kind: "numeric" | "string" | "bool" | "temporal" | "other";
  total_rows: number;
  null_count: number;
  null_ratio: number;
  distinct_count: number;
  distinct_ratio: number;
  min: number | null;
  max: number | null;
  min_display?: string | null;
  max_display?: string | null;
  mean: number | null;
  median: number | null;
  std: number | null;
  histogram: HistogramBin[];
  top_values: TopValueCount[];
}

export interface AuditSignOff {
  check: string;
  observed: number;
  max_allowed: number;
  reason: string;
  signed_at: string;
}

export interface AuditFinding {
  check: string;
  status: AuditStatus;
  message: string;
  observed: number | null;
  threshold: number | null;
  samples: unknown[];
  signoff_applied: AuditSignOff | null;
  signoff_invalidated: boolean;
}

export interface NodeAuditReport {
  node_id: string;
  op: string;
  status: AuditStatus;
  findings: AuditFinding[];
  metrics: Record<string, unknown>;
  output_columns: string[];
}

export interface NodeSummary {
  id: string;
  op: string;
  inputs: string[];
  rows: number;
  cols: number;
  status: AuditStatus;
  warn_count: number;
  fail_count: number;
  metrics: Record<string, unknown>;
  spec: Record<string, unknown>;
}

export interface EdgeSummary {
  id: string;
  source: string;
  target: string;
}

export interface GridState {
  node_id: string;
  total_rows: number;
  total_cols: number;
  page: number;
  page_size: number;
  columns: ColumnProfile[];
  rows: Record<string, unknown>[];
}

export interface CodePreviewState {
  target: TargetName;
  code: string;
  file_extension: string;
  is_verified: boolean;
  active_node_id: string;
}

export interface PreviewDiff {
  node_id: string;
  op: string;
  added_columns: string[];
  modified_columns: string[];
  dropped_columns: string[];
  row_delta: number;
}

export interface SummaryCounts {
  pass: number;
  warn: number;
  fail: number;
  signed_off: number;
}

export interface WorkbenchState {
  pipeline_name: string;
  spec_path: string | null;
  spec_hash: string;
  spec: Record<string, unknown>;
  spec_yaml: string;
  selected_node_id: string;
  active_target: TargetName;
  backend?: ResolvedBackend;
  requested_backend?: BackendPreference;
  sampled: boolean;
  sampling_summary?: Record<string, SourceSamplingSummary>;
  is_verified: boolean;
  elapsed_ms: number;
  summary_counts: SummaryCounts;
  nodes: NodeSummary[];
  edges: EdgeSummary[];
  grid: GridState;
  selected_audit: NodeAuditReport;
  code_preview: CodePreviewState;
  preview: PreviewDiff | null;
  error: string | null;
  notice: string | null;
}

export interface ExpressionValidationResult {
  valid: boolean;
  referenced_columns: string[];
  ast_json: string;
  error: string | null;
  elapsed_ms: number;
}

export interface WorkbenchActionResponse {
  ok: boolean;
  state?: WorkbenchState;
  error?: string;
  path?: string | null;
  code?: string;
  validation?: ExpressionValidationResult;
}

export type WorkbenchAction =
  | { type: "get_state" }
  | { type: "select_node"; node_id: string; page?: number; page_size?: number }
  | { type: "set_page"; page: number; page_size?: number }
  | { type: "set_target"; target: TargetName }
  | { type: "set_backend"; backend: BackendPreference }
  | { type: "preview_step"; node: Record<string, unknown> }
  | { type: "discard_preview" }
  | { type: "apply_step"; node: Record<string, unknown> }
  | { type: "delete_step"; node_id: string; cascade?: boolean }
  | { type: "validate_expression"; expression: string; node_id?: string }
  | {
      type: "record_signoff";
      node_id: string;
      check: string;
      max_allowed: number;
      reason: string;
    }
  | { type: "run_full_audit" }
  | { type: "save_spec"; path?: string }
  | { type: "export_code"; target: TargetName; path?: string; write_file?: boolean };

export interface WorkbenchTransport {
  getInitialState(): Promise<WorkbenchState>;
  dispatch(action: WorkbenchAction): Promise<WorkbenchActionResponse>;
  subscribe(listener: (state: WorkbenchState) => void): () => void;
}
