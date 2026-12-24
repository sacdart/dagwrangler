import {
  AlertTriangle,
  CheckCircle2,
  Download,
  GitBranch,
  Monitor,
  Moon,
  PanelLeft,
  PanelRight,
  Save,
  ShieldAlert,
  Sun,
  Table2,
  XCircle,
} from "lucide-react";

import type {
  BackendPreference,
  CenterView,
  ThemeMode,
  WorkbenchState,
} from "../types/workbench";
import { formatCompactNumber } from "../utils/format";

export interface TopToolbarProps {
  state: WorkbenchState;
  centerView: CenterView;
  onChangeCenterView: (view: CenterView) => void;
  themeMode: ThemeMode;
  onCycleTheme: () => void;
  leftOpen: boolean;
  rightOpen: boolean;
  onToggleLeft: () => void;
  onToggleRight: () => void;
  onChangeBackend: (backend: BackendPreference) => void;
  onRunFullAudit: () => void;
  onSaveSpec: () => void;
  onExportCode: () => void;
  busy: boolean;
}

export function TopToolbar({
  state,
  centerView,
  onChangeCenterView,
  themeMode,
  onCycleTheme,
  leftOpen,
  rightOpen,
  onToggleLeft,
  onToggleRight,
  onChangeBackend,
  onRunFullAudit,
  onSaveSpec,
  onExportCode,
  busy,
}: TopToolbarProps) {
  const displaySpec = state.spec_path
    ? state.spec_path.split("/").pop() ?? `${state.pipeline_name}.yaml`
    : `${state.pipeline_name}.yaml`;

  const ThemeIcon = themeMode === "light" ? Sun : themeMode === "dark" ? Moon : Monitor;
  const activeEngineLabel = state.backend === "duckdb" ? "DuckDB" : "Rust/Arrow";
  const samplingEntries = state.sampling_summary
    ? Object.values(state.sampling_summary)
    : [];
  const samplingTooltip =
    samplingEntries.length > 0
      ? samplingEntries
          .map((s) => {
            const counts = `${formatCompactNumber(s.sampled_rows)}/${formatCompactNumber(s.raw_rows)}`;
            return s.aligned_with
              ? `${s.source_id}: ${s.strategy} (${counts}, aligned with ${s.aligned_with})`
              : `${s.source_id}: ${s.strategy} (${counts})`;
          })
          .join(" · ")
      : "Preview is running on sampled rows; click to run mandatory full audit";
  const samplingChipText =
    samplingEntries.length > 0
      ? samplingEntries
          .map(
            (s) =>
              `${s.source_id}: ${s.strategy} ${formatCompactNumber(s.sampled_rows)}/${formatCompactNumber(s.raw_rows)}`,
          )
          .join(" · ")
      : null;

  return (
    <header className="dw-toolbar" data-testid="dw-toolbar">
      <div className="dw-toolbar__group dw-toolbar__brand-group">
        <button
          type="button"
          className="dw-icon-btn"
          title={leftOpen ? "Collapse left sidebar" : "Expand left sidebar"}
          aria-label="Toggle left sidebar"
          onClick={onToggleLeft}
        >
          <PanelLeft size={15} />
        </button>
        <div className="dw-brand">
          <GitBranch size={16} className="dw-brand__icon" aria-hidden="true" />
          <span className="dw-brand__name">dagwrangler</span>
        </div>
        <span className="dw-divider" aria-hidden="true" />
        <span className="dw-spec-name" title={state.spec_path ?? displaySpec}>
          {displaySpec}
        </span>
      </div>

      <nav className="dw-view-tabs" aria-label="Workspace views">
        <button
          type="button"
          className={`dw-view-tab ${centerView === "grid" ? "is-active" : ""}`}
          onClick={() => onChangeCenterView("grid")}
          aria-pressed={centerView === "grid"}
        >
          <Table2 size={14} aria-hidden="true" />
          Data Grid
        </button>
        <button
          type="button"
          className={`dw-view-tab ${centerView === "diagram" ? "is-active" : ""}`}
          onClick={() => onChangeCenterView("diagram")}
          aria-pressed={centerView === "diagram"}
        >
          <GitBranch size={14} aria-hidden="true" />
          DAG Diagram ({state.nodes.length} nodes)
        </button>
      </nav>

      <div className="dw-toolbar__group dw-toolbar__actions">
        <span className="dw-runtime-pill" title="Active execution engine stats">
          {activeEngineLabel} · {formatCompactNumber(state.grid.total_rows)} rows ·{" "}
          {state.elapsed_ms.toFixed(state.elapsed_ms < 10 ? 1 : 0)}ms
        </span>
        <select
          className="dw-backend-select"
          aria-label="Execution backend"
          value={state.requested_backend ?? "auto"}
          onChange={(e) => onChangeBackend(e.target.value as BackendPreference)}
          disabled={busy}
          title="Select execution backend (auto routes large tables to DuckDB)"
        >
          <option value="auto">Auto</option>
          <option value="rust">Rust</option>
          <option value="duckdb">DuckDB</option>
        </select>

        {state.sampled && (
          <div className="dw-sampled-group">
            <button
              type="button"
              className="dw-badge dw-badge--sampled"
              onClick={onRunFullAudit}
              disabled={busy}
              title={samplingTooltip}
            >
              <ShieldAlert size={12} aria-hidden="true" />
              Sampled · Run Full Audit
            </button>
            {samplingChipText && (
              <span
                className="dw-sampling-chip"
                data-testid="dw-sampling-summary"
                title={samplingTooltip}
              >
                {samplingChipText}
              </span>
            )}
          </div>
        )}

        <div className="dw-counts" aria-label="Audit gate summary">
          <span className="dw-badge dw-badge--pass" title="Passed nodes">
            <CheckCircle2 size={12} aria-hidden="true" />
            {state.summary_counts.pass + state.summary_counts.signed_off} Pass
          </span>
          <span className="dw-badge dw-badge--warn" title="Nodes with warnings">
            <AlertTriangle size={12} aria-hidden="true" />
            {state.summary_counts.warn} Warn
          </span>
          {state.summary_counts.fail > 0 && (
            <span className="dw-badge dw-badge--fail" title="Failed nodes">
              <XCircle size={12} aria-hidden="true" />
              {state.summary_counts.fail} Fail
            </span>
          )}
        </div>

        <button
          type="button"
          className="dw-btn dw-btn--secondary"
          onClick={onSaveSpec}
          disabled={busy}
        >
          <Save size={13} aria-hidden="true" />
          Save YAML
        </button>
        <button
          type="button"
          className="dw-btn dw-btn--primary"
          onClick={onExportCode}
          disabled={busy}
          title={
            state.is_verified
              ? `Export verified ${state.active_target} code`
              : "Resolve warnings/fails and run full audit before exporting"
          }
        >
          <Download size={13} aria-hidden="true" />
          Export Code
        </button>

        <button
          type="button"
          className="dw-icon-btn dw-theme-btn"
          onClick={onCycleTheme}
          title={`Theme mode: ${themeMode} (click to switch)`}
          aria-label={`Theme: ${themeMode}`}
          data-testid="theme-toggle"
        >
          <ThemeIcon size={14} aria-hidden="true" />
          <span className="dw-theme-label">{themeMode}</span>
        </button>
        <button
          type="button"
          className="dw-icon-btn"
          title={rightOpen ? "Collapse inspector" : "Expand inspector"}
          aria-label="Toggle right inspector"
          onClick={onToggleRight}
        >
          <PanelRight size={15} />
        </button>
      </div>
    </header>
  );
}
