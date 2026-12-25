import { AlertCircle, CheckCircle2, X } from "lucide-react";
import { useCallback, useEffect, useMemo, useState } from "react";

import { CodePreviewDrawer } from "./components/CodePreviewDrawer";
import { DagDiagram } from "./components/DagDiagram";
import { DataGrid } from "./components/DataGrid";
import { LeftSidebar } from "./components/LeftSidebar";
import { LineageStrip } from "./components/LineageStrip";
import { RightInspector } from "./components/RightInspector";
import { TopToolbar } from "./components/TopToolbar";
import { MockTransport } from "./transport";
import type {
  BackendPreference,
  CenterView,
  ExpressionValidationResult,
  InspectorTab,
  TargetName,
  ThemeMode,
  WorkbenchAction,
  WorkbenchState,
  WorkbenchTransport,
} from "./types/workbench";

const THEME_CYCLE: ThemeMode[] = ["auto", "light", "dark"];

export interface AppProps {
  transport?: WorkbenchTransport;
  initialTheme?: ThemeMode;
}

export function App({ transport, initialTheme = "auto" }: AppProps) {
  const activeTransport = useMemo<WorkbenchTransport>(
    () => transport ?? new MockTransport(),
    [transport],
  );

  const [state, setState] = useState<WorkbenchState | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const [bannerDismissed, setBannerDismissed] = useState(false);

  const [centerView, setCenterView] = useState<CenterView>("grid");
  const [inspectorTab, setInspectorTab] = useState<InspectorTab>("audit");
  const [selectedColumn, setSelectedColumn] = useState<string | null>(null);
  const [leftOpen, setLeftOpen] = useState(true);
  const [rightOpen, setRightOpen] = useState(true);
  const [themeMode, setThemeMode] = useState<ThemeMode>(initialTheme);

  useEffect(() => {
    let mounted = true;
    const unsubscribe = activeTransport.subscribe((nextState) => {
      if (mounted) {
        setState(nextState);
        setBannerDismissed(false);
      }
    });

    activeTransport
      .getInitialState()
      .then((initial) => {
        if (mounted) {
          setState(initial);
          setSelectedColumn(initial.grid.columns[0]?.name ?? null);
        }
      })
      .catch((err: unknown) => {
        if (mounted) {
          setLoadError(err instanceof Error ? err.message : String(err));
        }
      });

    return () => {
      mounted = false;
      unsubscribe();
    };
  }, [activeTransport]);

  const sendAction = useCallback(
    async (action: WorkbenchAction) => {
      setBusy(true);
      setBannerDismissed(false);
      try {
        const response = await activeTransport.dispatch(action);
        if (response.state) {
          setState(response.state);
        }
        return response;
      } finally {
        setBusy(false);
      }
    },
    [activeTransport],
  );

  const handleSelectColumn = useCallback((colName: string) => {
    setSelectedColumn(colName);
    setInspectorTab("summary");
    setRightOpen(true);
  }, []);

  const handleSelectNode = useCallback(
    (nodeId: string) => {
      void sendAction({ type: "select_node", node_id: nodeId });
    },
    [sendAction],
  );

  const handleChangePage = useCallback(
    (page: number) => {
      void sendAction({ type: "set_page", page });
    },
    [sendAction],
  );

  const handleChangeTarget = useCallback(
    (target: TargetName) => {
      void sendAction({ type: "set_target", target });
    },
    [sendAction],
  );

  const handleChangeBackend = useCallback(
    (backend: BackendPreference) => {
      void sendAction({ type: "set_backend", backend });
    },
    [sendAction],
  );

  const handlePreviewStep = useCallback(
    (node: Record<string, unknown>) => {
      void sendAction({ type: "preview_step", node });
    },
    [sendAction],
  );

  const handleApplyStep = useCallback(
    (node: Record<string, unknown>) => {
      void sendAction({ type: "apply_step", node });
    },
    [sendAction],
  );

  const handleDiscardPreview = useCallback(() => {
    void sendAction({ type: "discard_preview" });
  }, [sendAction]);

  const handleDeleteNode = useCallback(
    (nodeId: string) => {
      void sendAction({ type: "delete_step", node_id: nodeId });
    },
    [sendAction],
  );

  const handleValidateExpression = useCallback(
    async (expression: string, nodeId: string): Promise<ExpressionValidationResult | null> => {
      const response = await activeTransport.dispatch({
        type: "validate_expression",
        expression,
        node_id: nodeId,
      });
      return response.validation ?? null;
    },
    [activeTransport],
  );

  const handleRecordSignOff = useCallback(
    (nodeId: string, check: string, maxAllowed: number, reason: string) => {
      void sendAction({
        type: "record_signoff",
        node_id: nodeId,
        check,
        max_allowed: maxAllowed,
        reason,
      });
    },
    [sendAction],
  );

  const handleRunFullAudit = useCallback(() => {
    void sendAction({ type: "run_full_audit" });
  }, [sendAction]);

  const handleSaveSpec = useCallback(() => {
    void sendAction({ type: "save_spec" });
  }, [sendAction]);

  const handleExportCode = useCallback(() => {
    if (!state) {
      return;
    }
    void sendAction({ type: "export_code", target: state.active_target, write_file: true });
  }, [sendAction, state]);

  const cycleTheme = useCallback(() => {
    setThemeMode((prev) => THEME_CYCLE[(THEME_CYCLE.indexOf(prev) + 1) % THEME_CYCLE.length]);
  }, []);

  if (loadError) {
    return (
      <div className="dagwrangler-root dw-loading" data-theme={themeMode}>
        <AlertCircle size={18} aria-hidden="true" />
        <span>Failed to load dagwrangler workbench: {loadError}</span>
      </div>
    );
  }

  if (!state) {
    return (
      <div className="dagwrangler-root dw-loading" data-theme={themeMode}>
        <span>Loading dagwrangler workbench...</span>
      </div>
    );
  }

  const showBanner = !bannerDismissed && (Boolean(state.error) || Boolean(state.notice));

  return (
    <div
      className="dagwrangler-root"
      data-testid="dagwrangler-root"
      data-theme={themeMode}
    >
      <TopToolbar
        state={state}
        centerView={centerView}
        onChangeCenterView={setCenterView}
        themeMode={themeMode}
        onCycleTheme={cycleTheme}
        leftOpen={leftOpen}
        rightOpen={rightOpen}
        onToggleLeft={() => setLeftOpen((prev) => !prev)}
        onToggleRight={() => setRightOpen((prev) => !prev)}
        onChangeBackend={handleChangeBackend}
        onRunFullAudit={handleRunFullAudit}
        onSaveSpec={handleSaveSpec}
        onExportCode={handleExportCode}
        busy={busy}
      />

      {showBanner && (
        <div
          className={`dw-banner ${state.error ? "dw-banner--error" : "dw-banner--notice"}`}
          role="status"
        >
          <span className="dw-banner__content">
            {state.error ? (
              <AlertCircle size={13} aria-hidden="true" />
            ) : (
              <CheckCircle2 size={13} aria-hidden="true" />
            )}
            {state.error ?? state.notice}
          </span>
          <button
            type="button"
            className="dw-icon-btn"
            aria-label="Dismiss notification"
            onClick={() => setBannerDismissed(true)}
          >
            <X size={13} />
          </button>
        </div>
      )}

      {state.preview && (
        <div className="dw-preview-bar" data-testid="dw-preview-bar">
          <span>
            Previewing <strong>{state.preview.op}</strong> step{" "}
            <strong>{state.preview.node_id}</strong>
            {state.preview.added_columns.length > 0 &&
              ` · +${state.preview.added_columns.length} added`}
            {state.preview.modified_columns.length > 0 &&
              ` · ${state.preview.modified_columns.length} modified`}
            {state.preview.dropped_columns.length > 0 &&
              ` · -${state.preview.dropped_columns.length} dropped`}
            {state.preview.row_delta !== 0 &&
              ` · row Δ ${state.preview.row_delta > 0 ? "+" : ""}${state.preview.row_delta}`}
          </span>
          <button type="button" className="dw-btn dw-btn--ghost" onClick={handleDiscardPreview}>
            Discard Preview
          </button>
        </div>
      )}

      <div
        className={`dw-shell ${!leftOpen ? "is-left-closed" : ""} ${
          !rightOpen ? "is-right-closed" : ""
        }`}
      >
        {leftOpen && (
          <LeftSidebar
            nodes={state.nodes}
            selectedNodeId={state.selected_node_id}
            columns={state.grid.columns}
            preview={state.preview}
            onSelectNode={handleSelectNode}
            onDeleteNode={handleDeleteNode}
            onPreviewStep={handlePreviewStep}
            onApplyStep={handleApplyStep}
            onDiscardPreview={handleDiscardPreview}
            onValidateExpression={handleValidateExpression}
            busy={busy}
          />
        )}

        <main className="dw-center">
          <LineageStrip
            nodes={state.nodes}
            selectedNodeId={state.selected_node_id}
            onSelectNode={handleSelectNode}
          />

          <div className="dw-center-stage">
            {centerView === "grid" ? (
              <DataGrid
                grid={state.grid}
                preview={state.preview}
                selectedColumn={selectedColumn}
                onSelectColumn={handleSelectColumn}
                onChangePage={handleChangePage}
              />
            ) : (
              <DagDiagram
                nodes={state.nodes}
                edges={state.edges}
                selectedNodeId={state.selected_node_id}
                onSelectNode={handleSelectNode}
                onRunFullAudit={handleRunFullAudit}
                busy={busy}
              />
            )}
          </div>

          <CodePreviewDrawer
            preview={state.code_preview}
            onChangeTarget={handleChangeTarget}
            onExportCode={handleExportCode}
            busy={busy}
          />
        </main>

        {rightOpen && (
          <RightInspector
            audit={state.selected_audit}
            columns={state.grid.columns}
            activeTab={inspectorTab}
            onChangeTab={setInspectorTab}
            selectedColumn={selectedColumn}
            onSelectColumn={handleSelectColumn}
            onRecordSignOff={handleRecordSignOff}
            busy={busy}
          />
        )}
      </div>
    </div>
  );
}
