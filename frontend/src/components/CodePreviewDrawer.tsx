import { Check, ChevronDown, ChevronUp, Copy, Download, ShieldCheck } from "lucide-react";
import { useState } from "react";

import type { CodePreviewState, TargetName } from "../types/workbench";

const TARGETS: { id: TargetName; label: string }[] = [
  { id: "pandas", label: "pandas" },
  { id: "polars", label: "polars" },
  { id: "duckdb-sql", label: "duckdb-sql" },
  { id: "duckdb-py", label: "duckdb-py" },
];

export interface CodePreviewDrawerProps {
  preview: CodePreviewState;
  onChangeTarget: (target: TargetName) => void;
  onExportCode: () => void;
  busy: boolean;
}

export function CodePreviewDrawer({
  preview,
  onChangeTarget,
  onExportCode,
  busy,
}: CodePreviewDrawerProps) {
  const [collapsed, setCollapsed] = useState(false);
  const [copied, setCopied] = useState(false);

  const handleCopy = async () => {
    try {
      await navigator.clipboard.writeText(preview.code);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1500);
    } catch {
      const textarea = document.createElement("textarea");
      textarea.value = preview.code;
      document.body.appendChild(textarea);
      textarea.select();
      document.execCommand("copy");
      document.body.removeChild(textarea);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1500);
    }
  };

  const lines = preview.code.split("\n");
  const activeToken = preview.active_node_id;

  return (
    <section
      className={`dw-code-drawer ${collapsed ? "is-collapsed" : ""}`}
      data-testid="dw-code-drawer"
    >
      <div className="dw-code-drawer__header">
        <div className="dw-code-drawer__left">
          <button
            type="button"
            className="dw-icon-btn"
            onClick={() => setCollapsed((prev) => !prev)}
            aria-expanded={!collapsed}
            aria-label="Toggle code preview"
          >
            {collapsed ? <ChevronUp size={14} /> : <ChevronDown size={14} />}
          </button>
          <span className="dw-section-title">CODE PREVIEW</span>
          <div className="dw-target-tabs" role="tablist" aria-label="Compiler targets">
            {TARGETS.map((t) => (
              <button
                key={t.id}
                type="button"
                role="tab"
                aria-selected={preview.target === t.id}
                className={`dw-target-tab ${preview.target === t.id ? "is-active" : ""}`}
                onClick={() => onChangeTarget(t.id)}
              >
                {t.label}
              </button>
            ))}
          </div>
        </div>
        <div className="dw-code-drawer__right">
          {preview.is_verified ? (
            <span className="dw-badge dw-badge--pass">
              <ShieldCheck size={12} aria-hidden="true" />
              Verified
            </span>
          ) : (
            <span className="dw-verified-hint">Draft preview</span>
          )}
          <button type="button" className="dw-btn dw-btn--ghost" onClick={handleCopy}>
            {copied ? <Check size={13} /> : <Copy size={13} />}
            {copied ? "Copied" : "Copy"}
          </button>
          <button
            type="button"
            className="dw-btn dw-btn--ghost"
            onClick={onExportCode}
            disabled={busy}
          >
            <Download size={13} />
            Export
          </button>
        </div>
      </div>

      {!collapsed && (
        <div className="dw-code-drawer__body">
          <pre className="dw-code-pre">
            <code>
              {lines.map((line, idx) => {
                const highlighted = activeToken.length > 0 && line.includes(activeToken);
                return (
                  <div
                    key={idx}
                    className={`dw-code-line ${highlighted ? "is-highlighted" : ""}`}
                  >
                    <span className="dw-code-lineno">{idx + 1}</span>
                    <span className="dw-code-text">{line || " "}</span>
                  </div>
                );
              })}
            </code>
          </pre>
        </div>
      )}
    </section>
  );
}
