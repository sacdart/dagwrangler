import { AlertTriangle, CheckCircle2, ShieldAlert, ShieldCheck, XCircle } from "lucide-react";
import { useEffect, useState } from "react";

import type {
  AuditFinding,
  ColumnProfile,
  InspectorTab,
  NodeAuditReport,
} from "../types/workbench";
import { formatCompactNumber, formatPercent, formatStat, statusLabel } from "../utils/format";

export interface RightInspectorProps {
  audit: NodeAuditReport;
  columns: ColumnProfile[];
  activeTab: InspectorTab;
  onChangeTab: (tab: InspectorTab) => void;
  selectedColumn: string | null;
  onSelectColumn: (colName: string) => void;
  onRecordSignOff: (nodeId: string, check: string, maxAllowed: number, reason: string) => void;
  busy: boolean;
}

function FindingIcon({ status }: { status: AuditFinding["status"] }) {
  if (status === "pass") {
    return <CheckCircle2 size={14} className="dw-icon-pass" aria-hidden="true" />;
  }
  if (status === "signed_off") {
    return <ShieldCheck size={14} className="dw-icon-pass" aria-hidden="true" />;
  }
  if (status === "warn") {
    return <AlertTriangle size={14} className="dw-icon-warn" aria-hidden="true" />;
  }
  return <XCircle size={14} className="dw-icon-fail" aria-hidden="true" />;
}

export function RightInspector({
  audit,
  columns,
  activeTab,
  onChangeTab,
  selectedColumn,
  onSelectColumn,
  onRecordSignOff,
  busy,
}: RightInspectorProps) {
  const warnFindings = audit.findings.filter((f) => f.status === "warn" && f.observed !== null);
  const blockingCount = audit.findings.filter(
    (f) => f.status === "warn" || f.status === "fail",
  ).length;
  const activeWarn = warnFindings[0] ?? null;

  const [signCheck, setSignCheck] = useState<string>("");
  const [maxAllowed, setMaxAllowed] = useState<string>("0.10");
  const [reason, setReason] = useState<string>("");

  useEffect(() => {
    if (activeWarn && activeWarn.observed !== null) {
      setSignCheck(activeWarn.check);
      const suggested =
        activeWarn.observed <= 1
          ? Math.min(1, Number((activeWarn.observed + 0.02).toFixed(3)))
          : Number((activeWarn.observed + 0.1).toFixed(2));
      setMaxAllowed(String(suggested));
      setReason(activeWarn.signoff_applied?.reason ?? "");
    } else {
      setSignCheck("");
    }
  }, [audit.node_id, activeWarn?.check, activeWarn?.observed]);

  const currentCol =
    columns.find((c) => c.name === selectedColumn) ?? columns[0] ?? null;

  const selectedSignFinding =
    warnFindings.find((f) => f.check === signCheck) ?? activeWarn;

  const yamlSnippet = selectedSignFinding
    ? `audit_signoffs:\n  - check: ${selectedSignFinding.check}\n    observed: ${selectedSignFinding.observed}\n    max_allowed: ${maxAllowed || "0"}\n    reason: "${reason || "..."}"`
    : "";

  const handleSubmitSignOff = (e: React.FormEvent) => {
    e.preventDefault();
    if (!selectedSignFinding) {
      return;
    }
    const parsedMax = Number(maxAllowed);
    if (!Number.isFinite(parsedMax) || parsedMax < 0 || !reason.trim()) {
      return;
    }
    onRecordSignOff(audit.node_id, selectedSignFinding.check, parsedMax, reason.trim());
  };

  return (
    <aside className="dw-inspector" data-testid="dw-right-inspector">
      <div className="dw-inspector__head">
        <span className="dw-section-title">INSPECTOR · {audit.node_id}</span>
      </div>

      <div className="dw-inspector__tabs" role="tablist" aria-label="Inspector tabs">
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === "audit"}
          className={`dw-inspector__tab ${activeTab === "audit" ? "is-active" : ""}`}
          onClick={() => onChangeTab("audit")}
        >
          Audit ({blockingCount})
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === "summary"}
          className={`dw-inspector__tab ${activeTab === "summary" ? "is-active" : ""}`}
          onClick={() => onChangeTab("summary")}
        >
          Summary
        </button>
      </div>

      <div className="dw-inspector__body">
        {activeTab === "audit" ? (
          <div className="dw-audit-pane">
            {audit.findings.length === 0 ? (
              <div className="dw-empty-card">
                <CheckCircle2 size={16} className="dw-icon-pass" aria-hidden="true" />
                <div>
                  <strong>All checks clear</strong>
                  <p>No warnings or failures recorded for `{audit.node_id}`.</p>
                </div>
              </div>
            ) : (
              <ul className="dw-findings-list">
                {audit.findings.map((finding) => (
                  <li
                    key={finding.check}
                    className={`dw-finding-card dw-finding-card--${finding.status}`}
                  >
                    <div className="dw-finding-card__top">
                      <span className="dw-finding-card__check">
                        <FindingIcon status={finding.status} />
                        {finding.check}
                      </span>
                      <span className={`dw-mini-badge dw-mini-badge--${finding.status}`}>
                        {statusLabel(finding.status)}
                      </span>
                    </div>
                    <p className="dw-finding-card__msg">{finding.message}</p>
                    {finding.observed !== null && (
                      <div className="dw-finding-card__stats">
                        <span>Observed: {finding.observed.toFixed(4)}</span>
                        {finding.threshold !== null && (
                          <span>Threshold: {finding.threshold.toFixed(4)}</span>
                        )}
                      </div>
                    )}
                    {finding.signoff_invalidated && (
                      <div className="dw-invalidated-banner">
                        <ShieldAlert size={13} aria-hidden="true" />
                        Previous sign-off invalidated by data drift
                      </div>
                    )}
                    {finding.samples.length > 0 && (
                      <div className="dw-sample-chips">
                        {finding.samples.slice(0, 6).map((sample, i) => (
                          <span key={i} className="dw-chip">
                            {String(sample)}
                          </span>
                        ))}
                      </div>
                    )}
                  </li>
                ))}
              </ul>
            )}

            {selectedSignFinding && (
              <form
                className="dw-signoff-form"
                onSubmit={handleSubmitSignOff}
                data-testid="dw-signoff-form"
              >
                <div className="dw-signoff-form__title">Sign Off in YAML</div>
                {warnFindings.length > 1 && (
                  <label className="dw-field">
                    <span>Check</span>
                    <select
                      value={selectedSignFinding.check}
                      onChange={(e) => setSignCheck(e.target.value)}
                    >
                      {warnFindings.map((w) => (
                        <option key={w.check} value={w.check}>
                          {w.check}
                        </option>
                      ))}
                    </select>
                  </label>
                )}
                <label className="dw-field">
                  <span>Max allowed drift bound</span>
                  <input
                    type="number"
                    step="0.001"
                    min="0"
                    value={maxAllowed}
                    onChange={(e) => setMaxAllowed(e.target.value)}
                    required
                  />
                </label>
                <label className="dw-field">
                  <span>Sign Off Reason</span>
                  <textarea
                    rows={3}
                    placeholder="Document why this risk is acceptable for PR reviewers..."
                    value={reason}
                    onChange={(e) => setReason(e.target.value)}
                    required
                  />
                </label>
                <pre className="dw-yaml-snippet">
                  <code>{yamlSnippet}</code>
                </pre>
                <button
                  type="submit"
                  className="dw-btn dw-btn--primary dw-btn--full"
                  disabled={busy || !reason.trim()}
                >
                  Sign Off &amp; Approve Step
                </button>
              </form>
            )}
          </div>
        ) : (
          <div className="dw-summary-pane" data-testid="dw-summary-pane">
            {columns.length === 0 || !currentCol ? (
              <p className="dw-muted">No columns available.</p>
            ) : (
              <>
                <label className="dw-field">
                  <span>Column</span>
                  <select
                    value={currentCol.name}
                    onChange={(e) => onSelectColumn(e.target.value)}
                  >
                    {columns.map((c) => (
                      <option key={c.name} value={c.name}>
                        {c.name} ({c.dtype})
                      </option>
                    ))}
                  </select>
                </label>

                <dl className="dw-stats-grid">
                  <div>
                    <dt>Type</dt>
                    <dd>{currentCol.dtype}</dd>
                  </div>
                  <div>
                    <dt>Rows</dt>
                    <dd>{currentCol.total_rows.toLocaleString("en-US")}</dd>
                  </div>
                  <div>
                    <dt>Distinct</dt>
                    <dd>
                      {formatCompactNumber(currentCol.distinct_count)} (
                      {formatPercent(currentCol.distinct_ratio)})
                    </dd>
                  </div>
                  <div>
                    <dt>Nulls</dt>
                    <dd>
                      {formatCompactNumber(currentCol.null_count)} (
                      {formatPercent(currentCol.null_ratio)})
                    </dd>
                  </div>
                  {currentCol.kind === "numeric" && (
                    <>
                      <div>
                        <dt>Min</dt>
                        <dd>{formatStat(currentCol.min)}</dd>
                      </div>
                      <div>
                        <dt>Max</dt>
                        <dd>{formatStat(currentCol.max)}</dd>
                      </div>
                      <div>
                        <dt>Mean</dt>
                        <dd>{formatStat(currentCol.mean)}</dd>
                      </div>
                      <div>
                        <dt>Median</dt>
                        <dd>{formatStat(currentCol.median)}</dd>
                      </div>
                      <div>
                        <dt>Std Dev</dt>
                        <dd>{formatStat(currentCol.std)}</dd>
                      </div>
                    </>
                  )}
                  {currentCol.kind === "temporal" && (
                    <>
                      <div>
                        <dt>Min</dt>
                        <dd>{currentCol.min_display ?? formatStat(currentCol.min)}</dd>
                      </div>
                      <div>
                        <dt>Max</dt>
                        <dd>{currentCol.max_display ?? formatStat(currentCol.max)}</dd>
                      </div>
                    </>
                  )}
                </dl>

                {(currentCol.kind === "numeric" || currentCol.kind === "temporal") &&
                  currentCol.histogram.length > 0 && (
                    <div className="dw-summary-chart-box">
                      <div className="dw-summary-chart-box__label">Distribution</div>
                      <svg viewBox="0 0 220 84" className="dw-summary-hist" aria-hidden="true">
                        {currentCol.histogram.map((bin, idx) => {
                          const maxC = Math.max(...currentCol.histogram.map((b) => b.count), 1);
                          const barW = 220 / currentCol.histogram.length - 3;
                          const barH = Math.max(2, (bin.count / maxC) * 74);
                          return (
                            <rect
                              key={idx}
                              x={idx * (barW + 3)}
                              y={80 - barH}
                              width={barW}
                              height={barH}
                              rx={2}
                              className="dw-mini-chart__bar"
                            />
                          );
                        })}
                      </svg>
                      <div className="dw-summary-hist__axis">
                        <span>{currentCol.min_display ?? formatStat(currentCol.min)}</span>
                        <span>{currentCol.max_display ?? formatStat(currentCol.max)}</span>
                      </div>
                    </div>
                  )}

                {currentCol.top_values.length > 0 && (
                  <div className="dw-summary-chart-box">
                    <div className="dw-summary-chart-box__label">Top Values</div>
                    <ul className="dw-top-values">
                      {currentCol.top_values.map((tv) => (
                        <li key={tv.value}>
                          <div className="dw-top-values__row">
                            <span className="dw-top-values__name" title={tv.value}>
                              {tv.value}
                            </span>
                            <span className="dw-top-values__count">
                              {formatCompactNumber(tv.count)} ({formatPercent(tv.ratio)})
                            </span>
                          </div>
                          <div className="dw-top-values__track">
                            <span
                              className="dw-top-values__fill"
                              style={{ width: `${Math.max(4, tv.ratio * 100)}%` }}
                            />
                          </div>
                        </li>
                      ))}
                    </ul>
                  </div>
                )}
              </>
            )}
          </div>
        )}
      </div>
    </aside>
  );
}
