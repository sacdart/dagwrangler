import { ChevronLeft, ChevronRight } from "lucide-react";

import type { ColumnProfile, GridState, PreviewDiff } from "../types/workbench";
import { formatCell, formatCompactNumber, formatPercent } from "../utils/format";

export interface DataGridProps {
  grid: GridState;
  preview: PreviewDiff | null;
  selectedColumn: string | null;
  onSelectColumn: (colName: string) => void;
  onChangePage: (page: number) => void;
}

function MiniProfileChart({ column }: { column: ColumnProfile }) {
  if ((column.kind === "numeric" || column.kind === "temporal") && column.histogram.length > 0) {
    const maxCount = Math.max(...column.histogram.map((b) => b.count), 1);
    const barCount = column.histogram.length;
    const w = 120;
    const h = 30;
    const gap = 2;
    const barW = Math.max(2, (w - gap * (barCount - 1)) / barCount);

    return (
      <svg
        className="dw-mini-chart"
        viewBox={`0 0 ${w} ${h}`}
        preserveAspectRatio="none"
        aria-hidden="true"
      >
        {column.histogram.map((bin, i) => {
          const barH = bin.count === 0 ? 1 : Math.max(2, (bin.count / maxCount) * (h - 2));
          return (
            <rect
              key={i}
              x={i * (barW + gap)}
              y={h - barH}
              width={barW}
              height={barH}
              rx={1}
              className="dw-mini-chart__bar"
            />
          );
        })}
      </svg>
    );
  }

  if (column.top_values.length > 0) {
    const maxCount = Math.max(...column.top_values.map((t) => t.count), 1);
    const bars = column.top_values.slice(0, 4);
    const w = 120;
    const h = 30;
    const gap = 3;
    const barW = (w - gap * (bars.length - 1)) / bars.length;

    return (
      <svg
        className="dw-mini-chart"
        viewBox={`0 0 ${w} ${h}`}
        preserveAspectRatio="none"
        aria-hidden="true"
      >
        {bars.map((item, i) => {
          const barH = Math.max(3, (item.count / maxCount) * (h - 2));
          return (
            <rect
              key={item.value}
              x={i * (barW + gap)}
              y={h - barH}
              width={barW}
              height={barH}
              rx={1.5}
              className="dw-mini-chart__bar"
            />
          );
        })}
      </svg>
    );
  }

  return <div className="dw-mini-chart dw-mini-chart--empty" aria-hidden="true" />;
}

export function DataGrid({
  grid,
  preview,
  selectedColumn,
  onSelectColumn,
  onChangePage,
}: DataGridProps) {
  const addedSet = new Set(preview?.added_columns ?? []);
  const modSet = new Set(preview?.modified_columns ?? []);
  const startRow = grid.total_rows === 0 ? 0 : grid.page * grid.page_size + 1;
  const endRow = Math.min(grid.total_rows, (grid.page + 1) * grid.page_size);
  const totalPages = Math.max(1, Math.ceil(grid.total_rows / grid.page_size));

  return (
    <div className="dw-grid-panel" data-testid="dw-data-grid">
      <div className="dw-grid-scroll">
        <table className="dw-table">
          <thead>
            <tr>
              <th className="dw-table__rownum-head" aria-label="Row number">
                #
              </th>
              {grid.columns.map((col) => {
                const isSelected = selectedColumn === col.name;
                const isAdded = addedSet.has(col.name);
                const isMod = modSet.has(col.name);
                const validPct = Math.max(0, Math.min(100, (1 - col.null_ratio) * 100));
                const missPct = Math.max(0, Math.min(100, col.null_ratio * 100));

                return (
                  <th
                    key={col.name}
                    className={`dw-col-head ${isSelected ? "is-selected" : ""} ${
                      isAdded ? "is-diff-added" : isMod ? "is-diff-mod" : ""
                    }`}
                  >
                    <button
                      type="button"
                      className="dw-col-head__btn"
                      onClick={() => onSelectColumn(col.name)}
                    >
                      <div className="dw-col-head__top">
                        <span className="dw-col-head__name" title={col.name}>
                          {col.name}
                        </span>
                        {isAdded && <span className="dw-diff-tag dw-diff-tag--new">NEW</span>}
                        {!isAdded && isMod && (
                          <span className="dw-diff-tag dw-diff-tag--mod">MOD</span>
                        )}
                      </div>
                      <span className="dw-col-head__dtype">{col.dtype}</span>
                      <MiniProfileChart column={col} />
                      <div className="dw-completeness">
                        <div className="dw-completeness__bar">
                          <span
                            className="dw-completeness__valid"
                            style={{ width: `${validPct}%` }}
                          />
                          {missPct > 0 && (
                            <span
                              className="dw-completeness__null"
                              style={{ width: `${missPct}%` }}
                            />
                          )}
                        </div>
                        <div className="dw-completeness__pcts">
                          <span className="dw-completeness__ok">
                            {formatPercent(1 - col.null_ratio)}
                          </span>
                          {col.null_count > 0 && (
                            <span className="dw-completeness__miss">
                              {formatPercent(col.null_ratio)}
                            </span>
                          )}
                        </div>
                      </div>
                      <div className="dw-col-head__meta">
                        {formatCompactNumber(col.distinct_count)} dist. |{" "}
                        {formatCompactNumber(col.null_count)} miss.
                      </div>
                    </button>
                  </th>
                );
              })}
            </tr>
          </thead>
          <tbody>
            {grid.rows.length === 0 ? (
              <tr>
                <td className="dw-table__empty" colSpan={grid.columns.length + 1}>
                  No rows in this table.
                </td>
              </tr>
            ) : (
              grid.rows.map((row, rowIdx) => (
                <tr key={startRow + rowIdx}>
                  <td className="dw-table__rownum">{startRow + rowIdx}</td>
                  {grid.columns.map((col) => {
                    const value = row[col.name];
                    const isNull = value === null || value === undefined;
                    const isAdded = addedSet.has(col.name);
                    const isMod = modSet.has(col.name);
                    return (
                      <td
                        key={col.name}
                        className={`dw-cell ${col.kind === "numeric" ? "is-numeric" : ""} ${
                          isAdded ? "is-diff-added" : isMod ? "is-diff-mod" : ""
                        }`}
                      >
                        {isNull ? (
                          <span className="dw-null-chip">NULL</span>
                        ) : (
                          formatCell(value)
                        )}
                      </td>
                    );
                  })}
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>

      <footer className="dw-grid-footer">
        <span>
          Showing {startRow.toLocaleString("en-US")}–{endRow.toLocaleString("en-US")} of{" "}
          {grid.total_rows.toLocaleString("en-US")} rows · {grid.total_cols} columns
        </span>
        <div className="dw-pagination">
          <button
            type="button"
            className="dw-btn dw-btn--ghost"
            disabled={grid.page <= 0}
            onClick={() => onChangePage(grid.page - 1)}
          >
            <ChevronLeft size={13} />
            Prev
          </button>
          <span className="dw-pagination__page">
            Page {grid.page + 1} / {totalPages}
          </span>
          <button
            type="button"
            className="dw-btn dw-btn--ghost"
            disabled={grid.page + 1 >= totalPages}
            onClick={() => onChangePage(grid.page + 1)}
          >
            Next
            <ChevronRight size={13} />
          </button>
        </div>
      </footer>
    </div>
  );
}
