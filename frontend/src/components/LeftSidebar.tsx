import {
  Activity,
  ArrowUpDown,
  Calculator,
  CheckCircle2,
  Columns3,
  CopyX,
  Eraser,
  Filter,
  GitMerge,
  Layers,
  ListPlus,
  Regex,
  Repeat,
  Search,
  Sigma,
  TableProperties,
  Trash2,
  X,
  XCircle,
} from "lucide-react";
import { useEffect, useState } from "react";

import type {
  ColumnProfile,
  ExpressionValidationResult,
  NodeSummary,
  PreviewDiff,
} from "../types/workbench";
import { statusLabel } from "../utils/format";

type TransformOp =
  | "join"
  | "union"
  | "pivot"
  | "unpivot"
  | "deduplicate"
  | "sort"
  | "filter"
  | "select"
  | "groupby"
  | "cast"
  | "fillna"
  | "regex"
  | "derive"
  | "window";

interface OpCatalogItem {
  op: TransformOp;
  label: string;
  description: string;
  Icon: typeof GitMerge;
}

const OP_CATALOG: OpCatalogItem[] = [
  { op: "join", label: "Join", description: "Multi-table merge with orphan checks", Icon: GitMerge },
  { op: "union", label: "Union", description: "Stack tables with schema & dtype drift audit", Icon: ListPlus },
  { op: "pivot", label: "Pivot", description: "Long-to-wide reshape & cell audit", Icon: TableProperties },
  { op: "unpivot", label: "Unpivot", description: "Wide-to-long melt transform", Icon: Repeat },
  { op: "deduplicate", label: "Deduplicate", description: "Remove duplicates & audit tie conflicts", Icon: CopyX },
  { op: "sort", label: "Sort", description: "Deterministic sort with NULL ordering", Icon: ArrowUpDown },
  { op: "filter", label: "Filter", description: "Filter rows & monitor drop ratio", Icon: Filter },
  { op: "select", label: "Select", description: "Project and rename columns", Icon: Columns3 },
  { op: "groupby", label: "GroupBy", description: "Sorted grouped aggregations", Icon: Sigma },
  { op: "cast", label: "Cast", description: "Type conversion with null audit", Icon: Layers },
  { op: "fillna", label: "FillNA", description: "Impute nulls & check shift", Icon: Eraser },
  { op: "regex", label: "Regex", description: "Extract or replace text patterns", Icon: Regex },
  { op: "derive", label: "Derive", description: "Rust-validated fx expression column", Icon: Calculator },
  { op: "window", label: "Window", description: "Rank, lag/lead, rolling & tie audit", Icon: Activity },
];

export interface LeftSidebarProps {
  nodes: NodeSummary[];
  selectedNodeId: string;
  columns: ColumnProfile[];
  preview: PreviewDiff | null;
  onSelectNode: (nodeId: string) => void;
  onDeleteNode: (nodeId: string) => void;
  onPreviewStep: (node: Record<string, unknown>) => void;
  onApplyStep: (node: Record<string, unknown>) => void;
  onDiscardPreview: () => void;
  onValidateExpression: (
    expression: string,
    nodeId: string,
  ) => Promise<ExpressionValidationResult | null>;
  busy: boolean;
}

export function LeftSidebar({
  nodes,
  selectedNodeId,
  columns,
  preview,
  onSelectNode,
  onDeleteNode,
  onPreviewStep,
  onApplyStep,
  onDiscardPreview,
  onValidateExpression,
  busy,
}: LeftSidebarProps) {
  const [query, setQuery] = useState("");
  const [activeOp, setActiveOp] = useState<TransformOp | null>(null);
  const [stepId, setStepId] = useState("");
  const [exprValidation, setExprValidation] = useState<ExpressionValidationResult | null>(null);

  // Shared operator form fields
  const colNames = columns.map((c) => c.name);
  const firstCol = colNames[0] ?? "";
  const secondCol = colNames[1] ?? firstCol;
  const otherNode = nodes.find((n) => n.id !== selectedNodeId)?.id ?? selectedNodeId;

  const [rightNode, setRightNode] = useState(otherNode);
  const [leftKey, setLeftKey] = useState(firstCol);
  const [rightKey, setRightKey] = useState(firstCol);
  const [joinHow, setJoinHow] = useState("left");
  const [colA, setColA] = useState(firstCol);
  const [colB, setColB] = useState(secondCol);
  const [colC, setColC] = useState(firstCol);
  const [outputCol, setOutputCol] = useState("new_col");
  const [expression, setExpression] = useState("amount * 1.1");
  const [filterOp, setFilterOp] = useState(">=");
  const [filterVal, setFilterVal] = useState("0");
  const [aggFunc, setAggFunc] = useState("sum");
  const [castType, setCastType] = useState("float64");
  const [fillStrategy, setFillStrategy] = useState("zero");
  const [fillValue, setFillValue] = useState("0");
  const [regexMode, setRegexMode] = useState("extract");
  const [regexPattern, setRegexPattern] = useState("@(.+)$");
  const [regexReplacement, setRegexReplacement] = useState("");
  const [winFunc, setWinFunc] = useState("row_number");
  const [selectCols, setSelectCols] = useState(colNames.join(", "));
  const [valueVars, setValueVars] = useState(colNames.slice(1).join(", "));
  const [unionMode, setUnionMode] = useState("strict");
  const [dedupKeep, setDedupKeep] = useState("first");
  const [sortDesc, setSortDesc] = useState(false);
  const [sortNullsLast, setSortNullsLast] = useState(true);

  useEffect(() => {
    setColA(firstCol);
    setColB(secondCol);
    setColC(firstCol);
    setLeftKey(firstCol);
    setRightKey(firstCol);
    setRightNode(otherNode);
    setSelectCols(colNames.join(", "));
    setValueVars(colNames.slice(1).join(", "));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selectedNodeId]);

  const openOperator = (op: TransformOp) => {
    setActiveOp(op);
    setExprValidation(null);
    const nextNum = nodes.length + 1;
    setStepId(`${op}_${nextNum}`);
    if (op === "derive") {
      setOutputCol("derived_value");
      setExpression(colNames.includes("amount") ? "amount * 1.1" : firstCol);
    }
  };

  const buildNodePayload = (): Record<string, unknown> => {
    const id = stepId.trim() || `${activeOp}_${nodes.length + 1}`;
    switch (activeOp) {
      case "join":
        return {
          id,
          op: "join",
          left: selectedNodeId,
          right: rightNode,
          left_on: [leftKey],
          right_on: [rightKey],
          how: joinHow,
        };
      case "pivot":
        return {
          id,
          op: "pivot",
          input: selectedNodeId,
          index: [colA],
          columns: colB,
          values: colC,
          aggfunc: aggFunc,
        };
      case "unpivot":
        return {
          id,
          op: "unpivot",
          input: selectedNodeId,
          id_vars: colA ? [colA] : [],
          value_vars: valueVars
            .split(",")
            .map((s) => s.trim())
            .filter(Boolean),
          var_name: "variable",
          value_name: "value",
        };
      case "filter": {
        const parsedVal =
          filterOp === "is_null" || filterOp === "not_null"
            ? null
            : Number.isFinite(Number(filterVal)) && filterVal.trim() !== ""
              ? Number(filterVal)
              : filterVal;
        return {
          id,
          op: "filter",
          input: selectedNodeId,
          conditions: [{ column: colA, op: filterOp, value: parsedVal }],
        };
      }
      case "select":
        return {
          id,
          op: "select",
          input: selectedNodeId,
          columns: selectCols
            .split(",")
            .map((s) => s.trim())
            .filter(Boolean),
        };
      case "groupby":
        return {
          id,
          op: "groupby",
          input: selectedNodeId,
          by: [colA],
          aggregations: [{ column: colB, agg: aggFunc, alias: `${aggFunc}_${colB}` }],
        };
      case "cast":
        return {
          id,
          op: "cast",
          input: selectedNodeId,
          column: colA,
          target_type: castType,
          output_column: outputCol.trim() || null,
        };
      case "fillna":
        return {
          id,
          op: "fillna",
          input: selectedNodeId,
          column: colA,
          strategy: fillStrategy,
          value:
            fillStrategy === "constant"
              ? Number.isFinite(Number(fillValue)) && fillValue.trim() !== ""
                ? Number(fillValue)
                : fillValue
              : null,
        };
      case "regex":
        return {
          id,
          op: "regex",
          input: selectedNodeId,
          column: colA,
          mode: regexMode,
          pattern: regexPattern,
          replacement: regexReplacement,
          group: 1,
          output_column: outputCol.trim() || null,
        };
      case "derive":
        return {
          id,
          op: "derive",
          input: selectedNodeId,
          output_column: outputCol.trim() || "derived_value",
          expression,
        };
      case "window":
        return {
          id,
          op: "window",
          input: selectedNodeId,
          output_column: outputCol.trim() || `${winFunc}_col`,
          func: winFunc,
          column:
            winFunc === "row_number" || winFunc === "rank" || winFunc === "dense_rank"
              ? null
              : colB,
          partition_by: colA ? [colA] : [],
          order_by: [colC],
        };
      case "union":
        return {
          id,
          op: "union",
          tables: [selectedNodeId, rightNode],
          mode: unionMode,
        };
      case "deduplicate":
        return {
          id,
          op: "deduplicate",
          input: selectedNodeId,
          subset: [colA],
          order_by: colB ? [colB] : [],
          descending: sortDesc,
          keep: dedupKeep,
        };
      case "sort":
        return {
          id,
          op: "sort",
          input: selectedNodeId,
          by: [colA],
          descending: [sortDesc],
          nulls_last: sortNullsLast,
        };
      default:
        return { id, op: "select", input: selectedNodeId, columns: colNames };
    }
  };

  const handleValidateExpr = async () => {
    const res = await onValidateExpression(expression, selectedNodeId);
    setExprValidation(res);
  };

  const filteredOps = OP_CATALOG.filter(
    (item) =>
      item.label.toLowerCase().includes(query.trim().toLowerCase()) ||
      item.op.toLowerCase().includes(query.trim().toLowerCase()) ||
      item.description.toLowerCase().includes(query.trim().toLowerCase()),
  );

  return (
    <aside className="dw-left-sidebar" data-testid="dw-left-sidebar">
      <section className="dw-sidebar-section dw-ops-section">
        <div className="dw-sidebar-section__head">
          <span className="dw-section-title">OPERATIONS</span>
          {activeOp && (
            <button
              type="button"
              className="dw-icon-btn"
              aria-label="Close operator form"
              onClick={() => {
                setActiveOp(null);
                setExprValidation(null);
                if (preview) {
                  onDiscardPreview();
                }
              }}
            >
              <X size={13} />
            </button>
          )}
        </div>

        {!activeOp ? (
          <>
            <div className="dw-search-box">
              <Search size={13} className="dw-search-box__icon" aria-hidden="true" />
              <input
                type="search"
                placeholder="Search operations..."
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                aria-label="Search operations"
              />
            </div>
            <ul className="dw-op-list">
              {filteredOps.map(({ op, label, description, Icon }) => (
                <li key={op}>
                  <button
                    type="button"
                    className="dw-op-item"
                    onClick={() => openOperator(op)}
                    title={description}
                  >
                    <Icon size={14} className="dw-op-item__icon" aria-hidden="true" />
                    <span className="dw-op-item__label">{label}</span>
                  </button>
                </li>
              ))}
            </ul>
          </>
        ) : (
          <div className="dw-op-form" data-testid="dw-op-form">
            <div className="dw-op-form__title">Configure {activeOp}</div>
            <label className="dw-field">
              <span>Step ID</span>
              <input value={stepId} onChange={(e) => setStepId(e.target.value)} />
            </label>

            {activeOp === "join" && (
              <>
                <label className="dw-field">
                  <span>Right table</span>
                  <select value={rightNode} onChange={(e) => setRightNode(e.target.value)}>
                    {nodes.map((n) => (
                      <option key={n.id} value={n.id}>
                        {n.id}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="dw-field">
                  <span>Left key</span>
                  <select value={leftKey} onChange={(e) => setLeftKey(e.target.value)}>
                    {colNames.map((c) => (
                      <option key={c} value={c}>
                        {c}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="dw-field">
                  <span>Right key</span>
                  <input value={rightKey} onChange={(e) => setRightKey(e.target.value)} />
                </label>
                <label className="dw-field">
                  <span>Join type</span>
                  <select value={joinHow} onChange={(e) => setJoinHow(e.target.value)}>
                    <option value="left">left</option>
                    <option value="inner">inner</option>
                    <option value="right">right</option>
                    <option value="outer">outer</option>
                  </select>
                </label>
              </>
            )}

            {activeOp === "derive" && (
              <>
                <label className="dw-field">
                  <span>Output column</span>
                  <input value={outputCol} onChange={(e) => setOutputCol(e.target.value)} />
                </label>
                <label className="dw-field">
                  <span>Expression (fx)</span>
                  <div className="dw-fx-row">
                    <span className="dw-fx-badge">fx</span>
                    <input
                      aria-label="Controlled expression"
                      value={expression}
                      onChange={(e) => {
                        setExpression(e.target.value);
                        setExprValidation(null);
                      }}
                    />
                  </div>
                </label>
                <button
                  type="button"
                  className="dw-btn dw-btn--secondary dw-btn--full"
                  onClick={handleValidateExpr}
                >
                  Validate in Rust AST
                </button>
                {exprValidation && (
                  <div
                    className={`dw-validation-pill ${exprValidation.valid ? "is-valid" : "is-invalid"}`}
                  >
                    {exprValidation.valid ? (
                      <>
                        <CheckCircle2 size={12} aria-hidden="true" />
                        Valid Rust AST ({exprValidation.elapsed_ms.toFixed(1)}ms)
                      </>
                    ) : (
                      <>
                        <XCircle size={12} aria-hidden="true" />
                        {exprValidation.error}
                      </>
                    )}
                  </div>
                )}
              </>
            )}

            {activeOp === "filter" && (
              <>
                <label className="dw-field">
                  <span>Column</span>
                  <select value={colA} onChange={(e) => setColA(e.target.value)}>
                    {colNames.map((c) => (
                      <option key={c} value={c}>
                        {c}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="dw-field">
                  <span>Operator</span>
                  <select value={filterOp} onChange={(e) => setFilterOp(e.target.value)}>
                    <option value="==">==</option>
                    <option value="!=">!=</option>
                    <option value=">">&gt;</option>
                    <option value=">=">&gt;=</option>
                    <option value="<">&lt;</option>
                    <option value="<=">&lt;=</option>
                    <option value="is_null">is_null</option>
                    <option value="not_null">not_null</option>
                  </select>
                </label>
                {filterOp !== "is_null" && filterOp !== "not_null" && (
                  <label className="dw-field">
                    <span>Value</span>
                    <input value={filterVal} onChange={(e) => setFilterVal(e.target.value)} />
                  </label>
                )}
              </>
            )}

            {activeOp === "select" && (
              <label className="dw-field">
                <span>Columns (comma-separated)</span>
                <input value={selectCols} onChange={(e) => setSelectCols(e.target.value)} />
              </label>
            )}

            {activeOp === "pivot" && (
              <>
                <label className="dw-field">
                  <span>Index</span>
                  <select value={colA} onChange={(e) => setColA(e.target.value)}>
                    {colNames.map((c) => (
                      <option key={c} value={c}>
                        {c}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="dw-field">
                  <span>Pivot column</span>
                  <select value={colB} onChange={(e) => setColB(e.target.value)}>
                    {colNames.map((c) => (
                      <option key={c} value={c}>
                        {c}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="dw-field">
                  <span>Value column</span>
                  <select value={colC} onChange={(e) => setColC(e.target.value)}>
                    {colNames.map((c) => (
                      <option key={c} value={c}>
                        {c}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="dw-field">
                  <span>Agg</span>
                  <select value={aggFunc} onChange={(e) => setAggFunc(e.target.value)}>
                    <option value="sum">sum</option>
                    <option value="mean">mean</option>
                    <option value="min">min</option>
                    <option value="max">max</option>
                    <option value="count">count</option>
                  </select>
                </label>
              </>
            )}

            {activeOp === "unpivot" && (
              <>
                <label className="dw-field">
                  <span>ID column</span>
                  <select value={colA} onChange={(e) => setColA(e.target.value)}>
                    {colNames.map((c) => (
                      <option key={c} value={c}>
                        {c}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="dw-field">
                  <span>Value vars (comma-separated)</span>
                  <input value={valueVars} onChange={(e) => setValueVars(e.target.value)} />
                </label>
              </>
            )}

            {activeOp === "groupby" && (
              <>
                <label className="dw-field">
                  <span>Group by</span>
                  <select value={colA} onChange={(e) => setColA(e.target.value)}>
                    {colNames.map((c) => (
                      <option key={c} value={c}>
                        {c}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="dw-field">
                  <span>Column</span>
                  <select value={colB} onChange={(e) => setColB(e.target.value)}>
                    {colNames.map((c) => (
                      <option key={c} value={c}>
                        {c}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="dw-field">
                  <span>Aggregation</span>
                  <select value={aggFunc} onChange={(e) => setAggFunc(e.target.value)}>
                    <option value="sum">sum</option>
                    <option value="mean">mean</option>
                    <option value="count">count</option>
                    <option value="min">min</option>
                    <option value="max">max</option>
                  </select>
                </label>
              </>
            )}

            {activeOp === "cast" && (
              <>
                <label className="dw-field">
                  <span>Column</span>
                  <select value={colA} onChange={(e) => setColA(e.target.value)}>
                    {colNames.map((c) => (
                      <option key={c} value={c}>
                        {c}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="dw-field">
                  <span>Target type</span>
                  <select value={castType} onChange={(e) => setCastType(e.target.value)}>
                    <option value="float64">float64</option>
                    <option value="int64">int64</option>
                    <option value="string">string</option>
                    <option value="bool">bool</option>
                    <option value="date">date</option>
                    <option value="timestamp">timestamp</option>
                  </select>
                </label>
                <label className="dw-field">
                  <span>Output column (optional)</span>
                  <input value={outputCol} onChange={(e) => setOutputCol(e.target.value)} />
                </label>
              </>
            )}

            {activeOp === "fillna" && (
              <>
                <label className="dw-field">
                  <span>Column</span>
                  <select value={colA} onChange={(e) => setColA(e.target.value)}>
                    {colNames.map((c) => (
                      <option key={c} value={c}>
                        {c}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="dw-field">
                  <span>Strategy</span>
                  <select value={fillStrategy} onChange={(e) => setFillStrategy(e.target.value)}>
                    <option value="zero">zero</option>
                    <option value="constant">constant</option>
                    <option value="mean">mean</option>
                    <option value="median">median</option>
                    <option value="mode">mode</option>
                  </select>
                </label>
                {fillStrategy === "constant" && (
                  <label className="dw-field">
                    <span>Value</span>
                    <input value={fillValue} onChange={(e) => setFillValue(e.target.value)} />
                  </label>
                )}
              </>
            )}

            {activeOp === "regex" && (
              <>
                <label className="dw-field">
                  <span>Column</span>
                  <select value={colA} onChange={(e) => setColA(e.target.value)}>
                    {colNames.map((c) => (
                      <option key={c} value={c}>
                        {c}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="dw-field">
                  <span>Mode</span>
                  <select value={regexMode} onChange={(e) => setRegexMode(e.target.value)}>
                    <option value="extract">extract</option>
                    <option value="replace">replace</option>
                  </select>
                </label>
                <label className="dw-field">
                  <span>Pattern</span>
                  <input value={regexPattern} onChange={(e) => setRegexPattern(e.target.value)} />
                </label>
                {regexMode === "replace" && (
                  <label className="dw-field">
                    <span>Replacement</span>
                    <input
                      value={regexReplacement}
                      onChange={(e) => setRegexReplacement(e.target.value)}
                    />
                  </label>
                )}
                <label className="dw-field">
                  <span>Output column (optional)</span>
                  <input value={outputCol} onChange={(e) => setOutputCol(e.target.value)} />
                </label>
              </>
            )}

            {activeOp === "window" && (
              <>
                <label className="dw-field">
                  <span>Function</span>
                  <select value={winFunc} onChange={(e) => setWinFunc(e.target.value)}>
                    <option value="row_number">row_number</option>
                    <option value="rank">rank</option>
                    <option value="dense_rank">dense_rank</option>
                    <option value="lag">lag</option>
                    <option value="lead">lead</option>
                    <option value="cumsum">cumsum</option>
                    <option value="rolling_mean">rolling_mean</option>
                  </select>
                </label>
                <label className="dw-field">
                  <span>Partition by</span>
                  <select value={colA} onChange={(e) => setColA(e.target.value)}>
                    {colNames.map((c) => (
                      <option key={c} value={c}>
                        {c}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="dw-field">
                  <span>Order by</span>
                  <select value={colC} onChange={(e) => setColC(e.target.value)}>
                    {colNames.map((c) => (
                      <option key={c} value={c}>
                        {c}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="dw-field">
                  <span>Output column</span>
                  <input value={outputCol} onChange={(e) => setOutputCol(e.target.value)} />
                </label>
              </>
            )}

            {activeOp === "union" && (
              <>
                <label className="dw-field">
                  <span>Second table</span>
                  <select value={rightNode} onChange={(e) => setRightNode(e.target.value)}>
                    {nodes.map((n) => (
                      <option key={n.id} value={n.id}>
                        {n.id}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="dw-field">
                  <span>Mode</span>
                  <select value={unionMode} onChange={(e) => setUnionMode(e.target.value)}>
                    <option value="strict">strict</option>
                    <option value="diagonal">diagonal</option>
                  </select>
                </label>
              </>
            )}

            {activeOp === "deduplicate" && (
              <>
                <label className="dw-field">
                  <span>Key column (subset)</span>
                  <select value={colA} onChange={(e) => setColA(e.target.value)}>
                    {colNames.map((c) => (
                      <option key={c} value={c}>
                        {c}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="dw-field">
                  <span>Order by (optional)</span>
                  <select value={colB} onChange={(e) => setColB(e.target.value)}>
                    <option value="">(input order)</option>
                    {colNames.map((c) => (
                      <option key={c} value={c}>
                        {c}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="dw-field">
                  <span>Keep</span>
                  <select value={dedupKeep} onChange={(e) => setDedupKeep(e.target.value)}>
                    <option value="first">first</option>
                    <option value="last">last</option>
                  </select>
                </label>
                <label className="dw-field">
                  <span>Descending</span>
                  <input
                    type="checkbox"
                    checked={sortDesc}
                    onChange={(e) => setSortDesc(e.target.checked)}
                  />
                </label>
              </>
            )}

            {activeOp === "sort" && (
              <>
                <label className="dw-field">
                  <span>Sort by</span>
                  <select value={colA} onChange={(e) => setColA(e.target.value)}>
                    {colNames.map((c) => (
                      <option key={c} value={c}>
                        {c}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="dw-field">
                  <span>Descending</span>
                  <input
                    type="checkbox"
                    checked={sortDesc}
                    onChange={(e) => setSortDesc(e.target.checked)}
                  />
                </label>
                <label className="dw-field">
                  <span>Nulls last</span>
                  <input
                    type="checkbox"
                    checked={sortNullsLast}
                    onChange={(e) => setSortNullsLast(e.target.checked)}
                  />
                </label>
              </>
            )}

            <div className="dw-op-form__actions">
              <button
                type="button"
                className="dw-btn dw-btn--secondary"
                disabled={busy}
                onClick={() => onPreviewStep(buildNodePayload())}
              >
                Preview
              </button>
              <button
                type="button"
                className="dw-btn dw-btn--primary"
                disabled={busy}
                onClick={() => {
                  onApplyStep(buildNodePayload());
                  setActiveOp(null);
                  setExprValidation(null);
                }}
              >
                Apply
              </button>
              {preview && (
                <button
                  type="button"
                  className="dw-btn dw-btn--ghost"
                  disabled={busy}
                  onClick={onDiscardPreview}
                >
                  Discard
                </button>
              )}
            </div>
          </div>
        )}
      </section>

      <section className="dw-sidebar-section dw-steps-section">
        <div className="dw-sidebar-section__head">
          <span className="dw-section-title">CLEANING STEPS</span>
          <span className="dw-muted-count">{nodes.length}</span>
        </div>
        <ol className="dw-steps-list">
          {nodes.map((node, index) => {
            const isSelected = node.id === selectedNodeId;
            return (
              <li
                key={node.id}
                className={`dw-step-row ${isSelected ? "is-selected" : ""}`}
              >
                <button
                  type="button"
                  className="dw-step-row__btn"
                  onClick={() => onSelectNode(node.id)}
                >
                  <span className="dw-step-row__idx">{index + 1}.</span>
                  <span className="dw-step-row__info">
                    <span className="dw-step-row__name">{node.id}</span>
                    <span className="dw-step-row__meta">
                      <span className={`dw-dot dw-dot--${node.status}`} aria-hidden="true" />
                      {node.op} · {statusLabel(node.status)}
                    </span>
                  </span>
                </button>
                {node.op !== "source" && (
                  <button
                    type="button"
                    className="dw-icon-btn dw-step-row__delete"
                    aria-label={`Delete step ${node.id}`}
                    title={`Delete ${node.id}`}
                    onClick={() => onDeleteNode(node.id)}
                    disabled={busy}
                  >
                    <Trash2 size={13} />
                  </button>
                )}
              </li>
            );
          })}
        </ol>
      </section>
    </aside>
  );
}
