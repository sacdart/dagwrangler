import { ArrowRight, ChevronDown, ChevronRight } from "lucide-react";
import { useState } from "react";

import type { NodeSummary } from "../types/workbench";
import { statusLabel } from "../utils/format";

export interface LineageStripProps {
  nodes: NodeSummary[];
  selectedNodeId: string;
  onSelectNode: (nodeId: string) => void;
}

export function LineageStrip({
  nodes,
  selectedNodeId,
  onSelectNode,
}: LineageStripProps) {
  const [collapsed, setCollapsed] = useState(false);

  return (
    <div className="dw-lineage" data-testid="dw-lineage-strip">
      <button
        type="button"
        className="dw-lineage__toggle"
        onClick={() => setCollapsed((prev) => !prev)}
        aria-expanded={!collapsed}
        aria-label="Toggle lineage strip"
      >
        {collapsed ? <ChevronRight size={13} /> : <ChevronDown size={13} />}
        {collapsed && <span className="dw-lineage__label">Lineage ({nodes.length})</span>}
      </button>
      {!collapsed && (
        <div className="dw-lineage__track">
          {nodes.map((node, index) => {
            const isSelected = node.id === selectedNodeId;
            return (
              <div key={node.id} className="dw-lineage__item">
                {index > 0 && (
                  <ArrowRight size={12} className="dw-lineage__arrow" aria-hidden="true" />
                )}
                <button
                  type="button"
                  className={`dw-lineage__node ${isSelected ? "is-selected" : ""}`}
                  onClick={() => onSelectNode(node.id)}
                >
                  <span className="dw-lineage__node-name">{node.id}</span>
                  {node.status !== "pass" && (
                    <span className={`dw-mini-badge dw-mini-badge--${node.status}`}>
                      {statusLabel(node.status)}
                    </span>
                  )}
                </button>
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
}
