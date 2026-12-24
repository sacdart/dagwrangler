import {
  Background,
  Controls,
  Handle,
  MarkerType,
  type Node,
  type NodeProps,
  Position,
  ReactFlow,
  type Edge,
} from "@xyflow/react";
import { LayoutGrid, Play, Table2 } from "lucide-react";
import { useMemo, useState } from "react";

import type { EdgeSummary, NodeSummary } from "../types/workbench";
import { formatCompactNumber, formatPercent, statusLabel } from "../utils/format";

interface DagNodeData extends Record<string, unknown> {
  node: NodeSummary;
  selected: boolean;
}

function DagNodeCard({ data }: NodeProps<Node<DagNodeData>>) {
  const { node, selected } = data;
  const expansion =
    typeof node.metrics.row_expansion_ratio === "number"
      ? `${node.metrics.row_expansion_ratio.toFixed(2)}x`
      : null;
  const orphanRatio =
    typeof node.metrics.orphan_left_ratio === "number" && node.metrics.orphan_left_ratio > 0
      ? `${formatPercent(node.metrics.orphan_left_ratio)} orphans`
      : null;

  return (
    <div
      className={`dw-dag-card dw-dag-card--${node.status} ${selected ? "is-selected" : ""}`}
      data-testid={`dag-node-${node.id}`}
    >
      <Handle type="target" position={Position.Left} className="dw-dag-handle" />
      <div className="dw-dag-card__header">
        <span className="dw-dag-card__title">
          <Table2 size={13} aria-hidden="true" />
          {node.id}
        </span>
        <span className={`dw-mini-badge dw-mini-badge--${node.status}`}>
          {statusLabel(node.status)}
        </span>
      </div>
      <div className="dw-dag-card__meta">
        <span>{node.op}</span>
        <span>
          {formatCompactNumber(node.rows)} rows · {node.cols} cols
        </span>
      </div>
      {(expansion || orphanRatio) && (
        <div className="dw-dag-card__metrics">
          {expansion && <span>{expansion}</span>}
          {orphanRatio && <span className="dw-dag-card__warn">{orphanRatio}</span>}
        </div>
      )}
      <Handle type="source" position={Position.Right} className="dw-dag-handle" />
    </div>
  );
}

const NODE_TYPES = { dagCard: DagNodeCard };

function computeLayeredPositions(
  nodes: NodeSummary[],
  edges: EdgeSummary[],
): Map<string, { x: number; y: number }> {
  const depth = new Map<string, number>();
  const nodeMap = new Map(nodes.map((n) => [n.id, n]));
  const visiting = new Set<string>();

  const getDepth = (id: string): number => {
    const cached = depth.get(id);
    if (cached !== undefined) {
      return cached;
    }
    if (visiting.has(id)) {
      return 0;
    }
    visiting.add(id);
    const node = nodeMap.get(id);
    const d =
      node && node.inputs.length > 0
        ? Math.max(...node.inputs.map((inp) => getDepth(inp) + 1))
        : 0;
    visiting.delete(id);
    depth.set(id, d);
    return d;
  };

  for (const n of nodes) {
    getDepth(n.id);
  }

  const byLayer = new Map<number, NodeSummary[]>();
  for (const n of nodes) {
    const d = depth.get(n.id) ?? 0;
    const list = byLayer.get(d) ?? [];
    list.push(n);
    byLayer.set(d, list);
  }

  const positions = new Map<string, { x: number; y: number }>();
  const colGap = 270;
  const rowGap = 135;

  for (const [layer, layerNodes] of byLayer.entries()) {
    const totalHeight = (layerNodes.length - 1) * rowGap;
    layerNodes.forEach((n, idx) => {
      positions.set(n.id, {
        x: layer * colGap + 40,
        y: idx * rowGap - totalHeight / 2 + 180,
      });
    });
  }

  void edges;
  return positions;
}

export interface DagDiagramProps {
  nodes: NodeSummary[];
  edges: EdgeSummary[];
  selectedNodeId: string;
  onSelectNode: (nodeId: string) => void;
  onRunFullAudit: () => void;
  busy: boolean;
}

export function DagDiagram({
  nodes,
  edges,
  selectedNodeId,
  onSelectNode,
  onRunFullAudit,
  busy,
}: DagDiagramProps) {
  const [layoutSeed, setLayoutSeed] = useState(0);

  const flowNodes = useMemo<Node<DagNodeData>[]>(() => {
    const positions = computeLayeredPositions(nodes, edges);
    return nodes.map((node) => ({
      id: node.id,
      type: "dagCard",
      position: positions.get(node.id) ?? { x: 40, y: 120 },
      data: {
        node,
        selected: node.id === selectedNodeId,
      },
    }));
    // layoutSeed intentionally triggers fresh auto-layout coordinates
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [nodes, edges, selectedNodeId, layoutSeed]);

  const flowEdges = useMemo<Edge[]>(() => {
    const nodeById = new Map(nodes.map((n) => [n.id, n]));
    return edges.map((e) => {
      const srcRows = nodeById.get(e.source)?.rows;
      return {
        id: e.id,
        source: e.source,
        target: e.target,
        label: srcRows !== undefined ? formatCompactNumber(srcRows) : undefined,
        markerEnd: { type: MarkerType.ArrowClosed },
        className: "dw-dag-edge",
      };
    });
  }, [edges, nodes]);

  return (
    <div className="dw-diagram-panel" data-testid="dw-dag-diagram">
      <div className="dw-diagram-toolbar">
        <button
          type="button"
          className="dw-btn dw-btn--secondary"
          onClick={() => setLayoutSeed((s) => s + 1)}
        >
          <LayoutGrid size={13} aria-hidden="true" />
          Auto Layout
        </button>
        <button
          type="button"
          className="dw-btn dw-btn--secondary"
          onClick={onRunFullAudit}
          disabled={busy}
        >
          <Play size={13} aria-hidden="true" />
          Run Full Audit
        </button>
      </div>
      <div className="dw-diagram-canvas">
        <ReactFlow
          key={layoutSeed}
          nodes={flowNodes}
          edges={flowEdges}
          nodeTypes={NODE_TYPES}
          onNodeClick={(_, n) => onSelectNode(n.id)}
          fitView
          proOptions={{ hideAttribution: true }}
        >
          <Background gap={16} size={1} />
          <Controls showInteractive={false} />
        </ReactFlow>
      </div>
    </div>
  );
}
