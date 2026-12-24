import {
  Background,
  Controls,
  type Edge,
  type Node,
  ReactFlow,
} from "@xyflow/react";
import { AlertTriangle, CheckCircle2, GitBranch, XCircle } from "lucide-react";

const INITIAL_NODES: Node[] = [
  {
    id: "source-1",
    position: { x: 80, y: 150 },
    data: { label: "source: orders" },
    type: "input",
  },
  {
    id: "join-1",
    position: { x: 340, y: 150 },
    data: { label: "join: orders × users" },
    type: "output",
  },
];

const INITIAL_EDGES: Edge[] = [
  {
    id: "e-source-1-join-1",
    source: "source-1",
    target: "join-1",
    animated: true,
  },
];

export interface AppProps {
  specSummary?: string;
}

export function App({ specSummary }: AppProps) {
  return (
    <div className="dagwrangler-root" data-testid="dagwrangler-root">
      <header className="dagwrangler-header">
        <div className="dagwrangler-brand">
          <GitBranch size={16} aria-hidden="true" />
          <span>dagwrangler</span>
          <span className="dagwrangler-subtitle">
            {specSummary ?? "Audited DAG pipeline shell"}
          </span>
        </div>
        <div className="dagwrangler-badges" aria-label="Audit gate legend">
          <span className="dagwrangler-badge dagwrangler-badge--pass">
            <CheckCircle2 size={12} aria-hidden="true" />
            Pass
          </span>
          <span className="dagwrangler-badge dagwrangler-badge--warn">
            <AlertTriangle size={12} aria-hidden="true" />
            Warn
          </span>
          <span className="dagwrangler-badge dagwrangler-badge--fail">
            <XCircle size={12} aria-hidden="true" />
            Fail
          </span>
        </div>
      </header>
      <main className="dagwrangler-canvas">
        <ReactFlow
          nodes={INITIAL_NODES}
          edges={INITIAL_EDGES}
          fitView
          proOptions={{ hideAttribution: true }}
        >
          <Background />
          <Controls />
        </ReactFlow>
      </main>
    </div>
  );
}
