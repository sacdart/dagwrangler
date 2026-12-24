import "@xyflow/react/dist/style.css";
import "./styles.css";

import { createRoot } from "react-dom/client";

import { App } from "./App";
import type { RenderContext } from "./types/anywidget";

function render({ model, el }: RenderContext) {
  const rawSpec = model.get("pipeline_spec");
  const specSummary =
    typeof rawSpec === "string" && rawSpec !== "{}" ? "Pipeline loaded" : undefined;

  const root = createRoot(el);
  root.render(<App specSummary={specSummary} />);

  return () => {
    root.unmount();
  };
}

export default { render };
