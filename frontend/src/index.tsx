import "@xyflow/react/dist/style.css";
import "./styles.css";

import { createRoot } from "react-dom/client";

import { App } from "./App";
import { AnyWidgetTransport, HttpTransport } from "./transport";
import type { RenderContext } from "./types/anywidget";

function render({ model, el }: RenderContext) {
  const transport = new AnyWidgetTransport(model);
  const root = createRoot(el);
  root.render(<App transport={transport} />);

  return () => {
    root.unmount();
  };
}

export function mountStandalone(
  el: HTMLElement,
  options?: { baseUrl?: string },
): () => void {
  const transport = new HttpTransport(options?.baseUrl ?? "");
  const root = createRoot(el);
  root.render(<App transport={transport} />);

  return () => {
    root.unmount();
  };
}

export default { render };
