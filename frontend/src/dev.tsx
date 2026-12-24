import "@xyflow/react/dist/style.css";
import "./styles.css";

import { StrictMode } from "react";
import { createRoot } from "react-dom/client";

import { App } from "./App";
import { MockTransport } from "./transport";

const container = document.getElementById("root");
if (container) {
  const transport = new MockTransport(true);
  createRoot(container).render(
    <StrictMode>
      <App transport={transport} />
    </StrictMode>,
  );
}
