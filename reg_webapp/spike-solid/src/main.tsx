import { render } from "@solidjs/web";
import "@ui-sdk/core/layer.css";
import "../../frontend/src/tokens.css";
import "./spike.css";
import { App } from "./App";
import { Control, controllers } from "./Control";

(globalThis as { __control?: unknown }).__control = controllers;
render(() => (location.pathname === "/control" ? <Control /> : <App />), document.getElementById("root")!);
