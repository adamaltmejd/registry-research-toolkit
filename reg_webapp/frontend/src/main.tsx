// First: it declares the library's layer before every other style.
import "@ui-sdk/core/layer.css";
import "./tokens.css";
import "./lib/ui/utilities.css";
import "./lib/ui/motion.css";
import { render } from "@solidjs/web";
import { App } from "./App";
import { startDraftLifecycle } from "./lib/project_store";
import { initRegCore } from "./lib/reg_core";

const target = document.getElementById("app");
if (!target) throw new Error("#app mount point not found");

// reg-core (WASM) checks every draft synchronously, so it loads before the app
// renders.
initRegCore().then(
  () => {
    startDraftLifecycle();
    render(() => <App />, target);
  },
  (error: unknown) => {
    const alert = document.createElement("p");
    alert.setAttribute("role", "alert");
    alert.textContent =
      "The app could not load one of its parts. Reload the page; if this keeps happening, try again later.";
    target.replaceChildren(alert);
    throw error;
  },
);
