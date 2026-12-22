// First: it declares the library's layer before every other style.
import "@ui-sdk/core/layer.css";
import "../src/tokens.css";
import "../src/lib/ui/utilities.css";
import "../src/lib/ui/motion.css";
import { render } from "@solidjs/web";
import { startDraftLifecycle } from "../src/lib/project_store";
import { initRegCore } from "../src/lib/reg_core";
import { App } from "./App";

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
