import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const css = readFileSync(new URL("../assets/css/main.css", import.meta.url), "utf8");

/** The declarations of the first rule whose selector is exactly `selector`. */
function rule(selector) {
  const m = css.match(new RegExp("(?:^|\\n)" + selector.replace(/[.]/g, "\\.") + "\\s*\\{([^}]*)\\}"));
  assert.ok(m, `rule ${selector} not found`);
  return m[1];
}

// The Trevor widget wrapper is fixed and as large as the invisible closed panel; if it takes pointer events it
// covers the hero buttons on a phone (the "Explore the data" tap bug). Only the button and an open panel may.
test("the Trevor widget wrapper does not catch taps; its button and open panel do", () => {
  assert.match(rule(".trevor-widget"), /pointer-events:\s*none/);
  assert.match(rule(".trevor-fab"), /pointer-events:\s*auto/);
  assert.match(rule(".trevor-panel.open"), /pointer-events:\s*all/);
  assert.match(rule(".trevor-panel"), /pointer-events:\s*none/);
});
