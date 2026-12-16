// Runs static/chart.js's `wrapped(texts, measure, room)` on each case given,
// for tests/test_wrapped_fuzz.py. The script is loaded into a vm context of
// its own with only what its top level touches (`document`'s listener); a
// case's `measure` is a monospace one, `advance` px per character.
//
// Input (stdin, JSON):
//
//     {
//       "script": "<path of chart.js>",
//       "cases": [
//         {
//           "texts": ["..."],
//           "room": 238,
//           "advance": 6.62
//         }
//       ]
//     }
//
// Output (stdout, JSON): per case, its lines, or `{"timeout": true}` where
// the call ran past 250 ms (a loop that never ends: a case takes a few ms),
// or `{"error": "..."}`.

"use strict";

const fs = require("node:fs");
const vm = require("node:vm");

const input = JSON.parse(fs.readFileSync(0, "utf8"));
const context = vm.createContext({
  document: { addEventListener() {}, querySelectorAll: () => [] },
  window: {},
  console,
});
vm.runInContext(fs.readFileSync(input.script, "utf8"), context);
const out = input.cases.map((one) => {
  context.__case = one;
  try {
    const said = vm.runInContext(
      // A room the JSON can't carry (NaN) comes as null.
      "JSON.stringify(wrapped(__case.texts, (t) => t.length * __case.advance, __case.room === null ? NaN : __case.room))",
      context,
      { timeout: 250 },
    );
    return { lines: JSON.parse(said) };
  } catch (error) {
    if (error && error.code === "ERR_SCRIPT_EXECUTION_TIMEOUT") return { timeout: true };
    return { error: String(error) };
  }
});
process.stdout.write(JSON.stringify(out));
