// A harness for the status page's script (gregoreo/query/adapters/http/static/shard.js),
// run by tests/test_shard_js.py under node, with no browser and no htmx.
//
// Input (stdin), JSON:
//   {
//     "script": "<path to shard.js>",
//     "scenarios": [[<step>, ...], ...]
//   }
// Output (stdout), JSON: per scenario, the results of its steps that answer
// something, in order.
//
// Each scenario runs shard.js afresh (vm.runInNewContext), against a document
// of its own: what one scenario leaves behind can't reach the next.
//
// Steps:
//   ["new", name, id?]          an element in the document, #timeline-more unless
//                               `id` says another; a #timeline-more is the one
//                               `getElementById("timeline-more")` returns; any
//                               other id finds the last element made with it
//   ["button", href|null]       what the shown button's hx-get is (null: none)
//   ["request", name]           htmx:beforeRequest for a request whose target is
//                               `name` (fired on the document, as it bubbles there)
//   ["detach", name]            `name` leaves the document (a delta replaced it)
//   ["swap", name, response]    htmx:beforeSwap on `name` (and the document, if
//                               `name` is in it), as htmx fires it for an answer;
//                               answers {"swap": shouldSwap, "target": the name
//                               of the element detail.target is then}
//   ["after", name, outcome]    htmx:afterRequest on `name` (and the document, if
//                               `name` is in it): htmx fires it on the
//                               requesting button, inside `name`, once the
//                               request ends; `outcome` is "ok", "error",
//                               "abort" or "timeout" (htmx fires no beforeSwap
//                               for the last three)
//   ["count", name]             answers {"target": listeners on `name`,
//                               "document": listeners on the document}, of the
//                               htmx events shard.js may listen to
//   ["attrs", name, attrs]      sets `name`'s attributes ({name: value}); an element
//                               with a `hidden` one is hidden
//   ["sse", id, type?, data?]   htmx:sseMessage with lastEventId `id`, the event's type
//                               and its data; answers the body's sse-connect
//   ["hidden", name]            answers whether `name` is hidden
//
// Why real EventTargets: node's EventTarget implements { once }, { signal }
// and removeEventListener as a browser does, and `events.getEventListeners`
// counts what is registered, whichever way the script removes a listener.
// Options were a hand-made stub (it would count what it implements, not what
// a browser does) or a headless browser (a dependency, and seconds a run).
"use strict";

const fs = require("fs");
const vm = require("vm");
const { getEventListeners } = require("events");

const EVENTS = [
  "htmx:beforeRequest",
  "htmx:beforeSwap",
  "htmx:afterRequest",
  "htmx:sseMessage",
  "htmx:sendError",
  "htmx:sendAbort",
  "htmx:timeout",
  "htmx:responseError",
];

function listeners(target) {
  return EVENTS.reduce((sum, type) => sum + getEventListeners(target, type).length, 0);
}

function event(type, detail) {
  const fired = new Event(type);
  fired.detail = detail;
  return fired;
}

function run(source, steps) {
  const doc = new EventTarget();
  const elements = new Map();
  const attributes = {};
  let href = null;
  let shown = null;
  const button = {
    getAttribute: (name) => (name === "hx-get" ? href : null),
    hasAttribute: (name) => name === "hx-get" && href !== null,
  };
  const document = {
    addEventListener: (type, listener, options) => doc.addEventListener(type, listener, options),
    removeEventListener: (type, listener, options) =>
      doc.removeEventListener(type, listener, options),
    body: {
      setAttribute: (name, value) => {
        attributes[name] = String(value);
      },
      getAttribute: (name) => (name in attributes ? attributes[name] : null),
    },
    // The page has one "older facts" button at most, inside #timeline-more.
    querySelector: () => (href === null ? null : button),
    getElementById: (id) =>
      id === "timeline-more" ? shown : [...elements.values()].findLast((e) => e.id === id) || null,
  };
  vm.runInNewContext(source, { document });

  const nameOf = (element) => {
    for (const [name, candidate] of elements) {
      if (candidate === element) return name;
    }
    return null;
  };
  const bubble = (element, type, detail) => {
    element.dispatchEvent(event(type, detail));
    if (element.isConnected) doc.dispatchEvent(event(type, detail));
  };

  const results = [];
  for (const [op, ...args] of steps) {
    if (op === "new") {
      const element = new EventTarget();
      element.id = args[1] === undefined ? "timeline-more" : args[1];
      element.isConnected = true;
      elements.set(args[0], element);
      if (element.id === "timeline-more") shown = element;
    } else if (op === "attrs") {
      const element = elements.get(args[0]);
      element.getAttribute = (name) => (name in args[1] ? args[1][name] : null);
      element.hidden = "hidden" in args[1];
    } else if (op === "hidden") {
      results.push(elements.get(args[0]).hidden);
    } else if (op === "button") {
      href = args[0];
    } else if (op === "request") {
      const target = elements.get(args[0]);
      doc.dispatchEvent(event("htmx:beforeRequest", { target, elt: button }));
    } else if (op === "detach") {
      elements.get(args[0]).isConnected = false;
    } else if (op === "swap") {
      const target = elements.get(args[0]);
      const detail = { serverResponse: args[1], shouldSwap: true, isError: false, target };
      bubble(target, "htmx:beforeSwap", detail);
      results.push({ swap: detail.shouldSwap, target: nameOf(detail.target) });
    } else if (op === "after") {
      const target = elements.get(args[0]);
      const ok = args[1] === "ok";
      bubble(target, "htmx:afterRequest", { target, elt: button, successful: ok, failed: !ok });
    } else if (op === "count") {
      results.push({ target: listeners(elements.get(args[0])), document: listeners(doc) });
    } else if (op === "sse") {
      const [lastEventId, type, data] = args;
      doc.dispatchEvent(event("htmx:sseMessage", { lastEventId, type, data }));
      results.push(document.body.getAttribute("sse-connect"));
    } else {
      throw new Error("unknown step " + op);
    }
  }
  return results;
}

const input = JSON.parse(fs.readFileSync(0, "utf8"));
const source = fs.readFileSync(input.script, "utf8");
process.stdout.write(JSON.stringify(input.scenarios.map((steps) => run(source, steps))));
