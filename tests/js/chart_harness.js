// A harness for the pages' scripts under a small DOM built from the server's own
// HTML: the alert page's (gregoreo/query/adapters/http/static/chart.js, run by
// tests/test_chart_js.py) and the status page's motion (static/shard.js, run
// by tests/test_shard_js.py, whose stale-page rule has its own harness,
// tests/js/shard_harness.js), under node, with no browser.
//
// Input (stdin), JSON:
//   {
//     "script": "<path to the script>" or ["<path>", ...] (run in order, one
//               window, as a page's deferred scripts run),
//     "scenarios": [
//       {
//         "body": [<node>, ...],
//         "rect": {"width": 1600, "height": 440},
//         "reduced": false,
//         "storage": {"key": "value"},
//         "steps": [<step>, ...]
//       }
//     ]
//   }
// A node is {"tag", "attrs", "children"} or {"text"}: the page's own elements
// as the server rendered them (tests/board_tools.py, `as_json`). Output
// (stdout), JSON: per scenario, the answers of its steps that answer, in order.
//
// Each scenario runs the script(s) afresh (vm.runInNewContext) against a
// document of its own, built from `body`; then DOMContentLoaded and load fire.
//
// `storage` is window.localStorage's content as the page loads (getItem,
// setItem, removeItem; values kept as strings); absent, it starts empty;
// null, reading window.localStorage throws, as a browser's does where
// storage is refused (a SecurityError). Times run in the zone of node's own
// TZ (the test sets it), through Date and Intl.
//
// A target is [selector, index]: the index-th element the selector matches in
// the document, or [selector, index, inner] for the first match of `inner`
// within it.
//
// Steps:
//   ["pointer", target, clientX, clientY?]  pointermove (bubbles) at clientX,
//                                 clientY (0 when not given)
//   ["leave", target]             pointerleave (does not bubble), then pointerout
//   ["focus", target]             focus (does not bubble), then focusin
//   ["blur", target]              blur, then focusout
//   ["key", target, key]          keydown (bubbles) with `key`
//   ["click", target]             click (bubbles)
//   ["advance"]                   runs pending timers, earliest first, until the
//                                 set of hidden elements changes or none is
//                                 left; answers {"ran": timers run}
//   ["query", selector, scope?]   answers every match (within the scope target,
//                                 when given) as {"attrs", "text", "hidden"}:
//                                 `hidden` when it or an ancestor has data-hidden
//   ["pending"]                   answers the number of pending timers
//   ["storage"]                   answers localStorage's content (an object of
//                                 strings), or null where it is refused
//   ["prepend", target, node]     htmx inserting new content: `node` becomes
//                                 the target's first child (an `afterbegin`
//                                 swap, the timeline's new rows), then
//                                 htmx:load fires on it (bubbles; detail
//                                 {elt}), as htmx's settle does
//   ["sse", type, data, id?]      a stream message `type`, as htmx's SSE extension
//                                 (static/sse.js, `registerSSE`) passes it on
//                                 to each element that listens to it, detail
//                                 {type, data, lastEventId}:
//                                 - an [sse-swap] naming `type` (its comma
//                                   list): htmx:sseBeforeMessage (bubbles,
//                                   cancelable); unless cancelled, htmx swaps
//                                   `data` into it (recorded, see "swaps"),
//                                   then htmx:sseMessage (bubbles);
//                                 - an [hx-trigger] naming `sse:<type>`: the
//                                   event `sse:<type>`, then htmx:sseMessage
//                                   (both bubble); nothing is swapped.
//                                 With no such element, nothing happens.
//   ["swaps"]                     answers each swap a stream message handed to
//                                 htmx so far, in order, as {"type", "attrs"}
//                                 (the swapping element's): out-of-band parts
//                                 included, htmx swaps whatever its hx-swap
//   ["oob", node]                 an out-of-band swap as htmx 2 does it: the
//                                 element whose id is `node`'s gets
//                                 htmx:oobBeforeSwap (bubbles; detail
//                                 {shouldSwap, target, fragment}), is replaced
//                                 by `node` when shouldSwap stays true, and the
//                                 new element gets htmx:oobAfterSwap (bubbles,
//                                 the same detail), then htmx:load (bubbles;
//                                 detail {elt}), as htmx's settle does
//
// A query's answer also holds each element's inline style as the script set it
// (`style`, by property name: {"view-transition-name": "…"}), whether through
// `el.style.viewTransitionName = …` or `el.style.setProperty(…)`.
//
// The DOM is small and plain, and says so: what chart.js may use is listed in
// the task's contract (getAttribute and its kin, querySelector(All) with
// compound selectors and the descendant and child combinators, closest,
// matches, dataset, classList, textContent, children and parents,
// createElementNS, appendChild, addEventListener with { once },
// getBoundingClientRect, getComputedTextLength (a monospace advance of
// 0.6 em per character, at the nearest `font-size`, 16 px where none is
// set), `hidden` (the attribute, reflected), the Event and CustomEvent
// constructors with dispatchEvent, matchMedia,
// setTimeout, setInterval and requestAnimationFrame). `innerHTML`, `outerHTML` and `insertAdjacentHTML`
// throw: the readout writes text, never markup. Attribute names are matched
// without case, as the HTML parser lowers them (the server's `viewBox` is
// read back as `viewbox` by tests/board_tools.py).
//
// Why a DOM of our own and not jsdom or a headless browser: either is a
// dependency to install and pin, and the rule under test is small (which
// point is nearest, what the readout says, which steps are shown). Options
// were a browser (seconds a run, and a download) or this.
"use strict";

const fs = require("fs");
const vm = require("vm");

const SVG = "http://www.w3.org/2000/svg";

function lower(name) {
  return String(name).toLowerCase();
}

class Text {
  constructor(data) {
    this.nodeType = 3;
    this.data = data;
    this.parentNode = null;
  }
  get textContent() {
    return this.data;
  }
  set textContent(value) {
    this.data = String(value);
  }
}

class Listeners {
  constructor() {
    this.byType = new Map();
  }
  add(type, fn, options) {
    const once = typeof options === "object" && options !== null && !!options.once;
    const list = this.byType.get(type) || [];
    if (list.some((l) => l.fn === fn)) return;
    list.push({ fn, once });
    this.byType.set(type, list);
  }
  remove(type, fn) {
    const list = this.byType.get(type) || [];
    this.byType.set(
      type,
      list.filter((l) => l.fn !== fn),
    );
  }
  call(node, event) {
    const list = (this.byType.get(event.type) || []).slice();
    for (const l of list) {
      if (l.once) this.remove(event.type, l.fn);
      event.currentTarget = node;
      if (typeof l.fn === "function") l.fn.call(node, event);
      else l.fn.handleEvent(event);
      if (event.immediateStopped) break;
    }
  }
}

function makeEvent(type, bubbles, extra) {
  return Object.assign(
    {
      type,
      bubbles,
      target: null,
      currentTarget: null,
      defaultPrevented: false,
      stopped: false,
      immediateStopped: false,
      preventDefault() {
        this.defaultPrevented = true;
      },
      stopPropagation() {
        this.stopped = true;
      },
      stopImmediatePropagation() {
        this.stopped = true;
        this.immediateStopped = true;
      },
    },
    extra || {},
  );
}

function dispatch(target, event, window) {
  event.target = target;
  const path = [];
  for (let n = target; n; n = n.parentNode) path.push(n);
  if (event.bubbles) path.push(window);
  for (const node of event.bubbles ? path : [target]) {
    node._listeners.call(node, event);
    if (event.stopped) break;
  }
  return !event.defaultPrevented;
}

// An element's inline style (CSSOM): camelCase properties and setProperty
// write the same declarations, by their hyphenated names.
function makeStyle() {
  const props = new Map();
  const hyphenated = (key) => (key.startsWith("--") ? key : key.replace(/[A-Z]/g, (c) => "-" + c.toLowerCase()));
  const set = (name, value) => {
    if (value === null || value === undefined || value === "") props.delete(name);
    else props.set(name, String(value));
  };
  const api = {
    setProperty: (name, value) => set(name, value),
    getPropertyValue: (name) => props.get(name) || "",
    removeProperty: (name) => {
      const was = props.get(name) || "";
      props.delete(name);
      return was;
    },
    _props: props,
  };
  return new Proxy(api, {
    get(target, key) {
      if (typeof key !== "string") return undefined;
      if (key in target) return target[key];
      return props.get(hyphenated(key)) || "";
    },
    set(_, key, value) {
      set(hyphenated(String(key)), value);
      return true;
    },
  });
}

// Selectors: a list of complex selectors (`,`), each compound selectors joined
// by a descendant (space) or child (`>`) combinator; a compound is a tag or
// `*`, then any of #id, .class, [attr], [attr=v], [attr="v"], [attr^=v],
// [attr$=v], [attr*=v], [attr~=v].
function parseCompound(text) {
  const out = { tag: null, parts: [] };
  const re = /^(\*|[a-zA-Z][\w-]*)?/;
  let rest = text;
  const m = rest.match(re);
  if (m && m[1]) {
    out.tag = m[1] === "*" ? null : lower(m[1]);
    rest = rest.slice(m[0].length);
  }
  while (rest.length) {
    let found;
    if ((found = rest.match(/^#([\w-]+)/))) out.parts.push(["id", found[1]]);
    else if ((found = rest.match(/^\.([\w-]+)/))) out.parts.push(["class", found[1]]);
    else if ((found = rest.match(/^\[\s*([\w:-]+)\s*(?:([~^$*]?=)\s*("([^"]*)"|'([^']*)'|[^\]\s]+))?\s*\]/))) {
      const value = found[4] !== undefined ? found[4] : found[5] !== undefined ? found[5] : found[3];
      out.parts.push(["attr", lower(found[1]), found[2] || null, value]);
    } else throw new Error("selector not supported by the harness: " + text);
    rest = rest.slice(found[0].length);
  }
  return out;
}

function parseSelector(text) {
  return text.split(",").map((one) => {
    const tokens = one.trim().replace(/\s*>\s*/g, " > ").split(/\s+/);
    const chain = [];
    let combinator = " ";
    for (const token of tokens) {
      if (token === ">") {
        combinator = ">";
        continue;
      }
      chain.push({ combinator, compound: parseCompound(token) });
      combinator = " ";
    }
    return chain;
  });
}

function matchCompound(el, c) {
  if (!(el instanceof Element)) return false;
  if (c.tag && el.localName !== c.tag) return false;
  for (const p of c.parts) {
    if (p[0] === "id" && el.getAttribute("id") !== p[1]) return false;
    if (p[0] === "class" && !el.classList.contains(p[1])) return false;
    if (p[0] === "attr") {
      const v = el.getAttribute(p[1]);
      if (v === null) return false;
      const want = p[3];
      if (p[2] === "=" && v !== want) return false;
      if (p[2] === "^=" && !v.startsWith(want)) return false;
      if (p[2] === "$=" && !v.endsWith(want)) return false;
      if (p[2] === "*=" && !v.includes(want)) return false;
      if (p[2] === "~=" && !v.split(/\s+/).includes(want)) return false;
    }
  }
  return true;
}

function matchChain(el, chain, i) {
  if (!matchCompound(el, chain[i].compound)) return false;
  if (i === 0) return true;
  if (chain[i].combinator === ">") {
    return !!el.parentNode && matchChain(el.parentNode, chain, i - 1);
  }
  for (let n = el.parentNode; n; n = n.parentNode) {
    if (matchChain(n, chain, i - 1)) return true;
  }
  return false;
}

function matches(el, selector) {
  return parseSelector(selector).some((chain) => matchChain(el, chain, chain.length - 1));
}

class Element {
  constructor(doc, tag, svg) {
    this.nodeType = 1;
    this.ownerDocument = doc;
    this.localName = lower(tag);
    this.namespaceURI = svg ? SVG : "http://www.w3.org/1999/xhtml";
    this.tagName = svg ? this.localName : this.localName.toUpperCase();
    this.nodeName = this.tagName;
    this._attrs = new Map();
    this.childNodes = [];
    this.parentNode = null;
    this._listeners = new Listeners();
    this.style = makeStyle();
    const self = this;
    this.dataset = new Proxy(
      {},
      {
        get(_, key) {
          if (typeof key !== "string") return undefined;
          return self.getAttribute("data-" + key.replace(/[A-Z]/g, (c) => "-" + c.toLowerCase())) ?? undefined;
        },
        set(_, key, value) {
          self.setAttribute("data-" + key.replace(/[A-Z]/g, (c) => "-" + c.toLowerCase()), value);
          return true;
        },
        deleteProperty(_, key) {
          self.removeAttribute("data-" + key.replace(/[A-Z]/g, (c) => "-" + c.toLowerCase()));
          return true;
        },
        has(_, key) {
          return self.hasAttribute("data-" + String(key).replace(/[A-Z]/g, (c) => "-" + c.toLowerCase()));
        },
      },
    );
    this.classList = {
      contains: (c) => (self.getAttribute("class") || "").split(/\s+/).includes(c),
      add: (...cs) => {
        const now = (self.getAttribute("class") || "").split(/\s+/).filter(Boolean);
        for (const c of cs) if (!now.includes(c)) now.push(c);
        self.setAttribute("class", now.join(" "));
      },
      remove: (...cs) => {
        const now = (self.getAttribute("class") || "").split(/\s+/).filter((c) => c && !cs.includes(c));
        self.setAttribute("class", now.join(" "));
      },
      toggle: (c, force) => {
        const has = self.classList.contains(c);
        const want = force === undefined ? !has : !!force;
        if (want && !has) self.classList.add(c);
        if (!want && has) self.classList.remove(c);
        return want;
      },
    };
  }
  get id() {
    return this.getAttribute("id") || "";
  }
  get className() {
    return this.getAttribute("class") || "";
  }
  get children() {
    return this.childNodes.filter((n) => n instanceof Element);
  }
  get firstChild() {
    return this.childNodes[0] || null;
  }
  get firstElementChild() {
    return this.children[0] || null;
  }
  get parentElement() {
    return this.parentNode instanceof Element ? this.parentNode : null;
  }
  // `hidden` reflects the attribute, as a browser's does.
  get hidden() {
    return this.hasAttribute("hidden");
  }
  set hidden(value) {
    this.toggleAttribute("hidden", !!value);
  }
  // `value` reflects the attribute too (a button's, here).
  get value() {
    return this.getAttribute("value") || "";
  }
  set value(v) {
    this.setAttribute("value", v);
  }
  get isConnected() {
    let n = this;
    while (n.parentNode) n = n.parentNode;
    return n === this.ownerDocument;
  }
  getAttribute(name) {
    const v = this._attrs.get(lower(name));
    return v === undefined ? null : v;
  }
  setAttribute(name, value) {
    this._attrs.set(lower(name), String(value));
  }
  hasAttribute(name) {
    return this._attrs.has(lower(name));
  }
  removeAttribute(name) {
    this._attrs.delete(lower(name));
  }
  toggleAttribute(name, force) {
    const has = this.hasAttribute(name);
    const want = force === undefined ? !has : !!force;
    if (want && !has) this.setAttribute(name, "");
    if (!want && has) this.removeAttribute(name);
    return want;
  }
  getAttributeNames() {
    return [...this._attrs.keys()];
  }
  get textContent() {
    return this.childNodes.map((n) => n.textContent).join("");
  }
  set textContent(value) {
    for (const n of this.childNodes) n.parentNode = null;
    this.childNodes = [];
    const text = String(value);
    if (text) this.appendChild(new Text(text));
  }
  set innerHTML(_) {
    throw new Error("innerHTML is not allowed: write text");
  }
  get innerHTML() {
    throw new Error("innerHTML is not allowed: read text");
  }
  set outerHTML(_) {
    throw new Error("outerHTML is not allowed");
  }
  insertAdjacentHTML() {
    throw new Error("insertAdjacentHTML is not allowed");
  }
  appendChild(node) {
    if (node.parentNode) node.parentNode.removeChild(node);
    node.parentNode = this;
    this.childNodes.push(node);
    return node;
  }
  append(...nodes) {
    for (const n of nodes) this.appendChild(typeof n === "string" ? new Text(n) : n);
  }
  insertBefore(node, before) {
    if (before === null || before === undefined) return this.appendChild(node);
    if (node.parentNode) node.parentNode.removeChild(node);
    const i = this.childNodes.indexOf(before);
    node.parentNode = this;
    this.childNodes.splice(i, 0, node);
    return node;
  }
  removeChild(node) {
    this.childNodes = this.childNodes.filter((n) => n !== node);
    node.parentNode = null;
    return node;
  }
  remove() {
    if (this.parentNode) this.parentNode.removeChild(this);
  }
  replaceChildren(...nodes) {
    this.textContent = "";
    this.append(...nodes);
  }
  contains(node) {
    for (let n = node; n; n = n.parentNode) if (n === this) return true;
    return false;
  }
  *descendants() {
    for (const child of this.children) {
      yield child;
      yield* child.descendants();
    }
  }
  querySelectorAll(selector) {
    return [...this.descendants()].filter((el) => matches(el, selector));
  }
  querySelector(selector) {
    return this.querySelectorAll(selector)[0] || null;
  }
  matches(selector) {
    return matches(this, selector);
  }
  closest(selector) {
    for (let n = this; n instanceof Element; n = n.parentNode) if (matches(n, selector)) return n;
    return null;
  }
  addEventListener(type, fn, options) {
    this._listeners.add(type, fn, options);
  }
  removeEventListener(type, fn) {
    this._listeners.remove(type, fn);
  }
  dispatchEvent(event) {
    return dispatch(this, event, this.ownerDocument.defaultView);
  }
  getComputedTextLength() {
    let size = 16;
    for (let el = this; el; el = el.parentNode) {
      const said = el.getAttribute && el.getAttribute("font-size");
      if (said) {
        size = parseFloat(said);
        break;
      }
    }
    return this.textContent.length * 0.6 * size;
  }
  getBoundingClientRect() {
    const r = this.ownerDocument._rect;
    return { left: 0, top: 0, x: 0, y: 0, width: r.width, height: r.height, right: r.width, bottom: r.height };
  }
  get clientWidth() {
    return this.ownerDocument._rect.width;
  }
  get clientHeight() {
    return this.ownerDocument._rect.height;
  }
  focus() {
    this.ownerDocument.activeElement = this;
    dispatch(this, makeEvent("focus", false), this.ownerDocument.defaultView);
    dispatch(this, makeEvent("focusin", true), this.ownerDocument.defaultView);
  }
  blur() {
    dispatch(this, makeEvent("blur", false), this.ownerDocument.defaultView);
    dispatch(this, makeEvent("focusout", true), this.ownerDocument.defaultView);
  }
  setPointerCapture() {}
  releasePointerCapture() {}
}

class Document {
  constructor(rect) {
    this.nodeType = 9;
    this._rect = rect;
    this._listeners = new Listeners();
    this.parentNode = null;
    this.readyState = "loading";
    this.documentElement = new Element(this, "html", false);
    this.documentElement.parentNode = this;
    this.body = new Element(this, "body", false);
    this.documentElement.appendChild(this.body);
    this.activeElement = this.body;
    this.defaultView = null;
  }
  createElement(tag) {
    return new Element(this, tag, false);
  }
  createElementNS(ns, tag) {
    return new Element(this, tag, ns === SVG);
  }
  createTextNode(text) {
    return new Text(text);
  }
  getElementById(id) {
    return this.documentElement.querySelector("#" + id);
  }
  querySelectorAll(selector) {
    return [this.documentElement, ...this.documentElement.descendants()].filter((el) => matches(el, selector));
  }
  querySelector(selector) {
    return this.querySelectorAll(selector)[0] || null;
  }
  addEventListener(type, fn, options) {
    this._listeners.add(type, fn, options);
  }
  removeEventListener(type, fn) {
    this._listeners.remove(type, fn);
  }
  dispatchEvent(event) {
    return dispatch(this, event, this.defaultView);
  }
}

function build(doc, node, parent, svg) {
  if ("text" in node) {
    parent.appendChild(new Text(node.text));
    return;
  }
  const inSvg = svg || lower(node.tag) === "svg";
  const el = new Element(doc, node.tag, inSvg);
  for (const [k, v] of Object.entries(node.attrs || {})) el.setAttribute(k, v);
  parent.appendChild(el);
  for (const child of node.children || []) build(doc, child, el, inSvg);
}

function hidden(el) {
  for (let n = el; n instanceof Element; n = n.parentNode) if (n.hasAttribute("data-hidden")) return true;
  return false;
}

function hiddenSet(doc) {
  return doc
    .querySelectorAll("[data-hidden]")
    .map((el) => doc.querySelectorAll("*").indexOf(el))
    .join(",");
}

function run(source, scenario) {
  const rect = scenario.rect || { width: 800, height: 220 };
  const doc = new Document(rect);
  for (const node of scenario.body) build(doc, node, doc.body, false);

  let now = 0;
  let seq = 0;
  const timers = new Map();
  function schedule(fn, delay, repeat) {
    const id = ++seq;
    timers.set(id, { fn, due: now + Math.max(0, Number(delay) || 0), delay: Math.max(0, Number(delay) || 0), repeat, order: id });
    return id;
  }
  const window = {
    _listeners: new Listeners(),
    parentNode: null,
    document: doc,
    console,
    Math,
    Date,
    JSON,
    Number,
    String,
    Array,
    Object,
    Map,
    Set,
    parseFloat,
    parseInt,
    isFinite,
    isNaN,
    setTimeout: (fn, ms) => schedule(fn, ms, false),
    setInterval: (fn, ms) => schedule(fn, ms, true),
    clearTimeout: (id) => timers.delete(id),
    clearInterval: (id) => timers.delete(id),
    requestAnimationFrame: (fn) => schedule(() => fn(now), 16, false),
    cancelAnimationFrame: (id) => timers.delete(id),
    performance: { now: () => now },
    matchMedia: (query) => ({
      matches: !!scenario.reduced && /prefers-reduced-motion\s*:\s*reduce/.test(query),
      media: query,
      addEventListener() {},
      removeEventListener() {},
      addListener() {},
      removeListener() {},
    }),
    addEventListener(type, fn, options) {
      this._listeners.add(type, fn, options);
    },
    removeEventListener(type, fn) {
      this._listeners.remove(type, fn);
    },
    getComputedStyle: () => ({}),
    Intl,
    // `new Event(type, { bubbles })` and `new CustomEvent(type, { bubbles,
    // detail })`: a script announcing a change of its own (a zone switched)
    // to the others on the page, as a browser's constructors make them.
    Event: function Event(type, init) {
      return makeEvent(type, !!(init && init.bubbles));
    },
    CustomEvent: function CustomEvent(type, init) {
      return makeEvent(type, !!(init && init.bubbles), { detail: init ? init.detail : null });
    },
  };
  const stored = scenario.storage === null ? null : new Map(Object.entries(scenario.storage || {}));
  const storage = {
    getItem: (key) => (stored.has(String(key)) ? stored.get(String(key)) : null),
    setItem: (key, value) => {
      stored.set(String(key), String(value));
    },
    removeItem: (key) => {
      stored.delete(String(key));
    },
  };
  Object.defineProperty(window, "localStorage", {
    get() {
      if (stored === null) throw new Error("SecurityError: storage is refused");
      return storage;
    },
  });
  window.window = window;
  window.self = window;
  window.globalThis = window;
  doc.defaultView = window;

  doc.readyState = "interactive";
  vm.createContext(window);
  for (const one of source) vm.runInContext(one, window);
  dispatch(doc, makeEvent("DOMContentLoaded", true), window);
  doc.readyState = "complete";
  window._listeners.call(window, makeEvent("load", false));

  function target(spec) {
    const [selector, index, inner] = spec;
    const found = doc.querySelectorAll(selector)[index || 0];
    if (!found) throw new Error("no element: " + JSON.stringify(spec));
    if (inner === undefined) return found;
    const within = found.querySelector(inner);
    if (!within) throw new Error("no element: " + JSON.stringify(spec));
    return within;
  }

  const answers = [];
  const swaps = [];
  for (const step of scenario.steps) {
    const [kind, ...args] = step;
    if (kind === "pointer") {
      dispatch(target(args[0]), makeEvent("pointermove", true, { clientX: args[1], clientY: args[2] || 0, pointerType: "mouse" }), window);
    } else if (kind === "leave") {
      const el = target(args[0]);
      dispatch(el, makeEvent("pointerleave", false, { pointerType: "mouse" }), window);
      dispatch(el, makeEvent("pointerout", true, { pointerType: "mouse" }), window);
    } else if (kind === "focus") {
      target(args[0]).focus();
    } else if (kind === "blur") {
      target(args[0]).blur();
    } else if (kind === "key") {
      dispatch(target(args[0]), makeEvent("keydown", true, { key: args[1] }), window);
    } else if (kind === "click") {
      dispatch(target(args[0]), makeEvent("click", true, { button: 0, detail: 1 }), window);
    } else if (kind === "advance") {
      const before = hiddenSet(doc);
      let ran = 0;
      while (timers.size && ran < 10000) {
        const [id, t] = [...timers.entries()].sort((a, b) => a[1].due - b[1].due || a[1].order - b[1].order)[0];
        now = Math.max(now, t.due);
        if (t.repeat) t.due = now + Math.max(1, t.delay);
        else timers.delete(id);
        t.fn();
        ran += 1;
        if (hiddenSet(doc) !== before) break;
      }
      answers.push({ ran });
    } else if (kind === "query") {
      const scope = args[1] ? target(args[1]) : doc;
      answers.push(
        scope.querySelectorAll(args[0]).map((el) => ({
          attrs: Object.fromEntries(el._attrs),
          text: el.textContent,
          hidden: hidden(el),
          style: Object.fromEntries(el.style._props),
        })),
      );
    } else if (kind === "oob") {
      const node = args[0];
      const old = doc.getElementById(node.attrs.id);
      if (!old) throw new Error("no element to swap: #" + node.attrs.id);
      const detail = { shouldSwap: true, target: old, fragment: null };
      dispatch(old, makeEvent("htmx:oobBeforeSwap", true, { detail }), window);
      if (detail.shouldSwap) {
        const holder = new Element(doc, "div", false);
        build(doc, node, holder, false);
        const fresh = holder.childNodes[0];
        old.parentNode.insertBefore(fresh, old);
        old.remove();
        dispatch(fresh, makeEvent("htmx:oobAfterSwap", true, { detail }), window);
        dispatch(fresh, makeEvent("htmx:load", true, { detail: { elt: fresh } }), window);
      }
    } else if (kind === "prepend") {
      const parent = target(args[0]);
      const holder = new Element(doc, "div", false);
      build(doc, args[1], holder, false);
      const fresh = holder.childNodes[0];
      parent.insertBefore(fresh, parent.firstChild);
      dispatch(fresh, makeEvent("htmx:load", true, { detail: { elt: fresh } }), window);
    } else if (kind === "storage") {
      answers.push(stored === null ? null : Object.fromEntries(stored));
    } else if (kind === "sse") {
      // A stream message as htmx's SSE extension passes it on (static/sse.js,
      // `registerSSE`): to each `sse-swap` naming it, which htmx swaps it into
      // unless htmx:sseBeforeMessage is cancelled, and to each `hx-trigger`
      // naming `sse:<type>`, which only fires events. Its detail is the
      // MessageEvent's type, data and lastEventId.
      const [type, data, lastEventId] = args;
      const detail = { type, data, lastEventId: lastEventId || "" };
      const names = (value) => value.split(",").map((part) => part.trim().split(/\s+/)[0]);
      for (const el of doc.querySelectorAll("[sse-swap]")) {
        if (!names(el.getAttribute("sse-swap")).includes(type)) continue;
        if (!dispatch(el, makeEvent("htmx:sseBeforeMessage", true, { detail }), window)) continue;
        swaps.push({ type, attrs: Object.fromEntries(el._attrs) });
        dispatch(el, makeEvent("htmx:sseMessage", true, { detail }), window);
      }
      for (const el of doc.querySelectorAll("[hx-trigger]")) {
        if (!names(el.getAttribute("hx-trigger")).includes("sse:" + type)) continue;
        dispatch(el, makeEvent("sse:" + type, true, { detail }), window);
        dispatch(el, makeEvent("htmx:sseMessage", true, { detail }), window);
      }
    } else if (kind === "swaps") {
      answers.push(swaps.slice());
    } else if (kind === "pending") {
      answers.push(timers.size);
    } else {
      throw new Error("unknown step: " + kind);
    }
  }
  return answers;
}

const input = JSON.parse(fs.readFileSync(0, "utf8"));
const source = [].concat(input.script).map((path) => fs.readFileSync(path, "utf8"));
process.stdout.write(JSON.stringify(input.scenarios.map((s) => run(source, s))));
