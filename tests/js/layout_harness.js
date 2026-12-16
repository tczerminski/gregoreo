// A harness that lays the explorer's pages out in a real browser: headless
// Chrome, driven over the DevTools protocol with node's own WebSocket, one
// browser for the whole run. Used by tests/test_page_boxes.py, which serves
// the pages and judges the answers.
//
// Input (stdin), JSON:
//   {
//     "chrome": "<path to the Chrome or Chromium binary>",
//     "base": "http://127.0.0.1:<port>",
//     "paths": ["/", "/checks/cpu", ...],
//     "widths": [320, 375, 1440, 1920, 2560],
//     "readout": {"/alerts/...": [<data time, ms>, ...]},
//     "zones": [
//       {
//         "name": "utc",
//         "timezone": "Pacific/Kiritimati",
//         "kept": "utc"
//       }
//     ]
//   }
// `kept` is what localStorage `gregoreo.zone` holds as the page loads (null:
// nothing, so the page shows the browser's zone, `timezone`). A zone may
// carry `css`: a stylesheet added after the page's own as it loads (a
// font the page may meet elsewhere, say).
//
// Each page is loaded once per zone, at the first width; the browser is then
// resized to each width in turn and the page measured there (the stylesheet's
// media queries follow the width; the zone's labels were written at load).
//
// Output (stdout), JSON: a list of
//   {
//     "path": "/",
//     "zone": "utc",
//     "width": 320,
//     "overflows": [{"what", "client", "scroll"}],
//     "overlaps": [{"a", "b", "at"}],
//     "crumbs": {"texts": [[top, bottom], ...], "room": true} or null,
//     "columns": [{"list", "cells": {"<class>": [[left, width, content, ch, lines, em], ...]}}],
//     "clipped": [{"what", "client", "scroll", "needs", "line"}],
//     "advance": <the advance of "0" in the path, em>,
//     "readout": [<per chart shown, what probeReadout found>] (paths asked)
//   }
// - `overflows`: every element whose overflow is visible and whose content
//   is wider than its box (scrollWidth > clientWidth), the root included:
//   text running out of its box.
// - `overlaps`: pairs of sibling elements whose painted parts (their boxes'
//   fragments, their texts' line fragments, their pictures) intersect;
//   `at` is the first two that do, [left, top, right, bottom] each.
// - `crumbs`: the top and bottom of each text fragment in the path, and
//   whether its crumbs, as wide as laid out, fit side by side in it.
// - `columns`: for each list of rows (`.rows`), each of its rows' own cells
//   by class: where it starts, how wide it is, how wide what it holds is
//   (its widest line), its font's `ch` (the "0"), the lines its text is laid
//   out on (0 for a cell with no text) and the list's `em`, all in px.
// - `clipped`: every element that cuts its text with an ellipsis, with the
//   width its whole text needs on its line (`needs`: the text, plus what
//   precedes it in the line's item, a crumb's separator) and the line's
//   width (`line`: the content box of the nearest flex or grid container,
//   whose items are the line's parts; else its parent's).

"use strict";

const { spawn } = require("node:child_process");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");

const SLACK = 1;
// One CSS px: subpixel rounding of a box or a glyph run is not an overlap.

function measure(slack) {
  // Inside `measure`: the page runs its source (`toString`), not node's scope.
  // The lines a cell's text is laid out on: the bottoms of its text's line
  // boxes, those closer than half the font size counted as one line (a badge
  // padded on the same line sits a few px off its neighbour's text).
  function lines(cell, size) {
    const bottoms = [];
    const walker = document.createTreeWalker(cell, NodeFilter.SHOW_TEXT);
    for (let node = walker.nextNode(); node; node = walker.nextNode()) {
      if (node.data.trim() === "") continue;
      const range = document.createRange();
      range.selectNodeContents(node);
      for (const r of range.getClientRects()) if (r.width > 0) bottoms.push(r.bottom);
    }
    bottoms.sort((a, b) => a - b);
    let count = 0;
    let last = -Infinity;
    for (const b of bottoms) {
      if (b - last > size / 2) count += 1;
      last = Math.max(last, b);
    }
    return count;
  }

  const describe = (el) => {
    const cls = el.getAttribute && el.getAttribute("class");
    const text = (el.textContent || "").trim().replace(/\s+/g, " ").slice(0, 60);
    return `${el.tagName.toLowerCase()}${cls ? "." + cls.trim().split(/\s+/).join(".") : ""} "${text}"`;
  };
  // Shown: rendered and visible. A closed <details>' content keeps boxes a
  // browser does not paint (content-visibility: hidden), so it is not shown.
  const shown = (el) =>
    el.checkVisibility({ contentVisibilityAuto: true, visibilityProperty: true }) &&
    el.getClientRects().length > 0;
  const clips = (el) => getComputedStyle(el).overflowX !== "visible";
  const all = [...document.querySelectorAll("*")].filter(
    (el) => !(el instanceof SVGElement && el.tagName.toLowerCase() !== "svg") && shown(el),
  );

  const overflows = [];
  for (const el of all) {
    const style = getComputedStyle(el);
    if (style.display === "inline" || style.display === "contents" || clips(el)) continue;
    if (el.tagName.toLowerCase() === "svg") continue;
    if (el.scrollWidth > el.clientWidth + slack) {
      overflows.push({ what: describe(el), client: el.clientWidth, scroll: el.scrollWidth });
    }
  }

  // What an element paints: its own boxes, and inside it (down to a box that
  // clips its content) each text's line fragments and each picture.
  const painted = (el) => {
    const rects = [...el.getClientRects()];
    const walk = (node) => {
      for (const child of node.childNodes) {
        if (child.nodeType === Node.TEXT_NODE) {
          if (!child.textContent.trim()) continue;
          const range = document.createRange();
          range.selectNodeContents(child);
          rects.push(...range.getClientRects());
        } else if (child.nodeType === Node.ELEMENT_NODE && shown(child)) {
          if (child.tagName.toLowerCase() === "svg" || child.tagName.toLowerCase() === "img") {
            rects.push(...child.getClientRects());
          } else if (!clips(child)) {
            walk(child);
          } else {
            rects.push(...child.getClientRects());
          }
        }
      }
    };
    if (!clips(el) && el.tagName.toLowerCase() !== "svg") walk(el);
    return rects.filter((r) => r.width > 0 && r.height > 0);
  };
  const meet = (p, q) =>
    Math.min(p.right, q.right) - Math.max(p.left, q.left) > slack &&
    Math.min(p.bottom, q.bottom) - Math.max(p.top, q.top) > slack;
  const placed = (el) => {
    const position = getComputedStyle(el).position;
    return position !== "absolute" && position !== "fixed";
  };

  const overlaps = [];
  for (const parent of all) {
    if (parent.tagName.toLowerCase() === "svg") continue;
    const kids = [...parent.children].filter((k) => all.includes(k) && placed(k));
    const paints = kids.map(painted);
    for (let i = 0; i < kids.length; i++) {
      for (let j = i + 1; j < kids.length; j++) {
        const box = (r) => [r.left, r.top, r.right, r.bottom].map(Math.round);
        for (const p of paints[i]) {
          const q = paints[j].find((q) => meet(p, q));
          if (q) {
            overlaps.push({ a: describe(kids[i]), b: describe(kids[j]), at: [box(p), box(q)] });
            break;
          }
        }
      }
    }
  }

  // The path: each text's top and bottom, and whether its crumbs, at the
  // widths the browser gave them, fit side by side in it (with the gaps
  // between them): a label too long for any line leaves no room.
  const path = document.querySelector(".crumbs");
  let crumbs = null;
  if (path) {
    const texts = [];
    const walker = document.createTreeWalker(path, NodeFilter.SHOW_TEXT);
    for (let text = walker.nextNode(); text; text = walker.nextNode()) {
      if (!text.textContent.trim()) continue;
      const range = document.createRange();
      range.selectNodeContents(text);
      for (const r of range.getClientRects()) {
        if (r.width > 0) texts.push([r.top, r.bottom]);
      }
    }
    const items = [...path.children];
    const gap = parseFloat(getComputedStyle(path).columnGap) || 0;
    const wide = items.reduce((sum, li) => sum + li.getBoundingClientRect().width, 0);
    crumbs = { texts, room: wide + gap * (items.length - 1) <= path.clientWidth + slack };
  }
  // A cell's `ch` is its font's "0", as CSS's own unit is: a canvas pen
  // set to the cell's computed font measures it without a reflow.
  const pen = document.createElement("canvas").getContext("2d");
  const columns = [];
  for (const list of document.querySelectorAll(".rows")) {
    if (!shown(list)) continue;
    const cells = {};
    for (const row of list.children) {
      if (!row.classList.contains("row") || !shown(row)) continue;
      for (const cell of row.children) {
        const key = cell.getAttribute("class");
        if (!key || !shown(cell)) continue;
        const r = cell.getBoundingClientRect();
        const range = document.createRange();
        range.selectNodeContents(cell);
        const content = range.getBoundingClientRect().width;
        const style = getComputedStyle(cell);
        pen.font = style.font;
        const text = cell.textContent.trim() !== "";
        (cells[key] = cells[key] || []).push([
          r.left,
          r.width,
          content,
          pen.measureText("0").width,
          text ? lines(cell, parseFloat(style.fontSize)) : 0,
          parseFloat(getComputedStyle(list).fontSize),
        ]);
      }
    }
    columns.push({ list: describe(list), cells });
  }

  const clipped = [];
  for (const el of all) {
    const style = getComputedStyle(el);
    if (style.textOverflow !== "ellipsis" || el.scrollWidth <= el.clientWidth + slack) continue;
    let item = el;
    let line = null;
    for (let at = el.parentElement; at && at !== document.body; item = at, at = at.parentElement) {
      if (/^(inline-)?(flex|grid)$/.test(getComputedStyle(at).display)) {
        line = at;
        break;
      }
    }
    if (!line) {
      item = el;
      line = el.parentElement;
    }
    const lineStyle = getComputedStyle(line);
    const width = line.clientWidth - parseFloat(lineStyle.paddingLeft) - parseFloat(lineStyle.paddingRight);
    const needs = el.scrollWidth + (el.getBoundingClientRect().left - item.getBoundingClientRect().left);
    clipped.push({ what: describe(el), client: el.clientWidth, scroll: el.scrollWidth, needs, line: width });
  }

  let advance = null;
  if (path) {
    const probe = document.createElement("span");
    probe.textContent = "0".repeat(20);
    probe.style.whiteSpace = "pre";
    path.append(probe);
    advance = probe.getBoundingClientRect().width / 20 / parseFloat(getComputedStyle(probe).fontSize);
    probe.remove();
  }
  return { overflows, overlaps, crumbs, columns, clipped, advance };
}

// The chart's point readout, probed as a reader uses it: for each time asked
// (`ts`) that is a vertex of the chart shown at this width, a pointer moves
// onto the vertex; then the keyboard (End, then ArrowLeft); then the
// pointer leaves; at the last width, the zone toggle is pressed with a
// point shown. What is read: the readout's dot (`[data-readout-dot]`) and
// label (`[data-readout-label]`), where they are drawn, and the label's text;
// its backing (`[data-readout-backing]`) and the panel's colour; the plot's
// rectangle; every other text the chart shows, where it is drawn; and what
// is painted on top at each point asked, at rest, hovered and picked by
// keyboard.
function probeReadout(ts, last) {
  const rect = (el) => {
    const r = el.getBoundingClientRect();
    return [r.left, r.top, r.right, r.bottom];
  };
  const shown = (el) =>
    el !== null && el.checkVisibility({ visibilityProperty: true }) &&
    el.getClientRects().length > 0 && !(el.tagName.toLowerCase() === "text" && !el.textContent.trim());
  const charts = [...document.querySelectorAll("svg.chart")].filter((svg) => svg.checkVisibility());
  const out = [];
  for (const svg of charts) {
    const vertices = [];
    for (const line of svg.querySelectorAll("polyline.series")) {
      const ctm = line.getScreenCTM();
      const times = line.getAttribute("data-t").split(" ").map(Number);
      line.getAttribute("points").split(" ").forEach((pair, i) => {
        const [x, y] = pair.split(",").map(Number);
        const at = new DOMPoint(x, y).matrixTransform(ctm);
        vertices.push({ t: times[i], x: at.x, y: at.y, stroke: getComputedStyle(line).stroke });
      });
    }
    vertices.sort((a, b) => a.t - b.t);
    // The plot: across, where its gridlines run; down, where the crosshair
    // runs (the plot's top to its bottom). Read while a point is shown.
    const plot = () => {
      const grid = [...svg.querySelectorAll("line.grid")].map(rect);
      const cross = rect(svg.querySelector("[data-crosshair]"));
      return [Math.min(...grid.map((r) => r[0])), cross[1], Math.max(...grid.map((r) => r[2])), cross[3]];
    };
    const panel = getComputedStyle(svg.querySelector("rect")).fill;
    const look = () => {
      const dot = svg.querySelector("[data-readout-dot]");
      const label = svg.querySelector("[data-readout-label]");
      const backing = svg.querySelector("[data-readout-backing]");
      const others = [...svg.querySelectorAll("text")]
        .filter((text) => text !== label && shown(text))
        .map((text) => ({ text: text.textContent.trim(), rect: rect(text) }));
      return {
        plot: shown(label) ? plot() : null,
        panel,
        others,
        backing: shown(backing)
          ? {
              rect: rect(backing),
              fill: getComputedStyle(backing).fill,
              opacity: parseFloat(getComputedStyle(backing).fillOpacity),
            }
          : null,
        dot: shown(dot) ? { rect: rect(dot), fill: getComputedStyle(dot).fill } : null,
        label: shown(label)
          ? {
              rect: rect(label),
              text: label.textContent,
              lines: [...label.querySelectorAll("tspan")].map((span) => span.textContent),
            }
          : null,
      };
    };
    // What is painted at a vertex: the topmost circle that covers it (an
    // SVG paints in document order, so the last of them), which one it is
    // (the readout's dot, a decision's marker) and its fill.
    const painted = (v) => {
      const covering = [...svg.querySelectorAll("circle")].filter((c) => {
        if (!shown(c)) return false;
        const [l, t, r, b] = rect(c);
        return Math.hypot((l + r) / 2 - v.x, (t + b) / 2 - v.y) <= (r - l) / 2;
      });
      const top = covering[covering.length - 1];
      if (!top) return null;
      const what = top.matches("[data-readout-dot]") ? "dot" : top.closest("g.marker") ? "marker" : "other";
      return { what, fill: getComputedStyle(top).fill };
    };
    // Every text the chart shows before any point is: what the label may
    // hide while it shows, and must show again after.
    const restTexts = [...svg.querySelectorAll("text")]
      .filter((text) => !text.matches("[data-readout-label]") && shown(text))
      .map((text) => ({ text: text.textContent.trim(), rect: rect(text) }));
    const atRest = {};
    for (const t of ts) {
      const v = vertices.find((w) => w.t === t);
      if (v) atRest[t] = painted(v);
    }
    const move = (v) =>
      svg.dispatchEvent(
        new PointerEvent("pointermove", { clientX: v.x, clientY: v.y, bubbles: true, pointerType: "mouse" }),
      );
    const hovers = [];
    for (const t of ts) {
      const v = vertices.find((w) => w.t === t);
      if (!v) continue;
      move(v);
      hovers.push({ t, at: [v.x, v.y], stroke: v.stroke, rest: atRest[t], painted: painted(v), ...look() });
    }
    const key = (name) => svg.dispatchEvent(new KeyboardEvent("keydown", { key: name, bubbles: true }));
    svg.focus();
    key("End");
    const end = look();
    key("ArrowLeft");
    const left = look();
    const keyboard = {
      end: { t: vertices[vertices.length - 1].t, ...end },
      left: { t: vertices[Math.max(vertices.length - 2, 0)].t, ...left },
    };
    // Each decision's point asked (a marker on top at rest), picked by
    // keyboard alone: from Home, ArrowRight on to its place, one walk in
    // time order (each key lays the label out again: a walk per point was
    // 30 s more).
    const picked = [];
    key("Home");
    let at = 0;
    for (const t of [...ts].sort((a, b) => a - b)) {
      const i = vertices.findIndex((w) => w.t === t);
      if (i < 0 || !atRest[t] || atRest[t].what !== "marker") continue;
      for (; at < i; at++) key("ArrowRight");
      const v = vertices[i];
      picked.push({ t, stroke: v.stroke, rest: atRest[t], painted: painted(v) });
    }
    svg.blur();
    move(vertices[0]);
    svg.dispatchEvent(new PointerEvent("pointerleave", { bubbles: false }));
    const left_ = look();
    let switched = null;
    if (last) {
      move(vertices[0]);
      const before = look();
      const toggle = document.querySelector('[role="group"].zone button[aria-pressed="false"]');
      if (toggle) toggle.click();
      switched = { t: vertices[0].t, to: toggle ? toggle.value : null, before, after: look() };
    }
    out.push({
      start: Number(svg.getAttribute("data-start")),
      end: Number(svg.getAttribute("data-end")),
      box: rect(svg),
      corner: svg.querySelector("[data-readout]") !== null,
      vertices: vertices.length,
      hovers,
      keyboard,
      picked,
      restTexts,
      points: vertices.map((v) => [v.x, v.y]),
      leave: left_,
      switched,
    });
  }
  return out;
}

function cdp(url) {
  const socket = new WebSocket(url);
  let next = 0;
  const waiting = new Map();
  const listeners = [];
  socket.onmessage = (message) => {
    const data = JSON.parse(message.data);
    if (data.id !== undefined) {
      const [resolve, reject] = waiting.get(data.id);
      waiting.delete(data.id);
      if (data.error) reject(new Error(JSON.stringify(data.error)));
      else resolve(data.result);
    } else {
      for (const listen of listeners) listen(data);
    }
  };
  const opened = new Promise((resolve, reject) => {
    socket.onopen = resolve;
    socket.onerror = reject;
  });
  return {
    opened,
    send(method, params = {}, sessionId) {
      const id = ++next;
      socket.send(JSON.stringify({ id, method, params, sessionId }));
      return new Promise((resolve, reject) => waiting.set(id, [resolve, reject]));
    },
    once(method, sessionId) {
      return new Promise((resolve) => {
        const listen = (data) => {
          if (data.method === method && data.sessionId === sessionId) {
            listeners.splice(listeners.indexOf(listen), 1);
            resolve(data.params);
          }
        };
        listeners.push(listen);
      });
    },
    close() {
      socket.close();
    },
  };
}

async function port(profile, chrome) {
  const file = path.join(profile, "DevToolsActivePort");
  for (let i = 0; i < 300; i++) {
    if (chrome.exitCode !== null) throw new Error(`Chrome exited: ${chrome.exitCode}`);
    if (fs.existsSync(file)) {
      const [number, at] = fs.readFileSync(file, "utf8").split("\n");
      if (at) return `ws://127.0.0.1:${number}${at}`;
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error("Chrome never opened its DevTools port");
}

async function main() {
  const input = JSON.parse(fs.readFileSync(0, "utf8"));
  const profile = fs.mkdtempSync(path.join(os.tmpdir(), "gregoreo-layout-"));
  const chrome = spawn(
    input.chrome,
    [
      "--headless=new",
      "--remote-debugging-port=0",
      `--user-data-dir=${profile}`,
      "--no-first-run",
      "--no-default-browser-check",
      "--disable-gpu",
      "--hide-scrollbars",
      "--font-render-hinting=none",
      "about:blank",
    ],
    { stdio: "ignore" },
  );
  const out = [];
  try {
    const browser = cdp(await port(profile, chrome));
    await browser.opened;
    const { targetId } = await browser.send("Target.createTarget", { url: "about:blank" });
    const { sessionId } = await browser.send("Target.attachToTarget", { targetId, flatten: true });
    const send = (method, params) => browser.send(method, params, sessionId);
    await send("Page.enable");
    const script = `(${measure.toString()})(${SLACK})`;
    for (const zone of input.zones) {
      await send("Emulation.setTimezoneOverride", { timezoneId: zone.timezone });
      let kept =
        zone.kept === null
          ? "localStorage.removeItem('gregoreo.zone');"
          : `localStorage.setItem('gregoreo.zone', ${JSON.stringify(zone.kept)});`;
      if (zone.css) {
        kept += `document.addEventListener("DOMContentLoaded", () => {
          const style = document.createElement("style");
          style.textContent = ${JSON.stringify(zone.css)};
          document.head.append(style);
        });`;
      }
      const { identifier } = await send("Page.addScriptToEvaluateOnNewDocument", { source: kept });
      for (const at of input.paths) {
        await send("Emulation.setDeviceMetricsOverride", {
          width: input.widths[0],
          height: 900,
          deviceScaleFactor: 1,
          mobile: false,
        });
        const loaded = browser.once("Page.loadEventFired", sessionId);
        await send("Page.navigate", { url: input.base + at });
        await loaded;
        for (const width of input.widths) {
          await send("Emulation.setDeviceMetricsOverride", {
            width,
            height: 900,
            deviceScaleFactor: 1,
            mobile: false,
          });
          const { result, exceptionDetails } = await send("Runtime.evaluate", {
            // A throw inside the frame's callback would leave the promise
            // pending, and the harness waiting until its caller's timeout
            // (with Chrome orphaned): it rejects, and fails here at once.
            expression: `document.fonts.ready.then(() => new Promise((done, fail) => requestAnimationFrame(() => requestAnimationFrame(() => { try { done(${script}); } catch (error) { fail(error); } }))))`,
            awaitPromise: true,
            returnByValue: true,
          });
          if (exceptionDetails) throw new Error(JSON.stringify(exceptionDetails));
          const measured = { path: at, zone: zone.name, width, ...result.value };
          const ts = (input.readout || {})[at];
          if (ts) {
            const last = width === input.widths[input.widths.length - 1];
            const probed = await send("Runtime.evaluate", {
              expression: `(${probeReadout.toString()})(${JSON.stringify(ts)}, ${last})`,
              returnByValue: true,
            });
            if (probed.exceptionDetails) throw new Error(JSON.stringify(probed.exceptionDetails));
            measured.readout = probed.result.value;
          }
          out.push(measured);
        }
      }
      await send("Page.removeScriptToEvaluateOnNewDocument", { identifier });
    }
    const exited = new Promise((resolve) => chrome.once("exit", resolve));
    await browser.send("Browser.close").catch(() => {});
    browser.close();
    await Promise.race([exited, new Promise((resolve) => setTimeout(resolve, 5000))]);
  } finally {
    if (chrome.exitCode === null) chrome.kill("SIGKILL");
    fs.rmSync(profile, { recursive: true, force: true, maxRetries: 5 });
  }
  process.stdout.write(JSON.stringify(out));
}

main().catch((error) => {
  process.stderr.write(String(error && error.stack ? error.stack : error));
  process.exit(1);
});
