// The alert page's script: the chart's point readout and the marble
// diagrams' replay. Both only show what the server wrote: the readout reads a
// plotted point's place, time and value from the SVG (`points`, `data-t`,
// `data-v`, one per vertex of each series line, in the order of its
// `points`), its series (`data-series`) and a decision's words (its marker's
// `data-decision`); the replay reveals the diagram's columns (`data-step`)
// one at a time. Nothing is computed here that the page doesn't already say
// but where to put it, nothing is fetched, and text is written as text
// (textContent), never as markup; coordinates are set as SVG attributes, as
// the page's CSP has no inline style.
//
// Why a script at all, on a page that is otherwise plain HTML: a value under
// the pointer is what a chart is read for, and a title per vertex (the
// alternative without a script) is a tooltip a reader waits a second for, one
// point at a time, and none on a phone. Options were no readout (a reader
// counts gridlines), a client chart library (a second renderer of the series,
// and a dependency to vendor) or this: under two hundred lines over the
// server's SVG.
"use strict";

// The readout: a dot on the point and a label beside it.

const LINE = 13; // the label's line height, px: its 11 px text and a gap
const ASCENT = 10; // from a line's top to its baseline, px
const MARGIN = 4; // the label's least distance from the chart's edges, px
const GAP = 8; // from the dot's centre to the label: its 4 px radius and 4 more

function vertices(svg) {
  // Every plotted point of the chart: its x and y in the SVG's own units,
  // its time, value text, series and colour, and a decision's words where a
  // marker stands at its time; by time (the earliest first on a tie).
  const decided = {};
  for (const marker of svg.querySelectorAll("g.marker[data-decision]")) {
    const words = marker.getAttribute("data-decision");
    if (words) decided[marker.getAttribute("data-t")] = words;
  }
  const found = [];
  for (const line of svg.querySelectorAll("polyline.series")) {
    const xy = line.getAttribute("points").split(" ").map((p) => p.split(",").map(parseFloat));
    const ts = line.getAttribute("data-t").split(" ");
    const vs = line.getAttribute("data-v").split(" ");
    const series = line.getAttribute("data-series");
    const colour = line.getAttribute("stroke");
    xy.forEach(([x, y], i) => {
      const t = Number(ts[i]);
      found.push({ x, y, t, v: vs[i], series, colour, decision: decided[ts[i]] });
    });
  }
  return found.sort((a, b) => a.t - b.t);
}

function when(svg, t) {
  // The moment in the zone the page's times are in: static/zone.js's choice,
  // asked each time (it may load after this script, and the reader may
  // switch); UTC, labelled, where it does not run. Its day first where the
  // chart's window spans more than one day in that zone.
  const zone = window.gregoreoZone;
  const iso = (ms) => new Date(ms).toISOString();
  const day = zone ? zone.day : (ms) => iso(ms).slice(0, 10);
  const time = zone ? zone.moment(t) : iso(t).slice(11, 19) + " UTC";
  const start = Number(svg.getAttribute("data-start"));
  const end = Number(svg.getAttribute("data-end"));
  return (day(start) === day(end - 1) ? "" : day(t) + " ") + time + " data";
}

function wrapped(texts, measure, room) {
  // The label's lines, each cut to the room it has: a selector with a long
  // label (a hostile one is 200 characters) breaks into lines, never runs
  // past the chart. The page's font is monospace, so a line's length over
  // its characters is every character's advance.
  const lines = [];
  for (const text of texts) {
    const advance = measure(text) / text.length;
    const fits = Math.max(Math.floor(room / advance), 1);
    for (let i = 0; i < text.length; i += fits) lines.push(text.slice(i, i + fits));
  }
  return lines;
}

function place(at, size, box) {
  // Where the label's box starts, px from the chart's left and top: beside
  // the dot (right, else left near the right edge), above it, else below
  // near the top. Where it is beside the dot it may lie at any height; a
  // label wider than either side is centred on the dot and kept above or
  // below it. Never on the dot, always inside the chart.
  const clamp = (v, low, high) => Math.min(Math.max(v, low), high);
  let left = at.x + GAP;
  let beside = true;
  if (left + size.w > box.w - MARGIN) left = at.x - GAP - size.w;
  if (left < MARGIN) {
    left = clamp(at.x - size.w / 2, MARGIN, box.w - MARGIN - size.w);
    beside = false;
  }
  let top = at.y - GAP - size.h;
  if (top < MARGIN) top = at.y + GAP;
  if (top + size.h > box.h - MARGIN) {
    // No room above nor below: beside the dot, any height clear of the
    // edges; else the side with more room.
    top = beside
      ? clamp(at.y - size.h / 2, MARGIN, box.h - MARGIN - size.h)
      : at.y > box.h / 2
        ? MARGIN
        : box.h - MARGIN - size.h;
  }
  return { left, top };
}

function show(svg, point) {
  // The crosshair at the point's x, the dot on it in its series' colour, and
  // the label: the series, the value and the moment, and a decision's words.
  const width = parseFloat(svg.getAttribute("data-layout-width"));
  const share = (x) => String((x * 100) / width) + "%";
  const line = svg.querySelector("[data-crosshair]");
  line.setAttribute("x1", String(point.x));
  line.setAttribute("x2", String(point.x));
  const dot = svg.querySelector("[data-readout-dot]");
  dot.setAttribute("cx", share(point.x));
  dot.setAttribute("cy", String(point.y));
  dot.setAttribute("fill", point.colour);
  svg.setAttribute("data-active", "");
  const label = svg.querySelector("[data-readout-label]");
  const rect = svg.getBoundingClientRect();
  const box = { w: rect.width, h: rect.height };
  const ns = "http://www.w3.org/2000/svg";
  const probe = document.createElementNS(ns, "tspan");
  label.textContent = "";
  label.appendChild(probe);
  const measure = (text) => {
    probe.textContent = text;
    return probe.getComputedTextLength();
  };
  const texts = [point.series, point.v + " · " + when(svg, point.t)];
  if (point.decision) texts.push(point.decision);
  const lines = wrapped(texts, measure, box.w - 2 * MARGIN);
  const size = { w: Math.max(...lines.map(measure)), h: lines.length * LINE };
  const at = { x: (point.x * box.w) / width, y: point.y };
  const { left, top } = place(at, size, box);
  label.textContent = "";
  label.setAttribute("x", String((left * 100) / box.w) + "%");
  label.setAttribute("y", String(top + ASCENT));
  lines.forEach((text, i) => {
    const span = document.createElementNS(ns, "tspan");
    span.setAttribute("x", String((left * 100) / box.w) + "%");
    span.setAttribute("y", String(top + ASCENT + i * LINE));
    span.textContent = text;
    label.appendChild(span);
  });
}

function hide(svg) {
  svg.querySelector("[data-readout-label]").textContent = "";
  svg.removeAttribute("data-active");
}

function readout(svg) {
  const points = vertices(svg);
  // A window with no finite sample draws no line: nothing to point at, and
  // every handler below would read points[0] of an empty list.
  if (points.length === 0) return;
  const width = parseFloat(svg.getAttribute("data-layout-width"));
  let at = -1; // the point shown, by index; -1: none yet
  svg.addEventListener("pointermove", (event) => {
    // The point nearest the pointer on the screen: x in px (the plot is
    // stretched to its box's width), y in px (the chart's height is its
    // own). By x alone, a pointer on a point picked the earliest of the up
    // to four points decimation keeps in one pixel column.
    const box = svg.getBoundingClientRect();
    const scale = box.width / width;
    const x = event.clientX - box.left;
    const y = event.clientY - box.top;
    const far = (p) => Math.hypot(p.x * scale - x, p.y - y);
    let best = 0;
    points.forEach((p, i) => {
      if (far(p) < far(points[best])) best = i;
    });
    at = best;
    show(svg, points[best]);
  });
  // Focus alone shows a point (the last one kept, else the newest): a reader
  // who can't point sees at once that the chart answers its arrow keys.
  svg.addEventListener("focus", () => {
    if (at < 0) at = points.length - 1;
    show(svg, points[at]);
  });
  svg.addEventListener("pointerleave", () => hide(svg));
  svg.addEventListener("blur", () => hide(svg));
  svg.addEventListener("keydown", (event) => {
    if (event.key === "Escape") {
      hide(svg);
      return;
    }
    const moves = {
      Home: () => 0,
      End: () => points.length - 1,
      ArrowLeft: () => Math.max(at - 1, 0),
      ArrowRight: () => Math.min(at + 1, points.length - 1),
    };
    const move = moves[event.key];
    if (move === undefined) return;
    event.preventDefault();
    at = move();
    show(svg, points[at]);
  });
  // The reader switched the zone (static/zone.js): the label shown says its
  // moment again, in the zone now chosen.
  document.addEventListener("gregoreo:zone", () => {
    if (svg.hasAttribute("data-active")) show(svg, points[at]);
  });
}

// The replay.

const STEP_MS = 700; // one sample's step: long enough to read its four rows

function replay(button) {
  const diagram = document.getElementById(button.getAttribute("aria-controls"));
  const marks = Array.from(diagram.querySelectorAll("[data-step]"));
  const last = Math.max(...marks.map((m) => Number(m.getAttribute("data-step"))));
  let timer = null;
  function reveal(step) {
    for (const m of marks) m.toggleAttribute("data-hidden", Number(m.getAttribute("data-step")) > step);
    // A timer only while a step is still to come: a settled screen runs nothing.
    timer = step < last ? setTimeout(() => reveal(step + 1), STEP_MS) : null;
  }
  button.addEventListener("click", () => {
    clearTimeout(timer);
    // Under reduced motion, the whole diagram at once: it never hid anything.
    if (matchMedia("(prefers-reduced-motion: reduce)").matches) return;
    reveal(0);
  });
}

document.addEventListener("DOMContentLoaded", () => {
  for (const svg of document.querySelectorAll("svg.chart")) readout(svg);
  for (const button of document.querySelectorAll("button[data-replay]")) replay(button);
});
