// The alert page's script: the chart's hover readout and the marble
// diagrams' replay. Both only show what the server wrote: the readout reads a
// plotted point's time and value from the SVG (`data-t`, `data-v`, one per
// vertex of each series line, in the order of its `points`), the replay
// reveals the diagram's columns (`data-step`) one at a time. Nothing is
// computed here that the page doesn't already say, nothing is fetched, and
// text is written as text (textContent), never as markup.
//
// Why a script at all, on a page that is otherwise plain HTML: a value under
// the pointer is what a chart is read for, and a title per vertex (the
// alternative without a script) is a tooltip a reader waits a second for, one
// point at a time, and none on a phone. Options were no readout (a reader
// counts gridlines), a client chart library (a second renderer of the series,
// and a dependency to vendor) or this: some eighty lines over the server's SVG.
"use strict";

// The readout.

function vertices(svg) {
  // Every plotted point of the chart: its x in the SVG's own units, its time
  // and its value text, by time (the earliest first on a tie).
  const found = [];
  for (const line of svg.querySelectorAll("polyline.series")) {
    const xs = line.getAttribute("points").split(" ").map((p) => parseFloat(p.split(",")[0]));
    const ts = line.getAttribute("data-t").split(" ").map(Number);
    const vs = line.getAttribute("data-v").split(" ");
    xs.forEach((x, i) => found.push({ x: x, t: ts[i], v: vs[i] }));
  }
  return found.sort((a, b) => a.t - b.t);
}

function show(svg, point) {
  // The point's value, its time on the data clock, and a crosshair at it.
  // The time is in the zone the page's times are in: static/zone.js's
  // choice, asked each time (it may load after this script, and the
  // reader may switch); UTC, labelled, where it does not run.
  const line = svg.querySelector("[data-crosshair]");
  line.setAttribute("x1", String(point.x));
  line.setAttribute("x2", String(point.x));
  const zone = window.gregoreoZone;
  const when = zone ? zone.moment(point.t) : new Date(point.t).toISOString().slice(11, 19) + " UTC";
  svg.querySelector("[data-readout]").textContent = point.v + " · " + when + " data";
  svg.setAttribute("data-active", "");
}

function hide(svg) {
  svg.querySelector("[data-readout]").textContent = "";
  svg.removeAttribute("data-active");
}

function readout(svg) {
  const points = vertices(svg);
  // A window with no finite sample draws no line: nothing to point at, and
  // every handler below would read points[0] of an empty list.
  if (points.length === 0) return;
  const width = parseFloat(svg.getAttribute("data-layout-width"));
  let at = -1; // the keyboard's point, by index; -1: none yet
  svg.addEventListener("pointermove", (event) => {
    // The pointer in the SVG's own units: the chart is drawn at its box's width.
    const box = svg.getBoundingClientRect();
    const x = ((event.clientX - box.left) * width) / box.width;
    let best = 0;
    points.forEach((p, i) => {
      if (Math.abs(p.x - x) < Math.abs(points[best].x - x)) best = i;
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
