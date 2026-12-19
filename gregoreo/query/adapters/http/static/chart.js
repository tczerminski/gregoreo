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
// and a dependency to vendor) or this: some two hundred and fifty lines over the
// server's SVG.
"use strict";

// The readout: a dot on the point and a label beside it.

const LINE = 13; // the label's line height, px: its 11 px text and a gap
const ASCENT = 10; // from a line's top to its baseline, px
const PAD = 3; // the backing's margin around the label's text, px
const GAP = 8; // from the dot's centre to the backing: its 4 px radius and 4 more
const DOT = 5; // the dot's reach from its centre, px: its radius and stroke
const NS = "http://www.w3.org/2000/svg";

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
  // The label's lines, at most `room` px wide. A text that does not fit
  // breaks at its " · " first, then between words. Only a word longer than
  // a line (a long selector: a hostile label is 200 characters) is cut,
  // between characters, never inside one (an emoji is two UTF-16 units);
  // a piece is at least one character, so a room under one character (a
  // hidden chart's, 0 or less) still ends: it cut an empty word forever.
  const lines = [];
  for (const text of texts) {
    let line = "";
    for (const part of text.split(" · ")) {
      const words = measure(part) <= room ? [part] : part.split(" ");
      words.forEach((word, i) => {
        while (word && measure(word) > room) {
          const chars = Array.from(word);
          let fits = 1;
          while (fits < chars.length && measure(chars.slice(0, fits + 1).join("")) <= room) fits += 1;
          if (line) lines.push(line);
          lines.push(chars.slice(0, fits).join(""));
          line = "";
          word = chars.slice(fits).join("");
        }
        const longer = line ? line + (i === 0 ? " · " : " ") + word : word;
        if (line && measure(longer) > room) {
          lines.push(line);
          line = word;
        } else {
          line = longer;
        }
      });
    }
    if (line) lines.push(line);
  }
  return lines;
}

function meets(p, q) {
  return p.left < q.right && q.left < p.right && p.top < q.bottom && q.top < p.bottom;
}

function place(at, size, plot, texts, points) {
  // The backing's box, px from the chart's left and top: inside the plot,
  // and of the four places beside the dot (right or left, above or below),
  // the one that covers, in this order of weight, the dot (never, where
  // any place can help it), the fewest other texts (a tick, `> 0.9`,
  // `closed`: the label crossed `closed` even on a wide screen) and the
  // fewest points of the line (the side away from it). Its score says
  // which texts it covers: where every place covers one, they are hidden
  // while the label shows (show), as a tooltip hides what lies under it.
  const clamp = (v, low, high) => Math.max(Math.min(v, high), low);
  const dot = { left: at.x - DOT, right: at.x + DOT, top: at.y - DOT, bottom: at.y + DOT };
  let best = null;
  for (const [across, down] of [[1, -1], [1, 1], [-1, -1], [-1, 1]]) {
    const left = clamp(across > 0 ? at.x + GAP : at.x - GAP - size.w, plot.left, plot.right - size.w);
    const top = clamp(down < 0 ? at.y - GAP - size.h : at.y + GAP, plot.top, plot.bottom - size.h);
    const box = { left, top, right: left + size.w, bottom: top + size.h };
    const covered = texts.filter((t) => meets(box, t.box));
    const crossed = points.filter((p) => meets(box, { left: p.x, right: p.x, top: p.y, bottom: p.y }));
    const score = (meets(box, dot) ? 1e9 : 0) + covered.length * 1e6 + crossed.length;
    if (best === null || score < best.score) best = { box, covered, score };
  }
  return best;
}

function show(svg, point, points) {
  // The crosshair at the point's x, the dot on it in its series' colour, and
  // the label on its backing: the series, the value and the moment, and a
  // decision's words. Measured in px against the chart's box: the plot is
  // stretched to its width, its height is its own.
  restore(svg);
  const width = parseFloat(svg.getAttribute("data-layout-width"));
  const rect = svg.getBoundingClientRect();
  const scale = rect.width / width;
  const share = (px) => String((px * 100) / rect.width) + "%";
  const cross = svg.querySelector("[data-crosshair]");
  cross.setAttribute("x1", String(point.x));
  cross.setAttribute("x2", String(point.x));
  const at = { x: point.x * scale, y: point.y };
  const dot = svg.querySelector("[data-readout-dot]");
  dot.setAttribute("cx", share(at.x));
  dot.setAttribute("cy", String(at.y));
  dot.setAttribute("fill", point.colour);
  // The plot: across, where its gridlines run; down, the crosshair's run.
  const grid = svg.querySelector("line.grid");
  const plot = {
    left: grid ? parseFloat(grid.getAttribute("x1")) * scale : 0,
    right: grid ? parseFloat(grid.getAttribute("x2")) * scale : rect.width,
    top: parseFloat(cross.getAttribute("y1")),
    bottom: parseFloat(cross.getAttribute("y2")),
  };
  const label = svg.querySelector("[data-readout-label]");
  const probe = document.createElementNS(NS, "tspan");
  label.textContent = "";
  label.appendChild(probe);
  const measure = (text) => {
    probe.textContent = text;
    return probe.getComputedTextLength();
  };
  // Every other text the chart shows, where it is, before the label is.
  const texts = [];
  for (const text of svg.querySelectorAll("text")) {
    const r = text.getBoundingClientRect();
    if (text === label || r.width === 0) continue;
    const [x, y] = [rect.left, rect.top];
    texts.push({ text, box: { left: r.left - x, right: r.right - x, top: r.top - y, bottom: r.bottom - y } });
  }
  const said = [point.series, point.v + " · " + when(svg, point.t)];
  if (point.decision) said.push(point.decision);
  const lines = wrapped(said, measure, plot.right - plot.left - 2 * PAD);
  const size = { w: Math.max(...lines.map(measure)) + 2 * PAD, h: lines.length * LINE + 2 * PAD };
  const vertices = points.map((p) => ({ x: p.x * scale, y: p.y }));
  const { box, covered } = place(at, size, plot, texts, vertices);
  for (const t of covered) {
    t.text.setAttribute("visibility", "hidden");
    t.text.setAttribute("data-readout-hid", "");
  }
  const backing = svg.querySelector("[data-readout-backing]");
  backing.setAttribute("x", share(box.left));
  backing.setAttribute("y", String(box.top));
  backing.setAttribute("width", String(size.w));
  backing.setAttribute("height", String(size.h));
  label.textContent = "";
  label.setAttribute("x", share(box.left + PAD));
  label.setAttribute("y", String(box.top + PAD + ASCENT));
  lines.forEach((text, i) => {
    const span = document.createElementNS(NS, "tspan");
    span.setAttribute("x", share(box.left + PAD));
    span.setAttribute("y", String(box.top + PAD + ASCENT + i * LINE));
    span.textContent = text;
    label.appendChild(span);
  });
  svg.setAttribute("data-active", "");
}

function restore(svg) {
  // The texts the label's backing hid, shown again.
  for (const text of svg.querySelectorAll("[data-readout-hid]")) {
    text.removeAttribute("visibility");
    text.removeAttribute("data-readout-hid");
  }
}

function hide(svg) {
  restore(svg);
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
  function pick(event) {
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
    // The same point, shown: nothing to write again.
    if (best === at && svg.hasAttribute("data-active")) return;
    at = best;
    show(svg, points[best], points);
  }
  // A finger is a pointer too: a tap sends pointerdown and no move, and a
  // touch pointer leaves the chart as the finger lifts. So a press picks
  // the point under it, and only a mouse leaving hides it; a tap elsewhere
  // blurs the chart, which hides it. A drag along the chart reads the line
  // (shard.css: `touch-action: pan-y`, the page still scrolls up and down).
  // A drag up or down is the browser's scroll: it cancels the pointer
  // (pointercancel), and the label hides, as a mouse leaving hides it; it
  // stayed over the chart, and no tap took it away without picking a point.
  svg.addEventListener("pointermove", pick);
  svg.addEventListener("pointerdown", pick);
  // Focus alone shows a point (the last one kept, else the newest): a reader
  // who can't point sees at once that the chart answers its arrow keys.
  svg.addEventListener("focus", () => {
    if (at < 0) at = points.length - 1;
    show(svg, points[at], points);
  });
  svg.addEventListener("pointercancel", () => hide(svg));
  svg.addEventListener("pointerleave", (event) => {
    if (event.pointerType !== "touch") hide(svg);
  });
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
    show(svg, points[at], points);
  });
  // The reader switched the zone (static/zone.js): the label shown says its
  // moment again, in the zone now chosen.
  document.addEventListener("gregoreo:zone", () => {
    if (svg.hasAttribute("data-active")) show(svg, points[at], points);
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
