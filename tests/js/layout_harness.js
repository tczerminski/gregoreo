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
//     "touch": 375,
//     "older": ["/timeline?before=...", ...],
//     "zones": [
//       {
//         "name": "utc",
//         "timezone": "Pacific/Kiritimati",
//         "kept": "utc"
//       }
//     ]
//   }
// `touch` is the width at which, in the first zone, each readout path's
// chart is also tried with a finger (see `touch`).
// `older`: paths whose "older facts" button (`#timeline-more button`) is
// pressed once, in the first zone, after the last width is measured (see
// `pressOlder`).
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
//     "readout": [<per chart shown, what probeReadout found>] (paths asked),
//     "touch": {"taps", "drag"} (paths asked, at the touch width, first zone),
//     "older": {"before", "after", "pressed", "htmx"} (paths asked, last width, first zone),
//     "clocks": [{"text", "tick", "moment"}],
//     "moments": [{"ms", "text"}],
//     "pagers": [{"section", "rect", "within", "client", "scroll", "parts"}],
//     "lastSamples": [{"text", "ms", "rect", "plot", "lines"}],
//     "alertRows": [{"name", "height", "line", "since", "sinceText", "value", "valueText"}],
//     "referenced": [{"fill", "target"}],
//     "main": [left, top, right, bottom] (a page without one fails the run),
//     "sections": [{"id", "rect", "rule", "heading"}],
//     "tokens": {"text", "grid", "background", "muted", "link"},
//     "markers": [{"where", "name", "letter", "marker"}]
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
// - `clocks`: every text shown with a time of day in it (`HH:MM:SS`), SVG
//   included: its words, whether it is an axis tick (`g.x-tick`) and
//   whether a moment (`time[datetime]`, which the zone script says again).
// - `moments`: every moment shown (`time[datetime$="Z"]`): the instant (ms)
//   and its words.
// - `pagers`: every list's pager shown (`nav.pager`): the section it pages,
//   its box and its section's, its client and scroll widths, and each of its
//   parts (its children) with its text and box.
// - `lastSamples`: each shown chart's last-sample label: its words, the
//   moment it says (`data-said`, ms), its box and the plot's [left, right],
//   and the box of each of its lines (`tspan`; none on one line).
// - `alertRows`: each open alert's row (`ul.rows.alerts > li`): its name,
//   its content height and the height of one line of its text, px, and its
//   since and value cells' heights (px, null with none) and words.
// - `referenced`: each shown SVG shape whose computed fill is a reference
//   (`url(#id)`): the fill, and the tag of the element with that id on the
//   page, or null.
// - `main`: the page's `main` box; `sections`: each shown section with an
//   id inside it, its box, its top border (`rule`: {"width" px, "style",
//   "colour"}) and its own h2 (`heading`: {"colour", "weight", "size",
//   "transform", "top"}, null with none), as computed.
// - `tokens`: the colours `var(--text)`, `var(--grid)`, `var(--muted)`,
//   `var(--link)` and `var(--background)` compute to, in the form a computed colour takes.
// - `markers`: each shown `quarantined` marker beside a check's name (in an
//   open alert's `.name` cell or a crumb): `where` ("name" or "crumb"), the
//   name's text, the box of its last letter and the marker's box.
// - `owed`: what the status page says of what is owed: its quiet line
//   (`line`, null with none: its words, its colour, its margins, its link's
//   colour and underline, and the space between it and what is above it) and its overdue banner's words (`banner`,
//   null with none); and what stands beside those: the margins of "no open
//   problems" (`nothing`, null with none) and the colour of every banner's
//   link (`links`).
// - `timeline`: the words of the shard timeline that are shown, line by line
//   (its `innerText`, which leaves out what a style hides), null without one.
// Every script the page runs is bounded (30 s): a page that never returns
// fails the run at once.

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
  // Every time of day the page shows (`HH:MM:SS` in a text it paints, SVG
  // included): the text it is in, and whether it is an axis tick or a
  // moment the zone script says (`time[datetime]`). And every moment
  // shown, as the instant it stands for (ms) and the words it says.
  const visible = (el) =>
    el.checkVisibility({ visibilityProperty: true }) && el.getClientRects().length > 0 && !el.closest("title");
  const clocks = [];
  const walker = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
  for (let node = walker.nextNode(); node; node = walker.nextNode()) {
    const el = node.parentElement;
    if (!el || !/\d\d:\d\d:\d\d/.test(node.textContent) || !visible(el)) continue;
    const whole = el.closest("time, text, g.x-tick") || el;
    clocks.push({
      text: whole.textContent.replace(/\s+/g, " ").trim(),
      tick: el.closest("g.x-tick") !== null,
      moment: el.closest("time[datetime]") !== null,
    });
  }
  const moments = [...document.querySelectorAll('time[datetime$="Z"]')]
    .filter(visible)
    .map((el) => ({ ms: Date.parse(el.getAttribute("datetime")), text: el.textContent.replace(/\s+/g, " ").trim() }));
  // Every pager shown (`nav.pager`): its box, its section's, whether its
  // content is wider than it, and its parts' boxes.
  const box = (el) => {
    const r = el.getBoundingClientRect();
    return [r.left, r.top, r.right, r.bottom];
  };
  const pagers = [...document.querySelectorAll("nav.pager")].filter(visible).map((nav) => ({
    section: nav.closest("section") ? nav.closest("section").id : null,
    rect: box(nav),
    within: nav.closest("section") ? box(nav.closest("section")) : null,
    client: nav.clientWidth,
    scroll: nav.scrollWidth,
    parts: [...nav.children].filter(visible).map((part) => ({ text: part.textContent.trim(), rect: box(part) })),
  }));
  // Each chart's last-sample label (where a series stopped before the
  // chart's end): its box, its words, the moment it stands for, and the
  // plot's left and right edges (where its gridlines run).
  const lastSamples = [...document.querySelectorAll("svg.chart")]
    .filter((svg) => svg.checkVisibility())
    .flatMap((svg) => {
      const label = svg.querySelector("text[data-last-sample]");
      if (!label || !visible(label)) return [];
      const grid = [...svg.querySelectorAll("line.grid")].map(box);
      return [{
        text: label.textContent.replace(/\s+/g, " ").trim(),
        ms: Number(label.getAttribute("data-said")),
        rect: box(label),
        plot: [Math.min(...grid.map((r) => r[0])), Math.max(...grid.map((r) => r[2]))],
        lines: [...label.querySelectorAll("tspan")].map(box),
      }];
    });
  // The status page's open alerts: each row's content height and line
  // height (px), and its name.
  const alertRows = [...document.querySelectorAll("ul.rows.alerts > li")].filter(visible).map((li) => {
    const style = getComputedStyle(li);
    const probe = document.createElement("span");
    probe.textContent = "x";
    probe.style.whiteSpace = "pre";
    li.append(probe);
    const line = probe.getBoundingClientRect().height;
    probe.remove();
    const r = li.getBoundingClientRect();
    const height =
      r.height - parseFloat(style.paddingTop) - parseFloat(style.paddingBottom) -
      parseFloat(style.borderTopWidth) - parseFloat(style.borderBottomWidth);
    const name = li.querySelector(".name");
    const since = li.querySelector(".since");
    const value = li.querySelector(".value");
    return {
      name: (name || li).textContent.replace(/\s+/g, " ").trim(),
      height,
      line,
      since: since ? since.getBoundingClientRect().height : null,
      sinceText: since ? since.textContent.replace(/\s+/g, " ").trim() : null,
      value: value ? value.getBoundingClientRect().height : null,
      valueText: value ? value.textContent.replace(/\s+/g, " ").trim() : null,
    };
  });
  // Every shown SVG shape painted with a reference (a hatch, a gradient):
  // its computed fill and the tag of the element the reference names on
  // this page (null: none, and the shape is drawn as nothing).
  const referenced = [...document.querySelectorAll("svg rect, svg path, svg circle, svg polygon")]
    .filter((el) => el.closest("svg").checkVisibility() && !el.closest("pattern, defs"))
    .flatMap((el) => {
      const fill = getComputedStyle(el).fill;
      const named = /url\("?#([^")]+)"?\)/.exec(fill);
      if (!named) return [];
      const target = document.getElementById(named[1]);
      return [{ fill, target: target ? target.tagName.toLowerCase() : null }];
    });
  // Every page gregoreo serves has a `main`: a page without one is not the
  // page asked (an error page), and is said so, not measured as empty.
  const main = document.querySelector("main");
  if (!main) throw new Error(`no <main> on ${location.href}: ${document.title}`);
  const sections = [...main.querySelectorAll("section[id]")]
    .filter(visible)
    .map((el) => {
      const style = getComputedStyle(el);
      const h2 = el.querySelector(":scope > h2");
      const said = h2 && getComputedStyle(h2);
      return {
        id: el.id,
        rect: box(el),
        rule: {
          width: parseFloat(style.borderTopWidth),
          style: style.borderTopStyle,
          colour: style.borderTopColor,
        },
        heading: h2 && {
          colour: said.color,
          weight: said.fontWeight,
          size: said.fontSize,
          transform: said.textTransform,
          top: box(h2)[1],
        },
      };
    });
  // Each shown `quarantined` marker beside a check's name (an open alert's
  // name cell, an alert page's crumb of its check): the box of the name's
  // last letter (the last character of the link's text before it) and the
  // marker's box.
  const markers = [...document.querySelectorAll('[data-badge="quarantined"]')]
    .filter((el) => visible(el) && el.closest(".rows.alerts .name, ol.crumbs > li"))
    .flatMap((badge) => {
      const link = badge.parentElement.querySelector("a");
      if (!link) return [];
      const texts = [];
      const walk = document.createTreeWalker(link, NodeFilter.SHOW_TEXT);
      for (let node = walk.nextNode(); node; node = walk.nextNode()) {
        if (node.data.trim() !== "") texts.push(node);
      }
      if (!texts.length) return [];
      const last = texts[texts.length - 1];
      const end = last.data.trimEnd().length;
      const range = document.createRange();
      range.setStart(last, end - 1);
      range.setEnd(last, end);
      const rects = [...range.getClientRects()].filter((r) => r.width > 0);
      if (!rects.length) return [];
      const letter = rects[rects.length - 1];
      return [{
        where: badge.closest("ol.crumbs") ? "crumb" : "name",
        name: link.textContent.replace(/\s+/g, " ").trim(),
        letter: [letter.left, letter.top, letter.right, letter.bottom],
        marker: box(badge),
      }];
    });
  const quiet = document.querySelector("#problems > p.owed");
  const nothing = document.querySelector("#problems > p.none:not(.owed)");
  const late = document.querySelector("#problems > [data-overdue]");
  const words = (el) => el.textContent.replace(/\s+/g, " ").trim();
  const owed = {
    line:
      quiet && visible(quiet)
        ? {
            text: words(quiet),
            color: getComputedStyle(quiet).color,
            margin: getComputedStyle(quiet).margin,
            above: box(quiet)[1] - box(quiet.previousElementSibling)[3],
            link: getComputedStyle(quiet.querySelector("a")).color,
            decoration: getComputedStyle(quiet.querySelector("a")).textDecorationLine,
          }
        : null,
    banner: late && visible(late) ? words(late) : null,
    nothing: nothing && visible(nothing) ? getComputedStyle(nothing).margin : null,
    links: [...document.querySelectorAll("#problems > .banner a")]
      .filter(visible)
      .map((a) => getComputedStyle(a).color),
  };
  const timeline = document.getElementById("timeline")?.innerText ?? null;
  // A token as a computed colour takes it: a probe's colour set to it.
  const probe = document.createElement("span");
  document.body.append(probe);
  const tokens = {};
  for (const name of ["text", "grid", "background", "muted", "link"]) {
    probe.style.color = `var(--${name})`;
    tokens[name] = getComputedStyle(probe).color;
  }
  probe.remove();
  return {
    overflows, overlaps, crumbs, columns, clipped, advance, clocks, moments, pagers, lastSamples,
    alertRows, referenced, main: box(main), sections, tokens, markers, owed, timeline,
  };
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
  // A listener's throw never reaches dispatchEvent: the page reports it as
  // an error event, and the label stays as it was (an ArrowRight past the
  // last point threw, and the label still said the last point).
  const errors = [];
  const onError = (event) => errors.push(String(event.message));
  window.addEventListener("error", onError);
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
    // A key the chart takes is prevented (Home, End and the arrows would
    // scroll the page too): `prevented`, per key, whether every press was.
    const prevented = {};
    const key = (name) => {
      const taken = !svg.dispatchEvent(new KeyboardEvent("keydown", { key: name, bubbles: true, cancelable: true }));
      prevented[name] = (prevented[name] ?? true) && taken;
    };
    svg.focus();
    key("End");
    const end = look();
    key("ArrowRight"); // past the last point: it stays there
    const past = look();
    key("ArrowLeft");
    const left = look();
    svg.blur();
    svg.focus(); // focus again: the point last picked, not the newest
    const refocused = look();
    const newest = vertices[vertices.length - 1].t;
    const before = vertices[Math.max(vertices.length - 2, 0)].t;
    const keyboard = {
      end: { t: newest, ...end },
      past: { t: newest, ...past },
      left: { t: before, ...left },
      refocused: { t: before, ...refocused },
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
    // Every way the label goes away gives back what its backing hid: from a
    // point whose label hides a text, the pointer leaving, a blur, Escape.
    const hidden = () => svg.querySelectorAll("[data-readout-hid]").length;
    const hiding = ts
      .map((t) => vertices.find((w) => w.t === t))
      .find((v) => v && (move(v), hidden() > 0));
    let cleared = null;
    if (hiding) {
      cleared = { t: hiding.t };
      move(hiding);
      svg.dispatchEvent(new PointerEvent("pointerleave", { bubbles: false }));
      cleared.leave = hidden();
      svg.focus();
      move(hiding);
      svg.blur();
      cleared.blur = hidden();
      svg.focus();
      move(hiding);
      key("Escape");
      cleared.escape = hidden();
      svg.blur();
    }
    svg.dispatchEvent(new PointerEvent("pointerleave", { bubbles: false }));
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
      cleared,
      prevented,
      switched,
    });
  }
  window.removeEventListener("error", onError);
  for (const chart of out) chart.errors = errors;
  return out;
}

// The chart shown, brought to the middle of the screen for a finger: its
// vertices where the screen has them (CSS px), in time order.
function touchTargets() {
  const svg = [...document.querySelectorAll("svg.chart")].find((one) => one.checkVisibility());
  svg.scrollIntoView({ block: "center" });
  const vertices = [];
  for (const line of svg.querySelectorAll("polyline.series")) {
    const ctm = line.getScreenCTM();
    const times = line.getAttribute("data-t").split(" ").map(Number);
    line.getAttribute("points").split(" ").forEach((pair, i) => {
      const [x, y] = pair.split(",").map(Number);
      const at = new DOMPoint(x, y).matrixTransform(ctm);
      vertices.push({ t: times[i], x: at.x, y: at.y });
    });
  }
  return vertices.sort((a, b) => a.t - b.t);
}

// What the chart shown says after a touch: the readout dot's centre and the
// label's text, or null where none shows.
function touchRead() {
  const svg = [...document.querySelectorAll("svg.chart")].find((one) => one.checkVisibility());
  const dot = svg.querySelector("[data-readout-dot]");
  const label = svg.querySelector("[data-readout-label]");
  const shown = (el) => el !== null && el.checkVisibility({ visibilityProperty: true }) && el.getClientRects().length > 0;
  let centre = null;
  if (shown(dot)) {
    const r = dot.getBoundingClientRect();
    centre = [(r.left + r.right) / 2, (r.top + r.bottom) / 2];
  }
  return { dot: centre, label: shown(label) && label.textContent.trim() ? label.textContent : null };
}

// A finger on the chart, as Chrome takes it (touch events, then the pointer
// events it makes of them, `touch-action` and a pan's pointercancel
// included): a tap on one point, a later tap on another, then a drag from
// a third to a fourth. Then the label is put away (Escape), so the widths
// measured after start as at rest.
async function touch(send, evaluate) {
  const vertices = await evaluate(`(${touchTargets.toString()})()`);
  const pick = (share) => vertices[Math.min(Math.round(share * (vertices.length - 1)), vertices.length - 1)];
  const finger = (type, at) =>
    send("Input.dispatchTouchEvent", { type, touchPoints: at ? [{ x: at.x, y: at.y }] : [] });
  const settled = () =>
    evaluate(
      `new Promise((done) => requestAnimationFrame(() => requestAnimationFrame(() => done((${touchRead.toString()})()))))`,
    );
  await send("Emulation.setTouchEmulationEnabled", { enabled: true, maxTouchPoints: 1 });
  const taps = [];
  try {
    for (const v of [pick(0.25), pick(0.75)]) {
      await finger("touchStart", v);
      await finger("touchEnd", null);
      taps.push({ t: v.t, at: [v.x, v.y], ...(await settled()) });
    }
    const [from, to] = [pick(0.4), pick(0.6)];
    await finger("touchStart", from);
    for (let step = 1; step <= 4; step++) {
      const at = { x: from.x + ((to.x - from.x) * step) / 4, y: from.y + ((to.y - from.y) * step) / 4 };
      await finger("touchMove", at);
    }
    const during = await settled();
    await finger("touchEnd", null);
    const drag = { t: to.t, at: [to.x, to.y], during, after: await settled() };
    // A scroll that starts on the chart: the label put away first, then a
    // finger down on a point and up the screen, a frame after each move.
    // The browser takes it as the page's scroll (a pointercancel), and the
    // label must not stay behind: a phone has no Escape, and the chart
    // never had focus for a tap elsewhere to take away.
    await evaluate(
      `(() => { for (const svg of document.querySelectorAll("svg.chart")) svg.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })); })()`,
    );
    const top = await evaluate(`(${touchTargets.toString()})()`);
    const start = top[Math.round((top.length - 1) / 2)];
    const before = await evaluate("window.scrollY");
    await finger("touchStart", start);
    for (let step = 1; step <= 10; step++) {
      await finger("touchMove", { x: start.x, y: start.y - 20 * step });
      await settled();
    }
    await finger("touchEnd", null);
    const scrolled = { by: (await evaluate("window.scrollY")) - before, ...(await settled()) };
    return { taps, drag, scrolled };
  } finally {
    await send("Emulation.setTouchEmulationEnabled", { enabled: false });
    await evaluate(
      `(() => { for (const svg of document.querySelectorAll("svg.chart")) { svg.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })); svg.dispatchEvent(new PointerEvent("pointerleave")); svg.blur(); } window.scrollTo(0, 0); })()`,
    );
  }
}

function cdp(url) {
  const socket = new WebSocket(url);
  let next = 0;
  const waiting = new Map();
  const listeners = [];
  socket.onmessage = (message) => {
    const data = JSON.parse(message.data);
    if (data.id !== undefined) {
      const [resolve, reject, method] = waiting.get(data.id);
      waiting.delete(data.id);
      if (data.error) reject(new Error(`${method}: ${JSON.stringify(data.error)}`));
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
      return new Promise((resolve, reject) => waiting.set(id, [resolve, reject, method]));
    },
    on(method, sessionId, listen) {
      // Every `method` event of the session, until the returned function
      // stops listening.
      const each = (data) => {
        if (data.method === method && data.sessionId === sessionId) listen(data.params);
      };
      listeners.push(each);
      return () => listeners.splice(listeners.indexOf(each), 1);
    },
    close() {
      socket.close();
    },
  };
}

// How long Chrome may take to write its DevTools port. 15 s (300 polls of
// 50 ms) once failed the js job in CI: the job's first Chrome
// (tests/test_check_page_layout.py, the first test to lay a page out) wrote
// no port within 15 s, and the next test's Chrome, in the same job, started
// and passed about 4 s later. Why the first was slow
// is not known: its stderr was thrown away, which is why it is kept now
// (`launch`). Options were a retry (a second Chrome, hiding what the first
// one said), a warm-up launch before the tests (a fixture every layout test
// would wait on) or an honest bound (this): a minute, four times what
// failed, which costs nothing while Chrome starts as it usually does and a
// minute, once, when it does not, with what it said in the error.
const PORT_BOUND_MS = 60000;
const POLL_MS = 50;
// The tail of Chrome's stderr an error carries: what it said last.
const SAID_BYTES = 4096;

// Chrome started with its stderr kept (its last SAID_BYTES, as `said`): the
// error of a Chrome that never opens its port says what Chrome said. Its
// stdout is not read: headless Chrome writes the DevTools URL there, which
// `port` reads from the profile instead.
function launch(binary, args) {
  const child = spawn(binary, args, { stdio: ["ignore", "ignore", "pipe"] });
  child.said = "";
  child.stderr.setEncoding("utf8");
  child.stderr.on("data", (chunk) => {
    child.said = (child.said + chunk).slice(-SAID_BYTES);
  });
  child.closed = new Promise((resolve) => child.once("close", resolve));
  return child;
}

function diagnosis(what, chrome) {
  const how =
    chrome.exitCode !== null
      ? `exit code ${chrome.exitCode}`
      : chrome.signalCode !== null
        ? `killed by ${chrome.signalCode}`
        : "still running";
  return `${what} (${how}); its stderr:\n${chrome.said.trim() || "(nothing)"}`;
}

async function port(profile, chrome, bound = PORT_BOUND_MS) {
  const file = path.join(profile, "DevToolsActivePort");
  const deadline = Date.now() + bound;
  while (Date.now() < deadline) {
    if (chrome.exitCode !== null || chrome.signalCode !== null) {
      // Its stderr may still be in the pipe as it exits: read to its end.
      await Promise.race([chrome.closed, new Promise((resolve) => setTimeout(resolve, 1000))]);
      throw new Error(diagnosis("Chrome exited before it opened its DevTools port", chrome));
    }
    if (fs.existsSync(file)) {
      const [number, at] = fs.readFileSync(file, "utf8").split("\n");
      if (at) return `ws://127.0.0.1:${number}${at}`;
    }
    await new Promise((resolve) => setTimeout(resolve, POLL_MS));
  }
  throw new Error(diagnosis(`Chrome never opened its DevTools port in ${bound} ms`, chrome));
}

// The "older facts" button pressed as a reader presses it: the ids of the
// timeline's rows (`#timeline li[id]`) before and after. With htmx on the
// page, after the swap settles (htmx:afterSettle, then two frames); a
// failed request fails the run. Without it a press does nothing, and the
// rows after are read two frames later: as many as before.
function pressOlder() {
  const ids = () => [...document.querySelectorAll("#timeline li[id]")].map((li) => li.id);
  const before = ids();
  const button = document.querySelector("#timeline-more button");
  const htmx = typeof window.htmx !== "undefined";
  const frames = () => new Promise((done) => requestAnimationFrame(() => requestAnimationFrame(done)));
  if (!button) return Promise.resolve({ before, after: before, pressed: false, htmx });
  if (!htmx) {
    button.click();
    return frames().then(() => ({ before, after: ids(), pressed: true, htmx }));
  }
  return new Promise((done, fail) => {
    document.body.addEventListener(
      "htmx:afterSettle",
      () => frames().then(() => done({ before, after: ids(), pressed: true, htmx })),
      { once: true },
    );
    document.body.addEventListener(
      "htmx:responseError",
      (event) => fail(new Error(`older facts answered ${event.detail.xhr.status}`)),
      { once: true },
    );
    button.click();
  });
}

async function main() {
  const input = JSON.parse(fs.readFileSync(0, "utf8"));
  const profile = fs.mkdtempSync(path.join(os.tmpdir(), "gregoreo-layout-"));
  const chrome = launch(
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
  );
  const out = [];
  try {
    const browser = cdp(await port(profile, chrome));
    await browser.opened;
    const { targetId } = await browser.send("Target.createTarget", { url: "about:blank" });
    const { sessionId } = await browser.send("Target.attachToTarget", { targetId, flatten: true });
    const send = (method, params) => browser.send(method, params, sessionId);
    await send("Page.enable");
    await send("Page.setLifecycleEventsEnabled", { enabled: true });
    const script = `(${measure.toString()})(${SLACK})`;
    // Every script the page runs is bounded: a page that never returns (a
    // loop in its own script: the label laid out on a hidden chart had
    // a room under 0, and its wrap never ended) fails the run at once,
    // not at the caller's timeout. Runtime.evaluate's own `timeout` answers
    // "Internal error" with `awaitPromise`; Runtime.terminateExecution is
    // served off the page's main thread, so it stops a loop.
    const BOUND = 30000;
    const evaluate = async (expression) => {
      let timer;
      const late = new Promise((_, fail) => {
        timer = setTimeout(() => {
          send("Runtime.terminateExecution").catch(() => {});
          fail(new Error(`the page ran past ${BOUND} ms: ${expression.slice(0, 120)}`));
        }, BOUND);
      });
      try {
        const { result, exceptionDetails } = await Promise.race([
          send("Runtime.evaluate", { expression, awaitPromise: true, returnByValue: true }),
          late,
        ]);
        if (exceptionDetails) throw new Error(JSON.stringify(exceptionDetails));
        return result.value;
      } finally {
        clearTimeout(timer);
      }
    };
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
        // Loaded: the `load` of this navigation, by its loader, not any
        // load event. The target opens on about:blank, whose own load could
        // come after Page.enable and stand in for the page's: under load
        // the page was measured before it was there (no `main`). The events
        // are kept from before the navigation is asked, so one that comes
        // before its answer is not missed.
        const loads = new Set();
        let wanted = null;
        let ready;
        const loaded = new Promise((resolve) => {
          ready = resolve;
        });
        const stop = browser.on("Page.lifecycleEvent", sessionId, (event) => {
          if (event.name !== "load") return;
          loads.add(event.loaderId);
          if (event.loaderId === wanted) ready();
        });
        const { loaderId, errorText } = await send("Page.navigate", { url: input.base + at });
        if (errorText) throw new Error(`${at}: ${errorText}`);
        wanted = loaderId;
        if (loads.has(loaderId)) ready();
        await loaded;
        stop();
        for (const width of input.widths) {
          await send("Emulation.setDeviceMetricsOverride", {
            width,
            height: 900,
            deviceScaleFactor: 1,
            mobile: false,
          });
          // A throw inside the frame's callback would leave the promise
          // pending, and the harness waiting until its caller's timeout
          // (with Chrome orphaned): it rejects, and fails here at once.
          // Ready: the document complete (its `load`, awaited in the page
          // where it has not come yet: no timer), then its fonts.
          const result = await evaluate(
            `new Promise((done) => document.readyState === "complete" ? done() : addEventListener("load", done, { once: true })).then(() => document.fonts.ready).then(() => new Promise((done, fail) => requestAnimationFrame(() => requestAnimationFrame(() => { try { done(${script}); } catch (error) { fail(error); } }))))`,
          );
          const measured = { path: at, zone: zone.name, width, ...result };
          const ts = (input.readout || {})[at];
          if (ts) {
            const last = width === input.widths[input.widths.length - 1];
            measured.readout = await evaluate(`(${probeReadout.toString()})(${JSON.stringify(ts)}, ${last})`);
            if (width === input.touch && zone === input.zones[0]) measured.touch = await touch(send, evaluate);
          }
          const last = width === input.widths[input.widths.length - 1];
          if (last && zone === input.zones[0] && (input.older || []).includes(at)) {
            measured.older = await evaluate(`(${pressOlder.toString()})()`);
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
    // Chrome writes to its profile until it is gone, and so do its children, which
    // outlive the kill: a removal meanwhile failed with ENOTEMPTY. `closed` waits for
    // them too, as they hold Chrome's stderr; its `exit` would not.
    await Promise.race([chrome.closed, new Promise((resolve) => setTimeout(resolve, 5000).unref())]);
    try {
      fs.rmSync(profile, { recursive: true, force: true, maxRetries: 5 });
    } catch (error) {
      // Said, not thrown: thrown here it would replace the error that brought us here.
      process.stderr.write(`the profile was not removed: ${error.message}\n`);
    }
  }
  process.stdout.write(JSON.stringify(out));
}

// Run as a script, it lays pages out; required, it lends `launch` and
// `port` to tests/test_layout_harness.py, which starts a fake Chrome.
if (require.main === module) {
  main().catch((error) => {
    process.stderr.write(String(error && error.stack ? error.stack : error));
    process.exit(1);
  });
}

module.exports = { launch, port };
