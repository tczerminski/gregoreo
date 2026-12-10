# 21. Charts are drawn twice: light, and a chosen dark theme

- Status: Accepted
- Date: 2026-12-10

## Context

The charts are shown on a blog with a dark mode, and in a README that
GitHub shows dark to many readers. A white chart on a dark page is a
bright card that doesn't belong to the page.

## Decision

- **Every chart is rendered twice.** It is drawn in `LIGHT`, then in `DARK`,
  as `<name>.svg` and `<name>-dark.svg` (PNG likewise). Slides stay light
  only, because they are shown in a light deck.
- **The dark theme is chosen, not flipped.** It has its own steps, checked
  with the dataviz palette validator against its own surface (`#212121`,
  the blog's dark background):
  - push and poll pass the CVD and normal-vision checks;
  - the poll oranges pass as an ordinal ramp. It runs the other way on
    dark, so a longer interval is still the stronger orange.
- **Charts read the active theme at draw time** (`bench.charts.C`, switched
  by `use(theme)`).
- **The blog shows whichever matches the reader's scheme.** A render hook
  emits both images for an SVG that has a `-dark` sibling, and CSS hides
  one.

## Options

- **Transparent background.** The ink is dark, so text would vanish on a
  dark page.
- **CSS `filter: invert()` on the blog.** No second file, but the colours
  shift, and they would no longer be the validated ones.
- **A theme parameter through every chart function.** Explicit, but it
  touches a dozen signatures and every helper. A module-level active theme
  does the same at one call site.

## Consequences

- Twice the chart files per run, about 30 KB per SVG.
- `docs/bench/` gets the dark variants with the next CI run.
- Any new chart has to use `C.*` colours, never literals, or it breaks in
  one of the themes.
