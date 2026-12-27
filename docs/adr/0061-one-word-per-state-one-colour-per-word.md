# 61. One word per state, one colour per word

- Status: Accepted; amends [0045](0045-query-process-and-explain.md) (its
  derived claim `frozen_since` is `quarantined_since`, and the pages'
  state words)
- Date: 2026-12-17
- Renamed by [0066](0066-names-in-the-code-are-the-glossarys-terms.md):
  the types this record names are now `SeriesPhase` (was
  `ThresholdPhase`), `Alert.State` and `SeriesPhase.FIRING` (was
  `CheckState`) and `Check.State` (was `Section`)
- Amended 2026-12-20 by [0069](0069-dead-code-is-a-gate.md): the
  stylesheet holds the whole palette; `svg_parts.py` keeps only the tokens
  Python draws with (below)
- Amended 2026-12-26 by [0064](0064-a-check-has-no-type-and-a-removed-check-is-removed.md): a
  check's state "dead" is `removed`, and the causes are `sample`, `defined check`,
  `dropped series` and `removed check`; the text below is amended in place
- Amended 2026-12-27 by
  [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md): an alert
  has one definition, so the definition versions have no hues of their own

## Context

The shard explorer's pages (status, check, alert, timeline) said the
domain's states in words of their own:

- **Two spellings.** A badge, a strip segment and a fact sentence wrote
  `FIRING`, `OK`, `PENDING` (`.upper()` of the enum's value), while the
  evidence answer, the readout's JSON and the glossary wrote `firing`, `ok`,
  `pending`. One state, two words to learn are one.
- **Words in no enum.** "frozen" (an alert of a quarantined check) and
  "resolved" (a closed episode) were the pages' own, in no domain type and
  no glossary entry. "frozen" also reached `/status` ("2 open alerts
  frozen"), the evidence (`frozen_since`) and `gregoreo explain`. It read as
  a third alert state beside ok and firing, which ADR 0028 rules out: an
  alert is ok or firing. And "resolved" was drawn in a grey that read as a
  state of its own.
- **A palette defined twice.** The colours lived in `svg_parts.py` and again
  in shard.css's `:root`, fifteen hex values, with one name meaning two
  things (Python's `LINE` was a chart line, cyan; CSS's `--line` a border,
  dark blue, which Python called `GRID`) and two names for one value
  (`PROBLEM` and `ORANGE`). The hues were partly a borrowed editor theme's
  and partly picked by eye: firing's red (OKLCH chroma 0.18) outshouted
  the rest (0.10 to 0.14), and the lightnesses ran from 0.72 to 0.82, so
  some meanings were louder than others by accident.

AGENTS.md's one-language rule (ADR 0048) covers the page and the HTTP
answers as much as the code: a term has one name everywhere.

## Options

1. **Keep the page's words and capitals for emphasis.** States in capitals
   stand out on a dense page. Rejected: emphasis is the badge's job (its
   fill, its icon), and a second spelling is a synonym; a reader matching
   `firing` from the evidence against `FIRING` on the page must learn the
   two are one.
2. **A separate frozen state.** Model the alert of a quarantined check as
   a state of its own. Rejected: nothing decides for a quarantined check,
   so its alert did not change; it is still firing. What changed is the
   check, and the check already has the state (`quarantined`, a
   `ShardView` section). Two states for one fact would drift apart.
3. **Green for closed.** A closed episode drawn as `ok` green. Rejected: a
   closing by a removal or a dropped series is no "all is well", and ok is
   a series' phase and a check's state, not an episode's end.
4. **Hand-picked hex values**, tuned by eye until they look right.
   Rejected: nothing would say why one colour is louder than another, or
   how to add the next one.
5. **The domain's words on three axes, one colour rule, a derived
   palette** (this).

## Decision

**One word per state.** Every state word, badge, glyph and colour on the
pages is a domain term, spelled as the domain spells it (lowercase enum
values), on one of three axes:

| Axis | Values | From |
|---|---|---|
| series phase | `ok`, `pending`, `firing`, `resolving` | `ThresholdPhase` |
| alert and episode | `ok`, `firing` (an alert is never pending); a closed episode `closed` with its cause | `CheckState`, `closed_by` |
| check | `live`, `quarantined`, `removed` | `Section` |

- An alert of a quarantined check is `firing`, and its `quarantined`
  badge stands beside the check's name, never beside the alert's state:
  the quarantine is on the check axis. The status page's open-alert row
  has it in the name cell (in the state cell, `firing quarantined` ran
  past the cell's 8em at 720 and 1440 px), the alert page in the path's
  crumb to the check, the check page in its h1; an episode's item, the
  alert page's h1 and its status card say `firing` alone. The `/status` impact
  says "2 open alerts quarantined"; the evidence's derived claim is
  `quarantined_since`; `gregoreo explain` says `quarantined since LSN …`.
  Nothing is deployed, so the renamed field keeps no old reader (ADR 0042).
- A closed episode reads `closed · <cause>`, the cause in the words a
  transition's cause already uses (`sample`, `defined check`, `dropped series`,
  `removed check`),
  so a cause reads the same on a badge and in a fact sentence. Not
  "recovered", which the glossary already uses for a store's recovery.
- A chart's decision word is its edge in the past tense, lowercase:
  `fired`, `closed`, `pending entered`, `resolving entered`.
- The marble diagram keeps the docs' notation for its phase codes (`OK`,
  `PEND`, `FIRE`, `RESOLV`; docs/checks.md's diagrams run as tests), and
  only there: each diagram has a legend that says every code it uses and
  its domain word, and every other word in it is the domain's.
- Every value a badge, a state class or a strip segment carries is one of
  the axes' values and has a glossary entry naming it as a code span.

**One colour per word.** The fill says how settled a state is:

- **filled** where it is settled: `ok` green, `firing` red, `quarantined`
  yellow (the quarantine's colour, and nothing else's);
- **hatched** where it is on its way: `pending` in red stripes (on its way
  to firing), `resolving` in green (on its way to ok), the word on a dark
  chip, as a hatched strip segment's;
- **a muted outline** where it is past: a closed episode. `removed` is
  muted too.

Colour is never alone: every state also has its word and an icon or glyph.

**One palette, derived in OKLCH.** One set: shard.css's `:root` holds
every token, and `svg_parts.py` those Python draws with, under the same
names (`TEXT` is `--text`) and values (amended 2026-12-20, below), and a
test holds them equal (the stylesheet stays a static file: the CSP allows
this server's files only). One name means one thing
and one colour has one name. The values are derived by a rule, in OKLCH
(Björn Ottosson's OKLab, 2020: lightness, chroma and hue as perceived):

- the neutrals (background, panel, grid, muted, text) are one hue (270,
  the blue-grey they nearly were) on a lightness ramp rising by at least
  one just-noticeable difference (0.02) a step;
- the six semantic hues (ok, firing, quarantined, problem, information,
  link) share one lightness and one chroma, L 0.76 and C 0.12: the pair
  closest to the six earlier colours (least squares in OKLab) at which all
  six fit in sRGB, each keeping its earlier hue;
- a banner's ground and border are tints of its state's hue (its accent:
  a problem's orange, a quarantine's yellow) at a neutral's lightness and
  chroma, every ground at L 0.245 and C 0.03, every border at L 0.40 and
  C 0.06: a dark surface leaning toward its state, never a second orange
  or yellow. The text, the accent and muted text each meet AA on a ground.

The stylesheet writes no colour outside `:root`: every rule names a
token, so every colour on the page is one of the palette's.

The tolerances are two JNDs for an equal lightness, one and a half for an
equal chroma (8-bit rounding and the gamut's edge rule out exact equality),
and 10° for the neutrals' hue and for a tint's hue against its state's. Contrast is checked after the derivation:
every pair used, badge words on their fills included, meets WCAG AA
(4.5:1). `svg_parts.py` lists each token's target and measured L, C and h.

## Consequences

- A reader learns each word once: the page, the evidence, `/status` and the
  CLI say `firing`, `quarantined`, `closed`; the glossary defines each.
- firing's red is softer than before (C 0.12, was 0.18), and the yellow,
  the links and the information blue moved by a few hundredths of
  lightness; the page reads less loud, each hue as loud as the others.
- A new colour starts from the rule: a semantic one takes L 0.76 and
  C 0.12 at its own hue, and fails the palette's tests otherwise. A light
  theme would be a second ramp under the same rule.
- If a hue fails AA at the shared lightness, the shared lightness moves,
  for all six.
- A quarantine is drawn with Lucide's `circle-pause` (a check taken out of
  dispatch, paused) on its badge, its banner and its facts, vendored from
  lucide-static 1.91.0 as the sprite's other symbols are. The snowflake,
  the "frozen" metaphor, is dropped from the sprite.
- ADR 0038 and other earlier ADRs say "frozen" for an alert a quarantine
  holds; read it as `quarantined` (they are records of their time and are
  not rewritten). ADR 0045 is amended in place.

## Amendment, 2026-12-20

The Python palette held five tokens nothing in Python drew with (`LINK`,
`PROBLEM_GROUND`, `PROBLEM_BORDER`, `QUARANTINED_GROUND`,
`QUARANTINED_BORDER`), kept only so a test could compare them with the
stylesheet. The dead-code gate (ADR 0069) removed them: shard.css's `:root`
now holds every token, `svg_parts.py` holds those Python draws with under
the same names and values (`TEXT` is `--text`), and `--link` and the
banners' grounds and borders are the stylesheet's alone. The rule and the
derivation are unchanged, and tests/test_palette.py checks them on the
stylesheet's whole palette.
