"""The palette is one coherent set, not a list of hex values: one source, one
name per meaning, derived in OKLCH, and every pair used legible.

- **One set.** shard.css's `:root` holds every token. Each one the Python
  palette (query/application/svg_parts.py) draws with too is there under
  the same name (`TEXT` is `--text`) with the same value; the tokens only
  the stylesheet uses (the links', the banners' tints) are the stylesheet's
  alone, as nothing in Python reads them. The stylesheet stays a static
  file (the CSP allows this server's files only), so equality is held by
  this test, not by generating the CSS. A name means one thing: `LINE` in
  Python and `--line` in the stylesheet were two colours, and two names for
  one value (`PROBLEM` and `ORANGE`) are a synonym.
- **OKLCH.** Lightness, chroma and hue as perceived (Björn Ottosson, "A
  perceptual color space for image processing", 2020,
  https://bottosson.github.io/posts/oklab/): the neutrals are one hue on a
  rising lightness ramp; the semantic hues (ok, firing, quarantine,
  problem, info, link) share one lightness and one chroma, so none is
  louder by accident; the definition versions' hues likewise.
- **Contrast.** Every badge's word on its fill meets WCAG AA (4.5:1 for
  text under 18 px; the page's is 13 px).

The tests pin the rule, not the values: a palette re-derived to meet it
passes whatever its hex values.
"""

import itertools
import math
import re

from gregoreo.query.adapters.http.static_files import DIRECTORY
from gregoreo.query.application import svg_parts
from gregoreo.query.application.svg_parts import (
    BACKGROUND,
    GRID,
    INFO,
    MUTED,
    NEUTRAL_HUES,
    PANEL,
    PROBLEM,
    STATE_COLOURS,
    TEXT,
)
from tests.board_tools import css_blocks
from tests.test_status_board import contrast

CSS = DIRECTORY / "shard.css"
HEX = re.compile(r"#[0-9a-f]{6}")
AA = 4.5

JND = 0.02
"""OKLab's just-noticeable difference: a Euclidean distance of about 0.02
between two colours is the least most viewers tell apart (Ottosson's
post, and the CSS Color 4 gamut-mapping algorithm's own threshold)."""
SAME_L = 2 * JND
"""How far apart two "equal" lightnesses may be: two JNDs. Not zero: each
value is rounded to 8-bit sRGB, and the sRGB gamut's edge lies at another
chroma for each hue, so an exact match is not always reachable; two JNDs
are still too little for one hue to read lighter than another."""
SAME_C = 1.5 * JND
"""How far apart two "equal" chromas may be: one and a half JNDs. Tighter
than lightness, as a chroma difference reads as one colour shouting
louder, the thing the rule is against."""
NEUTRAL_HUE_DEGREES = 10.0
"""How far apart the neutrals' hues may be, in degrees. At their chroma
(0.03 to 0.08) ten degrees move a colour by at most C · 2 sin(5°) ≈ 0.014
in a and b: under one JND, so the ramp reads as one tint. A hue's angle is
noisy at low chroma, which is why the bound is in degrees and not tighter."""
RAMP_STEP = JND
"""The least lightness step between neighbours of the neutral ramp: one JND,
so neighbouring neutrals (the background and a panel on it) are told apart."""


# The palette, as each file has it.


def python_palette() -> dict[str, str]:
    """Every palette token of the Python palette: each module-level constant
    of svg_parts whose value is one `#rrggbb` colour, by name."""
    return {
        name: value.lower()
        for name, value in vars(svg_parts).items()
        if name.isupper() and isinstance(value, str) and HEX.fullmatch(value.lower())
    }


def css_palette() -> dict[str, str]:
    """shard.css's `:root` custom properties, by name without `--`."""
    [body] = [b for head, b in css_blocks(CSS.read_text()) if head == [":root"]]
    found = dict(re.findall(r"--([\w-]+)\s*:\s*([^;]+);", body))
    return {name: value.strip().lower() for name, value in found.items()}


def css_name(python_name: str) -> str:
    return python_name.lower().replace("_", "-")


def link_colour() -> str:
    """The links' colour: the token the stylesheet's `a` rule names."""
    [body] = [b for head, b in css_blocks(CSS.read_text()) if head == ["a"]]
    [name] = re.findall(r"(?<![-\w])color:\s*var\(--([\w-]+)\)", body)
    return css_palette()[name]


def test_each_python_token_is_the_stylesheets_of_its_name() -> None:
    python = {css_name(name): value for name, value in python_palette().items()}
    css = css_palette()
    assert set(python) <= set(css), {"only in Python": sorted(set(python) - set(css))}
    differing = {n: (python[n], css[n]) for n in python if python[n] != css[n]}
    assert differing == {}, differing


def test_no_two_tokens_name_one_colour() -> None:
    """A value with two names is a synonym; the glossary allows none."""
    by_value: dict[str, list[str]] = {}
    for name, value in css_palette().items():
        by_value.setdefault(value, []).append(name)
    assert {v: n for v, n in by_value.items() if len(n) > 1} == {}


# OKLCH.


def _linear(channel: int) -> float:
    c = channel / 255
    return c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4


def oklch(colour: str) -> tuple[float, float, float]:
    """A `#rrggbb` sRGB colour as OKLCH (lightness 0..1, chroma, hue in
    degrees), by Björn Ottosson's published matrices: linear sRGB to LMS,
    a cube root, LMS to Lab (https://bottosson.github.io/posts/oklab/)."""
    r, g, b = (_linear(int(colour[i : i + 2], 16)) for i in (1, 3, 5))
    l_ = 0.4122214708 * r + 0.5363325363 * g + 0.0514459929 * b
    m_ = 0.2119034982 * r + 0.6806995451 * g + 0.1073969566 * b
    s_ = 0.0883024619 * r + 0.2817188376 * g + 0.6299787005 * b
    l_, m_, s_ = (math.copysign(abs(x) ** (1 / 3), x) for x in (l_, m_, s_))
    lightness = 0.2104542553 * l_ + 0.7936177850 * m_ - 0.0040720468 * s_
    a = 1.9779984951 * l_ - 2.4285922050 * m_ + 0.4505937099 * s_
    b_ = 0.0259040371 * l_ + 0.7827717662 * m_ - 0.8086757660 * s_
    return lightness, math.hypot(a, b_), math.degrees(math.atan2(b_, a)) % 360


def test_oklch_is_ottossons() -> None:
    """Reference points: white and black, and sRGB red, green and blue as
    Ottosson's post and CSS Color 4 give them."""
    white, black = oklch("#ffffff"), oklch("#000000")
    assert abs(white[0] - 1) < 1e-6
    assert white[1] < 1e-6
    assert black[0] == 0
    assert black[1] == 0
    for colour, (lightness, chroma, hue) in {
        "#ff0000": (0.62796, 0.25768, 29.2339),
        "#00ff00": (0.86644, 0.29483, 142.4953),
        "#0000ff": (0.45201, 0.31321, 264.052),
    }.items():
        got = oklch(colour)
        assert abs(got[0] - lightness) < 1e-4, (colour, got)
        assert abs(got[1] - chroma) < 1e-4, (colour, got)
        assert abs(got[2] - hue) < 1e-2, (colour, got)


def hue_spread(hues: list[float]) -> float:
    """The smallest arc, in degrees, holding every hue (hue is circular)."""
    ordered = sorted(hues)
    gaps = [b - a for a, b in itertools.pairwise(ordered)]
    gaps.append(ordered[0] + 360 - ordered[-1])
    return 360 - max(gaps)


def semantic() -> dict[str, str]:
    """The six semantic hues, by meaning: the alert states', the quarantine's,
    a problem's, neutral information's and the links'."""
    return {
        "ok": STATE_COLOURS["ok"],
        "firing": STATE_COLOURS["firing"],
        "quarantine": STATE_COLOURS["quarantined"],
        "problem": PROBLEM,
        "info": INFO,
        "link": link_colour(),
    }


RAMP = ("BACKGROUND", "PANEL", "GRID", "MUTED", "TEXT")
"""The neutral ramp, darkest first: the page, a panel on it, the grid and
borders, muted text, text."""


def neutrals() -> dict[str, str]:
    """Every token that is not a semantic hue (a state's, a problem's,
    information's or the links') nor a banner's tint of one."""
    hues = {v.lower() for v in [*STATE_COLOURS.values(), PROBLEM, INFO, link_colour()]}
    tinted = {css_palette()[name] for _, _, name, _ in banner_tints()}
    return {n: v for n, v in python_palette().items() if v not in hues | tinted}


def test_the_neutrals_share_one_hue() -> None:
    found = {name: oklch(value) for name, value in neutrals().items()}
    assert set(RAMP) <= set(found), sorted(found)
    spread = hue_spread([h for _, _, h in found.values()])
    assert spread <= NEUTRAL_HUE_DEGREES, {n: round(h, 1) for n, (_, _, h) in found.items()}


def test_the_neutrals_lightness_rises_along_the_ramp() -> None:
    ramp = [BACKGROUND, PANEL, GRID, MUTED, TEXT]
    lightness = [oklch(c.lower())[0] for c in ramp]
    steps = [b - a for a, b in itertools.pairwise(lightness)]
    assert all(step >= RAMP_STEP for step in steps), dict(
        zip(RAMP, [round(x, 3) for x in lightness], strict=True)
    )


def assert_one_lightness_and_chroma(colours: dict[str, str]) -> None:
    found = {name: oklch(value.lower()) for name, value in colours.items()}
    lightness = [l_ for l_, _, _ in found.values()]
    chroma = [c for _, c, _ in found.values()]
    said = {n: (round(l_, 3), round(c, 3)) for n, (l_, c, _) in found.items()}
    assert max(lightness) - min(lightness) <= SAME_L, ("lightness", said)
    assert max(chroma) - min(chroma) <= SAME_C, ("chroma", said)


def test_the_semantic_hues_share_one_lightness_and_one_chroma() -> None:
    assert_one_lightness_and_chroma(semantic())


def test_the_definition_versions_hues_share_one_lightness_and_one_chroma() -> None:
    assert_one_lightness_and_chroma({f"version {i}": c for i, c in enumerate(NEUTRAL_HUES)})


# Tints: a banner's ground and border, its state's hue on the neutral ramp.

COLOUR_LITERAL = re.compile(
    r"#[0-9a-fA-F]{3,8}\b|\b(?:rgba?|hsla?|hwb|lab|lch|oklab|oklch|color)\(", re.IGNORECASE
)
TINT_HUE_DEGREES = NEUTRAL_HUE_DEGREES
"""How far a tint's hue may stand from its state's, in degrees: the
neutrals' bound, for the same reason. A tint's chroma is a neutral's (a
dark ground carrying a hint of its state), where ten degrees move it by
under one JND."""


def test_no_colour_is_written_outside_the_palette() -> None:
    """Every colour of the stylesheet is a `:root` token, so every one is the
    Python palette's (one source) and derived by its rules: no literal (a
    hex value, `rgb(…)`, `oklch(…)` and the like) in any other rule."""
    found = [
        (head[-1], literal)
        for head, body in css_blocks(CSS.read_text())
        if head != [":root"]
        for literal in COLOUR_LITERAL.findall(body)
    ]
    assert found == [], found


def _banner_rules() -> dict[str, dict[str, str]]:
    """Each `.banner` rule's declarations, by its selector (`.banner`,
    `.banner.quarantined`)."""
    out: dict[str, dict[str, str]] = {}
    for selector, body in _rules():
        if re.fullmatch(r"\.banner(\.[\w-]+)?", selector):
            out.setdefault(selector, {}).update(
                (k, v.strip()) for k, v in re.findall(r"(?<![-\w])([\w-]+)\s*:\s*([^;]+)", body)
            )
    return out


def banner_tints() -> list[tuple[str, str, str, str]]:
    """(banner, property, token, its state's token) of every colour a banner's
    ground or border takes (`background`, `border`, `border-color`): its
    state is the colour of its accent, the left border (`border-left`,
    `border-left-color`), its own or `.banner`'s."""
    rules = _banner_rules()

    def accent(selector: str) -> str:
        for rule in (rules[selector], rules[".banner"]):
            for prop in ("border-left-color", "border-left"):
                names = re.findall(r"var\(--([\w-]+)\)", rule.get(prop, ""))
                if names:
                    name: str = names[0]
                    return name
        raise AssertionError(f"{selector} has no accent")

    out: list[tuple[str, str, str, str]] = []
    for selector, rule in rules.items():
        for prop in ("background", "border", "border-color"):
            out.extend(
                (selector, prop, name, accent(selector))
                for name in re.findall(r"var\(--([\w-]+)\)", rule.get(prop, ""))
            )
    return out


def test_each_banners_ground_and_border_are_its_states_hue_on_the_neutral_ramp() -> None:
    """A banner's tints are derived, not picked: each has its state's hue
    (within TINT_HUE_DEGREES) and a lightness inside the neutral ramp's range
    (the page's background to its text), so a banner is a neutral surface
    leaning toward its state, never a second red or yellow. Its text (the
    page's text, and its accent, the `.what` line) meets AA on its ground."""
    rules = _banner_rules()
    assert {".banner", ".banner.quarantined"} <= set(rules), sorted(rules)
    tints = banner_tints()
    grounds = {(s, p) for s, p, _, _ in tints}
    assert {(".banner", "background"), (".banner.quarantined", "background")} <= grounds, tints
    palette = css_palette()
    darkest, lightest = oklch(BACKGROUND.lower())[0], oklch(TEXT.lower())[0]
    for selector, prop, name, state in tints:
        lightness, _, hue = oklch(palette[name])
        state_hue = oklch(palette[state])[2]
        off = abs((hue - state_hue + 180) % 360 - 180)
        assert off <= TINT_HUE_DEGREES, (selector, prop, name, state, round(off, 1))
        assert darkest <= lightness <= lightest, (selector, prop, name, round(lightness, 3))
        if prop == "background":
            for ink in (TEXT.lower(), palette[state]):
                ratio = contrast(ink, palette[name])
                assert ratio >= AA, (selector, ink, palette[name], round(ratio, 2))


# Contrast: every badge's word on its fill.


def _rules() -> list[tuple[str, str]]:
    return [
        (selector.strip(), body)
        for head, body in css_blocks(CSS.read_text())
        if len(head) == 1
        for selector in head[-1].split(",")
    ]


def _declared(selector: str, prop: str) -> str | None:
    found = None
    for s, body in _rules():
        if s == selector:
            for name, value in re.findall(r"(?<![-\w])([\w-]+)\s*:\s*([^;]+)", body):
                if name == prop:
                    found = value.strip()
    return found


def _colour(value: str) -> str:
    [name] = re.findall(r"var\(--([\w-]+)\)", value)
    return css_palette()[name]


def test_every_badges_word_meets_aa_on_its_fill() -> None:
    """Each `.badge.st-*` rule's word (its colour, else `.badge`'s) on its
    fill: a solid one's colour; an outline's (no fill) the page's and a
    panel's; a hatched one's the dark chip its word sits on, the page's."""
    states = sorted({m for s, _ in _rules() for m in re.findall(r"^\.badge\.st-([\w-]+)$", s)})
    assert {"ok", "firing", "quarantined", "closed", "pending", "resolving"} <= set(states)
    base_ink = _declared(".badge", "color")
    base_fill = _declared(".badge", "background")
    assert base_ink is not None
    assert base_fill is not None
    for state in states:
        ink = _colour(_declared(f".badge.st-{state}", "color") or base_ink)
        fill = _declared(f".badge.st-{state}", "background") or base_fill
        if fill in ("none", "transparent"):
            grounds = [BACKGROUND.lower(), PANEL.lower()]
        elif "gradient" in fill:
            grounds = [BACKGROUND.lower()]
        else:
            grounds = [_colour(fill)]
        for ground in grounds:
            ratio = contrast(ink, ground)
            assert ratio >= AA, (state, ink, ground, round(ratio, 2))
