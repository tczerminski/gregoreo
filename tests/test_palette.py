"""The palette is one coherent set, not a list of hex values: one source, one
name per meaning, derived in OKLCH, and every pair used legible.

- **One source.** The Python palette (application/svg_parts.py) holds every
  token; shard.css's `:root` carries the same names (`LINK` is `--link`)
  with the same values. The stylesheet stays a static file (the CSP allows
  this server's files only), so equality is held by this test, not by
  generating the CSS. A name means one thing: `LINE` in Python and `--line`
  in the stylesheet were two colours, and two names for one value
  (`PROBLEM` and `ORANGE`) are a synonym.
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

import math
import re

from gregoreo.application import svg_parts
from gregoreo.application.svg_parts import (
    BACKGROUND,
    GRID,
    INFO,
    MUTED,
    NEUTRAL_HUES,
    PANEL,
    PROBLEM,
    STATE_COLOURS,
    TEXT,
    contrast,
)
from gregoreo.infrastructure.static_files import DIRECTORY
from tests.board_tools import css_blocks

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


def test_the_stylesheets_tokens_are_the_python_palettes_one_to_one():
    python = {css_name(name): value for name, value in python_palette().items()}
    css = css_palette()
    assert set(python) == set(css), {
        "only in Python": sorted(set(python) - set(css)),
        "only in shard.css": sorted(set(css) - set(python)),
    }
    differing = {n: (python[n], css[n]) for n in python if python[n] != css[n]}
    assert differing == {}, differing


def test_no_two_tokens_name_one_colour():
    """A value with two names is a synonym; the glossary allows none."""
    by_value: dict[str, list[str]] = {}
    for name, value in python_palette().items():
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


def test_oklch_is_ottossons():
    """Reference points: white and black, and sRGB red, green and blue as
    Ottosson's post and CSS Color 4 give them."""
    white, black = oklch("#ffffff"), oklch("#000000")
    assert abs(white[0] - 1) < 1e-6 and white[1] < 1e-6
    assert black[0] == 0 and black[1] == 0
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
    gaps = [b - a for a, b in zip(ordered, ordered[1:], strict=False)]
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
    information's or the links')."""
    hues = {v.lower() for v in [*STATE_COLOURS.values(), PROBLEM, INFO, link_colour()]}
    return {n: v for n, v in python_palette().items() if v not in hues}


def test_the_neutrals_share_one_hue():
    found = {name: oklch(value) for name, value in neutrals().items()}
    assert set(RAMP) <= set(found), sorted(found)
    spread = hue_spread([h for _, _, h in found.values()])
    assert spread <= NEUTRAL_HUE_DEGREES, {n: round(h, 1) for n, (_, _, h) in found.items()}


def test_the_neutrals_lightness_rises_along_the_ramp():
    ramp = [BACKGROUND, PANEL, GRID, MUTED, TEXT]
    lightness = [oklch(c.lower())[0] for c in ramp]
    steps = [b - a for a, b in zip(lightness, lightness[1:], strict=False)]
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


def test_the_semantic_hues_share_one_lightness_and_one_chroma():
    assert_one_lightness_and_chroma(semantic())


def test_the_definition_versions_hues_share_one_lightness_and_one_chroma():
    assert_one_lightness_and_chroma({f"version {i}": c for i, c in enumerate(NEUTRAL_HUES)})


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


def test_every_badges_word_meets_aa_on_its_fill():
    """Each `.badge.st-*` rule's word (its colour, else `.badge`'s) on its
    fill: a solid one's colour; an outline's (no fill) the page's and a
    panel's; a hatched one's the dark chip its word sits on, the page's."""
    states = sorted({m for s, _ in _rules() for m in re.findall(r"^\.badge\.st-([\w-]+)$", s)})
    assert {"ok", "firing", "quarantined", "closed", "pending", "resolving"} <= set(states)
    base_ink = _declared(".badge", "color")
    base_fill = _declared(".badge", "background")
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
