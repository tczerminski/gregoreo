"""The page's static files, served by `query` from this package
(query/adapters/http/static/): three vendored (htmx, its SSE extension, and a
subset of Lucide's icon sprite), the project's logo copied from docs/assets
(the favicon and the mark), and our own stylesheet and three scripts (the
status page's, the alert page's chart readout and marble replay, and every
page's times in the reader's zone).

Vendored, not fetched from a CDN: the page must work on a host with no way
out, and must run exactly the bytes that were reviewed. Each vendored file
is pinned here, in one place, by its version, the URL of the npm release it
was taken from, its sha256 and its license; a test holds the files to these
hashes (tests/test_page.py) and docs/adr/0045 quotes them. To update one:
take the file from the new release's tarball, put its new version, URL and
hash here, and read the diff.

The logo files are copies, never redrawn: `COPIED` pins each to its source
in docs/assets by sha256, and a test holds both to it, so a new logo is
copied again rather than drifting.

Options for serving were bytes read once at import (this: a few small
files, under 120 KB together, served from memory), or a read per request
(a file a running process can be changed under).
"""

import hashlib
from dataclasses import dataclass
from pathlib import Path

DIRECTORY = Path(__file__).parent / "static"


@dataclass(frozen=True)
class Vendored:
    """A file taken whole from a release: what it is and where it came from."""

    name: str
    version: str
    url: str
    sha256: str
    license: str


VENDORED = (
    Vendored(
        name="htmx.min.js",
        version="2.0.11",
        url="https://registry.npmjs.org/htmx.org/-/htmx.org-2.0.11.tgz",
        sha256="d6fdc75f204e6bdefa99b69bf1e6d4ac69b8a364f77929f45c13476b4000f717",
        license="0BSD (Zero-Clause BSD)",
    ),
    Vendored(
        name="sse.js",
        version="2.2.4",
        url="https://registry.npmjs.org/htmx-ext-sse/-/htmx-ext-sse-2.2.4.tgz",
        sha256="3b5992a541619babefc4c169505af474df5c3039da51e59b96ccf9241ecd61d2",
        license="0BSD (BSD Zero Clause License)",
    ),
    # A subset of the release's `package/sprite.svg`: only the symbols the
    # pages use, their shapes unchanged. Three (file-warning, trash-2,
    # triangle-alert) are in the release only as old names that point at
    # another symbol (`<use href="#trash" />`); copied as they stand they
    # would point at nothing here and draw nothing, so each holds the shapes
    # of the symbol it points at. The other option, the three targets added
    # to the subset, leaves a browser one more reference to resolve inside a
    # sprite it already reaches through a `<use>`.
    #
    # The sha256 is the subset's; the release's own file is the tarball's.
    # The version is the release's and the first 8 digits of that sha256: a
    # subset can change within one release, and under the release's version
    # alone a browser would keep the old bytes for the year they are cached.
    #
    # Lucide is ISC; eight of the symbols used (check, circle-pause, circle-x,
    # clock, server, trash-2, triangle-alert, x) are derived from Feather,
    # under MIT. The release's LICENSE, both texts, sits beside it
    # (icons.LICENSE, below); it lists three of them by their old names:
    # pause-circle, x-circle, alert-triangle.
    Vendored(
        name="icons.svg",
        version="1.91.0-4e46777d",
        url="https://registry.npmjs.org/lucide-static/-/lucide-static-1.91.0.tgz",
        sha256="4e46777d7c69e3a49d1f988a22b12612dd38a80fcfd2e4b366cb95de400b10db",
        license="ISC (Lucide Icons and Contributors); MIT (Feather, Cole Bemis) for check,"
        " circle-pause, circle-x, clock, server, trash-2, triangle-alert, x",
    ),
    # The release's `package/LICENSE`, unchanged: the sprite's two licences'
    # texts, kept beside it. Not served (no page loads it: `_TYPES`).
    Vendored(
        name="icons.LICENSE",
        version="1.91.0",
        url="https://registry.npmjs.org/lucide-static/-/lucide-static-1.91.0.tgz",
        sha256="b495047bd93a9b06913511076f504daba17d5bbeb3e0650f3bb53a4220329c57",
        license="ISC (Lucide Icons and Contributors); MIT (Feather, Cole Bemis)",
    ),
)
"""The vendored files: `package/dist/<name>` of each npm tarball, unchanged;
icons.svg, a subset of its tarball's `package/sprite.svg`, and icons.LICENSE,
its `package/LICENSE` (above)."""


@dataclass(frozen=True)
class Copied:
    """A file copied whole from the repository's own assets."""

    name: str
    source: str
    sha256: str


COPIED = (
    Copied(
        "favicon.svg",
        "docs/assets/favicon.svg",
        "9550dd24eb38de947117f33b0a7c1fd9f796ecf90044d61cf466bfb1dec51219",
    ),
    Copied(
        "favicon.ico",
        "docs/assets/favicon.ico",
        "f6ff67e02be3f168655c816221ba069ec2fbbd567ef11278bdb17a5fd7c5593c",
    ),
    Copied(
        "mark-dark.svg",
        "docs/assets/mark-dark.svg",
        "f09c34cb6b214d7fa24c8798fb239badbaffcc47b86ae8d7c113e4f608868177",
    ),
)
"""The logo files: the dark theme's mark (the page is dark) and the favicon."""

_TYPES = {
    ".js": "text/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".svg": "image/svg+xml",
    ".ico": "image/x-icon",
}


@dataclass(frozen=True)
class Static:
    """A file as served: its bytes, its content type, and the version its URL
    carries (`?v=`), so a long cache never keeps a stale copy."""

    body: bytes
    content_type: str
    version: str


def load(directory: Path) -> dict[str, Static]:
    """The servable files of `directory` (by suffix: scripts, stylesheets and
    icons; anything else there is not served)."""
    files = {}
    pinned = {v.name: v.version for v in VENDORED}
    for path in sorted(directory.iterdir()):
        if path.suffix not in _TYPES:
            continue
        body = path.read_bytes()
        # Any other file's version is its content's: a new stylesheet, a new URL.
        version = pinned.get(path.name) or hashlib.sha256(body).hexdigest()[:12]
        files[path.name] = Static(body, _TYPES[path.suffix], version)
    return files


FILES = load(DIRECTORY)


def url(name: str) -> str:
    """A static file's URL, with its version."""
    return f"/static/{name}?v={FILES[name].version}"
