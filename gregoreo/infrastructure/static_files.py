"""The page's static files: two vendored (htmx and its SSE extension) and our
stylesheet, served by `query` from this package (infrastructure/static/).

Vendored, not fetched from a CDN: the page must work on a host with no way
out, and must run exactly the bytes that were reviewed. Each vendored file
is pinned here, in one place, by its version, the URL of the npm release it
was taken from, its sha256 and its license; a test holds the files to these
hashes (tests/test_page.py) and docs/adr/0045 quotes them. To update one:
take the file from the new release's tarball, put its new version, URL and
hash here, and read the diff.

Options for serving were bytes read once at import (this: three small
files, under 100 KB together, served from memory), or a read per request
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
    package: str
    version: str
    url: str
    sha256: str
    license: str


VENDORED = (
    Vendored(
        name="htmx.min.js",
        package="htmx.org",
        version="2.0.11",
        url="https://registry.npmjs.org/htmx.org/-/htmx.org-2.0.11.tgz",
        sha256="d6fdc75f204e6bdefa99b69bf1e6d4ac69b8a364f77929f45c13476b4000f717",
        license="0BSD (Zero-Clause BSD)",
    ),
    Vendored(
        name="sse.js",
        package="htmx-ext-sse",
        version="2.2.4",
        url="https://registry.npmjs.org/htmx-ext-sse/-/htmx-ext-sse-2.2.4.tgz",
        sha256="3b5992a541619babefc4c169505af474df5c3039da51e59b96ccf9241ecd61d2",
        license="0BSD (BSD Zero Clause License)",
    ),
)
"""The vendored files: `package/dist/<name>` of each npm tarball, unchanged."""

_TYPES = {
    ".js": "text/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
}


@dataclass(frozen=True)
class Static:
    """A file as served: its bytes, its content type, and the version its URL
    carries (`?v=`), so a long cache never keeps a stale copy."""

    body: bytes
    content_type: str
    version: str


def load(directory: Path) -> dict[str, Static]:
    """The servable files of `directory` (by suffix: scripts and stylesheets;
    anything else there is not served)."""
    files = {}
    pinned = {v.name: v.version for v in VENDORED}
    for path in sorted(directory.iterdir()):
        if path.suffix not in _TYPES:
            continue
        body = path.read_bytes()
        # Our own file's version is its content's: a new stylesheet, a new URL.
        version = pinned.get(path.name) or hashlib.sha256(body).hexdigest()[:12]
        files[path.name] = Static(body, _TYPES[path.suffix], version)
    return files


FILES = load(DIRECTORY)


def url(name: str) -> str:
    """A static file's URL, with its version."""
    return f"/static/{name}?v={FILES[name].version}"
