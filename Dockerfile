# gregoreo supports Linux only (ADR 0052), so the gates run in this image.
# Only the `dev` stage exists so far; a runtime stage joins it later.

# Base. Options: a floating `python:3` (a new minor can arrive unannounced),
# the floating `python:3.14-slim` (a patch release arrives on any rebuild), a
# patch tag alone (`python:3.14.11-slim` is rebuilt whenever Debian is), or a
# patch tag with the digest of its multi-platform index. Decided: the last,
# so every gate run sees the same image, CPython and Debian both; the tag keeps
# the line readable, the digest makes it exact. The floating tag already did
# harm: between 3.14.5 and 3.14.11 `http.server` changed how it answers a
# non-GET HTTP/0.9 request line, and three tests that passed on 3.14.5 failed
# on the container's 3.14.11. Cost: a base bump is manual (tag and digest),
# and each bump goes in its own commit with a gate run, so a CPython change is
# never mixed with another change. `slim` over `alpine`: musl would make the
# tests run on a libc that production does not.
FROM python:3.14.11-slim@sha256:03d49e06b761277805c529646a538515c22d7b1e2240fc62b704b0e027a2ae2e AS dev

# uv. Options: `pip install uv` (a second resolver step and a wheel download on
# every build), the install script (curl in the image, unpinned), or copying
# the static binaries from the official image. Decided: the last, pinned by
# the digest of its multi-platform index. uv's version is written in one
# place, .tool-versions, which CI's setup-uv reads too; the build checks the
# copied binary against it, so a digest bumped without .tool-versions (or the
# reverse) fails here instead of giving CI and the container two uvs. Cost: a
# uv upgrade bumps .tool-versions and this digest together, by hand.
COPY --from=ghcr.io/astral-sh/uv@sha256:03bdc89bb9798628846e60c3a9ad19006c8c3c724ccd2985a33145c039a0577b /uv /uvx /bin/
COPY .tool-versions /tmp/
RUN test "$(uv --version | cut -d' ' -f1,2)" = "$(grep '^uv ' /tmp/.tool-versions)"

# A non-root user. Options: root (simplest, but files written to a bind mount
# are root-owned on the host, and tests that rely on permissions pass
# vacuously as root, because root ignores file modes). Decided: user `dev`.
# Cost: every path the build writes needs a chown.
RUN useradd --create-home --uid 1000 dev \
    && mkdir /opt/venv /work /uv-cache \
    && chown dev:dev /opt/venv /work /uv-cache
USER dev

# The virtualenv lives outside the source copy, so a fresh copy of the
# worktree (compose.yaml) reuses it and `uv run` syncs nothing. The uv cache
# sits in a volume (compose.yaml): a rebuild or a changed lock file then
# downloads only the packages that changed. Hard links need one filesystem,
# which a volume and /opt/venv are not, so uv copies (UV_LINK_MODE=copy)
# instead of warning on every install. Cost: the venv holds a copy of each
# package, not links.
ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_CACHE_DIR=/uv-cache \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONDONTWRITEBYTECODE=1

# Dependencies first, source later: only the two files that define them are
# copied, so a source change does not invalidate this layer. `--locked` fails
# on a lock file that disagrees with pyproject.toml, as CI's `uv run --locked`
# does (`--frozen` would use a stale lock without checking it).
# The cache mount keeps the downloads out of the image layer.
WORKDIR /work
COPY --chown=dev:dev pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/uv-cache,uid=1000,gid=1000 \
    uv sync --locked --no-install-project
