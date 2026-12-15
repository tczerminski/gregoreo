# gregoreo supports Linux only (ADR 0052), so the gates run in this image.
# Only the `dev` stage exists so far; a runtime stage joins it later.

# Base. Options: a floating `python:3` (a new minor can arrive unannounced),
# the floating `python:3.14-slim` (a patch release arrives on any rebuild), a
# digest pin (exact, but unreadable), a patch tag. Decided: the patch tag
# `python:3.14.11-slim`, so every gate run sees the same CPython. The floating
# tag already did harm: between 3.14.5 and 3.14.11 `http.server` changed how it
# answers a non-GET HTTP/0.9 request line, and three tests that passed on 3.14.5
# failed on the container's 3.14.11. Cost: a base bump is manual, and each bump
# goes in its own commit with a gate run, so a CPython change is never mixed
# with another change. `slim` over `alpine`: musl would make the tests run on a
# libc that production does not.
FROM python:3.14.11-slim AS dev

# uv. Options: `pip install uv` (a second resolver step and a wheel download on
# every build), the install script (curl in the image, unpinned), or copying
# the static binaries from the official image. Decided: the last, pinned by
# tag so a rebuild cannot bring a different uv. Cost: the tag must be bumped by
# hand when uv is upgraded.
COPY --from=ghcr.io/astral-sh/uv:0.11.17 /uv /uvx /bin/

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
# copied, so a source change does not invalidate this layer. `--frozen` fails
# on a lock file that disagrees with pyproject.toml instead of rewriting it.
# The cache mount keeps the downloads out of the image layer.
WORKDIR /work
COPY --chown=dev:dev pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/uv-cache,uid=1000,gid=1000 \
    uv sync --frozen --no-install-project
