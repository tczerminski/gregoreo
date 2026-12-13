# Power cuts over LazyFS

`test_lazyfs.py` builds a Linux image with [LazyFS](https://github.com/dsrhaslab/lazyfs)
(pinned in `Containerfile`) and runs `driver.py` in it: `python -m gregoreo ingest`
on a LazyFS mount takes batches, and at seeded random moments the driver stops
it, tells LazyFS to drop every unsynced byte (`lazyfs::clear-cache`), kills it,
remounts, and checks that every acknowledged batch is still there.

Run it (deselected from a plain `uv run pytest`):

```sh
# Podman on a Mac (podman machine start, if it isn't running)
DOCKER_HOST="unix://$(podman machine inspect --format '{{.ConnectionInfo.PodmanSocket.Path}}')" \
TESTCONTAINERS_RYUK_DISABLED=true GREGOREO_IT_REQUIRE_RUNTIME=1 \
uv run pytest -m lazyfs --no-cov -v

# Docker (CI does this)
GREGOREO_IT_REQUIRE_RUNTIME=1 uv run pytest -m lazyfs --no-cov -v
```

The driver by hand, for one seed or one mutant:

```sh
podman build -t gregoreo-lazyfs -f tests/lazyfs/Containerfile <dir with Containerfile, pyproject.toml, uv.lock>
podman run --rm --device /dev/fuse --cap-add SYS_ADMIN --security-opt apparmor:unconfined \
  -v "$PWD:/src:ro" [-e GREGOREO_LAZYFS_MUTANT=skip-segment-fsync] gregoreo-lazyfs \
  python tests/lazyfs/driver.py run --seed 7 --cuts 15
```

## What it can't catch: a missing directory sync

LazyFS models file data only. Its `lfs_create`, `lfs_unlink` and `lfs_mkdir`
call `open`, `unlink` and `mkdir` on its root directory at once, and it has
no `fsyncdir` (Fusepp leaves it null; the kernel's FUSE answers fsync on a
directory with success once LazyFS says ENOSYS). So a directory entry is
durable the moment it is made, and a medium that skips the directory sync
after a create passes every cut. Checked at the pinned commit and at 0.3.1,
and by a run (15 cuts, 7814 batches acknowledged, passed; ADR 0039, "What
LazyFS does not catch").

There is no test for it here: it would test LazyFS, not gregoreo, for 20 s
a run. The directory sync is covered by `tests/test_disk_crashes.py`, whose
simulated page cache drops directory entries not synced. If a LazyFS release
models directory entries, add a mutant that skips the directory sync on
create (`FileOps.sync_directory` after an `O_CREAT` open) to `driver.py`.
