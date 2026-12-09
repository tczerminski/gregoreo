import os
from pathlib import Path

from gregoreo.infrastructure.wal import sync, sync_directory


class FileCursor:
    """The delivery cursor in a small text file, replaced atomically.

    A crash leaves either the old value or the new one, never a torn file:
    write a temporary file, sync it, rename it over the old one, sync the
    directory so the rename itself survives.
    """

    def __init__(self, path: str | os.PathLike) -> None:
        self._path = Path(path)

    def load(self) -> int | None:
        try:
            return int(self._path.read_text())
        except FileNotFoundError:
            return None

    def save(self, lsn: int) -> None:
        tmp = self._path.with_name(self._path.name + ".tmp")
        data = f"{lsn}\n".encode()
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_CLOEXEC, 0o644)
        try:
            written = 0
            while written < len(data):
                written += os.write(fd, data[written:])
            sync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, self._path)
        sync_directory(self._path.parent)
