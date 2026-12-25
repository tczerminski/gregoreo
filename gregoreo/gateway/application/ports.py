"""The port `IngestStream` owns: a connection to `ingest` that carries whole frames.

The application owns it (ports and adapters, ADR 0065), so that the core knows no socket
and no bytes, and a test can be the other side with no thread and no wait.
"""

from collections.abc import Callable
from typing import Protocol

from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import (
    Acknowledged,
    LabelledSamples,
    ProblemClosed,
    ProblemOpen,
    Samples,
    StreamEnded,
)

# What `ingest` may say. A client's own frames are none of it.
type FromIngest = Acknowledged | StreamEnded | ProblemOpen | ProblemClosed | Owed.Summary


class Connection(Protocol):
    """One connection to `ingest`, from its opening on.

    A frame and all that is received up to the next one share one deadline. Once it has
    passed, `send` and `receive` raise TimeoutError.
    """

    def send(self, frame: Samples | LabelledSamples) -> bool:
        """Send the whole frame; False if `ingest` is gone. What it said before it went
        can still be received, but it cannot have settled this frame."""
        ...

    def receive(self) -> FromIngest | None:
        """The next frame of a kind that `ingest` sends, any other being skipped; None once
        the stream has ended or was reset. BadFrame if it does not follow the page."""
        ...

    def over(self) -> bool:
        """Whether the stream is over, asked while no frame waits for its acknowledgement.
        `ingest` has nothing to say then but its last word, so anything there means yes."""
        ...

    def close(self) -> None: ...


# Opens a connection to `ingest`; OSError when it cannot.
type Connect = Callable[[], Connection]
