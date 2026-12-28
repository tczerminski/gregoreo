"""Random histories of two clients that report bundles, lose answers and report again:
`Entities.judge` against a plain model.

Each client reads the log up to some fact, which may be an old one, and decides from what it
read. A bundle is judged and its answer comes, or is lost, or the bundle itself is on its way
still. Any bundle that was ever sent may arrive again, unchanged, at any later step. After a
refusal because of another's change (15) or an end (19) that it had not read, a client reads
again, and reports again by itself only if it read nothing new about the entities of its
bundle, three times at most. Else a person decides, from what is in force.

The model is the list of the facts written. It is asked for the same verdict. And what the
rule is for is asserted of the list alone, with no word of the rule: whoever changed an entity
named the fact in force, or had read past the newest end, and a bundle that was accepted once
writes nothing when it comes again. From these two no change is undone by one who has not seen
it, and no entity that ended comes back.

Whatever passes is applied at the LSNs it would lie at, as a restart does: a fact that passes
and that the lifecycle refuses would leave a log that does not open again. Two of the
definitions have one identity.
"""

from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from typing import ClassVar, NamedTuple

from hypothesis import event, settings
from hypothesis import strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine,
    invariant,
    precondition,
    run_state_machine_as_test,
)

from gregoreo.facts.domain.bundle import Bundle
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.domain.events import Recorded
from gregoreo.facts.domain.port import RefusalCode
from gregoreo.ingest.domain import entities
from tests.check_facts import AT
from tests.drawn_definitions import up_with
from tests.drawn_types import initialize, rule
from tests.hypothesis_profiles import examples
from tests.reported_kinds import DEFINED, LOG_ID, OF_ONE_IDENTITY, Shard, define, refused, remove

NAMES = ("hot", "new", "up")
CONTENTS = {
    name: [up_with(name=b'"%s"' % name.encode(), threshold=t) for t in (b"0.5", b"1.5", b"2.5")]
    # Of semantics nobody implements here: in force only since an earlier release, and never
    # taken again.
    + [b'{"name":"%s","semantics":2}' % name.encode()]
    for name in NAMES
}
CONTENTS["up"][1:3] = OF_ONE_IDENTITY  # in place of two, so that they meet often
NAME_OF = {content: name for name, contents in CONTENTS.items() for content in contents}
OTHER_SEMANTICS = {contents[-1] for contents in CONTENTS.values()}
NOTHING = b"{"  # names no entity
ANOTHER_LOG = bytes(16)
BEFORE_A_FACT = 29  # bytes of a record before its first fact


def name_of(report: Bundle.Report) -> str | None:
    return NAME_OF.get(report.content) if report.kind is DEFINED else report.content.decode()


class Written(NamedTuple):
    lsn: int
    name: str
    content: bytes | None  # None: the entity ended
    cited: tuple[int, ...]


class Model:
    """The facts written, and what the rule says of them. It shares no code with the subject.

    `name_of`: the check that a report of these tests is about, None for content that names none.
    """

    def __init__(self, name_of: Callable[[Bundle.Report], str | None] = name_of) -> None:
        self.facts: list[Written] = []
        self._name_of = name_of

    def in_force(self, up_to: int) -> dict[str, Written]:
        newest = {fact.name: fact for fact in self.facts if fact.lsn <= up_to}
        return {name: fact for name, fact in newest.items() if fact.content is not None}

    def news(self, names: set[str | None], since: int) -> list[Written]:
        return [fact for fact in self.facts if fact.lsn > since and fact.name in names]

    def newest_end(self) -> int:
        return max((fact.lsn for fact in self.facts if fact.content is None), default=0)

    def verdict(self, bundle: Bundle, end: int) -> tuple[list[tuple[int, int, int]], list[object]]:
        """The refusals: place, code and LSN. And for each report in its place the LSN it has
        already, or None if it is to be written."""
        if bundle.log_id != LOG_ID:
            return [(1, 20, 0)], []
        if bundle.read_up_to > end:
            return [(1, 20, 0)], []
        refusals, answers = [], list[object]()
        seen = set[str | None]()  # what the sound reports before this one are about
        for place, report in enumerate(bundle.reports, 1):
            name, ends = self._name_of(report), report.kind is not DEFINED
            now = self.in_force(end).get(name or "")
            lsn = now.lsn if now else 0
            twin = now is not None and {now.content, report.content} == set(OF_ONE_IDENTITY)
            sound = name is not None and report.content not in OTHER_SEMANTICS and not twin
            code, said, answer = 0, 0, None
            if not sound or (ends and not report.replaces):
                code = 16
            elif name in seen:
                code = 17
            elif report.replaces > end:
                code, said = 15, lsn
            elif now and now.content == report.content:
                answer = lsn
            elif ends and not now:
                answer = 0
            elif report.replaces != lsn:
                code, said = 15, lsn
            elif not now and bundle.read_up_to < self.newest_end():
                code, said = 19, self.newest_end()
            if code != 16:
                seen.add(name)
            if code:
                refusals.append((place, code, said))
            answers.append(answer)
        return refusals, answers


@dataclass
class Sent:
    client: int
    bundle: Bundle
    tries: int = 1
    accepted: bool = False
    answered: bool = True


_CLIENTS = st.integers(0, 1)
_ONE_EACH = st.lists(st.sampled_from(NAMES), min_size=1, max_size=3, unique=True)
_ANY_NAMES = st.lists(st.sampled_from(NAMES), min_size=1, max_size=3)
_FATES = st.sampled_from(["answered", "answered", "the answer lost", "on its way"])
_ARRIVED = st.sampled_from(["answered", "the answer lost"])

REACHED = {
    "written: a first definition",
    "written: a redefinition",
    "written: a removal",
    "so already: a definition",
    "so already: a removal",
    "refused: 15 with the LSN in force",
    "refused: 15 with nothing in force",
    "refused: a REPLACES beyond the end of the log",
    "refused: 16",
    "refused: 16 with a sound report about the same check",
    "refused: another definition of the identity in force",
    "refused: another definition of the identity in force, whose REPLACES is wrong too",
    "refused: of semantics no longer implemented, in force",
    "refused: 17",
    "refused: 19",
    "refused: 20 for the id",
    "refused: 20 beyond the end of the log",
    "a bundle written in part",
    "a repeat with nothing changed",
    "a repeat after another client's change",
    "a repeat after another client's end",
    "a repeat after its own client's change",
    "a repeat of a bundle that never arrived",
    "a repeat of a refused bundle",
    "a repeat of a first definition that somebody ended",
    "a report again by itself",
    "a report again by itself, accepted",
    "left to a person",
    "left to a person after three tries",
    "left to a person: not the log it read",
    "restored",
}


class TwoClientsMachine(RuleBasedStateMachine):
    # Over the examples of a run, for the test of the reach below.
    reached: ClassVar[Counter[str]] = Counter()

    def __init__(self) -> None:
        super().__init__()
        self.shard = Shard()
        self.model = Model()
        self.end = 100
        self.restored_at = 0  # the end of the log then: once more at the same one says nothing
        self.sent: list[Sent] = []
        self.refused: list[Sent] = []  # those whose client has yet to read again
        self.wrote: dict[int, int] = {}  # by LSN: which client wrote it

    def _reach(self, what: str) -> None:
        TwoClientsMachine.reached[what] += 1
        event(what)

    # --- a client ---

    def _read(self, data: st.DataObject) -> int:
        """Up to where a client read: the newest fact, any earlier one, or none."""
        lsns = [0, *(fact.lsn for fact in self.model.facts)]
        return lsns[-1] if data.draw(st.booleans()) else data.draw(st.sampled_from(lsns))

    @rule(data=st.data(), client=_CLIENTS, fate=_FATES)
    def report(self, data: st.DataObject, client: int, fate: str) -> None:
        read_up_to = self._read(data)
        view = self.model.in_force(read_up_to)
        reports = []
        for name in data.draw(_ONE_EACH | _ONE_EACH | _ANY_NAMES):
            known = view[name].lsn if name in view else 0
            if known and data.draw(st.booleans()):
                reports.append(remove(name, known))
            else:
                # What is in force already, too, as whoever runs a command twice does.
                same = [view[name].content or b""] * 2 if known else []
                content = data.draw(st.sampled_from(CONTENTS[name] + CONTENTS[name][:3] + same))
                reports.append(define(content, known))
        self._send(Sent(client, Bundle(LOG_ID, read_up_to, tuple(reports))), fate)

    @precondition(lambda self: self._behind())
    @rule(data=st.data(), client=_CLIENTS)
    def report_a_first_definition_read_before_an_end_elsewhere(
        self, data: st.DataObject, client: int
    ) -> None:
        """Refused though nothing happened to its entity: the client may do it again by itself.
        The other rules hardly ever lead there."""
        name, read_up_to = data.draw(st.sampled_from(self._behind()))
        report = define(data.draw(st.sampled_from(CONTENTS[name][:3])))
        self._send(Sent(client, Bundle(LOG_ID, read_up_to, (report,))), "answered")

    def _behind(self) -> list[tuple[str, int]]:
        """The names with nothing in force and nothing new after a fact below the newest end,
        each with the LSN of that fact."""
        newest, in_force = self.model.newest_end(), self.model.in_force(self.end)
        return [
            (name, fact.lsn)
            for name in NAMES
            for fact in self.model.facts
            if name not in in_force and fact.lsn < newest and not self.model.news({name}, fact.lsn)
        ]

    @precondition(lambda self: len(self.sent) % 3 == 2)
    @rule(data=st.data(), client=_CLIENTS)
    def report_in_error(self, data: st.DataObject, client: int) -> None:
        """A client with a fault, or of another log: of what it says nothing may be written
        that its bundle does not entitle it to."""
        name = data.draw(st.sampled_from(NAMES))
        lsns = [0, self.end, *(fact.lsn for fact in self.model.facts)]
        # Or where the next fact will lie: a repeat could then match it by accident.
        ahead = self.end + BEFORE_A_FACT
        lsn = ahead if data.draw(st.booleans()) else data.draw(st.sampled_from(lsns))
        wrong = [define(NOTHING), remove(name, 0), remove(name, lsn)]
        wrong += [define(content, lsn) for content in CONTENTS[name]]
        reports = tuple(data.draw(st.lists(st.sampled_from(wrong), min_size=1, max_size=2)))
        log_id = data.draw(st.sampled_from([LOG_ID, LOG_ID, ANOTHER_LOG]))
        read_up_to = data.draw(st.sampled_from([self._read(data), self.end, self.end + 1]))
        self._send(Sent(client, Bundle(log_id, read_up_to, reports)), "the answer lost")

    @rule(data=st.data(), client=_CLIENTS, name=st.sampled_from(NAMES))
    def report_what_was_read_in_a_longer_log(
        self, data: st.DataObject, client: int, name: str
    ) -> None:
        """This one was put back from a copy: the same id, and less than the client had read."""
        report = define(data.draw(st.sampled_from(CONTENTS[name])))
        self._send(Sent(client, Bundle(LOG_ID, self.end + 1, (report,))), "answered")

    @precondition(lambda self: self.sent)
    @rule(data=st.data(), fate=_ARRIVED)
    def repeat(self, data: st.DataObject, fate: str) -> None:
        # Of an accepted one more often than their share: that is what the rule is about.
        accepted = [sent for sent in self.sent if sent.accepted]
        biased = data.draw(st.booleans())
        sent = data.draw(st.sampled_from(accepted if accepted and biased else self.sent))
        names = {name_of(report) for report in sent.bundle.reports}
        news = self.model.news(names, sent.bundle.read_up_to)
        if not sent.answered:
            self._reach("a repeat of a bundle that never arrived")
        elif not sent.accepted:
            self._reach("a repeat of a refused bundle")
        else:
            own = [fact for fact in news if self.wrote.get(fact.lsn) == sent.client]
            others = [fact for fact in news if fact not in own]
            if others:
                self._reach("a repeat after another client's change")
            if any(fact.content is None for fact in others):
                self._reach("a repeat after another client's end")
            if len(own) > len(sent.bundle.reports):
                self._reach("a repeat after its own client's change")
        self._arrives(sent, fate)

    @precondition(lambda self: self.refused)
    @rule(data=st.data(), fate=_FATES)
    def read_again(self, data: st.DataObject, fate: str) -> None:
        sent = self.refused.pop(data.draw(st.integers(0, len(self.refused) - 1)))
        read_up_to = max(self._read(data), sent.bundle.read_up_to)  # it may lag still
        names = {name_of(report) for report in sent.bundle.reports}
        news = [f for f in self.model.news(names, sent.bundle.read_up_to) if f.lsn <= read_up_to]
        if news:
            self._reach("left to a person")
        elif sent.tries == 3:
            self._reach("left to a person after three tries")
        else:
            self._reach("a report again by itself")
            again = Bundle(LOG_ID, read_up_to, sent.bundle.reports)
            self._send(Sent(sent.client, again, sent.tries + 1), fate)

    # --- on the way, and there ---

    def _send(self, sent: Sent, fate: str) -> None:
        self.sent.append(sent)
        if fate == "on its way":
            sent.answered = False
        else:
            self._arrives(sent, fate)

    def _arrives(self, sent: Sent, fate: str) -> None:
        bundle = sent.bundle
        verdict = self.shard.judge(
            *bundle.reports, read_up_to=bundle.read_up_to, log_id=bundle.log_id, end=self.end
        )
        refusals, answers = self.model.verdict(bundle, self.end)
        repeated, sent.answered = sent.accepted, True
        if refusals:
            assert refused(verdict) == refusals
            for place, code, lsn in refusals:
                self._refusal(sent, place, code, lsn)
            # What a client can tell from the code alone: with 20 nothing that it read holds
            # here, and it does not go on by itself. With 19 it reads on, as the end that it is
            # told of lies past all it had read.
            codes = {code for _, code, _ in refusals}
            lost = bundle.log_id != LOG_ID or bundle.read_up_to > self.end
            assert (codes == {20}) == (20 in codes) == lost
            assert all(lsn > bundle.read_up_to for _, code, lsn in refusals if code == 19)
            if fate == "answered":
                if lost:
                    self._reach("left to a person: not the log it read")
                elif codes <= {15, 19}:
                    self.refused.append(sent)
            return

        assert isinstance(verdict, entities.Judged)
        assert verdict.known == {p: lsn for p, lsn in enumerate(answers, 1) if lsn is not None}
        assert [p for p, _, _ in verdict.written] == [
            p for p, lsn in enumerate(answers, 1) if lsn is None
        ]
        # The rule's end: a bundle accepted once is so, or refused, for good.
        assert not (repeated and verdict.written)
        if repeated:
            self._reach("a repeat with nothing changed")
        elif sent.tries > 1:
            self._reach("a report again by itself, accepted")
        if verdict.written and verdict.known:
            self._reach("a bundle written in part")
        for place in verdict.known:
            kind = "a definition" if bundle.reports[place - 1].kind is DEFINED else "a removal"
            self._reach(f"so already: {kind}")
        sent.accepted = True
        self._write(sent, verdict)

    def _refusal(self, sent: Sent, place: int, code: int, lsn: int) -> None:
        if code == RefusalCode.ANOTHER_IN_FORCE:
            if sent.bundle.reports[place - 1].replaces > self.end:
                self._reach("refused: a REPLACES beyond the end of the log")
            self._reach(f"refused: 15 with {'the LSN' if lsn else 'nothing'} in force")
        elif code == RefusalCode.INVALID_CONTENT:
            self._reach("refused: 16")
            reports = sent.bundle.reports
            report, name = reports[place - 1], name_of(reports[place - 1])
            now = self.model.in_force(self.end).get(name or "")
            if report.content in OF_ONE_IDENTITY:
                assert now is not None
                twin = "refused: another definition of the identity in force"
                self._reach(twin)
                if report.replaces != now.lsn:
                    self._reach(f"{twin}, whose REPLACES is wrong too")
            if now is not None and report.content == now.content:
                self._reach("refused: of semantics no longer implemented, in force")
            told = {place for place, code, _ in self.model.verdict(sent.bundle, self.end)[0]}
            others = [name_of(r) for p, r in enumerate(reports, 1) if p not in told]
            if name is not None and name in others:
                self._reach("refused: 16 with a sound report about the same check")
        elif code == RefusalCode.ENDED_SINCE_READ:
            self._reach("refused: 19")
            if sent.accepted:
                self._reach("a repeat of a first definition that somebody ended")
        elif code == 20:
            beyond = sent.bundle.log_id == LOG_ID
            self._reach(f"refused: 20 {'beyond the end of the log' if beyond else 'for the id'}")
        else:
            self._reach(f"refused: {code}")

    def _write(self, sent: Sent, verdict: entities.Judged) -> None:
        self.end += BEFORE_A_FACT
        newest_end = self.model.newest_end()  # before the bundle: its own removals are no news
        for place, fact, cited in verdict.written:
            lsn, asked = self.end, sent.bundle.reports[place - 1]
            self.end += 40
            # Of the list of facts alone: its client names the fact in force, or had read past
            # the newest end.
            before = self.model.in_force(lsn).get(fact.check)
            if before is None:
                assert sent.bundle.read_up_to >= newest_end
            else:
                assert asked.replaces == before.lsn
            assert cited == (() if before is None else (before.lsn,))
            if isinstance(fact, CheckDefined):
                assert (fact.definition, asked.kind) == (asked.content, DEFINED)
                content: bytes | None = asked.content
                self._reach(f"written: a {'redefinition' if before else 'first definition'}")
            else:
                assert before is not None
                assert before.content is not None
                old = CheckDefined.of(before.content, AT)
                assert fact == CheckRemoved(fact.check, old.version, AT)
                content = None
                self._reach("written: a removal")
            self.shard.apply(Recorded(lsn, fact, context=cited))
            self.wrote[lsn] = sent.client
            # After the assertions: two facts of a bundle are about two entities.
            self.model.facts.append(Written(lsn, fact.check, content, cited))

    # --- the shard ---

    @initialize(name=st.sampled_from([*NAMES, None]))
    def begin_with_a_definition_of_an_earlier_release(self, name: str | None) -> None:
        if name is None:
            return
        content = CONTENTS[name][-1]
        self.shard.apply(Recorded(self.end, CheckDefined.of(content, AT)))
        self.model.facts.append(Written(self.end, name, content, ()))
        self.end += 40

    @precondition(lambda self: self.end != self.restored_at)
    @rule()
    def restore(self) -> None:
        self._reach("restored")
        self.restored_at = self.end
        fresh = Shard()
        fresh.checks.restore(self.shard.checks.snapshot())
        fresh.entities.restore(self.shard.entities.newest_end)
        self.shard = fresh

    @invariant()
    def equals_the_model(self) -> None:
        assert self.shard.entities.newest_end == self.model.newest_end()
        assert {
            name: (held.lsn, held.event.definition, held.context)
            for name, held in self.shard.checks.snapshot().items()
        } == {
            name: (fact.lsn, fact.content, fact.cited)
            for name, fact in self.model.in_force(self.end).items()
        }


TwoClientsMachine.TestCase.settings = settings(
    max_examples=examples(60), stateful_step_count=40, deadline=None
)
test_no_repeat_undoes_what_another_client_did = TwoClientsMachine.TestCase


def test_the_machine_reaches_what_it_is_for() -> None:
    # The same examples at each run, so the reach is a fact about the rules above.
    TwoClientsMachine.reached.clear()
    fixed = settings(
        max_examples=200, stateful_step_count=40, deadline=None, derandomize=True, database=None
    )
    run_state_machine_as_test(TwoClientsMachine, settings=fixed)
    assert TwoClientsMachine.reached.keys() == REACHED
