"""The close+5 guard: the last chance to record each day's close of record.

Two cycles a session day carry a close tag, and the guard runs five minutes after the
option close to check that both landed. It is per-tag and asymmetric, because the two
closes are not equally recoverable.

An ``option_close`` that never landed can be refetched. Option quotes freeze at the
option close, so a fetch at close+5 still observes the closing marks. The fill is
written as its own segment and carries the close slot in ``snap_ts``, never its fetch
minute, so a reader asking for the close gets the close. A fill that captured nothing
writes no segment at all. The day already holds the gap row from the cycle that failed
at the close, and a second row for that one minute would double-count it in every
per-slot completeness read, so the attempt is recorded in the outcome instead. A fill
that landed but gave up a date window is named too, because the window that fails at
close+5 is usually the one that failed intraday, so the membership comparison is blind
in the same place and nothing else would say the close is a window short.

A fill that landed short of the day's intraday chain gets one marker row per missing
series, so a series the vendor stopped offering is recorded rather than left a hole.
Which series those are is a subtraction, not a difference. Every expiration in the
baseline and absent from the fill splits into two populations: the ones whose date
window was fetched successfully, which the vendor withdrew, and the ones inside a window
the fetch gave up, which were merely missed and which the fill has already marked with
that window's own class. Only the first population is this writer's. Marking the second
would duplicate a row and relabel a collection failure as a delisting, which is the
distinction the marker exists to draw.

A ``spot_close`` that never landed is unrecoverable by construction. The 16:00 moment
cannot be re-observed at 16:20. A post-close fetch would carry frozen option marks
against an extended-hours underlying, which is the moment-mixing the tag exists to
prevent. So it is recorded as an explicit absent-marker and nothing is fetched.

The five-minute limit is pinned in code rather than in config, because it defines what
an option close means and not how loudly to complain. Past it the fill is refused
outright.

The guard is the sole writer of the ``spot_close`` absent-marker, and the equity close
still gets one row however the writers are ordered. There are four orders.

1. On a post-close restart the guard runs before startup gap marking, so the minutes it
   owns are already recorded when the marker walks the day and are not marked a second
   time.
2. When gap marking ran first, the guard finds the close minute recorded by an untagged
   ``daemon_dead`` or ``slot_overrun`` row and adds no row of its own. That is a restart
   or a stall that ends between the equity close and close+5.
3. On a tick that wakes past close+5 from a stall across the equity close, the daemon's
   wiring runs the guard after that tick's overrun markers, so this is order 2 again
   rather than a race. A startup that slept across the equity close between the loop's
   first clock read and the guard's own, and woke past close+5's minute, leaves the
   guard to that first tick for the same reason (marketlake #608). One that woke inside
   close+5's minute runs the guard at once, because the first tick would refuse the
   option-close fill. The close minute then carries a row from the guard and one from
   the tick's overrun markers, which is the price of keeping the fill.
4. When the 16:00 cycle's quotes write fails, the cycle itself writes a gap row at the
   failed segment's path, tagged with the close, minutes before the guard runs
   (marketlake #769). The guard reads it as a cycle that ran and failed, as after a fetch
   failure, and adds no row of its own. Only when that gap row fails too does the guard's
   marker record the minute.

Which tickers it checks is a rule of its own, because every row it writes names one. A
ticker is checked for a close when a capture span covers that close's minute. The guard
reads the capture-spans file, not the roster, so a ticker retired between the equity
close and this run still gets its owed marker: its span still covers 16:00 even though it
has left the roster. The span also carries whether options were captured, so the guard
knows whether the option close was owed. The master turns each span's ``instrument_id``
back into the ticker symbol that names the row. Both are read when the guard runs, never
held from daemon start. ``run`` says why.
"""

from __future__ import annotations

import os
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

from lake import journal
from lake.capture_spans import CaptureSpans
from lake.manifest import latest_entries
from lake.paths import LakePaths
from lake.security_master import SecurityMaster
from lake.session import OPTION_CLOSE, SPOT_CLOSE, SessionClock, SessionPhase

# The reason on a marker for a close that was never observed. The equity close is one
# moment and it passed unwitnessed, so nothing names a failure to retry.
SPOT_CLOSE_UNOBSERVED = "spot_close_unobserved"

# The reason on a marker for an expiration the intraday chain carried and the close+5
# fill did not. The fill still stands for the series it does hold, so this names the
# shortfall rather than voiding the fill.
#
# It means the series was fetched for and not returned, so the vendor no longer offers
# it. A series the fetch never reached, because its date window was given up, carries
# that window's own class instead, written by the fill rather than here. Keeping the two
# apart is the whole point of the reason: one is a delisting and the other is a
# collection failure, and they need different answers downstream.
OPTION_CLOSE_SERIES_ABSENT = "option_close_series_absent"

_STAMP = "%Y%m%dT%H%M%S%f"

# How many names one marker segment tries before its write gives up. ``_write`` says why
# a name can be taken. Two writers at most share a stamp, so a few is plenty.
_NAME_TRIES = 8


@dataclass(frozen=True)
class GuardOutcome:
    """What the guard did for one session day, and what the nightly report should say.

    Three of the design's rules end in "flags the nightly report". That report exists now,
    written by ``lake.sweep``, and it does not carry any of this: the sweep summarises its
    own three walks and nothing reads the guard's files into it. Everything the report
    would say is here, so whoever folds it in reads this rather than guessing where to
    write. Meanwhile ``report.write_close_guard`` files each run under
    ``reports/close_guard/`` and the daemon prints it beside.

    ``problems`` is the one field that interpolates an exception, and its strings keep the
    fuller message. The file drops it, so a reader with the daemon's log gets what the
    exception said and the tree the dashboard may read gets the class alone. The other
    eight fields are composed from tickers, counts, error classes, dates, and the two
    source names, so they go down whole. ``report.redacted`` owns that split and says
    why.

    ``spot_owed`` and ``option_owed`` are the denominator the six lists are read against,
    and without them a clean day and a day that examined nobody write the same document.
    Each is the tickers that owed that close, taken from the ``_covering`` call the run
    already makes. The two are separate because a ticker onboarded between the closes owes
    only the later one, and a ticker retired between them owes only the earlier one.
    Tickers rather than a count, because a file read after the fact wants to know which of
    the tickers that owed a close is the one sitting in ``unobserved``. The stderr line
    prints the two lengths instead, since one log line cannot carry a roster.

    A ticker whose day compaction has already sealed stays in the roster it owed. The
    guard is finished with a sealed day rather than failing to check it, and the roster
    answers what the spans owed rather than what this run opened.

    ``sources_missing`` names which of the spans and the master did not answer, which is
    one reason a roster comes back empty. Which of absent and unreadable it was goes
    unsaid here, because the readers answer ``None`` for both. The daemon's readers say it
    on stderr instead: an unreadable file prints a line through ``reference_read`` when it
    first fails and when it next reads, and an absent one prints nothing (marketlake #536).
    Two other routes reach an empty roster. A lake whose tickers have all been retired
    answers from both files and owes nobody a close, and a span the master cannot name that
    day is recorded in ``problems`` by ``_covering``.
    """

    day: date
    filled: tuple[str, ...] = ()
    unobserved: tuple[str, ...] = ()
    baseline_less: tuple[str, ...] = ()
    shortfalls: tuple[str, ...] = ()
    refused: tuple[str, ...] = ()
    problems: tuple[str, ...] = ()
    spot_owed: tuple[str, ...] = ()
    option_owed: tuple[str, ...] = ()
    sources_missing: tuple[str, ...] = ()

    @property
    def reportable(self) -> bool:
        """Whether anything here belongs in the nightly report.

        A run that owed nothing is reportable too, for the opposite reason to every other
        field here. The five finding fields say the guard found something. Two empty
        rosters say it looked at nobody, which is the case where the check is not running
        at all, and that is worth more attention than a clean day.

        Both rosters have to be empty. A lake of equity-only tickers owes no option close
        on any day, and calling that reportable would page a healthy lake every session.
        """
        if not (self.spot_owed or self.option_owed):
            return True
        return bool(
            self.unobserved
            or self.baseline_less
            or self.shortfalls
            or self.refused
            or self.problems
        )


@dataclass
class _Findings:
    filled: list[str] = field(default_factory=list)
    unobserved: list[str] = field(default_factory=list)
    baseline_less: list[str] = field(default_factory=list)
    shortfalls: list[str] = field(default_factory=list)
    refused: list[str] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)


class CloseGuard:
    """Checks both close tags landed, fills the recoverable one, marks the other.

    ``fill`` is the injected fetch. It is handed a ticker and the close slot and returns
    a ``capture.FillResult``, which is what the daemon passes and what a fake here has to
    return too. Three of its four fields are the guard's, and it reads every one: the
    expirations the fill captured, the date windows its fetch gave up on, and the
    representative error class. A bare expiration list carried only the first, which left
    a partially failed fill unable to say so and made a series the fetch missed
    indistinguishable from one the vendor withdrew.

    The fourth is ``routed_columns``, the drift signature the landed segment carried, and
    it is not the guard's at all. The daemon's own fill closure reads it and pages it, so
    a fake here that returns the three above is still a complete fake for this class.

    The fill both fetches and journals, because the row it lands carries the close slot
    rather than its own fetch minute and only the writer can stamp that. Leaving it unset
    makes the guard marker-only, which is what a marker-side test wants.

    ``spans`` and ``master`` are both readers, not values. Between them they answer the
    only question the guard asks before it writes: did this ticker owe a close at this
    moment. The spans file says which instruments were in scope at a close's minute, and
    the master turns an ``instrument_id`` into the ticker symbol. Both are read when the
    guard runs, because onboarding and retiring write these files while the daemon runs
    and a copy from daemon start answers for the wrong moment. See ``run``.
    """

    def __init__(
        self,
        *,
        lake_root: Path | str,
        spans: Callable[[], CaptureSpans | None],
        session_clock: SessionClock,
        master: Callable[[], SecurityMaster | None],
        fill=None,
        pid: int | None = None,
    ) -> None:
        self._root = Path(lake_root)
        self._spans = spans
        self._session_clock = session_clock
        self._master = master
        self._fill = fill
        self._pid = os.getpid() if pid is None else pid

    def run(self, day: date) -> GuardOutcome:
        """Check the day's two closes, once, at or after close+5.

        What the guard writes is a claim that a named ticker owed a close and nothing
        observed it. Absence cannot be read off the lake, because a ticker that captured
        nothing looks the same as one that was never owed anything. So the guard reads a
        source outside the data: the capture spans.

        Each close is checked against its own minute. A ticker owes the equity close when
        a span covers 16:00, and the option close when a span covers 16:15 and captured
        options. The two are separate because a ticker onboarded between the closes owes
        only the later one, and a ticker retired between them owes only the earlier one.
        A span covering 16:00 but ending before 16:15 is exactly the retired-at-16:02
        case, and it still gets its spot-close marker because the guard reads spans rather
        than the live roster.

        The spans and the master are read here, not held from daemon start, because
        onboarding and retiring write them while the daemon runs. A copy from daemon start
        would answer for the wrong moment: it would miss a ticker onboarded mid-session
        and mark one retired mid-session. One read per run, so every ticker in a run is
        judged against one snapshot.

        Both rosters go into the outcome, because every other field says what was wrong
        and none says what was examined. Without them, a day where every close landed for
        every ticker and a day where the spans file was missing write the same file. That
        is the ambiguity ``report.write_close_guard`` avoids by filing on a clean day,
        reappearing inside the document it writes.

        Nothing here raises. The guard runs from a hook ``run_loop`` does not wrap, so a
        raise would exit the process, and under ``KeepAlive`` the successor would reach
        the same minute and raise again. Failures resolve into ``problems`` at one of two
        grains. A prologue failure stops the run, because those reads decide who is owed a
        marker and which days are already sealed. A per-ticker failure costs that ticker
        alone and the run carries on, because the rest still owe their markers. The
        dispatcher wraps this call too, for whatever a later edit adds that neither grain
        foresees.
        """
        found = _Findings()
        # Neither source has answered yet, and each is struck off as it does. Starting
        # from the answer rather than arriving at it is what keeps the field honest on
        # every path out of here. A reader that raises never reaches its own removal, so
        # it stays named, which is what a reader that did not answer means. Assigning an
        # empty tuple up front and filling it after both reads would instead claim both
        # files answered on any failure above the assignment.
        unanswered = ["spans", "master"]
        try:
            # Every call the run cannot proceed without sits in here, including the
            # calendar's. Three of them used to sit above the try while the docstring
            # above said nothing raises, and a spans reader that raised ``OSError`` came
            # straight back out of this method. Nothing in production passes a reader that
            # raises. The guard is worth keeping anyway, because this method runs from a
            # hook ``run_loop`` does not wrap, so the first reader that does raise takes
            # the daemon with it.
            #
            # The sources are read before the ledger, so a prologue that failed on the
            # ledger read and stayed silent about a missing spans file would name the
            # rarer of the two failures and hide the likelier.
            master = self._master() if self._master is not None else None
            if master is not None:
                unanswered.remove("master")
            spans = self._spans() if self._spans is not None else None
            if spans is not None:
                unanswered.remove("spans")
            bounds = self._session_clock.bounds(day)
            # Read once for the run, like the spans and the master above, so every ticker
            # is judged against one snapshot of what compaction has already sealed, and
            # against one snapshot of who was in scope at each close.
            sealed = latest_entries(self._root)
            spot_owed = self._covering(spans, master, bounds.equity_close, day, SPOT_CLOSE, found)
            option_owed = self._covering(
                spans, master, bounds.option_close, day, OPTION_CLOSE, found
            )
        except Exception as exc:  # noqa: BLE001 - the run stops, the daemon does not
            # The prologue answers two questions the run cannot proceed without: which
            # ticker-days are already sealed, and who owed each close. A failure here is
            # answered by writing nothing, never by widening. An empty ledger would call
            # every partition unsealed, which is how this writer makes a false claim
            # about a day compaction already sealed and the next run deletes as debris.
            # An empty scope would write no marker anyway, so both failures resolve the
            # same way: say what broke and write nothing.
            #
            # What that costs is named in #120 rather than hidden here. The startup walk
            # does not pick the day up afterwards, because compaction seals it ten minutes
            # later and the walk skips a sealed date. So the minute this run owed stays a
            # hole with no row naming it. That is a smaller loss than the session's
            # capture, which is what the alternative costs, and it is still a loss.
            found.problems.append(f"prologue: {type(exc).__name__}: {exc}")
            return GuardOutcome(
                day, problems=tuple(found.problems), sources_missing=tuple(unanswered)
            )
        for ticker, _ in spot_owed:
            # Per ticker, because one unreadable file is one ticker's loss and not the
            # run's. Marking is the record completeness is counted from, so a drifted
            # segment under the third ticker must not cost the fourth its marker.
            try:
                if self._is_sealed(sealed, journal.QUOTES_SURFACE, ticker, day):
                    continue
                self._check_spot_close(
                    ticker, bounds.equity_close, bounds.option_close_deadline, found
                )
            except Exception as exc:  # noqa: BLE001 - one ticker, not the run
                found.problems.append(f"quotes/{ticker}: {type(exc).__name__}: {exc}")
        for ticker, options in option_owed:
            if not options:
                continue
            try:
                if self._is_sealed(sealed, journal.CHAINS_SURFACE, ticker, day):
                    continue
                self._check_option_close(ticker, bounds, found)
            except Exception as exc:  # noqa: BLE001 - one ticker, not the run
                found.problems.append(f"chains/{ticker}: {type(exc).__name__}: {exc}")
        # Every argument is passed by keyword. The six lists are interchangeable at a
        # glance, so a field added anywhere but last in a positional call shifts all of
        # them one place and the suite reads `filled` where it asked for `unobserved`.
        return GuardOutcome(
            day=day,
            filled=tuple(found.filled),
            unobserved=tuple(found.unobserved),
            baseline_less=tuple(found.baseline_less),
            shortfalls=tuple(found.shortfalls),
            refused=tuple(found.refused),
            problems=tuple(found.problems),
            spot_owed=tuple(ticker for ticker, _ in spot_owed),
            option_owed=tuple(ticker for ticker, options in option_owed if options),
            sources_missing=tuple(unanswered),
        )

    def _is_sealed(self, sealed: dict, surface: str, ticker: str, day: date) -> bool:
        """Whether compaction has already sealed this ticker-day's partition.

        A sealed day is one this guard must say nothing about. Compaction unlinks a day's
        segments once its partition is manifested, so ``close_tag_rows`` reads the empty
        directory and reports a close nobody observed, for a close that was captured and
        is sitting in the partition. The marker that follows is a false claim, and the
        next run deletes it as debris, so a row a live writer wrote is silently dropped.

        Gap-marking learned this first and skips a sealed date for the same reason. The
        guard's own window closes before compaction's opens, so a sealed day is always a
        day this guard's work is finished with. Only a restart after the seal reaches
        here at all.
        """
        partition = LakePaths(self._root).partition_path(surface, ticker, day)
        return partition.relative_to(self._root).as_posix() in sealed

    def _covering(
        self,
        spans: CaptureSpans | None,
        master: SecurityMaster | None,
        instant: datetime,
        day: date,
        close_tag: str,
        found: _Findings,
    ) -> list[tuple[str, bool]]:
        """The (ticker, options) pairs whose capture span covers ``instant``.

        Returns nothing when the spans file or the master is missing, which widens to
        checking no ticker rather than raising. That is the safe direction on the daemon's
        unguarded hooks: a missing source records nothing rather than a false marker.
        The run records which source was missing, so the empty roster that follows reads
        as a missing source rather than as a lake with no ticker onboarded.

        A span the master cannot name on ``day`` drops out of the roster too, and it is
        the one drop nothing else would report. Every row this guard writes names a
        ticker, so such a span is a close that will not be checked and will not be marked.
        It is recorded as a problem rather than as a field of its own, because it is the
        two files disagreeing and not a denominator.

        A closed mapping is never the cause, since ``remap`` opens the replacement from
        the date it closes the old one. What is left is a day before the mapping's
        ``valid_from``, which is the shape of a lake seeded at an epoch its master does not
        reach back to, an instrument the master does not hold at all, and one registered
        with no ticker mapping, which ``register`` allows because it takes any one of
        three identifier kinds.
        """
        if spans is None or master is None:
            return []
        out: list[tuple[str, bool]] = []
        unnamed = 0
        for span in spans.spans_covering(instant):
            ticker = master.symbol_at(span.instrument_id, day)
            if ticker is None:
                unnamed += 1
                continue
            out.append((ticker, span.options))
        if unnamed:
            found.problems.append(f"spans: {unnamed} covering {close_tag} name no ticker")
        return out

    # -- the unrecoverable half ------------------------------------------------

    def _check_spot_close(
        self, ticker: str, slot: datetime, named_at: datetime, found: _Findings
    ) -> None:
        """Mark an equity close nobody observed. Never fetch one.

        Quotes carry the underlying, so this is asked of the quotes surface. A data row
        under the tag means the cycle landed. A gap row means it ran and failed, which
        is already recorded, so nothing is added.

        A third case adds nothing either: an untagged row at the close. Gap marking writes
        its rows untagged, so a daemon that was dead or asleep across the close leaves one
        there, as ``daemon_dead`` from startup marking or ``slot_overrun`` from the loop. A
        marker beside it would be a second row for one minute, which double-counts it in
        every per-slot completeness read. Nothing observed the close either way, so the
        ticker still goes in ``unobserved``, and the report says what it says for the
        marker.
        """
        rows = journal.close_tag_rows(
            self._root, journal.QUOTES_SURFACE, ticker, slot.date(), SPOT_CLOSE
        )
        if rows.data or rows.gaps:
            return
        if rows.unreadable:
            # Withheld for every kind, and for a different reason per kind rather than one
            # reason repeated. The marker is a claim that nothing observed the close, so
            # the question each kind has to answer is whether the file it names could be
            # hiding the row that refutes the claim. Every kind answers yes, or worse:
            #
            # 1. ``drifted`` opened and its rows went unread, because the column asked of
            #    it is gone or came back retyped. The rows are still sitting in there.
            # 2. ``corrupt`` does not mean the file holds nothing. It covers a torn header,
            #    which really does hold no batch, and it covers an ``OSError`` over a
            #    segment that is whole and merely unopenable right now, which holds
            #    everything. A segment carrying this very close reads back as ``corrupt``
            #    under ``chmod 000`` and answers one data row with its mode restored. The
            #    open stage cannot tell those apart, so neither can the kind it assigns.
            # 3. ``vanished`` is the seal landing between the prologue's ledger read and
            #    this one. The rows did not go anywhere. They moved into the partition
            #    compaction just sealed, so the claim is false on its face. Writing it
            #    would also write into a sealed day, which the next run deletes as debris
            #    and takes any live row beside it, and that is the failure ``_is_sealed``
            #    exists to stop, reached by a race instead of a stale read. Going and
            #    counting the rows in that partition is not the repair. The guard's window
            #    closes before compaction's opens, so a sealed day is one this writer is
            #    already finished with, and silence is what it owes a sealed day anyway.
            # 4. ``shadow_append`` refuses a file whose complete prefix read back fine,
            #    because bytes sit past its end-of-stream marker. The rows are readable and
            #    they are the ones under the design's tamper signature, so a fresh claim
            #    about that ticker-day is the worst of the set to write, not the safest.
            #
            # ``unparseable`` takes drift's answer for drift's reason, the file opened and
            # its rows went unread. It is covered here rather than left out, because which
            # kinds this reader can produce is the reader's business and not this branch's.
            #
            # #104 asked for the refusal to narrow to drift, reading an unopenable or
            # shadow-appended file as one that refutes nothing. Point 2 is the
            # counter-example and point 3 is worse than leaving the rule alone, so the
            # refusal stays whole. The rejection is pinned in the design doc beside the
            # guard's other one.
            #
            # What it costs is unchanged and still #120's. This withholds a marker for a
            # minute nothing else records either, because the startup walk refuses the
            # same pair, so the day reads short with no row naming why.
            found.problems.append(f"quotes/{ticker}: {journal.describe_unusable(rows.unreadable)}")
            return
        # Asked only here, past the tagged read, so a day whose close carries its tag pays
        # for one read of the segments and not two.
        recorded = journal.recorded_slots(self._root, journal.QUOTES_SURFACE, ticker, slot.date())
        if recorded.unreadable:
            # Withheld for the tagged read's reason above. The file that will not say could
            # be holding the row that makes the marker a second one.
            found.problems.append(
                f"quotes/{ticker}: {journal.describe_unusable(recorded.unreadable)}"
            )
            return
        if slot in recorded.slots:
            found.unobserved.append(ticker)
            return
        try:
            stepped = self._marker(
                journal.QUOTES_SURFACE,
                ticker,
                slot,
                SPOT_CLOSE,
                SPOT_CLOSE_UNOBSERVED,
                named_at=named_at,
            )
        except OSError as exc:
            found.problems.append(f"quotes/{ticker} spot_close: {type(exc).__name__}")
            return
        _say_stepped(found, f"quotes/{ticker} spot_close", stepped)
        found.unobserved.append(ticker)

    # -- the recoverable half --------------------------------------------------

    def _check_option_close(self, ticker: str, bounds, found: _Findings) -> None:
        """Refetch an option close whose marks are missing, inside the window.

        The trigger is missing marks rather than a missing cycle. A chain that failed at
        the option close leaves a tagged gap row, and that row records the attempt while
        holding nothing a reader can price against. The close+5 refetch is exactly what
        rescues it, so a failed cycle qualifies the same as one that never ran.
        """
        day = bounds.day
        rows = journal.close_tag_rows(self._root, journal.CHAINS_SURFACE, ticker, day, OPTION_CLOSE)
        if rows.data:
            return
        if rows.unreadable:
            # Named, and then the fill runs anyway. The two closes are not symmetric and
            # this is where that bites. Withholding the equity close's marker withholds a
            # claim, which is cheap to be wrong about. Withholding the option close's fill
            # withholds the sample, and the window shuts five minutes later, so being
            # wrong here is permanent.
            #
            # The risk taken instead is a duplicate. If the file that will not read does
            # hold the close, the fill writes a second close-tagged segment beside it and
            # compaction merges both. That is a row count the battery can see and argue
            # with. A close nobody fetched is a row that does not exist and cannot be
            # bought back, which is the loss the whole lake is built to avoid.
            #
            # A zero-byte segment is the case that decides it. ``SegmentWriter`` creates
            # the file and fsyncs its directory entry before any schema bytes land, so a
            # process killed in between leaves one durably empty. That is precisely what
            # the crash loop this issue fixes used to produce, and such a file holds
            # nothing to duplicate.
            found.problems.append(f"chains/{ticker}: {journal.describe_unusable(rows.unreadable)}")
        if self._fill is None:
            found.refused.append(f"{ticker}: no fill fetcher")
            return
        now = self._session_clock.snap_slot()
        if now > bounds.option_close_deadline:
            # Past close+5 the marks are no longer the close's. Refusing is the rule,
            # and it is pinned here rather than in config because it defines what an
            # option close means.
            found.refused.append(f"{ticker}: past close+5")
            return
        # The baseline is the day's own last loop-captured cycle, and both halves of that
        # phrase are load-bearing.
        #
        # Read before the fill, never after. ``latest_expirations`` answers with the
        # newest durable batch, and the fill lands one, so reading after would hand back
        # the fill's own expirations and the comparison below would compare the fill
        # against itself and never find a shortfall.
        #
        # Scoped to the day, never across days. A dark session leaves no same-day batch,
        # and an unscoped read reaches back to an earlier one whose same-day series have
        # since expired. Every one of them would read as missing from today's fill, which
        # is a shortfall that cannot be true. With no same-day cycle the design's answer
        # is baseline-less, which is what a ``None`` here becomes below.
        baseline = journal.latest_expirations(self._root, ticker, on=day)
        try:
            result = self._fill(ticker, bounds.option_close)
        except Exception as exc:  # noqa: BLE001 - a vendor failure must not stop the guard
            found.problems.append(f"chains/{ticker} option_close: {type(exc).__name__}")
            return
        if not result.landed:
            # Nothing landed, so nothing is written. The day already carries the gap row
            # from the cycle that failed at the close, and a second row for that minute
            # would double-count it in every per-slot completeness read. The refusal is
            # the record of the attempt, and it reaches the report like the others. The
            # class the fill carries back is what tells auth death from a transient fault.
            found.refused.append(f"{ticker}: captured nothing ({result.error_class or 'empty'})")
            return
        found.filled.append(ticker)

        # A fill can land and still have given up on a date window. Those windows rode the
        # snapshot as absence-marker gap rows carrying their own class, so the lake's
        # record stands, but nothing in the outcome named them and the report went silent
        # on a close of record missing a whole window. The membership comparison below
        # cannot see them either: the window that fails at close+5 is usually the one that
        # failed intraday, so the baseline is blind in exactly the same place and the
        # difference comes out empty.
        if result.absent:
            found.shortfalls.append(f"{ticker}: {len(result.absent)} windows absent")

        if baseline is None:
            # No same-day cycle to compare against. The fill still stands, and the
            # battery is told to judge it rather than the guard voiding it.
            found.baseline_less.append(ticker)
            return
        # Two different populations are absent from a fill, and only one of them is this
        # marker's. A series inside a window the fetch gave up was *missed*, and the fill
        # already marked it with that window's own class. A series inside a window that
        # was fetched successfully is one the vendor no longer offers, which is what
        # ``option_close_series_absent`` means and what the design expects when Schwab
        # stops serving same-day-expired series by close+5. Subtracting the first
        # population keeps this writer from marking it twice and from relabelling a fetch
        # failure as a delisting.
        missing = sorted(set(baseline) - set(result.expirations) - result.absent_expirations)
        if not missing:
            return
        try:
            stepped = self._series_marker(
                ticker, bounds.option_close, missing, named_at=bounds.option_close_deadline
            )
        except OSError as exc:
            found.problems.append(f"chains/{ticker} option_close: {type(exc).__name__}")
            return
        _say_stepped(found, f"chains/{ticker} option_close", stepped)
        found.shortfalls.append(f"{ticker}: {len(missing)} expirations")

    # -- the marker write ------------------------------------------------------

    def _phase_of(self, slot: datetime) -> str | None:
        """The ``session_phase`` a row for this minute carries.

        The column is a fact about the minute rather than about the writer, which is why
        ``phase_at`` exists and why gap marking stamps its own markers through it. Asking
        the calendar rather than hardcoding an answer is what keeps two rows of one minute
        agreeing: the option-close fill's data rows and a marker beside them are stamped
        from the same source.

        It also explains why the two close markers differ without contradicting. The
        equity close is the last minute of the ``open`` phase, which the column records as
        null, and the option close sits in ``post_equity_close``.

        A calendar that cannot place the day costs the stamp rather than the marker. The
        marker is the record completeness is counted from, and the phase is provenance on
        it, so the row still goes down.
        """
        try:
            phase = self._session_clock.phase_at(slot)
        except Exception:  # noqa: BLE001 - a stamp is never worth the marker it rides on
            return None
        return phase.value if phase is SessionPhase.POST_EQUITY_CLOSE else None

    def _write(
        self, surface: str, ticker: str, slot: datetime, batch, *, named_at: datetime
    ) -> int:
        """Lay one batch down as its own segment, and say how many taken names it passed.

        The segment is named for ``named_at``, the day's close+5 deadline, not for the
        close minute its row records. Gap marking names each of its segments for the first
        minute it marks, under the same pid, and that minute can be either close. A segment
        named for the close then takes the name a skipped-slot pass starting at that close
        picks, and whichever writes second fails ``O_EXCL`` and loses every row it carried
        (marketlake #608). Gap marking only marks capture slots, and capture ends at the
        option close, so no minute it marks is the deadline five minutes later. The
        deadline comes from the bounds ``run`` already read, so naming the segment asks
        the calendar nothing more.

        No production writer is known to take that name. Capture and the fill stamp their
        segments in UTC and this one is in Eastern time, so a capture cycle would have to
        start at 12:20:00.000000 Eastern to the microsecond. A file left by a crash under a
        reused pid could hold it too. So a taken name moves the stamp on by one
        microsecond, up to ``_NAME_TRIES`` names, and the count goes back to the caller,
        which names it as a problem, because any step means a writer this code does not
        know of. Past the last name the ``FileExistsError`` reaches the caller as any other
        failed write does. The file is never opened over another, because
        ``SegmentWriter`` creates it exclusively.
        """
        for tried in range(_NAME_TRIES):
            stamp = (named_at + timedelta(microseconds=tried)).strftime(_STAMP)
            try:
                writer = journal.SegmentWriter.open(
                    self._root, surface, ticker, slot.date(), stamp, self._pid
                )
            except FileExistsError:
                if tried == _NAME_TRIES - 1:
                    raise
                continue
            with writer:
                writer.write_cycle(batch)
            return tried
        raise AssertionError("unreachable: the last name either opens or raises")

    def _marker(
        self,
        surface: str,
        ticker: str,
        slot: datetime,
        close_tag: str,
        error_class: str,
        *,
        named_at: datetime,
    ) -> int:
        """One tagged marker row in its own segment, like the option-close fill."""
        return self._write(
            surface,
            ticker,
            slot,
            journal.gap_batch(
                surface,
                ticker=ticker,
                snap_ts=slot,
                error_class=error_class,
                close_tag=close_tag,
                session_phase=self._phase_of(slot),
            ),
            named_at=named_at,
        )

    def _series_marker(
        self, ticker: str, slot: datetime, expirations: list[str], *, named_at: datetime
    ) -> int:
        """One row per expiration the intraday chain carried and the fill did not.

        All of them ride one segment and one batch, because they are one fact per series
        about one minute rather than several minutes. That is the shape ``gap_rows``
        already uses for the many-minutes case.

        The segment is written beside the fill's own, never into it. A segment is opened
        by one writer session and never re-opened, and the fill closed its own before this
        comparison could be made.
        """
        return self._write(
            journal.CHAINS_SURFACE,
            ticker,
            slot,
            journal.absent_series_rows(
                journal.CHAINS_SURFACE,
                ticker=ticker,
                slot=slot,
                expirations=expirations,
                error_class=OPTION_CLOSE_SERIES_ABSENT,
                close_tag=OPTION_CLOSE,
                session_phase=self._phase_of(slot),
            ),
            named_at=named_at,
        )


def _say_stepped(found: _Findings, where: str, stepped: int) -> None:
    """Name a marker that had to step past taken names, though its row landed.

    ``CloseGuard._write`` says why a step means a writer nobody expected, which is worth
    a line on stderr and in the report even when nothing was lost.
    """
    if stepped:
        found.problems.append(f"{where}: marker name taken {stepped} time(s), stepped past")


__all__ = [
    "OPTION_CLOSE_SERIES_ABSENT",
    "SPOT_CLOSE_UNOBSERVED",
    "CloseGuard",
    "GuardOutcome",
]
