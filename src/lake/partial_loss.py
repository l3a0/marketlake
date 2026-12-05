"""The partial-loss detector: a page for chains that keep losing some of their windows.

A chain is fetched in date windows, and a window the vendor refuses becomes absence-marker
gap rows inside a segment that still lands the other windows' data. That segment landed
data, so the watchdog resets on it and the dead-man stays fed. One lost window is a
one-off the marker rows record. A loss that repeats minute after minute is a rate limit or
a slow vendor eating part of every chain, and before this detector no alarm heard it. On
2026-12-04 SPY and QQQ each lost expirations in about 100 minutes of the session, and the
first anyone saw of it was the nightly digest's gap-row count of 825 (marketlake #553).

**What counts.** A minute is partial for a chain when its chains segment landed data and
recorded more rows than data rows. The difference is the minute's gap rows, one per
refused expiration, or one per refused window holding no known expiration. Three shapes
never count.

1. A segment that landed no data row: a whole-chain gap, or a chain that answered with no
   contract. The watchdog pages both, and counting them here would restate its cause page
   during a token death or a full rate limit.
2. A segment whose ``data_rows`` is ``None``, because counting its rows raised. Its gap
   rows are unknown.
3. Quotes. One batched request either answers or fails, so quotes have no partial minute.

**When it pages.**

1. It trips when some chain's partial minutes, among the minutes from ``snap_ts - W``
   exclusive to ``snap_ts`` inclusive, reach K. Minutes are snap times, so a stall's
   skipped slots count as minutes without a loss.
2. It pages once per episode, naming every chain at K or more at the trip. A rate limit is
   account-wide, and at about 115 tickers a page per chain would spend the publisher's
   daily cap of 40 in one episode. The price is that a second chain starting to lose
   windows for an unrelated reason inside an episode sends nothing until the episode ends.
3. It re-arms when no chain has a partial minute left inside the window, and at the
   session-date change in ET, when the watchdog rolls too. After the episode's last loss
   the window empties once W minutes have passed, so the next page needs W - 1 clean
   minutes and then K partial ones. Under the defaults that is at most one page every 35
   minutes, 12 in the session's 406 capture minutes from 09:30 to 16:15 ET.
4. A chain that leaves the cycle takes its history with it. A chain whose segment failed to
   write has not left, because its ``SegmentError`` names it, so its history stays.

K and W are ``GuardConstants.partial_loss_page_minutes`` and
``partial_loss_window_minutes``. The defaults, 6 and 30, come from replaying the timing
files of the 49 sessions from 2026-09-28 through 2026-12-04 (marketlake #553). They were
chosen on those same sessions, so the record below is in-sample, and #553 holds the table
for the sessions no test fixture covers.

1. Through 2026-11-13 no session but one held more than 4 partial minutes on one chain in
   30. The exception is 2026-10-05, which held 66 and 70 in the session from a slow vendor
   cut at the request bound, ``request_abandoned``, and 18 and 21 in its busiest 30
   minutes, so 6 of 30 pages it.
2. Refused windows rose from 2026-11-24. 6 of 30 pages 2026-11-24 and 2026-12-01 through
   2026-12-04, the last at 09:42 ET. It does not page 2026-11-25, 2026-11-27 or
   2026-11-30. The busiest 30 minutes of each session it pages held at least 10 on one
   chain, so every threshold from 6 to 10 of 30 pages the same sessions.
3. The price of 6 over 5 is 2026-11-30, whose busiest 30 minutes held 5 on one chain, so 5
   of 30 pages it. 6 buys a second minute of margin over the busiest quiet session.
4. Only SPY and QQQ were measured, so a larger roster needs the replay run again,
   which ``python -m lake.partial_replay`` does.

The thresholds are read at each decision rather than at construction, the way the
watchdog reads ``watchdog_page_minutes``, so a recalibration takes effect on the next
cycle. They are read only on a cycle with a partial minute or a live history.
``config.py`` leaves them unchecked at load, because ``load_config`` runs on every capture
cycle and a refusal there would stop capture over a typo in a setting only this detector
reads. ``checked_thresholds`` checks them here instead.

Like the watchdog it sends nothing and reads no clock. It is handed each cycle's result
and returns the page it owes, if any. A restart forgets the history, as it forgets the
watchdog's counters, so a restart inside an episode can page again once K more partial
minutes land.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import TypeGuard

from lake.calendar import MARKET_TZ
from lake.capture import CycleResult, SegmentOutcome
from lake.journal import CHAINS_SURFACE

PARTIAL_LOSS_TITLE = "Capture at risk: chains losing expirations"
PARTIAL_LOSS_EVENT = "capture_partial"

# The pinned defaults, which ``GuardConstants`` repeats as its field defaults. A test
# checks the two agree.
DEFAULT_PAGE_MINUTES = 6
DEFAULT_WINDOW_MINUTES = 30

# The window's bounds, which ``checked_thresholds`` explains.
MIN_WINDOW_MINUTES = 30
MAX_WINDOW_MINUTES = 24 * 60


@dataclass(frozen=True)
class PartialLossPage:
    """One episode's page.

    ``tickers`` are the chains at or above the threshold at the trip, sorted.
    ``most_minutes`` is the most partial minutes any one of them had in the window.
    ``since`` is the earliest partial minute any chain still has inside the window, so
    every count here falls at or after it. ``gap_rows`` counts the gap rows every chain's
    partial minutes recorded inside the window, tripped or not. ``classes`` are the
    distinct error classes those minutes recorded, sorted. A segment's class is its first
    failed window's, so a minute that lost two windows two ways names one of them.

    The page carries ``since``, a clock time a reader can find on the Today strip, rather
    than the window's length. ``most_minutes`` usually equals the threshold, since an
    episode starts from an empty window and a chain gains at most one minute per cycle.
    Neither threshold is a secret.
    """

    tickers: tuple[str, ...]
    most_minutes: int
    since: datetime
    gap_rows: int
    classes: tuple[str, ...]


@dataclass(frozen=True)
class _Minute:
    """One partial minute of one chain."""

    snap_ts: datetime
    gap_rows: int
    error_class: str | None


def gap_rows(segment: SegmentOutcome) -> int | None:
    """The gap rows of a partial chain minute, or ``None`` when the segment is not one.

    A partial minute is a chains segment that landed data and recorded more rows than data
    rows. Every other shape returns ``None``: quotes, a segment with no data row, and a
    segment whose data rows are unknown.
    """
    if segment.surface != CHAINS_SURFACE or segment.data_rows is None:
        return None
    if not segment.landed_data:
        return None
    lost = segment.rows - segment.data_rows
    return lost if lost > 0 else None


def _whole(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 1


def checked_thresholds(page_minutes: object, window_minutes: object) -> tuple[int, int] | str:
    """The thresholds as given, or a line naming why they cannot be used.

    The threshold must be a whole number of at least 1 and cannot exceed the window, since
    a chain has at most one partial minute per minute and would never trip. ``bool`` is
    refused by hand because YAML's ``yes`` parses to ``True``, an ``int``.

    The window is a whole number of minutes from ``MIN_WINDOW_MINUTES`` to
    ``MAX_WINDOW_MINUTES``.

    1. The floor bounds the pages. After an episode the next page needs W - 1 clean minutes
       and K partial ones, so a window of 30 lets even a threshold of 1 send at most 14
       pages in the session's 406 minutes. A window of 1 with a threshold of 1 would page
       every lossy minute and spend the publisher's daily cap of 40 that every other page
       shares. The page rate depends on K and W together, so the floor is a simple
       stand-in that also refuses some shorter pairs that would page no more often, such
       as 5 of 25. The price is that a window shorter than the default cannot be set.
    2. The ceiling keeps the horizon a date can hold. A window of about a billion minutes
       raises ``OverflowError`` from the subtraction, on the loop thread, which ends the
       daemon. A day is the ceiling because the detector forgets everything at the
       session-date change anyway, so a longer window decides nothing differently.
    """
    if not _whole(page_minutes):
        return (
            f"partial_loss_page_minutes must be a whole number of at least 1, got {page_minutes!r}"
        )
    if not (_whole(window_minutes) and MIN_WINDOW_MINUTES <= window_minutes <= MAX_WINDOW_MINUTES):
        return (
            "partial_loss_window_minutes must be a whole number from "
            f"{MIN_WINDOW_MINUTES} to {MAX_WINDOW_MINUTES}, got {window_minutes!r}"
        )
    if page_minutes > window_minutes:
        return (
            f"partial_loss_page_minutes ({page_minutes}) exceeds partial_loss_window_minutes "
            f"({window_minutes}), so no chain could ever trip"
        )
    return page_minutes, window_minutes


class PartialLossDetector:
    """Partial minutes per chain inside a sliding window, and the page an episode owes.

    ``thresholds`` is ``(K, W)``, either fixed or a zero-argument callable read at each
    decision. A callable that raises propagates, as the watchdog's threshold read does.
    """

    def __init__(
        self,
        *,
        thresholds: tuple[int, int] | Callable[[], tuple[int, int]] = (
            DEFAULT_PAGE_MINUTES,
            DEFAULT_WINDOW_MINUTES,
        ),
    ) -> None:
        self._thresholds = thresholds
        self._history: dict[str, deque[_Minute]] = {}
        self._paged = False
        self._day: date | None = None

    def partial_minutes(self, ticker: str) -> int:
        """How many partial minutes the window holds for one chain, as of the last cycle."""
        return len(self._history.get(ticker, ()))

    def observe(self, result: CycleResult) -> PartialLossPage | None:
        """Take one cycle's outcome and return the page it owes, or ``None``."""
        self._roll(result.snap_ts)
        present: set[str] = set()
        fresh: dict[str, _Minute] = {}
        for segment in result.segments:
            if segment.surface != CHAINS_SURFACE:
                continue
            present.add(segment.ticker)
            lost = gap_rows(segment)
            if lost is not None:
                fresh[segment.ticker] = _Minute(result.snap_ts, lost, segment.error_class)
        # A chain whose segment failed to write is still in the cycle. The watchdog charges
        # the write failure, and this chain's earlier losses stay counted.
        present.update(e.ticker for e in result.errors if e.surface == CHAINS_SURFACE)
        # A chain that left the cycle takes its history with it, so a ticker retired and
        # later rejoined starts clean.
        for ticker in [t for t in self._history if t not in present]:
            del self._history[ticker]
        if not fresh and not self._history:
            self._paged = False
            return None
        page_minutes, window_minutes = self._read_thresholds()
        horizon = result.snap_ts - timedelta(minutes=window_minutes)
        for ticker in list(self._history):
            minutes = self._history[ticker]
            while minutes and minutes[0].snap_ts <= horizon:
                minutes.popleft()
            if not minutes:
                del self._history[ticker]
        # The episode ends once the window holds no earlier loss, checked before this
        # minute's losses join it. A loss on the very minute the last one ages out starts a
        # new episode rather than extending the old one.
        if not self._history:
            self._paged = False
        for ticker, minute in fresh.items():
            self._history.setdefault(ticker, deque()).append(minute)
        if self._paged or not self._history:
            return None
        tripped = sorted(t for t, m in self._history.items() if len(m) >= page_minutes)
        if not tripped:
            return None
        self._paged = True
        every = [m for minutes in self._history.values() for m in minutes]
        return PartialLossPage(
            tickers=tuple(tripped),
            most_minutes=max(len(self._history[t]) for t in tripped),
            since=min(m.snap_ts for m in every),
            gap_rows=sum(m.gap_rows for m in every),
            classes=tuple(sorted({m.error_class for m in every if m.error_class is not None})),
        )

    def _read_thresholds(self) -> tuple[int, int]:
        source = self._thresholds
        return source() if callable(source) else source

    def _roll(self, snap_ts: datetime) -> None:
        """Drop every history and the episode when the session date changes in ET."""
        day = snap_ts.astimezone(MARKET_TZ).date()
        if day != self._day:
            self._day = day
            self._history.clear()
            self._paged = False


# How many chains and classes the body names before it counts the rest, the cap the
# out-of-span page uses for tickers. The body has a byte budget.
_NAMED = 4


def _named(items: tuple[str, ...]) -> str:
    names = ", ".join(items[:_NAMED])
    rest = len(items) - _NAMED
    return f"{names} and {rest} more" if rest > 0 else names


def page_body(page: PartialLossPage) -> str:
    """What the page says: which chains, how much, why, the lever, and where to look.

    It names the lever an operator can pull mid-session, ``capture_max_concurrency``, which
    the cycle reads from ``config.yaml`` every minute, and the runbook section that says how
    to pull it safely, since a refused value stops capture. The body cannot carry the
    runbook's path, so it names the section's heading. It says what the Today strip shows,
    because the strip reads a partial minute as captured and lists the lost window's class
    only among the cell's reasons, so a page that only said to open it would send the
    reader to a green strip.

    It carries no secret, URL or path. It gives the first loss still in the window as a
    clock time, which a reader can find on the Today strip, rather than the window's
    length. The zone is a literal ET, as on the watchdog's cause pages, since ``%Z`` prints EST half
    the year.
    """
    failing = f", failing with {_named(page.classes)}" if page.classes else ""
    since = page.since.astimezone(MARKET_TZ).strftime("%H:%M")
    return (
        f"{_named(page.tickers)} lost expirations in {page.most_minutes} minutes since "
        f"{since} ET. {page.gap_rows} expirations or windows lost across all chains since "
        f"then{failing}. Capture continues. Lowering "
        "capture_max_concurrency in config.yaml takes effect next cycle, as the runbook's "
        "When chains keep losing expirations says. In the Today strip these minutes read "
        "captured and list the class among their reasons."
    )
