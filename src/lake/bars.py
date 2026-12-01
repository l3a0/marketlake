"""The evening bar fetch: one session's equity bars, gated before they land.

Bars are the one surface this lake fetches rather than derives. Every option expiration
settles against the official daily close, and the read layer's adjusted views have nothing
to adjust until a bars partition exists. So this is the job that turns a lake of captured
chains into one a reader can ask about prices.

The shape is **gate-before-land**, which the design pins for the vendor-sweep surfaces. A
partition is validated before it is written, so a failure means the partition never lands
rather than landing with a flag on it. The capture surfaces work the other way round, sealing
first and quarantining later, because a capture minute is perishable and a bar is not: Schwab
serves a roughly 30-day one-minute lookback and daily bars indefinitely, so a bar refused
tonight is re-fetchable tomorrow while a chain snapshot missed at 10:31 is gone.

Run it with ``python -m lake.bars`` to fetch by hand. ``lake.sweep`` is what schedules it: its
18:30 weekday job calls :func:`backfill_bars`, walking every session the capture spans still hold
unlanded rather than the one its clock sits on. Marketlake #422 made that swap, when a daily bar
was fetched only once the *next* session had sealed and so was never judged on the night of its
own session. Marketlake #618 moved what the bar is judged against onto the session's own 16:15
quote, which :func:`_captured_close` carries, and marketlake #962 then removed the wait. A daily
bar now lands at its own session's 18:30 sweep. The walk still covers every unlanded session,
because that is how a held bar is re-attempted and an evening the sweep missed is recovered.

What one run does, per ticker and per configured frequency, for one session.

1. Skip the ticker-day whose bars partition the manifest already records. A second run lands
   nothing and says so.
2. On ``1d``, read the close the gate would compare against, and skip the ticker-day that has
   none rather than spending a request on a gate that cannot pass. Marketlake #434. A sealed
   session whose quotes hold no usable close is judged against its own 1-minute bars instead,
   when that partition has landed. Marketlake #947 and #1038.
3. Fetch the window this module names for that frequency, outside the lake lock.
4. Build the rows, dropping any candle whose stamp the epoch transform refuses and, on
   ``1d``, any candle belonging to another session.
5. Run the two gate checks over the rows that survived, the span check first.
6. Write the partition and append its manifest entry, both inside one lock hold.

**Two entry points, and which ticker-days each covers.** :func:`fetch_session_bars` fetches one
session, taken from the clock or named by its own ``session`` argument. Nothing schedules it: it
is the by-hand single-session fetch, and marketlake #422 moved the evening run off it.
:func:`backfill_bars` walks every session the capture spans cover, which is marketlake #319
recovering an outage the lake has already had. Both build a list of :class:`TickerDay` and hand
it to the same walk, so the gate, the manifested skip and the held findings mean the same thing
under either.

**What differs is where the scope comes from, and the two readings are not interchangeable.**
The per-session run takes the enabled roster. Each entry's ``bars`` tuple says which frequencies
that ticker takes, read off the ticker's own settings rather than inferred from anything else,
and an entry with an empty tuple is passed over. A retired ticker is outside it: ``retire`` flips
``enabled`` and preserves ``bars``, and tonight's session holds no quotes to gate its bar
against, so every run would meet the same absence for it forever.

The backfill reads the capture spans instead, which is what ``Roster.enabled``'s own docstring
asks for: "Scope readers do not use this; they read the capture-spans file instead." A retired
ticker's closed span is a stretch the lake captured, so its bars are worth what an open span's
are, and its frequencies are reached through ``Roster.get`` rather than past ``Roster.enabled``.
That is also why the backfill runs its own frequency check rather than :func:`_require_supported`,
which that function's docstring explains at its own site.

**The windows, and why the ``1m`` one is narrow.** ``freq=1m`` is fetched from the session
open to the equity close, which is 390 minutes on a regular day. ``freq=1d`` is fetched over a
bracket a day wider on each side, because marketlake #362's live recording measured the daily
stamp at midnight Eastern and at 01:00, both ahead of the 09:30 open the bracket would otherwise
start at. That bracket is day-aligned, running from the start of its first Eastern date to the
end of its last, because marketlake #416 measured that Schwab clips a daily response to the dates
its bounds fall on rather than to the instants: an unaligned bracket receives the candle its own
margin reached for and then refuses it. ``DAILY_WINDOW_MARGIN`` carries the widths, the
measurement and the slack in full. The selection below reads the session off the stamp rather
than off the window, so the extra candles a wide bracket returns are dropped rather than landed.

The narrow ``1m`` window is a choice, not the obvious default, and it asks for the regular
session by name. ``extended_hours=false`` goes out beside the bounds, which
``MINUTE_EXTENDED_HOURS`` carries with the recording behind it. The daily fetch leaves the flag
unset and lets Schwab pick, because the flag decides what a ``freq=1m`` partition holds and
means nothing on a daily one.

**The reason the flag was first left unset is measured false.** It ran: with a window at the
session's own bounds it does not matter, because the request's own bounds clip the response
either way and the coverage is 390 minutes under both answers. Marketlake #416's first live run
asked 09:30 to 16:00 Eastern and refused all seven sessions on both tickers, filing 780 minutes
of span on six of them and 779 on 2026-09-16.

Marketlake #421 then recorded that same 2026-09-16 window twice and read the ends off both.
Unset, the response runs 07:00 to 19:59 Eastern, the whole extended session, which is 780 minutes
of span. Set false, it runs 09:30 to 15:59, the regular session and nothing else, with both ends
exact against the window's own.

**The run and the recording differ by a minute on that session, 779 against 780.** A span is two
ends and a subtraction, so it does not say which end lost its minute, and the recording shows
Schwab omitting a minute that did not trade. Neither number changes what the flag does, because
both are the extended session against a request for the regular one.

So on a 1-minute request the bounds do not clip the response, and the flag is what decides its
extent. That is this frequency's own answer and not the vendor's everywhere: #416 measured the
*daily* response clipped to the calendar dates its bounds fall on, which is why the daily bracket
is day-aligned. :func:`check_bar_span` carries that measurement.

Asking for the regular session by name is what makes the fetch reversible too: the flag lands on
every row, which is what the ``extended_hours`` column was made nullable for.

What the narrow window buys is unchanged: a wider one would let Schwab answer with the regular
session, correct and short at the same time, and by the span check's unbounded-repeat rule the
run would stall with a finding pointing at the wrong cause. Marketlake #333's own planning loop
reached that from the other side.

**The two gate checks, in the order they run.** The span check runs first. The close
cross-check compares the candle whose stamp maps to the session, so on a response that dropped
that session it has no candle to compare and would file a finding about a comparison that
never had a bar. Running the span check first refuses the short response under its own name
instead. Both run *after* the row builder, over the rows that survived it, which is the only
reading that describes what the partition would actually hold. A span measured over the
payload would pass while the partition landed short, which is the back door the check exists
to close.

**The tolerance is measured rather than guessed.** ``CLOSE_CROSS_TOLERANCE`` carries the
bracket it came from.

**What is not contained per ticker-day.** A dead refresh token fails every remaining
ticker-day identically, so containing it would turn one auth death into a page of held
findings and an exit code reading "some findings held" rather than "the token is dead". It
stops the run. So does a bad argument this job hands the seam, which is its own bug rather
than a vendor failure. Everything else a ticker-day can raise is contained to that ticker-day
and the walk goes on, because one unreadable session is not the other tickers' bars to lose.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from lake.actions import (
    CHECK_INSTRUMENT_RESOLUTION,
    SWEEP_SOURCE,
    AmbiguousSymbol,
    HeldFinding,
    MasterAbsent,
    UnresolvedSymbol,
    resolve_instrument,
)
from lake.calendar import MARKET_TZ, Calendar, ExchangeCalendar, NotASession
from lake.capture_spans import (
    CaptureSpan,
    CaptureSpans,
    CaptureSpansError,
    SpansUnreadable,
    spans_path,
)
from lake.clock import Clock, SystemClock
from lake.config import GuardConstants
from lake.extra_projection import ExtraProjectionError
from lake.journal import UNFIT_ERRORS, bars_data_batch, bars_rows
from lake.loader import (
    BarsAbsent,
    LoadError,
    PartialRead,
    PartitionAbsent,
    PartitionQuarantined,
    Provenance,
    SnapAbsent,
    load_bars,
    load_quotes,
    provenance_metadata,
)
from lake.lock import lake_lock
from lake.manifest import ManifestError, latest_entries, record_partition
from lake.paths import LakePaths, default_token_path, temp_write_path
from lake.report import Withheld, write_withheld
from lake.schwab import SchwabVendor, VendorAuthError
from lake.security_master import MasterUnreadable, SecurityMaster, master_path
from lake.session import SessionBounds, SessionClock
from lake.tickers import Roster, TickersError, load_tickers
from lake.vendor import (
    BAR_FREQS,
    DAILY_FREQ,
    MINUTE_FREQ,
    Vendor,
    VendorError,
    require_bar_freq,
)

# How the command builds its vendor. ``lake.record`` spells the same alias for the by-hand
# recorder, and it is restated rather than imported because a capture surface importing the
# recorder points the dependency the wrong way.
VendorFactory = Callable[..., Vendor]

# The two checks the gate files under, named the way ``actions`` names its three: a snake_case
# constant passed as ``check=`` rather than a literal at the filing site, so a test asserts
# against the constant and a rename moves both ends at once. They live here rather than beside
# the other three because this module owns them, and ``actions`` has no caller for either.
CHECK_BAR_SPAN = "bar_span"
CHECK_BAR_CLOSE = "bar_close"

# The close cross-check again, against the session's own 1-minute bars rather than its 16:15
# quote. A daily bar is gated this way only when its sealed quotes hold no usable close
# (marketlake #947), and a token of its own is what lets a withheld record and a landed partition
# say which reference judged the bar.
CHECK_BAR_MINUTE_CLOSE = "bar_minute_close"

# The third token, for a fetch that never reached the gate at all. A non-2xx arrives as an
# ordinary response whose body carries no candles, because the seam returns the vendor's
# status verbatim and raises on nothing, and bars carry no gap rows for it to land in. So it
# is refused under its own name before anything tries to read a payload that is not one.
CHECK_BAR_RESPONSE = "bar_response"

# How far the daily bracket reaches past the session on each side. The bracket runs from
# ``bounds.open - margin`` to ``bounds.equity_close + margin``, and the open is 09:30 Eastern,
# so the start side is what binds: a bracket that only spanned the session itself would begin
# after the stamp it is looking for.
#
# Marketlake #362 recorded ``freq=1d`` live and measured two stamps, at midnight Eastern of
# their sessions and at 01:00. Marketlake #416's landed partition measured a third at 01:00.
#
# It stays at a day, and the reason is slack. The two #362 stamps are both local midnight under
# *different* UTC offsets, one standard and one daylight, in a month that is daylight
# throughout, so the vendor's offset is not dependable. ``DAILY_STAMP_ROLLOVER_HOUR`` is how a daily
# stamp is read whichever offset it carries.
#
# **What #416 changed is not this width.** The span check used to read these two instants back
# as instants, and the vendor clips to the calendar dates they fall on, so the previous
# session's candle came back inside the requested dates and landed outside the bracket the
# check tested. Five of seven ticker-days refused that way. :func:`check_bar_span` carries the
# measurement and the fix. Narrowing or widening this constant was measured against the same
# evidence and fixes nothing: at 6, 9, 12 and 24 hours the fetch refuses, at 48 and 72 it
# covers, at 96 it refuses again, because a wide bracket passes only when its start date
# happens to land on a non-session. That is the luck 2026-09-14 had.
#
# The width's cost is response size, three days of candles rather than one. The selection below
# drops the neighbours.
DAILY_WINDOW_MARGIN = timedelta(days=1)

# The Eastern hour from which a daily stamp names the next session rather than its own date.
# Marketlake #380 decided it, and ``docs/design.md`` carries the measurement and the readings it
# rejected, under its storage section. The boundary sits after the latest stamp inside a session,
# a candle stamped at the 16:00 close, and before the earliest on the evening before, UTC midnight
# at 19:00 EST.
#
# It is an integer hour rather than a ``datetime.time``, which is how this package pins a wall-clock
# moment that is not a session time, the form ``tests/support/enforcement.py`` lets through.
#
# It applies to daily stamps only. A minute candle can be stamped as late as 19:59 Eastern, which
# #421's unflagged recording returned, so :func:`session_of` stays the strict reading for minutes.
DAILY_STAMP_ROLLOVER_HOUR = 18

# The extended-hours flag a ``freq=1m`` fetch sets, and why it is a false rather than left unset.
#
# Left unset, ``schwab-py`` omits the parameter and Schwab picks. Marketlake #421 recorded both
# answers live, one window, SPY over 2026-09-16 09:30 to 16:00 Eastern.
#
#   unset  first 07:00:00-04:00  last 19:59:00-04:00  span 780.0  765 candles
#   false  first 09:30:00-04:00  last 15:59:00-04:00  span 390.0  390 candles
#
# So the request's own bounds do not clip the response. Unset, Schwab answers with the whole
# extended session, which begins two and a half hours before the requested open and runs to
# 19:59, four hours past the requested close counting the last candle's own minute. That is the
# extent #416's first run refused every 1-minute ticker-day for.
#
# Set false, the response is the regular session and nothing else, with both ends landing exactly
# on the window's own. That is what :func:`check_bar_span`'s ends rule asks for, so this produces
# a fetch the check passes rather than one that fails by less. That holds on a regular session. On
# an early close the reply still runs to the regular close, which marketlake #1052 measured, and
# :func:`bar_window` says how the window allows for it.
#
# The daily fetch leaves it unset. The flag decides what a ``freq=1m`` partition holds, and
# setting it on the daily call would re-key every daily recording for no change in meaning.
MINUTE_EXTENDED_HOURS = False

# How much the official daily close may differ from the session's own captured quotes before
# the bar is held out. It is relative, like the sibling's dividend tolerance, and measured
# from the live lake rather than guessed.
#
# The ceiling is the smallest adjustment the check has to catch, which is one dividend: the
# lake's own rows put the per-event figure at 25.13 basis points for SPY and 11.47 for QQQ. Five
# basis points refuses anything above half of the smallest of them.
#
# The floor is the drift the reference carries, and marketlake #618 changed which reference that
# is. The 16:00 ``spot_close`` row is still moving: it differs from the vendor's close by up to
# 2.02 basis points on the live lake, QQQ on 2026-09-21. The 16:15 ``option_close`` row, which
# :func:`_captured_close` reads now, equalled the vendor's close to the cent on all 16 daily
# partitions that carry it. So five basis points is margin for a closing print revised after
# 16:15, which nothing has shown yet, rather than room for a drift that was measured. Narrowing it
# is a separate choice with no evidence behind it.
#
# The 1-minute fallback of marketlake #947 does carry a drift, because its reference is the 15:59
# candle's last regular trade rather than the official close. On SPY and QQQ that candle stayed
# within 2.23 basis points of the vendor's close over 42 ticker-days on the laptop lake,
# 2026-09-14 to 2026-10-12, and 1.82 over 42 on the VM, 2026-10-01 to 2026-10-29. The two overlap
# on 16, so the sample is 68 distinct ticker-days, and it matched to the cent on 3 of them. On
# that sample the close test alone refused an adjustment above about 7.2 basis points, under the
# smallest dividend above. GLD and USO, and early-close sessions, are unmeasured: neither lake
# held a session of either ticker, or an early close, when this was measured.
#
# That drift is not bounded on a day the closing auction moves away from the last trade. On
# 2026-11-20 the 15:59 candle sat 14.5 basis points from SPY's close and 22.8 from QQQ's
# (marketlake #1038). That issue measured 112 SPY and QQQ ticker-days from 2026-09-08 to
# 2026-11-24, the laptop lake's 1-minute bars against daily bars: Schwab's own on the 52 to
# 2026-10-13, and Massive's after, whose close matched Schwab's on all 52 where both exist. Four
# sat more than 5 basis points off, all in November. A wider drift also lets the close test alone
# pass an adjustment. On QQQ 2026-11-09 the auction lifted the close 8.6 basis points above the
# 15:59 close, and a close lowered by QQQ's dividend sat under 3 from it.
#
# So on the fallback the bar's high and low must each match the session's 1-minute high and low
# at this same tolerance, and the close then passes within it or inside the last candle's range.
# The highs matched within 0.42 basis points on all 112 and the lows within 1.08 on 111. That
# leaves a one-dividend adjustment at least 10 basis points from the session's figure, more than
# 5 past this tolerance. Schwab's own daily high and low were compared on the 52 days to
# 2026-10-13 only, and the rule was chosen from these same 112 days, so no day outside them has
# tested it. The 112th, SPY on 2026-11-13, holds a stray 11:38 print in Schwab's 1-minute low
# that Massive's daily low leaves out, 35.5 basis points apart. A single stray print can only make
# a correct bar disagree, so its price on such a day is a held bar.
CLOSE_CROSS_TOLERANCE = 5e-4

# The reason an abandoned ticker-day carries when the reference read produced no number and
# raised nothing at all. ``_captured_close`` returns ``None`` two ways, on a partition sealed
# before ``regular_market_last_price`` existed and on one whose every value in that column at the
# reference minute is null or NaN, and neither is an exception with a class name to record. The
# other reasons are class names, so this is spelled like one rather than as a sentence.
CLOSE_VALUE_ABSENT = "CloseValueAbsent"

# The gate reasons that say a sealed quotes partition holds no usable close, which nothing can
# change because the segments it was built from are gone. A daily bar whose gate gives one of
# these is judged against its session's own 1-minute bars instead (marketlake #947), and
# ``lake.sweep`` reads the same set to call a census of them ``INFO``. The other reasons each want
# a person: ``PartitionAbsent`` a restore, ``PartitionQuarantined`` a sign-off and ``PartialRead``
# a schema change, so a bar never lands past one of them.
#
# ``SnapAbsent`` is a gap row at the 16:15 minute, which is what the live lake's six abandoned
# ticker-days from the 2026-09-08 outage carry.
PERMANENT_ABANDON_REASONS = frozenset({SnapAbsent.__name__, CLOSE_VALUE_ABSENT})

# What an abandoned ticker-day's reason starts with when the fallback's own 1-minute read is what
# failed, as in ``MinuteBarsAbsent`` or ``MinutePartitionQuarantined``. The partition is one the
# manifest records, so a restore or a sign-off would land the bar, and none of these is in
# ``PERMANENT_ABANDON_REASONS``. That turns the sweep's census line to ``ACTION``, where the quote
# reason alone would read as a loss nothing can change. The VM's six from the 2026-09-08 outage
# read ``MinuteBarsAbsent`` until their trimmed 1-minute partitions are restored.
MINUTE_REASON_PREFIX = "Minute"

# The column the gate compares the vendor's close against, on the session's own ``option_close``
# row. Not ``last``, which carries extended-hours trades by 16:15: 760.73 against a 760.88 close
# on SPY 2026-09-14. Marketlake #618 carries the measurement.
REFERENCE_COLUMN = "regular_market_last_price"


class BarsError(Exception):
    """Base class for every bars-sweep error that is the operator's to fix."""


class CloseOfRecordDisagrees(BarsError):
    """The rows at a session's reference minute do not agree about the close.

    The reference is one cycle, the session's 16:15 ``option_close`` row, and it is still more
    than one row when the partition holds two spellings of that one instant. Those rows have to
    agree about ``REFERENCE_COLUMN``, and a disagreement raises rather than taking the first one,
    because taking the first lets the file's own row order decide what a bar is judged against,
    silently.

    It is a ``BarsError`` rather than a bare ``ValueError`` so the walk can contain it to its
    own ticker-day, which it does around the gate-close read rather than around the fetch, since
    that is where the close of record is now read. A bare ``ValueError`` would fall through that
    catch, which names only what this job contains, and end the run on a traceback with no report
    at all. That is the
    right treatment for an argument this job hands the seam and the wrong one for a partition
    the lake already sealed, which is what this is.
    """

    def __init__(self, ticker: str, day: date, values: set[float]) -> None:
        super().__init__(
            f"the {day.isoformat()} close of record disagrees about {REFERENCE_COLUMN} for "
            f"{ticker}, among {sorted(str(value) for value in values)}"
        )
        self.ticker = ticker
        self.day = day


class UnsupportedBarFreq(BarsError):
    """A roster frequency this lake has no vendor call for.

    ``onboard --bars`` takes any string and ``TickerConfig.bars`` stores it unvalidated, so a
    roster is free to carry a frequency nothing can fetch. ``vendor.require_bar_freq`` refuses
    one, and this names the same refusal as an operator mistake with one file behind it.

    It is raised before the walk starts rather than when the walk reaches it, and the whole
    roster is checked at once. A frequency nothing can fetch fails identically for every
    ticker-day it names, so holding it per ticker-day would file the same finding every night
    forever, and raising it mid-walk would leave a run half done for a fault nothing in that
    run caused. Checking up front costs nothing: no vendor call has gone out and no partition
    has been written when it raises.

    The price is named rather than hidden. A roster cannot carry a frequency ahead of the
    support for it landing, because tonight's run refuses the file rather than passing over
    the line it does not recognise. That is the loud direction: the quiet one leaves an
    operator believing a frequency is being captured while nothing ever fetches it.
    """

    def __init__(self, ticker: str, freq: str) -> None:
        super().__init__(f"{ticker}: bar frequency {freq!r} is not one of {list(BAR_FREQS)}")
        self.ticker = ticker
        self.freq = freq


class StampNotAnInstant(BarsError):
    """A stamp carrying no UTC offset, which names no instant this module can read.

    ``datetime.fromisoformat`` accepts a naive stamp, and ``astimezone`` then resolves it against
    whatever timezone the process happens to be running in. So the same stamp names one session
    on a machine set to Eastern and another on a machine set to UTC, with nothing raised either
    way. Measured: ``2026-09-16T01:00:00`` reads as 2026-09-16 under ``TZ=America/New_York`` and
    as 2026-09-15 under ``TZ=UTC``.

    Every other stamp reader in this package tests for that before trusting a stamp.
    ``onboard``, ``vendor``, ``actions``, ``capture_spans`` and ``security_master`` each spell the
    same condition, and ``lake.bars`` was the one that did not. ``settle`` spelled it too until
    this class took the rule over, and it reaches the same refusal now by calling
    :func:`session_of` rather than by keeping its own copy. The refusal names the offset form to
    pass, which is the rule ``docs/design.md`` states for onboarding's own naive-instant refusal.

    **It stays out of the walk's catch in :func:`fetch_session_bars`.** That tuple names
    ``CloseOfRecordDisagrees`` rather than the ``BarsError`` base precisely so a later subclass
    decides for itself, and this one decides to stay out. Inside this module every stamp is
    minted by ``journal.bars_rows`` through ``journal.epoch_ms_to_utc``, which pins ``tz=UTC``,
    so a stamp reaching this refusal means that guarantee has broken for the run rather than for
    the ticker-day being walked. Holding it per ticker-day would file the same finding for every
    ticker and still write the run as though it had worked. ``UnsupportedBarFreq`` refuses up
    front for that same reason.

    **It is named at both doors an operator meets, which is the other half of the
    ``UnsupportedBarFreq`` comparison.** Staying out of the per-ticker-day catch is not a reason
    to reach a person as a stack trace. ``main`` prints one named line and exits 2, and
    ``sweep._BARS_REFUSALS`` holds it so the 18:30 job reports a refused bars piece rather than
    ending mid-run. That second one is what keeps an escape from costing the report file, the
    digest and the Friday ``pmset`` wake, which are all written after the pieces block.
    ``docs/design.md`` states the rule: one named line and exit 2 rather than a stack.

    **Three readers outside this module name a session from a stamp, and only one can reach
    this.** ``lake.settle`` can, on ``expiration_date``, which ``journal`` keeps as the vendor's
    ISO string verbatim rather than minting it. It catches this and reads the stamp as unreadable,
    which leaves ``ExpirationUnreadable`` as the refusal that view already documents.
    ``loader._in_view`` and ``continuity._closes`` cannot, and the reason is ordering rather than
    anything they do: ``load_bars`` runs ``_sorted_by_instant`` over the same table first, which
    refuses an unreadable stamp in ``LoadError`` vocabulary before either sees it.
    """

    def __init__(self, bar_ts: str) -> None:
        super().__init__(
            f"{bar_ts!r} carries no UTC offset, so the session it names would be decided by "
            "this machine's timezone rather than by the stamp. Pass an offset, like "
            "2026-09-15T20:00:00+00:00 or 2026-09-15T16:00:00-04:00."
        )
        self.bar_ts = bar_ts


class SpansAbsent(BarsError):
    """The lake holds no capture-spans file, so the backfill has no range to walk.

    It is a ``BarsError`` rather than the bare ``OSError`` ``CaptureSpans.read`` raises, for the
    reason ``MasterAbsent`` is one class over: a reader that has to tell an absent reference file
    apart from a corrupt one wants two names, and ``main`` turns each into one line naming a
    different fix. ``MasterAbsent`` lives in ``actions`` rather than in ``security_master`` for
    the same reason this lives here rather than in ``capture_spans``: the module that reads the
    file is the one that has to say what an absent one means to its own run.

    A lake with a master and no spans file is a real state rather than a corrupt one. It is what
    a master from before capture spans existed looks like, and ``python -m lake.seed_spans``
    is the command that converts it, which is what the refusal names.
    """

    def __init__(self, path: Path) -> None:
        super().__init__(f"no capture spans at {path}")
        self.path = path


@dataclass(frozen=True)
class TickerDay:
    """One ticker, one frequency, one session: the unit both entry points walk.

    It is a value rather than a tuple because the backfill sorts, dedupes and reports over these,
    and a three-tuple of two strings and a date reads the same at every call site whichever order
    it is in. ``_ticker_freqs`` still yields pairs, because within one session the session is not
    the pair's to carry.
    """

    ticker: str
    freq: str
    session: date

    def __str__(self) -> str:
        """The one spelling of this ticker-day as a line, for the reason ``GateSkip`` gives."""
        return f"{self.ticker} {self.freq} {self.session.isoformat()}"


@dataclass(frozen=True)
class BarWindow:
    """The window one fetch asks for, and the session it is asking about.

    ``extended_hours`` is the third thing the request carries, beside the two bounds. It rides
    here rather than being decided at the call site because two places need it and they must
    not disagree: :func:`_fetch` sends it to the vendor, and the row builder records it on
    every row so the fetch is reversible. ``journal._BARS_FETCH_FIELDS`` is where that column's
    job is written down, and a row recording a flag its own request did not send is the loss
    that column exists to prevent, written into the column itself.

    ``None`` means the request omits the parameter and lets Schwab pick, which is a third state
    rather than a false. That is what the daily fetch asks for and what the minute fetch asked
    for until marketlake #421.

    ``regular_close`` is where the vendor's ``1m`` reply runs to under ``extended_hours=false``,
    the close of the regular schedule. On a regular session it equals ``end``. On an early close
    it is later, and the candles from ``end`` up to it are expected: :func:`select_session_rows`
    drops them and :func:`check_bar_span` does not count them as outside the bounds. ``None``
    means the window expects no such stretch, which is what ``1d`` carries.
    """

    session: date
    freq: str
    start: datetime
    end: datetime
    extended_hours: bool | None
    regular_close: datetime | None = None

    @property
    def reply_end(self) -> datetime:
        """The end of what a reply may carry, past which a candle means the bounds were ignored.

        It is ``regular_close`` when the window names one and ``end`` otherwise.
        """
        return self.end if self.regular_close is None else self.regular_close


@dataclass(frozen=True)
class SpanCoverage:
    """What the span check measured, and whether the response covered what was asked for.

    ``covered`` and ``requested`` are the two numbers the finding files, and they ride the
    verdict rather than being recomposed by the caller, for the reason ``DividendConsistency``
    gives one surface over: a caller that recomputed them could file a pair the check never
    saw. They are counted in the frequency's own grain, minutes for ``1m`` and sessions for
    ``1d``, because a pair of instants does not fit the ``float | None`` fields the record
    types.
    """

    covers: bool
    covered: float
    requested: float


@dataclass(frozen=True)
class CloseCross:
    """What the close cross-check compared, and whether the two agreed.

    ``computed`` is the bar's own close and ``against`` is the session's own close as the lake
    captured it, the 16:15 quote :func:`_captured_close` reads, or the last 1-minute close on the
    fallback. Either is ``None`` when the comparison had no such number, and a check missing an
    input has not agreed, which is what makes a partial payload a held bar rather than a silent
    one. ``by_range`` is set only by :func:`check_minute_close_cross`, on a close that agreed by
    lying inside the last 1-minute candle rather than within the tolerance.
    """

    agrees: bool
    computed: float | None
    against: float | None
    by_range: bool = False


@dataclass(frozen=True)
class MinuteReference:
    """What the 1-minute fallback gate reads from a session's own 1-minute partition.

    ``close``, ``last_low`` and ``last_high`` belong to the last candle, the 15:59 one on a regular
    session. ``session_low`` and ``session_high`` are the lowest low and the highest high over
    every candle of the session. Any of the last four is ``None`` when the partition does not
    hold a readable figure for it, and :func:`check_minute_close_cross` then refuses the
    comparison that needs it.
    """

    close: float
    last_low: float | None = None
    last_high: float | None = None
    session_low: float | None = None
    session_high: float | None = None


def bar_window(freq: str, bounds, *, margin: timedelta = DAILY_WINDOW_MARGIN) -> BarWindow:
    """The window one frequency's fetch asks for on one session.

    ``bounds`` is ``SessionClock.bounds(day)``, so every instant here comes from the calendar
    and none is a wall-clock literal. Both are Eastern-aware, which is what the seam requires:
    ``require_utc_bound`` refuses a naive bound because ``schwab-py`` would read it in the
    capture machine's own zone.

    ``1m`` asks for the session itself, open to equity close, and asks for it by name with
    ``extended_hours=false``. That is 390 minutes on a regular day and fewer on an early close,
    and it stops at the *equity* close where capture's own window runs on to the option close,
    because an equity bar has nothing to say about the fifteen minutes after the auction.

    Both ends come from the calendar through ``bounds``, so an early close shortens the window
    with no literal here, and the span check's ends rule compares against these two instants
    rather than against 390.

    **The vendor does not honour an early close under the flag.** Marketlake #1052 measured it on
    2026-11-27, the day after Thanksgiving, which closed at 13:00. Asked for 09:30 to 13:00 with
    ``extended_hours=false``, Schwab's reply spanned 390 minutes for GLD, QQQ and SPY, which from
    the 09:30 open runs to 15:59. It was clipped to its regular 09:30 to 16:00 hours rather than to
    the early close. USO's reply spanned 389 minutes, and which end it lost was not read. The
    candles from 13:00 on fall after the session's close. The 13:00 candle may carry the early
    close's auction, the way a 16:00 candle would on a regular day, and a regular day's reply
    carries no 16:00 candle either. So the ``1m`` window also carries ``bounds.regular_close``,
    the regular schedule's close from the calendar.
    :func:`select_session_rows` drops the candles from the early close up to it, and
    :func:`check_bar_span` does not count them as outside the bounds. A candle before the open,
    or at or after the regular close, still refuses the fetch, and on a regular session the
    regular close is the equity close, so nothing changes there.

    ``1d`` asks for a bracket a ``margin`` wider on each side. ``DAILY_WINDOW_MARGIN`` carries
    why in full, and the short version is that a daily candle is stamped near midnight Eastern
    of its session rather than inside it, so a bracket spanning only the session would begin
    after the candle it wants.

    ``1d`` leaves the flag unset. It decides what a ``freq=1m`` partition holds, so setting it
    on the daily call would re-key every daily recording and change no meaning.

    **The bracket's ends are instants and what Schwab clips to is their dates**, which is the
    asymmetry marketlake #416 measured. Nothing is done about it here. The window is the request,
    and the request is right. What was wrong was the span check reading these instants back as
    instants, and that is where the fix went.

    The session is read off the stamp rather than off the window.
    """
    freq = require_bar_freq(freq)
    if freq == MINUTE_FREQ:
        return BarWindow(
            session=bounds.day,
            freq=freq,
            start=bounds.open,
            end=bounds.equity_close,
            extended_hours=MINUTE_EXTENDED_HOURS,
            regular_close=bounds.regular_close,
        )
    return BarWindow(
        session=bounds.day,
        freq=freq,
        start=bounds.open - margin,
        end=bounds.equity_close + margin,
        extended_hours=None,
    )


def session_of(bar_ts: str) -> date:
    """The session a bar's own stamp names.

    A bar's session is decided by ``bar_ts``, never by when the sweep fetched it. That is the
    rule ``journal.py`` pins on the bars schema, and it forecloses the shortcut a builder
    reaches for when a daily stamp looks ambiguous, which is to take the session from the
    request window or the clock.

    The stamp is a UTC instant, so the session is its Eastern calendar date. ``MARKET_TZ`` is
    the calendar module's, which is what keeps this from naming a session time of its own.

    Marketlake #362 measured this against a live recording rather than leaving it assumed. Two
    daily stamps came back, at 00:00 and 01:00 Eastern, and in daylight time this reading names the
    right session for both. A daily stamp is read by :func:`daily_session_of` since marketlake
    #380, for the reason the paragraph below gives.

    **Which session each stamp names was fixed from outside the recording.** The stamps alone do
    not settle it: two candles are equally consistent with a stamp naming the session it opens
    and with one naming the session before it, because the neighbour that would tell them apart
    fell outside the requested bracket either way. What decided it was crossing the first
    candle's values against a second vendor's SPY daily bar, which agrees to every decimal and
    stamps it on 2026-09-15. That cross-check is recorded on #362.

    **It is the minute reading, and a daily stamp is read by :func:`daily_session_of`.** The two
    #362 stamps are both local midnight under different UTC offsets, one standard and one
    daylight, in a month that is daylight throughout. Mirrored into winter the same slip crosses
    the date backwards: 04:00 UTC in January is 23:00 Eastern on the previous day, and this
    returns that previous date. Marketlake #380 measured the cost, which is not always a stall:
    when the next session's candle carries that spelling, this reading hands it to the session
    being fetched, and only the close gate stood between it and the partition.
    :func:`bar_session` picks the reading by frequency.

    **A stamp carrying no offset is refused rather than read.** ``StampNotAnInstant`` says why.
    A naive stamp resolves against the process's own timezone, so this would answer by the
    machine rather than by the stamp. Marketlake #385.
    """
    return _as_instant(bar_ts).astimezone(MARKET_TZ).date()


def session_midnight(day: date) -> datetime:
    """Session ``day``'s Eastern midnight as a UTC instant, the stamp a vintage's daily bar takes.

    :func:`daily_session_of` reads it back as ``day`` in both seasons, and so does the strict
    Eastern date. A constant UTC hour does not do that under the strict date: ``04:00Z`` is
    midnight under daylight time and 23:00 the evening before under standard time, the slip
    marketlake #380 records. A captured daily bar carries the vendor's own stamp, ``05:00Z`` in
    summer, so consumers key on the session and never on the stamp.
    ``lake.bar_import`` is the one caller (marketlake #950). Its Schwab import keeps the vendor's
    stamp and uses this only for the request's bounds (marketlake #951).
    """
    return datetime(day.year, day.month, day.day, tzinfo=MARKET_TZ).astimezone(UTC)


def select_session_rows(rows: Sequence[dict], window: BarWindow) -> list[dict]:
    """The rows of ``rows`` that belong to the session being fetched.

    On ``1d`` the window is deliberately wider than the session, so a response can carry
    neighbouring sessions' candles and more than one candle in total. The one that lands is
    the one whose stamp maps to the session, never the first one the list happens to hold. A
    response carrying none for that session lands no row for it, and the span check then
    refuses the fetch.

    On ``1m`` the window is the session itself, so on a regular session every candle inside it
    already belongs to that session and this filters nothing. It still runs, because a response
    carrying a candle from another session is exactly what the span check is there to refuse, and
    silently keeping it would put another session's minute in this session's partition.

    **On an early close it drops the candles from the early close up to the regular close.**
    The vendor clips a ``1m`` reply to its regular hours rather than to the early close, which
    marketlake #1052 measured, so those candles are expected and fall after the session's close.
    They never reach the partition. A candle at or after the regular close is kept, so the span
    check sees it and refuses the fetch.

    The session each stamp names is :func:`bar_session`'s at the window's own frequency, so a
    daily candle is read by the rule :func:`daily_session_of` carries.
    """
    selected = [
        row for row in rows if bar_session(str(row["bar_ts"]), window.freq) == window.session
    ]
    if window.freq == DAILY_FREQ:
        return selected
    return [row for row in selected if not window.end <= _instant(row) < window.reply_end]


def daily_session_of(bar_ts: str) -> date:
    """The session a daily bar's own stamp names, whichever UTC offset the vendor stamped it at.

    A stamp before ``DAILY_STAMP_ROLLOVER_HOUR`` Eastern names its own Eastern date, and one at or
    after it names the next. ``DAILY_STAMP_ROLLOVER_HOUR`` names the band the boundary sits in. So
    05:00 UTC, the stamp every bar landed before marketlake #962 carries, names its own date in both
    seasons. 04:00 UTC, which is 23:00 the evening before in standard time, names the same session
    rather than the one before it. Marketlake #380. Since marketlake #962 a bar lands as the newest
    candle of a response fetched on its own session's evening. Marketlake #380 holds, as a
    hypothesis from one daylight-time recording in marketlake #362, that the vendor stamps such a
    candle 04:00 UTC, so both stamps may reach the lake.

    It gives up one convention, a stamp at the end of the session's UTC day: 23:59 UTC is 19:59 EDT
    and names the next session here. No source this lake reads stamps that way. The vendor's
    stamps sit near Eastern midnight, a vintage's imported bar is stamped at Eastern midnight, and
    a Schwab import keeps the vendor's stamp.

    The naive-stamp refusal is :func:`_as_instant`'s and the zone is ``MARKET_TZ``, both shared
    with :func:`session_of`, so neither is a second copy.
    """
    eastern = _as_instant(bar_ts).astimezone(MARKET_TZ)
    if eastern.hour >= DAILY_STAMP_ROLLOVER_HOUR:
        return eastern.date() + timedelta(days=1)
    return eastern.date()


def bar_session(bar_ts: str, freq: str) -> date:
    """The session a bar stamp names, read by its frequency's rule.

    A daily stamp is read by :func:`daily_session_of` and a minute stamp by :func:`session_of`.
    Every reader that turns a landed bar's ``bar_ts`` into a session comes here or to one of the
    two directly, so the selection that lands a bar and the views that read it back cannot name
    two different sessions for one stamp.

    It refuses no frequency. ``loader.load_bars`` calls it and decided in writing against a
    second frequency guard, so anything other than ``1d`` takes the minute reading, which is the
    strict one, and a frequency nothing fetches is refused where the fetch is made.
    """
    if freq == DAILY_FREQ:
        return daily_session_of(bar_ts)
    return session_of(bar_ts)


def _as_instant(bar_ts: str) -> datetime:
    """One bars stamp as a UTC instant, refusing one that carries no offset.

    This is the module's single rule for turning a ``bar_ts`` string into an instant, and the four
    readers that need one share it: :func:`session_of` and :func:`daily_session_of` name the session
    a minute stamp and a daily stamp belong to, :func:`_instant` places a row against the requested
    window, and :func:`_bar_close` picks the session's last candle. Writing the rule once is the
    point. Two of those readers were written apart and drifted, which is what marketlake #385 and
    #386 are.

    ``StampNotAnInstant`` carries the argument for refusing a naive stamp rather than resolving
    it against the process's timezone.
    """
    parsed = datetime.fromisoformat(bar_ts)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise StampNotAnInstant(bar_ts)
    return parsed.astimezone(UTC)


def _instant(row: dict) -> datetime:
    """One row's stamp as a UTC instant.

    ``bar_ts`` is the ISO string the row builder wrote out of ``journal.epoch_ms_to_utc``, so
    reading it back is a parse rather than a second transform. The check and the builder must
    not disagree about which stamps are readable, and they cannot, because only a stamp the
    builder already accepted ever reaches a row.
    """
    return _as_instant(str(row["bar_ts"]))


def check_bar_span(
    built: Sequence[dict], selected: Sequence[dict], window: BarWindow
) -> SpanCoverage:
    """Whether the rows that survived cover the span the fetch asked for.

    This is marketlake #333's check. ``lake.vendor`` and ``lake.schwab`` return the vendor's
    body verbatim by design, and ``schwab-py`` sends ``period`` alongside the explicit bounds
    against its own documented rule, so without this nothing asks whether the candles that
    came back cover the window that went out. It ships with the first run that writes bars
    rather than after it, because this job skips a ticker-day whose partition is already
    manifested, so a check added later would leave short partitions on disk that nothing will
    ever re-fetch.

    **It is measured over the rows, not over the payload.** ``built`` is what survived the row
    builder and ``selected`` is what survived the session filter after it. A candle whose
    stamp the epoch transform refuses never becomes a row, and one at an edge takes that end
    of the coverage with it. A daily response missing the session being fetched has every
    candle filtered out, and a check reading the payload would see its neighbours and call
    that covered. Either way the payload describes a partition that would not be written.

    **The comparison, per frequency.**

    On ``1m`` it is the two ends. ``min`` must equal the window's start and ``max`` must equal
    its end minus a minute, because a candle is stamped at its minute's open, so a window
    running to the equity close is fully covered by stamps ending at 15:59. On an early close
    the ends are judged on what :func:`select_session_rows` kept, which stops at 12:59, and a
    candle from the early close up to the window's ``regular_close`` is not outside the bounds,
    because the vendor clips to its regular hours. Marketlake #1052 measured that.

    **Counting candles instead was rejected for want of an answer, and the answer has since
    arrived without changing the verdict.** The question was whether a real Schwab 1-min
    response carries a candle for every minute or omits the minutes that did not trade.
    Marketlake #421's unflagged recording returned 765 candles across a 780-minute span, so it
    omits them, fifteen of them on that session and every one outside the regular hours. The
    flagged recording of the same window returned 390 for 390 with none missing.

    That is one session rather than a rule. A ticker thinner than SPY can skip a minute inside
    the regular session too, so a count rule would refuse a response the vendor considers
    complete. It would also refuse most of what this suite replays: the minute fixtures carry
    two candles, the committed cassette three, and only ``_dense_minute_candles`` carries 390.
    The ends need no such answer either way. They are sufficient here because this job fetches
    one session, which leaves no interior session to lose.

    **The ends rule has two edges, and they fail opposite ways.** Both are deferred at zero
    observations on a roster of SPY and QQQ, and both are named here rather than left for a reader
    to rediscover.

    1. A ticker that does not trade in the session's first or last minute returns no candle at
       that end, so the rule refuses and nothing lands, every night. Marketlake #461 owns it.
    2. A response missing a stretch out of the *middle* of the session satisfies both ends, so it
       lands short while ``covered`` reports the full span. The manifested skip then never
       re-fetches it. Marketlake #466 owns it.

    On ``1d`` it is presence: did the session being fetched come back, one against one. The
    window is a bracket deliberately wider than the session, so a neighbouring session whose
    stamp falls *inside* that bracket is expected rather than wrong and is dropped by the
    selection. One outside it is not expected, because the request's own bounds are what the
    vendor clips to, so a candle beyond them means the bounds were ignored.

    **What "the bounds" means there was measured wrong, and #416 corrected it.** Schwab clips a
    daily response to the *calendar dates* the bounds fall on, not to the instants. Session
    2026-09-09 asked from 09:30 Eastern on 09-08 and received 09-08's own candle, stamped 01:00,
    on the same date and hours before the requested instant. Seven sessions fit that rule with no
    residual. #362's single observation, the session before the requested start not coming back,
    is the same rule seen from the side where the date differs too, which is why one observation
    could not tell the two apart.

    So the check is unchanged and its premise is narrower: a candle outside the bracket's *days*
    means the bounds were ignored. :func:`bar_window` day-aligns the bracket to those days, which
    is what stops this refusing the candle the margin reached for. The failure the check was built
    for is untouched, because ``period=20, periodType=year`` still goes out beside the bounds and
    a twenty-year response still lands thousands of sessions outside a three-day bracket.

    **Both directions are refused, because the two frequencies fail opposite ways.** The 1-min
    wrapper sends ``period=1, periodType=day``, narrower than any multi-session window, so its
    failure is short coverage. The daily wrapper sends ``period=20, periodType=year``, wider
    than any window this lake will ever ask for, so its failure is a response covering twenty
    years. A check that only refused short coverage would never see the second. So any row
    outside the bounds the vendor clips to refuses the fetch on either frequency. On ``1m`` those
    run from the open to the window's ``reply_end``, which is the regular close.

    The two numbers filed are minutes on ``1m`` and sessions on ``1d``, because
    ``report.Withheld`` types them as floats and a pair of instants does not fit the field.
    """
    if not built:
        # The check is defined over a non-empty candle list, which is #333's own rule. An empty
        # window covers zero of its span, so a check reaching one would refuse every empty
        # response as a coverage failure and the empty-window rule that owns that case would be
        # dead code. The caller refuses an empty response before reaching here, and this refuses
        # loudly rather than quietly answering for a case it does not decide, so a second caller
        # that skipped that rule cannot silently contradict it.
        raise ValueError("the span check is defined over a non-empty candle list")
    minute = timedelta(minutes=1)
    if window.freq == DAILY_FREQ:
        # Daily containment is measured in Eastern dates, never in instants, because dates are
        # what the vendor clips to and the bracket's own ends are instants that happen to sit
        # inside a day. Reading them back as instants is what refused 5 of 7 ticker-days on
        # marketlake #416's first live run: the bracket started 09:30 into its first date, the
        # vendor returned that date's candle stamped near Eastern midnight, and the check called
        # the candle the margin had reached for an error.
        #
        # **Aligning the bracket to midnight instead was tried and is the weaker fix.** It leaves
        # the comparison an instant one and moves the start onto a day boundary, which is exactly
        # where the vendor's own boundary has to be guessed. The seven observations do not
        # identify that boundary: a date-clipping vendor reproduces all seven at every offset
        # from UTC-5 through UTC+3, because the old bracket started far enough inside its date
        # that no offset could reach it. Measured over those nine, an aligned bracket read on
        # instants covers all seven under one of them and four of seven under the other eight.
        # This comparison covers all seven under all nine, and asks the vendor for nothing it was
        # not already asked for.
        #
        # The bound dates are read in ``MARKET_TZ``, so the window and the candle are placed by one
        # clock rather than by the process's own. The bounds are the request's own instants and
        # keep their plain Eastern dates, because those are what the vendor clips to.
        #
        # **A candle is outside only when both readings of its stamp put it outside.** Its plain
        # Eastern date is where the vendor's clip can place it, and :func:`daily_session_of` is
        # the session it names. The two differ for a stamp from 18:00 onward, and the vendor's
        # own clip zone is unmeasured, so a response honouring the bounds can carry the session
        # after the last date stamped on that last date's evening. 04:00 UTC in standard time
        # and UTC midnight in any season both do. Reading the candle only by its session refused
        # that response, which marketlake #380's third plan audit executed through the sweep. A
        # response that ignored the bounds still reaches years outside them under either reading.
        # The price is one session of slack at the far edge: under stamps at UTC midnight, or at
        # 04:00 UTC in standard time, a response reaching exactly one session past the bracket
        # passes. The selection still lands only the session's own candle.
        first = window.start.astimezone(MARKET_TZ).date()
        last = window.end.astimezone(MARKET_TZ).date()
        outside = [
            row
            for row in built
            if not first <= session_of(str(row["bar_ts"])) <= last
            and not first <= daily_session_of(str(row["bar_ts"])) <= last
        ]
        # Covered counts the sessions the response actually carried, not just the one that was
        # wanted, so a response reaching outside the bracket files a pair that says so. Setting
        # it from ``selected`` alone would file "1.0 against 1.0" on a refused fetch, and an
        # operator reading the withheld file would see full coverage on a bar that never
        # landed.
        sessions = {daily_session_of(str(row["bar_ts"])) for row in built}
        covered = float(len(sessions)) if outside else (1.0 if selected else 0.0)
        return SpanCoverage(covers=bool(selected) and not outside, covered=covered, requested=1.0)
    outside = [row for row in built if not window.start <= _instant(row) < window.reply_end]
    requested = (window.end - window.start) / minute
    if not selected:
        return SpanCoverage(covers=False, covered=0.0, requested=requested)
    # A refused fetch that kept rows counts the rows outside the bounds too, for the reason the
    # daily branch gives: a candle from another session never reaches ``selected``, and counting
    # ``selected`` alone would file full coverage on a bar that never landed. A fetch that kept no
    # rows files zero above instead, because a reply made wholly of another session's candles would
    # otherwise file that session's span as this one's coverage.
    stamps = [_instant(row) for row in [*selected, *outside]]
    first, last = min(stamps), max(stamps)
    covered = (last - first) / minute + 1
    ends_match = first == window.start and last + minute == window.end
    return SpanCoverage(covers=ends_match and not outside, covered=covered, requested=requested)


def check_close_cross(
    bar_close: float | None,
    quote_close: float | None,
    *,
    tolerance: float = CLOSE_CROSS_TOLERANCE,
) -> CloseCross:
    """Whether the official daily close agrees with the session's own captured quotes.

    This is the design's close cross-check, and it is what catches a vendor that starts
    serving pre-adjusted prices. Capture seals minutely quotes in real time and a retroactive
    adjustment cannot change what is already sealed, so an adjusted bar disagrees with the
    lake's own unadjusted history and a split-sized discontinuity is 2x rather than subtle.
    The design cut a second vendor for this reason: the lake already holds its own second
    observation.

    The comparison is relative, at ``tolerance``, whose constant carries the measurement it
    came from.

    Two edges are decided here rather than left to a division.

    1. A comparison missing either number has nothing to compare, so it does not agree. That
       is what makes a bar with no readable close a held bar rather than a silent one.
    2. A reference close of zero has no relative scale, so the two agree only when the bar's own
       close is zero too. No equity prints a zero close, and a division that returned "agrees"
       for every bar against a zeroed reference is the one failure nobody would notice.
    """
    if bar_close is None or quote_close is None:
        return CloseCross(agrees=False, computed=bar_close, against=quote_close)
    if quote_close == 0:
        return CloseCross(agrees=bar_close == 0, computed=bar_close, against=quote_close)
    difference = abs(bar_close - quote_close) / abs(quote_close)
    return CloseCross(agrees=difference <= tolerance, computed=bar_close, against=quote_close)


def check_minute_close_cross(
    bar_close: float | None,
    bar_high: float | None,
    bar_low: float | None,
    minute: MinuteReference,
    *,
    tolerance: float = CLOSE_CROSS_TOLERANCE,
) -> CloseCross:
    """Whether a daily bar agrees with its session's own 1-minute bars, on the fallback.

    The 1-minute fallback of marketlake #947 compares the official close against the 15:59
    candle's last regular trade, and the 16:00 closing auction can move away from that trade. On
    2026-11-20 it did, by 14.5 basis points on SPY and 22.8 on QQQ, and both correct bars were
    held (marketlake #1038). So the bar now agrees when both of two things hold.

    1. Its high and its low are each within ``tolerance`` of the session's high and low over
       every 1-minute candle.
    2. Its close is within ``tolerance`` of the last candle's close, or lies inside that candle's
       low-to-high range.

    **The high and low are what catch an adjustment, and the close alone cannot.** A vendor
    adjustment scales every price of the bar by one factor, so it moves the high and the low by
    the dividend as well as the close, while the auction moves only the close. On the 112
    ticker-days #1038 measured, a bar lowered by one dividend would still have closed inside the
    last candle's range on 9, and within 5 basis points of the last close on 1, QQQ on
    2026-11-09, where the auction lifted the close 8.6 basis points above the last trade. So
    neither close test on its own refuses the adjustment this gate exists to catch, and the
    high and low test applies to both. ``CLOSE_CROSS_TOLERANCE`` carries how closely those
    matched.

    ``computed`` and ``against`` are the bar's close and the last candle's close whichever way the
    answer goes, so a held finding reads the same as before. ``by_range`` says the close passed
    on the range rather than within the tolerance. A missing figure fails the part that needs it
    and never passes it.
    """
    close = check_close_cross(bar_close, minute.close, tolerance=tolerance)
    inside = (
        bar_close is not None
        and minute.last_low is not None
        and minute.last_high is not None
        and minute.last_low <= bar_close <= minute.last_high
    )
    high = check_close_cross(bar_high, minute.session_high, tolerance=tolerance)
    low = check_close_cross(bar_low, minute.session_low, tolerance=tolerance)
    agrees = high.agrees and low.agrees and (close.agrees or inside)
    return CloseCross(
        agrees=agrees,
        computed=bar_close,
        against=minute.close,
        by_range=agrees and not close.agrees,
    )


@dataclass(frozen=True)
class LandedPartition:
    """One bars partition the run wrote, and the manifest entry it appended for it.

    ``gated_by`` is the close cross-check the bar passed, ``CHECK_BAR_CLOSE`` or
    ``CHECK_BAR_MINUTE_CLOSE``, and ``None`` on a ``1m`` partition, which runs none. The reports
    name the second, because a bar judged against the 1-minute fallback was judged more loosely.
    ``by_range`` marks a fallback bar whose close passed by lying inside the last 1-minute candle
    rather than within the tolerance of its close (marketlake #1038), so a reader can pick out the
    bars only that test admitted.
    """

    ticker: str
    freq: str
    session: date
    partition: str
    rows: int
    gated_by: str | None = None
    by_range: bool = False

    def __str__(self) -> str:
        line = f"{self.ticker} {self.freq} {self.session.isoformat()} {self.rows} row(s) at "
        line += self.partition
        if self.gated_by == CHECK_BAR_MINUTE_CLOSE:
            line += ", gated against the 1m bars"
            if self.by_range:
                line += ", its close inside the last 1m candle"
        return line


def _render_held(held: Sequence[HeldFinding]) -> list[str]:
    """The held-findings block of a sign-off report, for the one reader who has to act on it.

    One spelling rather than two, for the reason :func:`_unfiled` gives beside it: the two reports
    say the same thing about a held finding, and a second copy is how the two drift into saying
    different things. This one is sixteen lines where that one is two, so the argument is stronger
    here.

    A finding with neither a computed pair nor an exception renders its subject line alone, which
    is the shape a caller filing only ``check`` produces, and it does not raise.
    """
    lines = [f"  held:    {len(held)}"]
    for entry in held:
        finding = entry.finding
        detail = (
            f"{finding.symbol} {finding.event} {finding.observed_on.isoformat()} {finding.check}"
        )
        if finding.computed is not None or finding.against is not None:
            detail += f": {finding.computed} against {finding.against}"
        elif finding.exception:
            detail += f": {finding.exception}"
        lines.append(f"    - {detail}")
        if entry.filed_at is None:
            lines.append(f"      NOT filed: {entry.filing_error}")
        else:
            lines.append(f"      filed at {entry.filed_at}")
    return lines


@dataclass(frozen=True)
class GateSkip:
    """One daily ticker-day the walk did not fetch, and the reason its gate could not judge it.

    A record rather than a formatted line, because ``lake.sweep`` counts these by reason and a
    line would make it parse prose this module wrote. Those two spellings agreed only by
    coincidence: the reason is a class name today, so it carries no ``": "`` of its own and a
    parser splitting on the first separator and one splitting on the last returned the same
    answer. Nothing pinned that. A reason that ever carried a colon would have moved the count
    onto the wrong key, silently, in a module that cannot see how the string was built.

    ``__str__`` is the one spelling of the line, so the reports render it and nobody rebuilds
    it, which is :func:`_render_held`'s argument for a shared renderer applied to a shorter
    string.
    """

    ticker: str
    freq: str
    session: date
    reason: str

    def __str__(self) -> str:
        return f"{self.ticker} {self.freq} {self.session.isoformat()}: {self.reason}"


def _render_gate_skips(unsettled: Sequence[GateSkip], abandoned: Sequence[GateSkip]) -> list[str]:
    """The two gate-skip blocks of a sign-off report, spelled once for both reports.

    One spelling rather than two, which is :func:`_render_held`'s argument beside it: the two
    reports say the same thing about a ticker-day the gate could not reach, and a second copy is
    how the two drift into saying different things.

    Both lists are rendered in full, unlike the nightly digest's one counted line. This is the
    command's own stdout, read by somebody who ran it and is waiting for the answer, and
    ``BackfillReport`` already renders every ``unwalked`` line to the same reader.
    """
    lines = [f"  unsettled: {len(unsettled)}"]
    lines.extend(f"    - {entry}" for entry in unsettled)
    lines.append(f"  abandoned: {len(abandoned)}")
    lines.extend(f"    - {entry}" for entry in abandoned)
    return lines


def _unfiled(held: Sequence[HeldFinding]) -> tuple[HeldFinding, ...]:
    """Every held finding whose record could not be written down.

    A finding held and filed is a live condition a human can read. A finding held and not filed
    reads exactly like a run that found nothing, which is the silence the producer exists to
    break, so it is what the command turns into a non-zero exit code.

    Both reports read it through this rather than each spelling it, because the two exit codes
    are one contract and a second spelling is how the two drift.
    """
    return tuple(held for held in held if held.filed_at is None)


@dataclass(frozen=True)
class BarsReport:
    """What one run of the sweep did, for the sign-off block.

    ``skipped`` counts the ticker-days whose partition the manifest already recorded. It is
    the number that makes a second run legible: a run that lands nothing and holds nothing has
    either done the work already or found nothing to walk, and only this tells the two apart.
    ``ExtractionReport.unchanged`` is the same number one surface over.

    ``unsettled`` and ``abandoned`` are the daily ticker-days the walk did not fetch, because
    their gate could not be judged yet or had no close of record, and :class:`BackfillReport`
    carries the same two under the same names. They are on both because
    :func:`_render_gate_skips` renders both, which is :func:`_render_held`'s argument one field
    over: the two reports say the same thing about a ticker-day the gate could not reach, and a
    second copy is how the two drift.
    ``sweep._bars_outcome`` reads neither, because a bars-only count has no place beside the
    values all three walks share.

    **``unsettled`` names a session whose own quotes have not sealed.** This command fetches the
    session the clock is in, or the one it is handed. Run after that session's own compaction, it
    lands the daily bar, because since marketlake #962 a daily bar waits for no later session.
    Run before it, during the session or on a night compaction failed, the daily half is reported
    under ``unsettled`` and lands on a later run once the quotes seal. Either way the skip costs
    no request and files no finding.

    ``attempted`` counts the ticker-days that reached the vendor, so a skipped one is not in it.
    That keeps it the one number either report carries about what the run spent.
    """

    session: date
    attempted: int
    landed: tuple[LandedPartition, ...]
    held: tuple[HeldFinding, ...]
    skipped: int
    unsettled: tuple[GateSkip, ...] = ()
    abandoned: tuple[GateSkip, ...] = ()

    @property
    def unfiled(self) -> tuple[HeldFinding, ...]:
        """Every held finding whose record could not be written down."""
        return _unfiled(self.held)

    def render(self) -> str:
        """A human-readable sign-off block."""
        lines = [
            f"Bar fetch for {self.session.isoformat()} over {self.attempted} ticker-day(s)",
            f"  landed:  {len(self.landed)}",
        ]
        lines.extend(f"    - {entry}" for entry in self.landed)
        lines.extend(_render_held(self.held))
        lines.append(f"  skipped: {self.skipped}")
        lines.extend(_render_gate_skips(self.unsettled, self.abandoned))
        return "\n".join(lines)


def _read_master(lake_root: Path) -> SecurityMaster:
    """The master, read once before anything else, or the reason the run stops.

    ``resolve_instrument`` takes a ``SecurityMaster`` rather than a path, so reading it is a
    precondition of the walk rather than a step inside it, the way it is in ``actions``.
    """
    path = master_path(lake_root)
    try:
        return SecurityMaster.read(path)
    except FileNotFoundError as exc:
        raise MasterAbsent(path) from exc


def _require_supported(roster: Roster) -> None:
    """Refuse a roster carrying a frequency this lake has no vendor call for.

    Checked before the walk starts, for the reasons :class:`UnsupportedBarFreq` gives, and
    over exactly the entries the walk would fetch. Checking the whole roster instead reaches
    past this run's own scope: a stale ``bars:`` line on a retired ticker, which nothing here
    would ever fetch, would halt the nightly run at exit 2 every night until someone edited a
    file for a ticker that is not being captured.
    """
    for entry in roster.enabled:
        for freq in entry.bars:
            if freq not in BAR_FREQS:
                raise UnsupportedBarFreq(entry.ticker, freq)


def _ticker_freqs(roster: Roster) -> Iterator[tuple[str, str]]:
    """Every ticker and frequency this run covers, in roster order then frequency order.

    ``bars`` is read off each ticker's own settings, which is what says whether a ticker takes
    bars at all and at which frequencies. Enablement is a separate question and scopes the
    walk, per the module docstring.
    """
    for entry in roster.enabled:
        # A roster is free to name one frequency twice, since ``TickerConfig.from_mapping``
        # stores the list as given. Fetching it twice would spend two vendor requests on one
        # partition and append two manifest entries for one path, because the manifest is read
        # once before the walk and the second pass would not see the first one's entry.
        seen: set[str] = set()
        for freq in entry.bars:
            if freq in seen:
                continue
            seen.add(freq)
            yield entry.ticker, freq


def _fetch(vendor: Vendor, ticker: str, window: BarWindow):
    """One price-history response, dispatched onto the seam's per-frequency method.

    Schwab has no frequency-parameterized price-history call, so frequency is the choice of
    method. The seam declined to own this dispatch, staying a forwarder rather than becoming a
    dispatcher, so it is restated here rather than lifted. ``lake.record`` carries the same two
    lines for the by-hand recorder, and pointing either at the other would run a dependency the
    wrong way: the surface would import the recorder, or the recorder the surface.

    The set of frequencies is spelled once, in ``vendor.BAR_FREQS``, and ``require_bar_freq``
    has already refused anything outside it by the time a window exists. So a third frequency
    fails at the seam rather than quietly taking the daily call in one of the two dispatches.
    """
    call = vendor.get_minute_bars if window.freq == MINUTE_FREQ else vendor.get_daily_bars
    return call(ticker, start=window.start, end=window.end, extended_hours=window.extended_hours)


def _write_partition(
    rows: Sequence[dict], partition: Path, *, provenance: Provenance | None = None
) -> int:
    """Write one bars partition atomically, and hand back the rows it holds.

    A temp file beside the target, a flush, then one rename, which is how ``compact``, the
    capture spans, the version ledger and the security master each write. A crash mid-write
    leaves only the temp file, never a torn Parquet at the partition path. The temp path comes
    from ``paths.temp_write_path``, which owns the marker the backup exclusion matches.

    The parent is created first, and a bars path is one directory level deeper than a chains
    or quotes one because of its ``freq=`` level.

    ``provenance`` is for a partition the sweep did not capture. Its keys go on the table's
    schema metadata, through ``loader.provenance_metadata``, before ``pq.write_table``, which is
    the one route ``load_bars`` reads back. ``ParquetWriter.add_key_value_metadata`` writes to
    the file-level metadata instead, which ``pq.read_table`` drops, so an import written that
    way would read as captured. ``None``, which is every sweep write, writes the bytes it always
    has, so no manifest checksum moves.
    """
    table = pa.Table.from_batches([bars_data_batch(rows)])
    if provenance is not None:
        keys = provenance_metadata(provenance)
        if keys:
            table = table.replace_schema_metadata({**(table.schema.metadata or {}), **keys})
    partition.parent.mkdir(parents=True, exist_ok=True)
    tmp = temp_write_path(partition, os.getpid())
    try:
        pq.write_table(table, tmp)
        fd = os.open(tmp, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, partition)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    return table.num_rows


def _finding(
    ticker: str,
    window: BarWindow,
    check: str,
    *,
    computed: float | None = None,
    against: float | None = None,
    instrument_id: int | None = None,
    instrument_ids: Sequence[int] = (),
    exception: str | None = None,
) -> Withheld:
    """One withheld finding, with the bars surface's own reading of the record's fields.

    ``observed_on`` is the session the rows belong to, never the night the sweep ran.
    ``event`` carries the frequency, because a bar is not an event and the frequency is what
    says what a finding is about without opening the file. Two frequencies of one ticker-day
    therefore file under two names rather than colliding on one.

    ``check``, ``computed`` and ``against`` stay three fields rather than one joined string,
    which is the shape ``write_withheld`` writes and reads back.
    """
    return Withheld(
        symbol=ticker,
        observed_on=window.session,
        event=window.freq,
        check=check,
        computed=computed,
        against=against,
        instrument_id=instrument_id,
        instrument_ids=tuple(instrument_ids),
        exception=exception,
    )


def _reference_minute(bounds: SessionBounds) -> str:
    """The Eastern wall-clock minute of the session's ``option_close`` cycle, as ``HH:MM``.

    It comes from ``SessionBounds`` rather than being spelled, so an early-close session reads
    13:15 without a second calendar rule here. ``load_quotes`` resolves a ``snap`` against the
    Eastern date and minute of ``snap_ts``, which is the spelling this produces.
    """
    return bounds.option_close.astimezone(MARKET_TZ).strftime("%H:%M")


def _captured_close(lake_root: Path, ticker: str, session: date, minute: str) -> float | None:
    """The session's own close as the lake captured it, the 16:15 quote's last regular trade.

    That is ``REFERENCE_COLUMN`` on the session's ``option_close`` row, read at ``minute``, which
    the caller takes from :func:`_reference_minute`.

    **This used to read the next session's ``close_price``, and marketlake #618 measured why it
    cannot.** On an ex-dividend date that field is the previous close less the dividend, the
    adjusted figure exchanges publish so the day's net change reads correctly. SPY's 2026-09-18
    rows carry 760.711166, which is 2026-09-17's 762.6 less the 1.88883 dividend going ex that
    day. So the reference moved by the dividend on exactly the day the check exists to watch: it
    held both bars before the lake's two ex-dates, and on a split it would have agreed with a
    retroactively adjusted bar and landed it. That field matched the vendor's close on 16 of 18
    daily partitions on the live lake and missed exactly those two.

    **The docstring this replaces ruled the session's own quotes out, and its reason was about
    the 16:00 row alone.** ``load_quotes`` with no snap returns the ``spot_close`` cycle, and that
    row is still moving: it differs from the vendor's close by up to 2.02 basis points on the
    live lake, and on QQQ 2026-09-14 it and the 16:15 row carry the same print timestamp,
    16:00:00.081, with prices of 709.26 and 709.18. The print was revised in place, and only
    the 16:15 row saw it. The 16:15 row equalled the vendor's close to the cent on all 16 daily
    partitions that carry it, both ex-date bars included.

    **The read is a minute read rather than the loader's close of record**, because
    ``load_quotes``' close of record is ``spot_close`` by design and every other reader of it
    would move if that changed. ``loader._at_close`` reads a close "by tag and never by clock",
    which is that door's rule for its own close. The minute here is the calendar's, through
    ``SessionBounds``, rather than a clock reading.

    The read goes through the loader, so the quarantine guard and the overflow projection are
    asked rather than skipped by a second path that would then keep skipping them forever.

    Rows at the minute that disagree about the column raise rather than taking the first,
    because taking the first lets the file's own row order decide what the bar is judged
    against, silently.

    **What becomes of each refusal is :func:`_gate_close`'s, and it does not treat them alike.**
    The four that say this session cannot be read become a counted skip. Everything else, a
    disagreement included, is filed as a held finding, because it says the lake's own files
    contradict their writers rather than that a bar has no reference.
    """
    table = load_quotes(ticker, session, snap=minute, lake_root=lake_root)
    if REFERENCE_COLUMN not in table.column_names:
        # A session sealed before the column existed has no figure to compare against, which
        # is an absence rather than an error. Reading the column anyway would raise
        # ``KeyError``, which the walk's catch does not name, so one old partition would end
        # the run.
        return None
    # A null is an absence rather than a competing answer, so it is dropped before the rows are
    # compared. A partition sealed before the column carried a value would otherwise read as a
    # disagreement with the one row that does carry it.
    #
    # A NaN is dropped for a different reason: it is not a figure, so it cannot be compared
    # against. It also never equals itself, so two rows carrying one would read as two
    # answers. Either way the comparison is left with no number and the caller holds the bar,
    # which is the same outcome a missing column gives, and the caller skips the ticker-day
    # under ``CLOSE_VALUE_ABSENT`` rather than spending a request on a comparison that has no
    # second number in it, unless the session's own 1-minute close stands in (marketlake #947).
    values = {
        value
        for value in table.column(REFERENCE_COLUMN).to_pylist()
        if value is not None and value == value
    }
    if len(values) > 1:
        raise CloseOfRecordDisagrees(ticker, session, values)
    return values.pop() if values else None


@dataclass(frozen=True)
class _GateClose:
    """The close a daily bar would be gated against, or the reason there is none.

    ``reason`` is ``None`` when ``close`` holds a number, and a class-shaped token otherwise.
    Only the token is kept, never the exception's own message: ``PartitionAbsent`` says the
    path it looked for, which is an absolute path on the capture machine, and this reason
    travels to the nightly report file and from there to the dashboard. ``report.redacted``
    draws the same line one module over and ``PieceOutcome.refusal_class`` draws it again.

    The token is enough for the reader it is written for. ``SnapAbsent`` and
    ``PartitionQuarantined`` are the two that want different things done about them, and a
    class name is what separates them.

    ``minute`` is set only by :func:`_minute_close`, and carries the rest of the 1-minute
    partition the fallback gate reads beside ``close``.
    """

    close: float | None = None
    reason: str | None = None
    minute: MinuteReference | None = None


def _gate_close(lake_root: Path, ticker: str, session: date, minute: str) -> _GateClose:
    """Whether a daily bar for ``session`` has a close of record to be gated against.

    This runs before the request rather than after it, which is the whole of marketlake #434.
    ``_captured_close`` reads the lake and never the vendor, so the answer to "would this bar
    pass its gate" is available for the price of one partition read, and a ticker-day whose
    answer is no costs a vendor request and a withheld file on every run until someone repairs
    the quotes. Six ticker-days on the live lake can never be repaired at all, because the
    2026-09-08 outage left their sessions holding a gap row at 16:15 and no data row, and the
    segments a recompaction would rebuild from hold the same. Their quotes cannot be repaired,
    but their bars can still land: the walk gates them against :func:`_minute_close` instead,
    which is marketlake #947.

    **It answers for one class of failure and deliberately not for the other**, which is the
    line marketlake #365 drew over these same exceptions. The four named below say the session
    cannot be read, which costs one ticker-day. Everything else out of this read says the lake's
    own files contradict their writers, which is something a person has to go and look at. Those
    are not caught here at all, so the caller holds and files them the way it always did. Only
    the request is saved, because a gate with an ambiguous close cannot pass either.

    **Three of the four are the ones ``actions._observation`` contains, and the fourth differs
    because the read does.** That walk reads the loader's close of record, whose absence is
    ``NoSpotClose``. This reads a minute, whose absence is ``SnapAbsent``, since marketlake #618
    moved the reference onto the 16:15 row. A minute read cannot raise ``NoSpotClose``, and
    ``SnapMalformed`` stays out because the minute is this module's own spelling rather than an
    argument a person typed, so a malformed one is this job's bug and not the session's state.

    ``CloseOfRecordDisagrees`` is the one that makes the distinction worth drawing. It is not an
    absent close. It says one sealed ticker-day carries two different values for one instant,
    and nothing else in this lake looks for that: no battery check covers it, and ``lake.bars``
    is the only module that reads the column for consistency. Folding it in here would have
    turned the lake's own corruption into a line in a count that never returns to zero.

    A ``None`` return is an absence rather than a contradiction, on both of its two paths, so it
    takes the skip. ``CLOSE_VALUE_ABSENT`` is its token, because there is no exception class to
    name. Naming the four rather than their ``LoadError`` base is what separates them from the
    bare ``LoadError`` ``_load_surface`` raises at three sites, and marketlake #365 puts those
    three on the filing side with ``lake.bars`` named as its own precedent.

    So the question asked here is whether a usable number came back, over the refusals that mean
    it could not be read. Whether that answer can still change is the caller's, because it is a
    question about the manifest rather than about the read.
    """
    try:
        close = _captured_close(lake_root, ticker, session, minute)
    except SnapAbsent as exc:
        # **An unreadable stamp is a contradiction, not an absence.** ``SnapAbsent`` also fires
        # when the minute's row carries a ``snap_ts`` the loader cannot read, and its own
        # docstring says a read "cannot claim the minute is absent while values it could not
        # read sit beside the answer". So that case is raised to the walk, which files it, the
        # way the tag read before marketlake #618 raised a bare ``LoadError`` for the same row.
        if exc.unreadable:
            raise
        # The class and nothing else, for the reason :class:`_GateClose` gives.
        return _GateClose(reason=type(exc).__name__)
    except (PartitionAbsent, PartitionQuarantined, PartialRead) as exc:
        return _GateClose(reason=type(exc).__name__)
    if close is None:
        return _GateClose(reason=CLOSE_VALUE_ABSENT)
    return _GateClose(close=close)


def _minute_close(lake_root: Path, ticker: str, session: date) -> _GateClose:
    """The session's 1-minute bars as the fallback gate reads them, or why they cannot be read.

    This is the reference a daily bar is gated against when its sealed quotes hold no usable
    close, which is marketlake #947. The six abandoned ticker-days on the live lake each lost the
    whole session to a dead token, so no other quote minute survives to read, while their
    1-minute bars landed once the token came back.

    The last row is the 15:59 candle on a regular session and 12:59 on an early close, because a
    landed ``1m`` partition passed :func:`check_bar_span`'s ends rule against a window that closes
    at the equity close, with ``MINUTE_EXTENDED_HOURS`` false. :func:`_bar_close` picks it, so the
    tie rule is ``load_bars``'s here too.

    The walk asks only about a partition the manifest records or this walk landed, so a refusal
    here is a partition that should be readable and is not. The three refusals that mean it cannot
    be read come back as a reason under ``MINUTE_REASON_PREFIX``: ``BarsAbsent`` for a file the
    trim moved to the bucket, ``PartitionQuarantined`` for one awaiting a sign-off, and
    ``PartialRead`` for a schema change. A partition whose last row carries no close, or a NaN,
    comes back the same way. Every other ``LoadError`` says a file contradicts its writer, and
    reaches the walk's filing catch, which files it under ``CHECK_BAR_MINUTE_CLOSE``.

    The read goes through ``load_bars``, so a quarantined partition is refused rather than read.

    **A damaged file is turned into a ``LoadError`` here.** pyarrow refuses a flipped byte with a
    bare ``OSError`` or a ``UnicodeDecodeError``, and the walk's filing catch names neither, so one
    damaged 1-minute file would stop the whole bars walk every night, the minute half with it.
    Nothing in the walk read a bars partition before marketlake #947, which is why this read is
    the first to need it. The message carries the class and never the exception's own text,
    which names an absolute path on the capture machine, for the reason :class:`_GateClose`
    gives.

    **The same read carries what :func:`check_minute_close_cross` compares beyond the close**,
    which is marketlake #1038: the last candle's low and high, and the session's own high and low
    over every candle. A figure that any one row leaves unreadable comes back as ``None``, and
    that comparison then fails rather than passing on the rows it could read.
    """
    try:
        table = load_bars(ticker, MINUTE_FREQ, session, session, lake_root=lake_root)
        rows = table.select(["bar_ts", "high", "low", "close"]).to_pylist()
    except (BarsAbsent, PartitionQuarantined, PartialRead) as exc:
        return _GateClose(reason=MINUTE_REASON_PREFIX + type(exc).__name__)
    except (OSError, UnicodeDecodeError, KeyError) as exc:
        # ``KeyError`` is a partition missing one of the four columns, which pyarrow's ``select``
        # raises. The writer always writes all four, so it is a file that contradicts its
        # writer, and it is filed rather than left to end the sweep.
        raise LoadError(
            f"{ticker} {session.isoformat()} 1m partition could not be read: {type(exc).__name__}"
        ) from exc
    close = _bar_close(rows)
    # A NaN close is no figure, the same as a missing one. Left in, it would fail the close test
    # and leave the range test to pass a bar against a candle with no readable close.
    if close is None or close != close:
        return _GateClose(reason=MINUTE_REASON_PREFIX + CLOSE_VALUE_ABSENT)
    minute = MinuteReference(
        close=close,
        last_low=_bar_field(rows, "low"),
        last_high=_bar_field(rows, "high"),
        session_low=_session_extreme(rows, "low", min),
        session_high=_session_extreme(rows, "high", max),
    )
    return _GateClose(close=close, minute=minute)


def fetch_session_bars(
    *,
    lake_root: Path | str,
    vendor: Vendor,
    clock: Clock,
    calendar: Calendar,
    roster: Roster,
    session: date | None = None,
) -> BarsReport:
    """Fetch, gate and land one session's bars for every ticker and frequency the roster names.

    Every dependency is injected and nothing here reads config, the way ``extract_dividends``
    and ``seed_spans`` are built. ``fetch_session_bars_from_config`` is the wiring.

    ``session`` defaults to the Eastern calendar date of ``clock.now()``, which is the session
    the evening run is fetching. A day the calendar says is not a session raises
    ``NotASession``: there is nothing to fetch, and an empty response from the vendor cannot
    tell a holiday apart from a session that yielded nothing.

    **The order of the steps is the whole design.** Each ticker-day is skipped if its partition
    is manifested, fetched outside the lock, built into rows, gated over those rows, and only
    then written. Every one of those has a reason the module docstring or the step's own
    helper carries.

    **The manifested skip is built, never parsed.** ``paths.parse_partition_rel`` returns
    ``None`` for every bars key by design, on both its length check and its membership check,
    and widening that set would let ``partition_path`` build a bars path with no ``freq=``
    level. ``bars_partition_path`` composes the key and membership in ``latest_entries``
    answers the question with no parser.

    Quarantine does not reach that skip, deliberately. A quarantined bars partition is still
    manifested, so the job passes over it and never re-fetches. Nothing writes a verdict until
    marketlake #406's battery does, and it judges chains and quotes rather than bars, so the
    condition has arisen zero times and widening it
    later is a one-line change rather than a second read path.

    **A held bar repeats, and the repeat is bounded differently per cause.** This function
    fetches the one session it was given, so a caller that hands it today's date every night
    never re-attempts yesterday's, and the bar it held is held forever. Marketlake #422 measured
    that and moved the evening run to :func:`backfill_bars`, whose walk does come back. A caller
    of this function owns re-attempting what it holds. A span refusal repeats without bound on
    purpose, which is marketlake #333's own rule: if the vendor is honouring ``period``, every
    request is short, and stalling is better than landing a wrong answer quietly.

    **The two causes with no close of record no longer repeat at all**, because marketlake #434
    stopped them reaching the vendor. A daily ticker-day whose own session has not sealed yet,
    which is every one asked for during that session, is reported under ``unsettled`` rather
    than fetched and held. One whose own session is sealed and offers no close, and no 1-minute
    close to stand in for it, is reported under ``abandoned``. Both cost no request and file no
    finding, and :class:`BarsReport` carries the argument in full. Once the session has sealed,
    its daily bar is fetched here on the same evening, since marketlake #962 removed the wait for
    the next session.

    **Two failures are not contained per ticker-day**, and the catch below is narrow rather
    than broad for exactly that reason. ``VendorAuthError`` is a dead refresh token and is not
    a ``VendorError`` subclass, so a broad catch would have to name it to swallow it: every
    remaining ticker-day fails it identically, and containing it would turn one auth death
    into a page of held findings under an exit code reading "some findings held". And
    ``require_utc_bound`` and ``require_bar_freq`` raise plain ``ValueError``, which is this
    job handing the seam a bad argument. Its own bug must not be absorbed into a nightly held
    finding.
    """
    root = Path(lake_root)
    master = _read_master(root)
    _require_supported(roster)
    recorded_at = clock.now()
    session = session or recorded_at.astimezone(MARKET_TZ).date()
    if not calendar.is_session(session):
        raise NotASession(session)
    walk = _walk(
        root=root,
        vendor=vendor,
        clock=clock,
        calendar=calendar,
        master=master,
        days=tuple(TickerDay(ticker, freq, session) for ticker, freq in _ticker_freqs(roster)),
        recorded_at=recorded_at,
    )
    return BarsReport(
        session=session,
        attempted=walk.attempted,
        landed=walk.landed,
        held=walk.held,
        skipped=walk.skipped,
        unsettled=walk.unsettled,
        abandoned=walk.abandoned,
    )


@dataclass(frozen=True)
class _WalkResult:
    """What one walk over a list of ticker-days did, before a report gives it a shape."""

    attempted: int
    skipped: int
    landed: tuple[LandedPartition, ...]
    held: tuple[HeldFinding, ...]
    unsettled: tuple[GateSkip, ...]
    abandoned: tuple[GateSkip, ...]
    deferred: tuple[TickerDay, ...] = ()


def _walk(
    *,
    root: Path,
    vendor: Vendor,
    clock: Clock,
    calendar: Calendar,
    master: SecurityMaster,
    days: Sequence[TickerDay],
    recorded_at: datetime,
    budget: int | None = None,
) -> _WalkResult:
    """Skip, fetch, gate and land every ticker-day in ``days``, in the order given.

    Both entry points reach the vendor through here, so the manifested skip, the gate's blast
    radius and the two failures that are not contained are decided once. The difference between
    a nightly run and a backfill is entirely in which ticker-days each hands over.

    **The session's own instants are computed once per session and only past the manifested
    skip.** A backfill walks many sessions, and each needs its bounds, which are a pure function
    of the day. A run whose every ticker-day is already manifested asks the calendar nothing at
    all. The bounds serve both the window and the minute the gate reads.

    **A daily ticker-day whose gate has no close of record never reaches the vendor**, which is
    marketlake #434, unless its sealed session's own 1-minute close stands in, which is marketlake
    #947. :func:`_gate_close` says whether one exists and the manifest says whether that can still
    change, and the two answers are recorded apart because they mean opposite things to a reader.
    See the skip below for both.

    **``budget`` bounds the requests one walk may spend, and ``None`` means unbounded.** It is
    marketlake #478, and the backfill is what sets it. Nothing paces this loop, so a walk over a
    rebuilt manifest asks for everything the spans cover back to back and crosses the vendor's
    ceiling inside its first minute. A bound at or under that ceiling makes the crossing
    arithmetically impossible however fast the run fires, which is why a cap subsumes a pacer here
    rather than sitting beside one.

    **The budget refuses requests. It does not truncate the walk.** A loop that stopped iterating
    at exhaustion would stop counting the manifested skips and the gate skips behind the stop
    point, so ``skipped``, ``unsettled`` and ``abandoned`` would all go partial. ``lake.sweep``
    renders its ``bars abandoned:`` census off ``abandoned``, and marketlake #434 built that line
    to surface the permanent gaps an operator has to find, so a truncating budget would move that
    count for a reason that is not a change in the lake. The loop therefore runs to the end of
    ``days`` and only the fetch is refused. It costs nothing extra: a skip spends no request, and
    the daily gate read is a local Parquet read this walk already pays, so a budgeted run is
    strictly cheaper than an unbudgeted one and never dearer.

    That places the check exactly. It sits immediately before ``attempted`` is incremented and
    after the daily gate block, because a check at the top of the loop would skip the gate read
    that decides ``unsettled`` against ``abandoned``. A gate read that raises still files its
    finding under an exhausted budget, because that is the lake's own files contradicting their
    writers rather than a vendor cost.

    ``fetch_session_bars`` reaches the vendor through here too and leaves this unbounded on
    purpose. Its scope is one session against the enabled roster, which is one ticker-day per
    enabled ticker and frequency, and the runs that have crossed the ceiling through it number
    zero.
    """
    paths = LakePaths(root)
    session_clock = SessionClock(clock, calendar)
    # Read once for the run, so every ticker-day is asked against one snapshot of what the
    # lake already holds, the way the close guard reads the manifest once per run.
    manifested = latest_entries(root)
    bounds_of: dict[date, SessionBounds] = {}

    def bounds(day: date) -> SessionBounds:
        if day not in bounds_of:
            bounds_of[day] = session_clock.bounds(day)
        return bounds_of[day]

    attempted = 0
    skipped = 0
    landed: list[LandedPartition] = []
    held: list[HeldFinding] = []
    unsettled: list[GateSkip] = []
    abandoned: list[GateSkip] = []
    deferred: list[TickerDay] = []

    def hold(finding: Withheld) -> None:
        # The sequence is the caller's, because ``report`` has only module functions and a
        # counter there would be module state no test could drive. One run files under one
        # injected clock and one pid, so without it two findings on one subject would race for
        # one name. This walk can produce that race, unlike the sibling's: a ticker-day files
        # at most one finding per frequency, and the resolution finding rides beside a gate
        # finding on the same subject. The counter runs across the whole walk rather than per
        # session, which a backfill needs: findings for two sessions land in two directories,
        # so a per-session counter would be correct too, and one counter is one fewer thing to
        # be right about.
        try:
            filed_at = write_withheld(root, finding, now=recorded_at, sequence=len(held))
        except OSError as exc:
            # Named on stderr and carried on the report, the way ``compact`` treats a
            # schema-drift file it could not write. The walk goes on, because one unwritable
            # file is not the other tickers' bars to lose.
            print(
                f"bars: {finding.symbol} {finding.event} "
                f"{finding.observed_on.isoformat()} {finding.check} could not be filed: "
                f"{type(exc).__name__}",
                file=sys.stderr,
            )
            held.append(
                HeldFinding(finding=finding, filed_at=None, filing_error=type(exc).__name__)
            )
            return
        held.append(HeldFinding(finding=finding, filed_at=filed_at))

    for day in days:
        ticker, freq, session = day.ticker, day.freq, day.session
        partition = paths.bars_partition_path(ticker, freq, session)
        key = partition.relative_to(root).as_posix()
        if key in manifested:
            skipped += 1
            continue
        window = bar_window(freq, bounds(session))
        reference: float | None = None
        minute_reference: MinuteReference | None = None
        close_check = CHECK_BAR_CLOSE
        if freq == DAILY_FREQ:
            # **No wait for the next session.** A daily bar is fetched at the first run after its
            # own session's quotes partition is in the manifest, which on a healthy lake is that
            # session's own 18:30 sweep. Marketlake #962 removed the wait for the calendar-next
            # session's seal that stood here. That wait gave the vendor's candle a full session to
            # take corrections nobody had measured, while the gate below already compares every
            # daily close with the session's own 16:15 quote and holds one outside the tolerance.
            #
            # **The close the gate compares against, read before the request rather than after it.**
            # It is the session's own 16:15 quote, which lives in this lake rather than at the
            # vendor, so a bar that cannot pass its gate
            # is knowable for the price of one partition read. Spending the request anyway
            # costs one vendor call and one withheld file on every run for ever, because a bar
            # that is held is never manifested and so is never skipped. Marketlake #434
            # measured eight of those a night on the live lake and six whose quotes can never
            # offer a close. Marketlake #947 lands those six against their 1-minute bars.
            #
            # **The two outcomes are recorded apart because they mean opposite things, and
            # the manifest is what separates them.** A quotes partition and its manifest entry
            # are written under one lock hold, so an entry is the lake's own evidence that it
            # sealed that session. Sealed and still offering no usable close is a ticker-day
            # nothing this walk can wait for, which is the one an operator has to find. Not
            # sealed is merely pending. The entry asked is the session's own, because that is the
            # partition the gate reads. Before marketlake #618 the gate read the following
            # session's partition and this check asked for that one, for the same reason. Keeping
            # that key after the gate moved would have called a session whose own compaction was
            # missed, while the next one's ran, a permanent loss.
            #
            # **The schedule is the wrong test and was the first one written here.** Comparing
            # the clock against ``SessionBounds.compaction`` asks when compaction was *due*,
            # not whether it ran. A compaction the machine slept through, or one that failed,
            # leaves a session past its own due time with nothing sealed, and the schedule
            # reading calls that permanent. It is not: the missed job runs late, on the Mac's
            # next wake or once a VM is back up, and the bar lands. The manifest cannot make
            # that mistake, because it records what happened rather than what was owed, and
            # it is already read once for this run a few lines above.
            #
            # A repair is still possible for some of them and the reason says which: a
            # quarantined session clears through ``python -m lake.signoff`` and the
            # verdict here is re-derived on the next run, while a session whose quotes hold gap
            # rows and no data row has nothing any tool can rebuild from. That second kind is
            # what the 1-minute fallback below is for. This walk keeps no state either way, so
            # nothing has to be cleared on the bars side.
            #
            # ``recorded_at`` is the run's own instant rather than a second clock read, so
            # every ticker-day is judged against one moment the way the manifest snapshot above
            # already is.
            session_key = paths.quotes_partition_path(ticker, session).relative_to(root).as_posix()
            minute_key = (
                paths.bars_partition_path(ticker, MINUTE_FREQ, session).relative_to(root).as_posix()
            )
            minute = _GateClose()
            try:
                gate_close = _gate_close(root, ticker, session, _reference_minute(bounds(session)))
                # **The fallback, for a sealed session whose quotes hold no usable close**, which
                # is marketlake #947. Those ticker-days were abandoned for good before it, so one
                # missed 16:15 quote left a permanent hole in every lookback that reached the
                # session. The session's own 1-minute bars are the reference instead, read inside
                # this ``try`` so a 1-minute partition that contradicts its writer files the way a
                # quotes partition does, under the fallback's own check. Only the permanent reasons
                # take it, because each of the others wants a person, and landing past a
                # quarantine would step over the verdict. The 1-minute partition has to be one the
                # manifest records or this walk landed, which is the seal the quotes side asks
                # for: a file with no entry is one a killed run left. :func:`_minute_close`
                # carries the read and :func:`check_minute_close_cross` the comparison, which
                # takes the auction's move away from the last trade into account (#1038).
                if (
                    gate_close.reason in PERMANENT_ABANDON_REASONS
                    and session_key in manifested
                    and (
                        minute_key in manifested
                        or any(entry.partition == minute_key for entry in landed)
                    )
                ):
                    close_check = CHECK_BAR_MINUTE_CLOSE
                    minute = _minute_close(root, ticker, session)
            except (
                LoadError,
                CloseOfRecordDisagrees,
                ExtraProjectionError,
                ManifestError,
                *UNFIT_ERRORS,
            ) as exc:
                # **What :func:`_gate_close` deliberately does not answer for.** It contains the
                # four refusals that mean this session cannot be read. What reaches here says
                # the lake's own files contradict their writers: one sealed ticker-day carrying
                # two values for its reference minute, or the three sites ``_load_surface``
                # raises a bare ``LoadError`` at. Marketlake #365 put those on the filing side
                # and named this module as its precedent, and nothing else in the lake looks for
                # them, so a counted line that never returns to zero would be the only record of a
                # corruption somebody has to repair.
                #
                # **Three families are named here that never had to be named before**, because
                # moving the read in front of the fetch is what makes them reachable. #365 puts
                # ``ExtraProjectionError`` and ``ArrowInvalid`` in exactly this shape, and
                # ``UNFIT_ERRORS`` is the journal's own name for the second. A quotes partition
                # whose overflow the projection cannot present used to be met only by a
                # ticker-day that had already fetched and passed its span check, so a run could
                # finish without ever opening it. Every non-manifested daily ticker-day opens it
                # now, and unnamed it would end the whole sweep before one bar was fetched,
                # taking the minute half with it, which is the half with a deadline on it.
                #
                # The request is still saved, which is all marketlake #434 asked for: a gate
                # whose close of record is ambiguous cannot pass either. So this holds without
                # fetching, and ``attempted`` stays the count of ticker-days that reached the
                # vendor. ``close_check`` names the read that raised, the 16:15 quote's or the
                # 1-minute fallback's, so the withheld record points at the file that is wrong.
                hold(
                    _finding(ticker, window, close_check, exception=f"{type(exc).__name__}: {exc}")
                )
                continue
            if minute.close is not None:
                reference = minute.close
                minute_reference = minute.minute
            elif gate_close.reason is not None:
                # No recorded 1-minute partition, one that cannot be read, or a reason that wants
                # a person. A fallback read that failed names itself, so the census can tell a
                # restore or a sign-off that would land the bar from a loss nothing can change.
                # The walk asks again every night at no request's cost, so a 1-minute partition
                # landed or restored later lets this bar land then.
                entry = GateSkip(ticker, freq, session, minute.reason or gate_close.reason)
                (abandoned if session_key in manifested else unsettled).append(entry)
                continue
            else:
                reference = gate_close.close
        if budget is not None and attempted >= budget:
            # The budget is spent. This ticker-day is not fetched and the loop goes on, so every
            # later skip is still counted and the remainder is a count rather than an inference.
            # ``deferred`` is what the next run picks up, at no cost beyond the plan it already
            # builds: a ticker-day not reached is simply one the manifest still does not hold.
            deferred.append(day)
            continue
        attempted += 1
        try:
            _land(
                root=root,
                vendor=vendor,
                clock=clock,
                master=master,
                ticker=ticker,
                window=window,
                reference=reference,
                minute_reference=minute_reference,
                close_check=close_check,
                partition=partition,
                key=key,
                hold=hold,
                landed=landed,
            )
        except (VendorError, *UNFIT_ERRORS) as exc:
            # ``UNFIT_ERRORS`` is the journal module's own name for the ways a column build
            # refuses one value, which is what a vendor retyping a candle field raises out of
            # ``bars_data_batch``. The tuple is named rather than restated, because a second
            # copy of that list already went a family short once. Without it one retyped
            # ``volume`` ends the run and every ticker after it loses its bars, which is the
            # opposite of what this module's docstring promises.
            #
            # ``StampNotAnInstant`` stays out, and its own docstring carries why: a stamp it
            # refuses means the row builder's one-offset guarantee has broken for the run
            # rather than for this ticker-day, so containing it here would file the same
            # finding for every ticker and still write the run as though it had worked.
            #
            # **The lake-read family moved out of here, because the lake read did.** This tuple
            # named ``LoadError`` and ``CloseOfRecordDisagrees`` while ``_land`` read the close
            # of record itself. The gate precondition above reads it now, and nothing inside
            # ``_land`` opens a partition of this lake's, so neither could fire here any more.
            # :func:`_gate_close` catches both at the read, where the blast radius still is.
            # ``SnapMalformed`` went with them for the same reason: it names a partition this
            # lake wrote rather than an argument this job passed, so it belongs beside the read
            # and not beside the fetch.
            #
            # The blast radius is one ticker-day. A vendor that refused this request is a
            # condition the next run can meet differently, and it is not the other tickers'
            # bars to lose. The token follows the cause rather than being one name for every
            # contained failure: a vendor that refused the request never reached the gate,
            # which is what ``CHECK_BAR_RESPONSE`` is for, while a column build that refused a
            # retyped candle produced no bar for the close check to compare.
            token = CHECK_BAR_RESPONSE if isinstance(exc, VendorError) else CHECK_BAR_CLOSE
            hold(_finding(ticker, window, token, exception=f"{type(exc).__name__}: {exc}"))

    return _WalkResult(
        attempted=attempted,
        skipped=skipped,
        landed=tuple(landed),
        held=tuple(held),
        unsettled=tuple(unsettled),
        abandoned=tuple(abandoned),
        deferred=tuple(deferred),
    )


def _land(
    *,
    root: Path,
    vendor: Vendor,
    clock: Clock,
    master: SecurityMaster,
    ticker: str,
    window: BarWindow,
    reference: float | None,
    close_check: str,
    minute_reference: MinuteReference | None = None,
    partition: Path,
    key: str,
    hold,
    landed: list[LandedPartition],
) -> None:
    """One ticker-day-frequency, from the fetch to the partition, or to a held finding.

    Split out of the walk so the walk reads as the order of its steps rather than as one long
    body, and so the containment above wraps one call rather than a block.

    ``reference`` is the close of record the daily gate compares against, read by the walk before
    it spent the request rather than read again here. One read cannot contradict itself, which
    two would be free to do. It is ``None`` on every ``1m`` ticker-day, which runs no close
    cross-check. ``close_check`` names what ``reference`` is, the 16:15 quote's
    ``CHECK_BAR_CLOSE`` or the 1-minute fallback's ``CHECK_BAR_MINUTE_CLOSE``, so a held bar
    files under the reference it failed against and a landed one records which judged it.
    ``minute_reference`` is the rest of what the fallback read, set exactly when ``reference`` is
    the last 1-minute close, and it sends the comparison to :func:`check_minute_close_cross`.
    """
    fetch_ts = clock.now()
    response = _fetch(vendor, ticker, window)
    fetch_end_ts = clock.now()

    # A non-2xx arrives as an ordinary response, because the seam returns the vendor's status
    # verbatim and raises on nothing. Capture's answer is a gap row carrying ``http_<status>``,
    # and bars have no gap rows, so there is no row for one to land in. It is refused instead,
    # before anything reads a body that is not a payload.
    if not 200 <= response.status < 300:
        hold(
            _finding(
                ticker,
                window,
                CHECK_BAR_RESPONSE,
                exception=f"VendorStatus: http_{response.status}",
            )
        )
        return

    # The empty-window rule, picked on purpose out of the two wrong answers a session yielding
    # no bars has. Landing a zero-row partition is the worse one: it satisfies the manifested
    # skip forever, so the session's bars are never fetched again and nothing says the file is
    # empty because the vendor sent nothing. Landing nothing leaves the ticker-day to the next
    # run, which is the recoverable direction, and the finding is what keeps it from being
    # silent. This walk only ever fetches sessions, so an empty response here is a session that
    # traded and came back with nothing, never a holiday: ``Calendar.is_session`` told those
    # apart before the request went out, which is what the payload cannot do.
    #
    # It is decided here rather than falling through to the span check, because that check is
    # defined over a non-empty candle list. An empty window covers zero of its span, so a span
    # check reaching it would refuse every empty response as a coverage failure and this rule
    # would be dead code. The token is the same one a non-2xx files under, because both are one
    # condition: the fetch produced no candle to gate.
    candles = response.body.get("candles")
    if not candles:
        hold(_finding(ticker, window, CHECK_BAR_RESPONSE, computed=0.0, against=None))
        return

    # Resolved per ticker-day, never once per ticker, for the reason ``actions._by_ticker``
    # gives: a symbol handed between two instruments carries each day's own ``instrument_id``.
    # The resolution date is the observation date, which for a bar is its session. A failure
    # files and the row still lands with a null id, because the column is nullable and that is
    # the schema answering what becomes of the bar.
    instrument_id: int | None = None
    try:
        instrument_id = resolve_instrument(master, ticker, window.session)
    except (UnresolvedSymbol, AmbiguousSymbol) as exc:
        # Both ways the resolution can fail file a finding and the row still lands.
        # ``UnresolvedSymbol`` says the master and the capture spans disagree about a ticker,
        # ``AmbiguousSymbol`` says the master is corrupt, and the plural field files the
        # several instruments a corrupt master returned for one symbol. The bar is not held
        # for either, because ``instrument_id`` is nullable and the schema already answers what
        # becomes of a row whose ticker the master cannot place. The exception is rendered as
        # its class and then its message, because ``write_withheld`` composes
        # ``<symbol>: <exception>`` and keeps the first two fields, so a bare message would
        # file its own first field, which for an ``OSError`` is a path on the capture machine.
        hold(
            _finding(
                ticker,
                window,
                CHECK_INSTRUMENT_RESOLUTION,
                instrument_ids=exc.instrument_ids if isinstance(exc, AmbiguousSymbol) else (),
                exception=f"{type(exc).__name__}: {exc}",
            )
        )

    built = bars_rows(
        response.body,
        ticker=ticker,
        freq=window.freq,
        instrument_id=instrument_id,
        fetch_ts=fetch_ts,
        fetch_end_ts=fetch_end_ts,
        window_start=window.start,
        window_end=window.end,
        # The window's own flag, never a second literal. The row's job is to say what the
        # request asked for, and reading it from anywhere else lets the two drift.
        extended_hours=window.extended_hours,
    )
    selected = select_session_rows(built, window)

    # The span check runs first of the two. The close cross-check compares the candle whose
    # stamp maps to the session, so on a response that dropped that session it has no candle to
    # compare, and running it first would file a close-cross-check finding for a comparison
    # that never had a bar while the real cause, a response short of what was asked for, went
    # unnamed.
    span = check_bar_span(built, selected, window)
    if not span.covers:
        hold(
            _finding(
                ticker,
                window,
                CHECK_BAR_SPAN,
                computed=span.covered,
                against=span.requested,
            )
        )
        return

    by_range = False
    if window.freq == DAILY_FREQ:
        if minute_reference is None:
            cross = check_close_cross(_bar_close(selected), reference)
        else:
            cross = check_minute_close_cross(
                _bar_close(selected),
                _bar_field(selected, "high"),
                _bar_field(selected, "low"),
                minute_reference,
            )
        if not cross.agrees:
            hold(
                _finding(
                    ticker,
                    window,
                    close_check,
                    computed=cross.computed,
                    against=cross.against,
                    instrument_id=instrument_id,
                )
            )
            return
        by_range = cross.by_range

    # The write and its manifest entry, inside one lock hold. The fetch above is outside it on
    # purpose: ``lake_lock`` is a blocking exclusive ``flock`` on the manifest, and a vendor
    # round trip inside it would put a network call in front of capture's per-minute append.
    # The 18:30 run sits after the last capture slot, so that contention is unreachable there,
    # but a mid-session hand run of this command is exactly what
    # ships here. The entry is inside because ``manifest.py`` rests the backup watermark on
    # every lake write appending its entry under this lock, and an eighth writer outside it
    # would make that false and set the weekly scrub crying loss over a file the sync had not
    # reached.
    with lake_lock(root):
        rows = _write_partition(selected, partition)
        record_partition(
            root,
            key,
            source=SWEEP_SOURCE,
            rows=rows,
            fetched_at=fetch_ts.isoformat(),
        )
    landed.append(
        LandedPartition(
            ticker=ticker,
            freq=window.freq,
            session=window.session,
            partition=key,
            rows=rows,
            gated_by=close_check if window.freq == DAILY_FREQ else None,
            by_range=by_range,
        )
    )


def _bar_close(rows: Sequence[dict]) -> float | None:
    """The close of the session's own bar, or ``None`` when the rows carry none.

    ``selected`` holds the rows for the session being gated, which on ``1d`` is the one candle
    whose stamp maps to it. The last by stamp is the session's close on either frequency, so
    the same reading answers a 1-min partition, which :func:`_minute_close` asks of it.

    **The last by stamp is the last instant, not the last string.** This sorted the raw text
    until marketlake #386, and the two orders come apart whenever two stamps spell one instant
    differently. That input is not reachable through the row builder, which mints every
    ``bar_ts`` from an epoch through ``journal.epoch_ms_to_utc`` at one offset, so the text sort
    answered correctly for as long as that held. It held two modules away and nothing here said
    so, which is the whole of what was wrong with it. ``load_bars`` orders its own answer by
    instant, and ``lake.settle`` takes the last row of it, so the two readings of one session's
    close now agree by construction rather than by coincidence.

    **The tie is stated rather than inherited, and it is ``load_bars``'s.** Two candles can name
    one instant while spelling it differently, and the two readings used to split on that:
    ``max`` returns the first maximal row, where ``load_bars`` sorts stably and ``lake.settle``
    takes the last. Measured on that pair, the gate read 700.0 and the view read 757.39. Sorting
    and taking the last row is ``load_bars``'s own rule, so this takes it rather than minting a
    second one, and the agreement above covers a tie rather than stopping short of it.

    No such pair exists to measure against, because the lake holds no bars at all yet. That is
    the reason to state the rule now rather than after one arrives.

    **Parsing here cannot raise in the sweep, and the order is why.** ``_as_instant`` raises on a
    stamp ``str`` would have swallowed. Every row reaching this has already been parsed twice,
    by ``select_session_rows`` and then by ``check_bar_span``, so a stamp that would raise has
    ended the ticker-day before this runs. A change that reorders those two checks puts the raise
    back on this path, where the ``except`` below does not cover it: that clause is about a close
    the vendor retyped, not about a stamp. :func:`_minute_close`'s rows come from ``load_bars``
    instead, whose ``_sorted_by_instant`` parses every stamp by the same rule and raises a
    ``LoadError`` first, which the walk files.
    """
    return _bar_field(rows, "close")


def _bar_field(rows: Sequence[dict], field: str) -> float | None:
    """One price of the session's last bar by stamp, read the way :func:`_bar_close` reads it.

    The close, the high and the low of one bar come from one row, picked by one rule, so the
    fallback gate of marketlake #1038 never compares the close of one candle against the range
    of another.
    """
    if not rows:
        return None
    return _price(sorted(rows, key=_instant)[-1].get(field))


def _price(value) -> float | None:
    """A price a comparison can use, or ``None`` when the value is not one."""
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        # A vendor that retypes the close sends something no comparison can use, and reading it
        # is not this job handing the seam a bad argument. So it reads as no figure and the
        # check holds the bar for a missing input, rather than ending the run on a traceback
        # and costing every ticker after it. A bool is excluded by name, because ``float(True)``
        # is ``1.0`` and would compare as a plausible price.
        return None


def _session_extreme(rows: Sequence[dict], field: str, pick) -> float | None:
    """The session's high or low over every row, or ``None`` when any row leaves it unreadable.

    ``pick`` is ``max`` for the high and ``min`` for the low. One unreadable row makes the whole
    answer ``None``, because an extreme taken over the rows that happened to read could miss the
    very candle that set it, and the comparison it feeds would then pass on a figure the
    partition does not hold. A NaN counts as unreadable, since ``min`` and ``max`` give no
    reliable answer over one.
    """
    values = [_price(row.get(field)) for row in rows]
    if not values or any(value is None or value != value for value in values):
        return None
    return pick(values)


# -- the backfill: every session the capture spans cover ----------------------


def read_capture_spans(lake_root: Path) -> CaptureSpans:
    """The capture spans, or the reason a walk over them stops. Mirrors :func:`_read_master`.

    Public because it has two callers. ``lake.sweep`` reads the spans to hand
    :func:`backfill_bars` the range the nightly run walks, and it needs the same
    absent-against-torn distinction this draws rather than a second reading of the same file.
    Marketlake #422.

    An absent file and a torn one are told apart, because the fixes differ: one wants
    ``python -m lake.seed_spans`` and the other wants a restore. ``CaptureSpans.read`` already
    separates them, raising ``FileNotFoundError`` for the first and ``SpansUnreadable`` for the
    second, and this only gives the first a name of its own.

    It catches that one class rather than the whole ``OSError`` family, which is narrower than the
    four other readers of this file. They answer a scope question and widen on anything they
    cannot read, so an unreadable file costing them their answer is the same as an absent one. This
    is a command, and the difference reaches a person: a permission or I/O failure on a file that
    is there would be reported as "no capture spans" and would send them to the seeder, which
    reads the same file and fails the same way. ``_read_master`` draws the line in the same place
    one reference file over.
    """
    path = spans_path(lake_root)
    try:
        return CaptureSpans.read(path)
    except FileNotFoundError as exc:
        raise SpansAbsent(path) from exc


def span_covers(span: CaptureSpan, bounds: SessionBounds) -> bool:
    """Whether ``span`` covers the session whose bounds are ``bounds``.

    The session's window is ``[open, equity_close]`` and the span is half-open ``[start, end)``,
    and they must intersect. :func:`_span_sessions` gives the reasons for that reading and calls
    this, and so does ``lake.bar_import``'s bound (marketlake #950), so the walk and the import
    never disagree about which session capture covers.
    """
    return bounds.equity_close > span.start and (span.end is None or bounds.open < span.end)


def _span_sessions(
    span: CaptureSpan, session_clock: SessionClock, calendar: Calendar, now: datetime
) -> Iterator[date]:
    """Every session in range for one span, in date order.

    A day is in range when three things hold at once, and the three are the floor, the scope and
    the ceiling in one predicate rather than three rules to keep in step.

    1. **The calendar says it is a session.** A span is continuous time, so which days inside it
       traded is ``Calendar.is_session``'s answer and never a weekday arithmetic of this
       module's.
    2. **The session's own window intersects the span.** The window is ``[open, equity_close]``,
       which is the window a ``1m`` fetch asks for, and the span is half-open ``[start, end)``.
       So a span opening at 13:07 Eastern puts that whole session in range and the session
       before it out of range.

       That is the floor decision, and the alternative was the first *whole* session after the
       span start. It loses a session the outage covered, and the live lake's span opens
       mid-session on 2026-09-08, which is one of the four sessions the recovery exists for. The
       window is not clipped to the span, because a ``1m`` partition trimmed to 13:07 would land
       short under a manifested entry that the skip never re-fetches, and nothing would mark it
       short. A bar is the vendor's record of the session rather than the lake's record of its
       own coverage, and no column on a bars row claims capture was running.
    3. **The equity close has arrived.** That is the ceiling, and it makes a partial session
       unreachable rather than asking an operator not to run mid-session. ``equity_close`` is
       where the ``1m`` window ends, so a session at or past it is complete, and an early close
       moves the bound without anything here naming a wall-clock time. The comparison is inclusive
       for that reason: a run at exactly the close is asking for a window that has just finished,
       not one still open. A run before the close leaves
       that session to the next run.

    The same predicate answers both ends, so a closed span's final session is decided by the
    rule that decided an open span's first one.

    **A span covering no instant at all covers no session either.** ``close_span`` permits an end
    equal to the start, refusing only an end before it, so a retire landing in the same microsecond
    as the onboard leaves a half-open ``[t, t)`` that holds nothing. ``CaptureSpans.in_scope``
    answers ``False`` for that instant and for either side of it, and the intersection test above
    would answer ``True`` for the whole session, which is the lake's own scope reading and this
    walk disagreeing. The walk is the one that would then spend a request and land a permanent,
    manifested partition for a session capture never covered, which is exactly what taking the
    range from the spans rather than from a typed date is supposed to make impossible. It is
    refused here rather than later because the manifested skip never re-fetches what has landed,
    so a guard added afterwards would leave the partition on disk.

    **The import's bound is this rule without its ceiling.** ``lake.bar_import`` refuses any
    session on or after the first one :func:`span_covers` accepts, whether or not its close has
    passed, so an import and this walk never name the same session (marketlake #950).
    """
    if span.end is not None and span.end <= span.start:
        return
    market_today = now.astimezone(MARKET_TZ).date()
    first = span.start.astimezone(MARKET_TZ).date()
    last = market_today
    if span.end is not None:
        last = min(span.end.astimezone(MARKET_TZ).date(), market_today)
    day = first
    while day <= last:
        if calendar.is_session(day):
            bounds = session_clock.bounds(day)
            if span_covers(span, bounds) and bounds.equity_close <= now:
                yield day
        day += timedelta(days=1)


@dataclass(frozen=True)
class BackfillPlan:
    """Every ticker-day a backfill run would fetch, and what it could not name.

    ``days`` is sorted by session **descending**, then ticker and frequency ascending, so the
    newest session in range is walked first and two runs over one lake produce the same order.

    **The direction is the budget's, and marketlake #478 is why it is not chronological.** A run is
    bounded at ``guards.bars_request_budget`` requests and the walk takes this list in order, so
    whatever sits at the front is what a bounded run spends itself on. Ascending puts the oldest
    session there, and the oldest ``1m`` ticker-days are exactly the ones past Schwab's roughly
    30-day lookback: they can never land, a held ticker-day is never manifested, and so they are
    asked for again on every later run.

    **The harm arrives at a depth rather than immediately, and the depth is measured.** Simulated
    on the roster of the time, SPY and QQQ at ``1m`` and ``1d``, at a budget of 100, with a rebuilt
    manifest and the permanently-unlandable set growing a session a trading day. Each depth below
    scales with the ticker-days a session holds, so the four-ticker roster of marketlake #927
    reaches each one at about half the range (an estimate, not re-simulated):

    - to about 25 sessions of range the two orders are indistinguishable, because the budget never
      binds;
    - from about 40 to 55, chronological still lands everything and merely reaches today's bars on
      run two to five instead of run one;
    - from about 71 the unlandable prefix fills the budget on its own, and chronological reaches
      today's bars on no run at all, landing 100 of the 560 landable ticker-days at 259 sessions
      where newest-first lands 184 and reaches today's on run one.

    So the order is not what makes the budget work today. The live lake holds eight sessions and
    both orders behave identically on it. It is what stops the budget turning into a permanent
    outage on the freshest sessions once the range grows, and doing it now rather than later is
    what keeps it from being a second behaviour change layered on a shipped one.

    Descending also puts the deadline first, which is the asymmetry this module already records:
    Schwab serves a roughly 30-day one-minute lookback and daily bars indefinitely, so a recent
    session is the one that stops being fetchable.

    The tie-break inside a session is the ticker, then the ``1m`` half before every other
    frequency, so ``QQQ`` at ``1m`` is served before ``QQQ`` at ``1d`` and both before ``SPY``.
    Frequency order mattered to nothing until marketlake #947. The daily bar of a session whose
    quotes hold no usable close is gated against that session's own 1-minute bars, so the
    minute half comes first and a partition it lands is there for the daily half of the same
    walk to read. Under plain ``(ticker, freq)`` order, ``"1d"`` sorts before ``"1m"`` and that bar
    would land a night late. Serving the convergent daily half first at the budget boundary was
    considered and rejected for the reason it was before: it buys at most one session's worth of
    requests, and marketlake #485 removes the reason to want it.

    ``sessions`` keeps its own ascending sort, so ``floor`` and ``ceiling`` still read the true
    ends of the range. Reversing the sorted ``days`` list wholesale would flip ticker and frequency
    with it and lose both properties above, which is why the key inverts one field rather than the
    list being reversed.

    It is built as a set first, for the
    reason :func:`_ticker_freqs` gives about a roster naming one frequency twice: one partition
    fetched twice spends two vendor requests and appends two manifest entries for one path. A
    span walk reaches that hazard two further ways. An instrument retired mid-session and brought
    back the same afternoon has two spans that both cover that session, which ``open_span``
    permits because it refuses only a second *open* span. And two instruments whose mappings name
    one ticker on one day reach it from the other side.

    ``sessions`` is every session the range covered, including one whose tickers all landed in
    ``unwalked``, because that is what the range means.

    ``unwalked`` is one line per ticker-day the scope could not name, and the run reports them
    rather than raising. A span whose instrument the master cannot place on a day has no symbol
    to ask the vendor for, and a ticker with no roster entry has nothing saying which frequencies
    it took. Neither is the other tickers' bars to lose, which rules out raising, and a ticker
    dropping out of a backfill unremarked is the quiet direction, which rules out silence.
    """

    days: tuple[TickerDay, ...]
    sessions: tuple[date, ...]
    unwalked: tuple[str, ...]

    @property
    def floor(self) -> date | None:
        """The first session in range, or ``None`` when the range is empty."""
        return self.sessions[0] if self.sessions else None

    @property
    def ceiling(self) -> date | None:
        """The last session in range, or ``None`` when the range is empty."""
        return self.sessions[-1] if self.sessions else None


def plan_backfill(
    *,
    spans: CaptureSpans,
    master: SecurityMaster,
    roster: Roster,
    clock: Clock,
    calendar: Calendar,
) -> BackfillPlan:
    """Which ticker-days a backfill run covers, decided before any request goes out.

    It is a pure function of the four references and the clock, which is what lets the range
    rules be tested without a lake, a vendor or a partition on disk.

    **The ticker comes from the master, per session, and the direction matters.**
    ``resolve_instrument`` goes ticker to id, which is what ``_land`` does once a ticker-day
    exists. A span carries an ``instrument_id`` and no ticker, so this goes the other way,
    through ``SecurityMaster.symbol_at``. Asking per session rather than once per span is what
    makes a re-symboling inside a span resolve each session to the ticker current on it. A
    ``None`` is the master's own floor arriving from the other side, since a session inside a
    span but before the mapping's ``valid_from`` has no symbol to fetch under.

    **The frequencies come from ``Roster.get``, past ``Roster.enabled``.** ``retire`` flips
    ``enabled`` and preserves ``bars``, so a retired ticker's frequencies survive exactly for
    this walk. An entry with an empty ``bars`` tuple contributes nothing and is not an error.
    """
    session_clock = SessionClock(clock, calendar)
    now = clock.now()
    planned: set[TickerDay] = set()
    sessions: set[date] = set()
    unwalked: dict[str, None] = {}
    for span in spans:
        for day in _span_sessions(span, session_clock, calendar, now):
            sessions.add(day)
            ticker = master.symbol_at(span.instrument_id, day)
            if ticker is None:
                unwalked[
                    f"instrument {span.instrument_id} on {day.isoformat()}: "
                    "the master names no ticker for it on that day"
                ] = None
                continue
            try:
                entry = roster.get(ticker)
            except TickersError as exc:
                unwalked[f"{ticker} on {day.isoformat()}: {exc}"] = None
                continue
            for freq in entry.bars:
                planned.add(TickerDay(ticker=ticker, freq=freq, session=day))
    return BackfillPlan(
        # Session descending, ticker and frequency ascending. ``date`` has no unary minus, so the
        # inversion is a second sort pass over the session alone rather than a negated key, and
        # Python's sort is stable so the first pass's tie-break survives it. The class docstring
        # carries why the direction matters and why the list is not simply reversed.
        days=tuple(
            sorted(
                sorted(planned, key=lambda day: (day.ticker, day.freq != MINUTE_FREQ, day.freq)),
                key=lambda day: day.session,
                reverse=True,
            )
        ),
        sessions=tuple(sorted(sessions)),
        unwalked=tuple(unwalked),
    )


def _require_supported_plan(plan: BackfillPlan) -> None:
    """Refuse a frequency this lake has no vendor call for, over the plan's own ticker-days.

    :func:`_require_supported` cannot answer for this walk, and its docstring says why in its own
    terms: it checks ``roster.enabled`` because "a stale ``bars:`` line on a retired ticker, which
    nothing here would ever fetch, would halt the nightly run at exit 2 every night until someone
    edited a file for a ticker that is not being captured." This walk fetches retired tickers on
    purpose, so that sentence stops holding and reusing the function would let the frequency
    through.

    What it would cost is not a held finding. ``bar_window`` calls ``require_bar_freq``, which
    raises a bare ``ValueError``, and that is raised outside the walk's catch by design, because a
    ``ValueError`` there is this job handing the seam a bad argument. So the run would end on a
    traceback with no report at all.

    Checking the plan rather than the roster also keeps :class:`UnsupportedBarFreq`'s own bargain:
    the check is exactly as wide as what this run would fetch, and it runs before any request has
    gone out or any partition has been written.
    """
    for day in plan.days:
        if day.freq not in BAR_FREQS:
            raise UnsupportedBarFreq(day.ticker, day.freq)


@dataclass(frozen=True)
class BackfillReport:
    """What one backfill run did, for the sign-off block.

    It carries the range as well as the counts, because a run that landed nothing has five
    different causes an operator has to tell apart. ``sessions`` with ``skipped``, ``held``,
    ``deferred`` and the two gate-skip lists says which.

    1. The range was empty.
    2. Every ticker-day in it was already manifested.
    3. Every ticker-day in it was held.
    4. Its daily half could not be judged yet or had no close of record to be gated against.
    5. Its request budget was spent before anything landed, which is marketlake #478's.

    ``unsettled`` names a daily ticker-day whose gate cannot be judged *yet*, because its own
    session's quotes are not sealed: the compaction did not run, or it refused that ticker-day as
    schema drift or damaged segments. On a healthy lake
    at the 18:30 sweep it is empty, because since marketlake #962 a daily bar waits for no later
    session. The first run after the quotes seal lands it. The reason is the class name the
    gate's read raised, ``PartitionAbsent`` for a session with no quotes partition.

    ``deferred`` names a ticker-day the run's request budget stopped it from fetching, which is
    marketlake #478. It is the one entry here that says nothing is wrong: the run did exactly what
    it was told, and the next run picks the ticker-day up because the manifest still does not hold
    it. It is rendered in full for the by-hand reader and counted to one line by the nightly, and
    it changes no exit code, which stays keyed on findings nothing could write down.

    ``abandoned`` names one whose own session is sealed and holds no usable close, and for a
    reason in ``PERMANENT_ABANDON_REASONS`` no 1-minute partition to be gated against instead.
    Marketlake #434 measured six of those on the live lake, left by the 2026-09-08 outage, and
    they are the ones an operator has to be able to find. Marketlake #947 lands them once their
    1-minute partitions are on disk. Each entry carries the reason as a class-shaped token,
    because that is what separates a quarantine somebody can sign off from a gap nothing can
    rebuild.
    """

    floor: date | None
    ceiling: date | None
    sessions: int
    attempted: int
    landed: tuple[LandedPartition, ...]
    held: tuple[HeldFinding, ...]
    skipped: int
    unwalked: tuple[str, ...]
    unsettled: tuple[GateSkip, ...] = ()
    abandoned: tuple[GateSkip, ...] = ()
    deferred: tuple[TickerDay, ...] = ()

    @property
    def unfiled(self) -> tuple[HeldFinding, ...]:
        """Every held finding whose record could not be written down."""
        return _unfiled(self.held)

    def render(self) -> str:
        """A human-readable sign-off block."""
        span = (
            "no sessions in range"
            if self.floor is None
            else f"{self.floor.isoformat()}..{self.ceiling.isoformat()}, {self.sessions} session(s)"
        )
        lines = [
            f"Bar backfill over {span}, {self.attempted} ticker-day(s) attempted",
            f"  landed:  {len(self.landed)}",
        ]
        lines.extend(f"    - {entry}" for entry in self.landed)
        lines.extend(_render_held(self.held))
        lines.append(f"  skipped: {self.skipped}")
        lines.extend(_render_gate_skips(self.unsettled, self.abandoned))
        # Rendered in full, for the reason ``_render_gate_skips`` gives about its own two lists:
        # this is the command's own stdout, read by somebody who ran it and is waiting for the
        # answer. The nightly digest counts instead, because its line repeats every evening.
        lines.append(f"  deferred: {len(self.deferred)}")
        lines.extend(f"    - {entry}" for entry in self.deferred)
        lines.append(f"  unwalked: {len(self.unwalked)}")
        for line in self.unwalked:
            lines.append(f"    - {line}")
        return "\n".join(lines)


def backfill_bars(
    *,
    lake_root: Path | str,
    vendor: Vendor,
    clock: Clock,
    calendar: Calendar,
    roster: Roster,
    spans: CaptureSpans,
    guards: GuardConstants | None = None,
) -> BackfillReport:
    """Fetch, gate and land every ticker-day the capture spans cover and the clock allows.

    This is marketlake #319. Every dependency is injected, the way :func:`fetch_session_bars` is
    built, and :func:`backfill_bars_from_config` is the wiring.

    **One request per ticker-day, per frequency.** Schwab's call takes a window, so one request
    could ask for a whole span. That shape is refused, and the gate rather than the request count
    refuses it: ``bar_window``, ``check_bar_span``, ``select_session_rows`` and the close
    cross-check are each defined over one session, and rewriting all four is not what this adds.
    It also sidesteps marketlake #333 entirely, where ``schwab-py`` sends
    ``period=1, periodType=day`` alongside explicit bounds against its own documented rule: a
    request for one session is what that pair would return anyway. And it makes the manifested
    skip avoid the vendor call as well as the write, so a second run over the same lake costs
    zero requests.

    The cost was measured rather than assumed. Against the real calendar the live lake's floor to
    2026-09-16 holds seven sessions and its floor to the 1-min lookback deadline holds twenty-two,
    so a first run over that range would ask for 28 ticker-days and a run at the deadline 88. The
    gate precondition took eight off the first of those on the live lake under marketlake #434.
    Six are daily ticker-days with no close of record to be compared against. The other two were
    the newest session's, waiting for the next session to seal, and that pair no longer arises
    since marketlake #962 removed the wait.

    **Those figures describe an intact manifest, and that is no longer what bounds the run.**
    Comparing a plan of 88 against the design's 120-a-minute ceiling was the safety argument here,
    and it holds only while the manifested skip is doing the work. A lake whose manifest was
    rebuilt or restored skips nothing and asks for everything the spans cover, back to back, and
    nothing paces the loop. ``guards.bars_request_budget`` is what answers that now, which is
    marketlake #478. One run spends at most its budget and the nightly job fires once a day, so a
    budget under the ceiling cannot cross it however fast the run fires. ``guards`` is the
    constant's own home and carries the five measurements that picked it; ``None`` here resolves to
    the pinned default. What a run does not reach was never fetched and so was never manifested, so
    the next evening's plan still holds it.

    **What the gate cannot judge is skipped rather than fetched, which is marketlake #434.** The
    sessions this recovers are exactly the ones whose quotes hold gap rows and no data row, so
    ``load_quotes`` raises ``SnapAbsent`` at the 16:15 minute each daily bar is gated against and
    no later run can change that verdict. Those used to be fetched, held under ``CHECK_BAR_CLOSE``
    and filed, on every run for ever. The walk now reads that close first and skips them,
    reporting them under ``abandoned``: six ticker-days on the live lake. Under marketlake #434 the
    newest session's two also sat under ``unsettled`` every night on a lake with no outage in it,
    and since marketlake #962 they land on their own session's evening instead.

    **Since marketlake #947 those six land, against their own 1-minute bars.** Each lost the whole
    session to a dead token, and each has a 1-minute partition, landed once the token came back.
    So a ticker-day stays abandoned for a quote reason only while that partition is missing too.

    **The minute half is untouched, and the asymmetry is why.** It runs no close cross-check, so
    nothing about it is knowable before the request, and it is the half the roughly 30-day
    lookback puts a deadline on while daily bars are served indefinitely. A session older than
    that lookback is still asked for on every run, and comes back empty or short and held. That
    is deliberate. The pile of findings is the record that those minutes are gone, and a horizon
    that stopped asking would make the loss silent on a figure nobody has measured exactly.
    """
    root = Path(lake_root)
    master = _read_master(root)
    recorded_at = clock.now()
    plan = plan_backfill(spans=spans, master=master, roster=roster, clock=clock, calendar=calendar)
    _require_supported_plan(plan)
    # ``None`` resolves to the design's pinned defaults here rather than at the caller, which is
    # the shape ``battery.judge`` already uses: ``lake.sweep`` passes whatever it holds straight
    # through and the callee decides. ``GuardConstants.from_mapping`` is what refuses a budget
    # below 1, at config load, so nothing is re-checked here.
    guards = GuardConstants() if guards is None else guards
    walk = _walk(
        root=root,
        vendor=vendor,
        clock=clock,
        calendar=calendar,
        master=master,
        days=plan.days,
        recorded_at=recorded_at,
        budget=guards.bars_request_budget,
    )
    return BackfillReport(
        floor=plan.floor,
        ceiling=plan.ceiling,
        sessions=len(plan.sessions),
        attempted=walk.attempted,
        landed=walk.landed,
        held=walk.held,
        skipped=walk.skipped,
        unwalked=plan.unwalked,
        unsettled=walk.unsettled,
        abandoned=walk.abandoned,
        deferred=walk.deferred,
    )


# -- the entry point ---------------------------------------------------------


def fetch_session_bars_from_config(
    *,
    clock: Clock | None = None,
    config_path: str | Path | None = None,
    tickers_path: str | Path | None = None,
    vendor_factory: VendorFactory | None = None,
    token_path: str | Path | None = None,
) -> BarsReport:
    """The sweep wired from the real config. This is the entry :func:`main` calls.

    **The vendor arrives through a factory**, which is ``record.py``'s shape rather than
    ``capture``'s. ``capture`` calls ``SchwabVendor.from_token`` inside its production entry
    and keeps the injected vendor on the core beneath it, which leaves its own ``main``
    untestable without the network. This command's exit codes are part of its contract, and
    two of them can only be driven through a vendor: a dead refresh token stops the run, and a
    finding that could not be filed exits 1. So the factory is the argument, and a test injects
    one returning a cassette-backed fake.

    ``from_token`` imports ``schwab-py`` lazily either way, which is what keeps the offline
    suite running without the library installed.
    """
    from lake.config import load_config

    config = load_config(config_path)
    factory = SchwabVendor.from_token if vendor_factory is None else vendor_factory
    vendor = factory(
        default_token_path() if token_path is None else token_path,
        api_key=config.schwab_api_key.reveal(),
        app_secret=config.schwab_app_secret.reveal(),
    )
    return fetch_session_bars(
        lake_root=config.lake_root,
        vendor=vendor,
        clock=SystemClock() if clock is None else clock,
        calendar=ExchangeCalendar(),
        roster=load_tickers(tickers_path),
    )


def backfill_bars_from_config(
    *,
    clock: Clock | None = None,
    config_path: str | Path | None = None,
    tickers_path: str | Path | None = None,
    vendor_factory: VendorFactory | None = None,
    token_path: str | Path | None = None,
) -> BackfillReport:
    """The backfill wired from the real config, taking the same arguments as its sibling.

    The two wirings differ in two lines, the capture spans this one reads from under ``lake_root``
    and the guards it hands the walk, which is what makes ``--backfill`` a flag on one command
    rather than a second command with its own copy of the vendor factory and the two secrets.
    Marketlake #478 added the second: the by-hand backfill takes the same request budget the
    nightly run does, because the ceiling belongs to the credentials rather than to the caller.
    """
    from lake.config import load_config

    config = load_config(config_path)
    factory = SchwabVendor.from_token if vendor_factory is None else vendor_factory
    vendor = factory(
        default_token_path() if token_path is None else token_path,
        api_key=config.schwab_api_key.reveal(),
        app_secret=config.schwab_app_secret.reveal(),
    )
    return backfill_bars(
        lake_root=config.lake_root,
        vendor=vendor,
        clock=SystemClock() if clock is None else clock,
        calendar=ExchangeCalendar(),
        roster=load_tickers(tickers_path),
        spans=read_capture_spans(Path(config.lake_root)),
        guards=config.guards,
    )


def _build_parser():
    import argparse

    parser = argparse.ArgumentParser(
        prog="python -m lake.bars",
        description=(
            "Fetch one session's equity bars from the vendor, gate them, and land the "
            "partitions that pass. A failure means the partition never lands."
        ),
    )
    parser.add_argument("--config", help="Path to config.yaml (defaults to the standard location).")
    parser.add_argument(
        "--tickers", help="Path to tickers.yaml (defaults to the standard location)."
    )
    # No flag names the session. The command fetches the session the clock is in, which is
    # what the evening run wants, and ``actions.main`` sets the same shape by taking
    # ``--config`` alone.
    #
    # A ``--date`` flag was written and removed before merge. It reads as a convenience and is
    # a backfill selector: nothing consulted a capture-span floor, and the security master
    # is not the barrier it looks like, because a session the master cannot place files a
    # finding and lands the row anyway with a null ``instrument_id``. So the flag would have
    # let one typo land bars for a session the lake never captured.
    #
    # ``--backfill`` is marketlake #319's answer to the same need, and it is the shape that
    # objection asked for: it takes no date at all. The range is derived from the capture
    # spans, the calendar and the clock, so a session the lake never captured cannot be named
    # by anyone. The session stays injectable on :func:`fetch_session_bars` for tests.
    #
    # The floor keeps the sweep forward-only: every session this walks is one a capture span
    # covers, so the run works forward from capture start and asks for nothing earlier. History
    # before capture began reaches the lake only through ``lake.bar_import``, a separate writer
    # that lands sessions before the first one a span covers and never one on or after it
    # (marketlake #950).
    parser.add_argument(
        "--backfill",
        action="store_true",
        help=(
            "Walk every session the capture spans cover whose close has passed, instead of "
            "fetching the session the clock is in. It reaches nothing before capture start."
        ),
    )
    return parser


def main(
    argv: Sequence[str] | None = None,
    *,
    clock: Clock | None = None,
    vendor_factory: VendorFactory | None = None,
) -> int:
    """The ``python -m lake.bars`` entry. Returns a process exit code.

    ``clock`` stays injectable for the reason ``actions.main`` gives: a wall clock never
    reaches past this process, and what "a second night" means has to be something a test
    decides.

    Seven conditions reach the operator as one line rather than a stack, and all but the last
    carry a fix.

    1. An absent master wants the onboarding command, and a torn one wants a restore, because an
       operator told to seed a corrupt file is being told the wrong thing.
    2. An absent capture-spans file wants ``python -m lake.seed_spans``, which is what a master
       from before that file existed needs, and a torn one wants a restore.
    3. A roster frequency nothing can fetch wants a fix to the bars list in the tracked
       ``config/tickers.yaml``, merged through a pull request and copied onto the host by
       ``python -m lake.roster apply``. An edit to the host's copy is overwritten by the next
       apply.
    4. A day that is not a session has no bars to fetch.
    5. A dead refresh token wants the reauth command, and it is named rather than contained
       because every remaining ticker-day would fail it identically.
    6. Every other capture-spans failure is named and nothing is prescribed, because the
       exception's own message is what says what is wrong.

    The count was already one short of the handlers below before ``--backfill`` added two, so it
    is a list rather than a sentence now: a list that disagrees with the code disagrees visibly.

    **A finding the run could not write down is what the third exit code is for.** The walk
    contains that failure so one unwritable file does not cost the other tickers their bars,
    and this is where it stops being silent. A run that held something and filed nothing reads
    exactly like a run that found nothing.
    """
    args = _build_parser().parse_args(argv)

    from lake.config import input_errors_exit

    run = backfill_bars_from_config if args.backfill else fetch_session_bars_from_config
    try:
        with input_errors_exit("bars"):
            report = run(
                clock=clock,
                config_path=args.config,
                tickers_path=args.tickers,
                vendor_factory=vendor_factory,
            )
    except MasterAbsent as exc:
        print(
            f"bars: {exc}. Onboard a ticker first, with python -m lake.onboard <TICKER>.",
            file=sys.stderr,
        )
        return 2
    except MasterUnreadable as exc:
        print(f"bars: {exc}. Restore it from the backup.", file=sys.stderr)
        return 2
    except SpansAbsent as exc:
        print(
            f"bars: {exc}. Seed them with python -m lake.seed_spans.",
            file=sys.stderr,
        )
        return 2
    except SpansUnreadable as exc:
        print(f"bars: {exc}. Restore it from the backup.", file=sys.stderr)
        return 2
    except CaptureSpansError as exc:
        # The class rather than its members, which is what the four other readers of this file
        # already catch. Naming ``SpansUnreadable`` alone left its sibling
        # ``UnsupportedSpansSchemaVersion`` reaching the operator as a stack, and a spans file from
        # a newer version of this code is the one shape of it a person actually meets. No fix is
        # invented for the rest, because the exception's own message is what says what is wrong
        # and a wrong instruction is worse than none.
        print(f"bars: {exc}.", file=sys.stderr)
        return 2
    except UnsupportedBarFreq as exc:
        print(
            f"bars: {exc}. Fix the bars list in config/tickers.yaml through a pull "
            "request, then run python -m lake.roster apply.",
            file=sys.stderr,
        )
        return 2
    except StampNotAnInstant as exc:
        # The refusal reaches a person as one line rather than a stack, which is the treatment
        # ``UnsupportedBarFreq`` above already gets and the rule ``docs/design.md`` states. No
        # instruction is invented past the exception's own message, because that message already
        # names the offset form to pass and a wrong instruction is worse than none.
        print(f"bars: {exc}", file=sys.stderr)
        return 2
    except NotASession as exc:
        print(f"bars: {exc}, so there are no bars to fetch.", file=sys.stderr)
        return 2
    except VendorAuthError as exc:
        print(
            f"bars: the vendor refused the credentials ({type(exc).__name__}), so the run "
            "stopped. Mint a new token with python -m lake.reauth.",
            file=sys.stderr,
        )
        return 2
    print(report.render())
    return 1 if report.unfiled else 0


__all__ = [
    "VendorFactory",
    "CHECK_BAR_CLOSE",
    "CHECK_BAR_MINUTE_CLOSE",
    "CHECK_BAR_RESPONSE",
    "CHECK_BAR_SPAN",
    "CLOSE_CROSS_TOLERANCE",
    "CLOSE_VALUE_ABSENT",
    "DAILY_STAMP_ROLLOVER_HOUR",
    "DAILY_WINDOW_MARGIN",
    "MINUTE_EXTENDED_HOURS",
    "MINUTE_REASON_PREFIX",
    "PERMANENT_ABANDON_REASONS",
    "BackfillPlan",
    "BackfillReport",
    "BarWindow",
    "BarsError",
    "BarsReport",
    "CloseCross",
    "GateSkip",
    "LandedPartition",
    "MinuteReference",
    "SpanCoverage",
    "SpansAbsent",
    "StampNotAnInstant",
    "TickerDay",
    "UnsupportedBarFreq",
    "backfill_bars",
    "read_capture_spans",
    "backfill_bars_from_config",
    "bar_session",
    "bar_window",
    "check_bar_span",
    "check_close_cross",
    "check_minute_close_cross",
    "daily_session_of",
    "fetch_session_bars",
    "fetch_session_bars_from_config",
    "main",
    "plan_backfill",
    "select_session_rows",
    "session_midnight",
    "span_covers",
    "session_of",
]


if __name__ == "__main__":  # pragma: no cover - exercised via the console, not in CI
    raise SystemExit(main())
