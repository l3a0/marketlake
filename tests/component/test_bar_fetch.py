"""The evening bar fetch: one session's bars, gated before they land.

Every test here builds a lake on disk, runs the sweep against a cassette-backed fake vendor
and a manual clock, and reads the result back off the files a reader would read. Nothing
touches the network, and the fake refuses a window it has no recording for, so a drifted
fetch fails visibly rather than replaying somebody else's window.

Marketlake #280 names twenty-four behaviours and they are the specification. Marketlake
#333's span check ships inside this gate, and tests 19, 21 and 23 are its.

Two properties of the fixtures are worth naming before the tests.

1. **The vendor records what it was asked for.** ``_RecordingVendor`` wraps the replay and
   keeps every call, which is what lets a test assert that a skipped ticker-day reached no
   vendor at all, that a run stopped before a later ticker, and which window each frequency
   asked for. The cassette key carries the window, so a drifted fetch would miss every
   recording, and asserting the recorded call says which window rather than only that one
   was found.
2. **The daily stamps are the vendor's own.** ``_daily_candle`` stamps 05:00 UTC, which every
   landed daily bar the lake was measured to hold carries. Marketlake #362's recording caught a
   second spelling, 04:00 UTC, and
   ``test_the_recorded_daily_stamps_each_name_their_own_eastern_session`` holds it against the
   recording itself. What the code reads off a stamp is the session, through
   ``bars.daily_session_of``, and marketlake #380 is why that reading has an 18:00 Eastern day
   boundary rather than the stamp's own Eastern date.
"""

from __future__ import annotations

import fcntl
import json
import os
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pytest

from lake import bars, journal, report
from lake.actions import CHECK_INSTRUMENT_RESOLUTION, SWEEP_SOURCE
from lake.bars import (
    CHECK_BAR_CLOSE,
    CHECK_BAR_RESPONSE,
    CHECK_BAR_SPAN,
    CLOSE_CROSS_TOLERANCE,
    CLOSE_VALUE_ABSENT,
    MINUTE_EXTENDED_HOURS,
    GateSkip,
    UnsupportedBarFreq,
    bar_window,
    fetch_session_bars,
)
from lake.calendar import MARKET_TZ, NotASession
from lake.cassette import Cassette, load_cassette
from lake.manifest import manifest_path, read_manifest
from lake.paths import LakePaths, temp_write_path
from lake.schema_versions import RecordedVersion, SchemaVersionLedger, running_fingerprints
from lake.schwab import SchwabVendor, VendorAuthError
from lake.security_master import KIND_EQUITY, SecurityMaster, master_path
from lake.session import SessionClock
from lake.tickers import Roster
from lake.vendor import DAILY_FREQ, MINUTE_FREQ, VendorError, bars_params
from tests.conftest import CASSETTES
from tests.support.calendar import FakeCalendar, SessionTimes, weekday_sessions
from tests.support.clock import ManualClock
from tests.support.config import write_config
from tests.support.lake import FixtureLake
from tests.support.schwab import FakeResponse, FakeSchwabClient
from tests.support.vendor import CassetteVendor, bars_candle, bars_interactions

# The session the sweep fetches, and the calendar-next session after it. 2026-09-14 is a
# Monday, so the week is an ordinary one and the calendar-next session is the following day. The
# bar is judged against the session's own 16:15 quote, marketlake #618, and since marketlake #962
# it waits for nothing of FOLLOWING's. The tests that still seal FOLLOWING do so to show the gate
# does not read it, or for a reason of their own.
SESSION = date(2026, 9, 14)
FOLLOWING = date(2026, 9, 15)
MONDAY = date(2026, 9, 14)

# 20:00 ET on the session, which is when the evening sweep runs. The second night is a day
# later and a minute further into the evening, not the same minute: a withheld file is named
# by its Eastern time of day, so two runs holding the same finding for one ticker-day at the
# same time of day would collide on one name. A real clock separates them by microseconds and
# a manual one does not.
FIRST_NIGHT = datetime(2026, 9, 15, 0, 0, tzinfo=UTC)
SECOND_NIGHT = datetime(2026, 9, 16, 0, 1, tzinfo=UTC)

# The session's own bounds, spelled the way the fake calendar serves them.
OPEN_ET = datetime.fromisoformat("2026-09-14T09:30:00-04:00")
CLOSE_ET = datetime.fromisoformat("2026-09-14T16:00:00-04:00")
DAY_MARGIN = timedelta(days=1)

# The session's close as the lake captured it, ``regular_market_last_price`` on its 16:15
# ``option_close`` row. The bar's own close matches it exactly here, so a test that wants a
# disagreement moves one of the two. The name is older than marketlake #618, which moved this
# figure off the next session's ``close_price``.
SETTLED_CLOSE = 650.00

RECORDED_AT = datetime(2026, 9, 1, 12, 0, tzinfo=UTC)

# The two ends of the bracket the tolerance was measured from, as fractions rather than as
# multiples of the constant. A test that built its disagreement out of ``CLOSE_CROSS_TOLERANCE``
# would move with the constant and so could never catch a tolerance widened past what it must
# refuse, which is the whole point of having one.
#
# ``SETTLED_DRIFT`` is the largest move the live lake has shown in a captured close after the
# print, QQQ's 16:00 row against the vendor's close on 2026-09-21, 2.02 basis points. The 16:15
# row the gate reads moved 0.0 on all 16 partitions that carry it, so this is the margin kept
# for a print revised after 16:15 rather than a drift the reference carries, and the check has
# to absorb it. ``PER_EVENT_DIVIDEND`` is the smallest adjustment the check has to catch, QQQ's
# per-event dividend at 11.47 basis points off the lake's own rows.
SETTLED_DRIFT = 2.02e-4
PER_EVENT_DIVIDEND = 11.47e-4

# The quotes columns the loader needs plus the one the close cross-check reads. A fixture
# schema rather than the pinned capture schema, carrying what these tests read and no more.
QUOTES_SCHEMA = pa.schema(
    [
        ("snap_ts", pa.string()),
        ("fetch_ts", pa.string()),
        ("ticker", pa.string()),
        ("last", pa.float64()),
        ("close_price", pa.float64()),
        ("regular_market_last_price", pa.float64()),
        ("row_kind", pa.string()),
        ("error_class", pa.string()),
        ("close_tag", pa.string()),
        ("schema_version", pa.int64()),
        ("extra", pa.string()),
    ]
)


def _quote_row(
    day: date,
    *,
    ticker: str = "SPY",
    captured: float | None = SETTLED_CLOSE,
    close_price: float | None = None,
    close_tag: str | None = "option_close",
    minute: str = "20:15",
    row_kind: str = "data",
) -> dict:
    """One quotes row, by default the session's 16:15 ``option_close`` row the gate reads.

    ``captured`` is its ``regular_market_last_price``, which is what the gate compares against.
    ``close_price`` is the vendor's previous-close field, which the gate no longer reads, so it
    is ``None`` unless a test sets it to show that. ``minute`` is the UTC ``HH:MM`` of
    ``snap_ts``, so ``20:00`` is the 16:00 ``spot_close`` row in September.
    """
    return {
        "snap_ts": f"{day.isoformat()}T{minute}:00+00:00",
        "fetch_ts": f"{day.isoformat()}T{minute}:00.300+00:00",
        "ticker": ticker,
        "last": 649.0,
        "close_price": close_price,
        "regular_market_last_price": captured,
        "row_kind": row_kind,
        "error_class": None if row_kind == "data" else "vendor_auth_error",
        "close_tag": close_tag,
        "schema_version": 1,
        "extra": None,
    }


def _gap_row(day: date, ticker: str = "SPY") -> dict:
    """A gap row: a minute the cycle attempted and missed, every vendor column null.

    A day of these is what the lake's 2026-09-08 through 2026-09-11 hold from a real auth
    outage, and it is what makes the gate's 16:15 read raise ``SnapAbsent``.
    """
    return _quote_row(day, ticker=ticker, captured=None, close_tag=None, row_kind="gap")


def _sealed(*tickers: str, session_rows: dict[str, list[dict]] | None = None) -> dict:
    """Each ticker's session sealed, and nothing for the session after it.

    The session carries the 16:15 row the gate reads. FOLLOWING is left unsealed on purpose:
    since marketlake #962 a daily bar lands at its own session's sweep, so every daily test
    built on this runs with no partition for the next session, the state the lake is in at 18:30.
    ``session_rows`` replaces a ticker's session rows, for a test about what the gate reads.
    """
    session_rows = session_rows or {}
    quotes: dict[tuple[str, date], list[dict]] = {}
    for ticker in tickers:
        quotes[(ticker, SESSION)] = session_rows.get(ticker, [_quote_row(SESSION, ticker=ticker)])
    return quotes


def _quotes_table(rows: list[dict]) -> pa.Table:
    columns = {name: [row.get(name) for row in rows] for name in QUOTES_SCHEMA.names}
    return pa.table(columns, schema=QUOTES_SCHEMA)


def _ledger_table() -> pa.Table:
    """The schema-version ledger at the shape the running code writes."""
    entry = RecordedVersion(version=1, recorded_at=RECORDED_AT, fingerprints=running_fingerprints())
    return SchemaVersionLedger([entry]).to_table()


def _master(tickers: tuple[str, ...] = ("SPY",), *, valid_from: date = date(2026, 9, 8)):
    """A master holding each ticker from ``valid_from``, the way the live lake's does."""
    master = SecurityMaster()
    for ticker in tickers:
        master.register(
            kind=KIND_EQUITY,
            capture_start=datetime(2026, 9, 8, 17, 7, tzinfo=UTC),
            valid_from=valid_from,
            ticker=ticker,
        )
    return master


def _minute_candles(
    *,
    first: datetime = OPEN_ET,
    last: datetime = CLOSE_ET - timedelta(minutes=1),
    close: float = SETTLED_CLOSE,
) -> list[dict]:
    """A minute response's candles: the window's first minute and its last.

    Two candles, not 390, and that is deliberate rather than a stand-in for a dense response.
    The span check compares the ends rather than counting, so two candles at the right instants
    exercise it exactly as 390 would, and the committed cassette carries three for the same
    390-minute window.

    #421's flagged recording measured the real density: 390 candles for a 390-minute window with
    nothing missing inside it. ``_dense_minute_candles`` below builds that shape for the one test
    that asserts against it. Every other test here stays on two, because a fixture that only
    passes at full density would hide which property the check is actually reading.
    """
    return [
        bars_candle(first, open_=648.0, high=649.0, low=647.5, close=648.5, volume=1_400_000),
        bars_candle(last, open_=649.5, high=650.5, low=649.0, close=close, volume=2_100_000),
    ]


def _dense_minute_candles(
    start: datetime = OPEN_ET, end: datetime = CLOSE_ET, *, close: float = SETTLED_CLOSE
) -> list[dict]:
    """One candle per minute of the window, the shape #421's flagged recording measured.

    That recording asked for 09:30 to 16:00 Eastern with ``extended_hours=false`` and received
    390 candles, first stamped 09:30:00 and last 15:59:00, with nothing before the open and
    nothing after 15:59. This synthesizes that shape rather than committing the recording, which
    carries real market data from a real account and is what ``lake.record``'s own module
    docstring keeps out of the repo.

    The last candle takes the captured close so the daily cross-check has the same number to
    compare against, matching ``_minute_candles``.
    """
    minutes = int((end - start) / timedelta(minutes=1))
    candles = []
    for index in range(minutes):
        last = index == minutes - 1
        candles.append(
            bars_candle(
                start + timedelta(minutes=index),
                open_=648.0,
                high=650.5,
                low=647.5,
                close=close if last else 648.5,
                volume=1_400_000,
            )
        )
    return candles


def _daily_candle(session: date = SESSION, *, close: float = SETTLED_CLOSE) -> dict:
    """One daily candle, stamped at 05:00 UTC on its session, the way the vendor stamps one.

    Every one of the 44 daily bars the laptop lake held on 2026-11-01 carries that stamp, which
    is 01:00 Eastern in daylight time and so not a midnight. Marketlake #380 asked for a fixture
    off midnight, so a comparison tightened from sessions to instants cannot pass on the
    convenient case alone. #362's recording caught a second spelling, at 04:00 UTC, which
    ``test_the_recorded_daily_stamps_each_name_their_own_eastern_session`` replays.
    """
    when = datetime(session.year, session.month, session.day, 5, 0, tzinfo=UTC)
    return bars_candle(when, open_=645.0, high=651.0, low=644.0, close=close, volume=70_000_000)


def _daily_window() -> tuple[datetime, datetime]:
    """The bracket a ``1d`` fetch asks for, spelled the way the production window builder is."""
    return OPEN_ET - DAY_MARGIN, CLOSE_ET + DAY_MARGIN


def _cassette(
    *,
    minute: dict | None = None,
    daily: dict | None = None,
    tickers: tuple[str, ...] = ("SPY",),
) -> Cassette:
    """A cassette holding one recording per ticker and frequency.

    ``minute`` and ``daily`` name the keyword arguments each frequency's window is recorded
    with, so a test that wants a short response, an empty one or a non-2xx passes them here
    rather than assembling interactions by hand.
    """
    minute = {"candles": _minute_candles()} if minute is None else minute
    daily = {"candles": [_daily_candle()]} if daily is None else daily
    start, end = _daily_window()
    interactions: list = []
    for ticker in tickers:
        interactions.extend(
            bars_interactions(
                ticker,
                MINUTE_FREQ,
                [(OPEN_ET, CLOSE_ET, minute["candles"])],
                # Keyed on the flag the minute fetch sets, because ``bars_params`` keys a
                # recording on it and a fetch that sets it misses one recorded without it.
                # The daily interactions below key on no flag, matching the daily call.
                extended_hours=MINUTE_EXTENDED_HOURS,
                **{k: v for k, v in minute.items() if k != "candles"},
            )
        )
        interactions.extend(
            bars_interactions(
                ticker,
                DAILY_FREQ,
                [(start, end, daily["candles"])],
                **{k: v for k, v in daily.items() if k != "candles"},
            )
        )
    return Cassette(interactions=tuple(interactions))


class _RecordingVendor:
    """A ``Vendor`` that replays a cassette and keeps every call it was asked for.

    The recorded calls are what several tests assert against: that a skipped ticker-day
    reached no vendor, that a stopped run never reached a later ticker, and which window each
    frequency asked for. The cassette key carries the window, so a drifted fetch would raise a
    ``CassetteError`` rather than replaying the wrong recording, and this makes the window an
    assertion rather than only a precondition.

    ``fail_with`` raises for a named ticker instead of replaying, which is how the auth-death
    and vendor-failure tests drive their conditions.
    """

    def __init__(self, cassette: Cassette, *, fail_with: dict | None = None) -> None:
        self._replay = CassetteVendor(cassette)
        self._fail_with = dict(fail_with or {})
        self.calls: list[dict] = []
        self.lock_free: list[bool] = []

    def _record(
        self, symbol: str, freq: str, start, end, extended_hours, root: Path | None = None
    ) -> None:
        self.calls.append(
            bars_params(symbol, freq, start=start, end=end, extended_hours=extended_hours)
        )

    def get_minute_bars(self, symbol, *, start, end, extended_hours=None, previous_close=None):
        self._record(symbol, MINUTE_FREQ, start, end, extended_hours)
        if symbol in self._fail_with:
            raise self._fail_with[symbol]
        return self._replay.get_minute_bars(
            symbol,
            start=start,
            end=end,
            extended_hours=extended_hours,
            previous_close=previous_close,
        )

    def get_daily_bars(self, symbol, *, start, end, extended_hours=None, previous_close=None):
        self._record(symbol, DAILY_FREQ, start, end, extended_hours)
        if symbol in self._fail_with:
            raise self._fail_with[symbol]
        return self._replay.get_daily_bars(
            symbol,
            start=start,
            end=end,
            extended_hours=extended_hours,
            previous_close=previous_close,
        )

    def get_chain(self, *args, **kwargs):  # pragma: no cover - the sweep never fetches a chain
        raise AssertionError("the bar sweep fetched a chain")

    def get_quotes(self, *args, **kwargs):  # pragma: no cover - nor a quote
        raise AssertionError("the bar sweep fetched a quote")

    def token_mint_time(self):  # pragma: no cover - nor the token
        raise AssertionError("the bar sweep read the token mint time")


def _roster(mapping: dict[str, list[str]], *, enabled: dict[str, bool] | None = None) -> Roster:
    """A roster naming each ticker's bar frequencies."""
    enabled = enabled or {}
    return Roster.from_mapping(
        {
            ticker: {"options": True, "bars": freqs, "enabled": enabled.get(ticker, True)}
            for ticker, freqs in mapping.items()
        }
    )


def _lake(
    fixture_lake: FixtureLake,
    *,
    quotes: dict[tuple[str, date], list[dict]] | None = None,
    master: SecurityMaster | None = None,
    bars_partitions: tuple[tuple[str, str, date, pa.Table], ...] = (),
) -> Path:
    """A lake holding sealed quotes, the ledger, and the master.

    ``quotes`` defaults to SPY's session carrying the captured close the close cross-check
    reads, with no partition for the session after it. ``bars_partitions`` seals bars beside
    them, for the tests about the manifested skip.
    """
    if quotes is None:
        quotes = _sealed("SPY")
    for (ticker, day), rows in quotes.items():
        fixture_lake.with_quotes(ticker, day, _quotes_table(rows))
    for ticker, freq, day, table in bars_partitions:
        fixture_lake.with_bars(ticker, freq, day, table)
    fixture_lake.with_reference("schema_versions", _ledger_table())
    root = fixture_lake.build()
    (master if master is not None else _master()).write(master_path(root))
    return root


def _run(
    root: Path,
    vendor,
    *,
    roster: Roster | None = None,
    now: datetime = FIRST_NIGHT,
    session: date | None = SESSION,
):
    """One sweep run over a fixture lake, with every seam injected."""
    return fetch_session_bars(
        lake_root=root,
        vendor=vendor,
        clock=ManualClock(now),
        calendar=weekday_sessions(MONDAY),
        roster=roster if roster is not None else _roster({"SPY": ["1d"]}),
        session=session,
    )


def _findings(root: Path, day: date = SESSION) -> list[dict]:
    """Every withheld finding filed for one ticker-day, read back off the files."""
    directory = report.withheld_dir(root, day)
    if not directory.is_dir():
        return []
    return [json.loads(path.read_text()) for path in sorted(directory.glob("*.json"))]


def _partition(root: Path, ticker: str, freq: str, day: date = SESSION) -> Path:
    return LakePaths(root).bars_partition_path(ticker, freq, day)


def _entries(root: Path, rel: str) -> list[dict]:
    return [entry for entry in read_manifest(root) if entry["partition"] == rel]


def _bars_table(rows: int = 1) -> pa.Table:
    """A already-sealed bars partition, in the pinned schema, for the skip tests."""
    built = journal.bars_rows(
        {"candles": [_daily_candle()], "symbol": "SPY", "empty": False},
        ticker="SPY",
        freq=DAILY_FREQ,
        instrument_id=1,
        fetch_ts=FIRST_NIGHT,
        fetch_end_ts=FIRST_NIGHT,
        window_start=OPEN_ET,
        window_end=CLOSE_ET,
        extended_hours=None,
    )
    return pa.Table.from_batches([journal.bars_data_batch(built[:rows])])


# -- 1 and 2. the manifested skip -------------------------------------------------------


def test_a_manifested_ticker_day_is_skipped_with_no_vendor_call(fixture_lake: FixtureLake):
    """#280 test 1.

    The skip is what keeps a landed partition from being re-fetched, and the vendor call is
    the cost it saves. ``guard_row_count`` catches nothing here, since it refuses only an
    append that would shrink a manifested partition, so a re-fetch with the same row count and
    different values would supersede the entry silently.
    """
    root = _lake(fixture_lake, bars_partitions=(("SPY", DAILY_FREQ, SESSION, _bars_table()),))
    vendor = _RecordingVendor(_cassette())

    result = _run(root, vendor)

    assert vendor.calls == [], "a manifested ticker-day reached the vendor"
    assert result.skipped == 1
    assert result.attempted == 0
    assert result.landed == () and result.held == ()


def test_a_second_run_lands_nothing_and_says_so(fixture_lake: FixtureLake):
    """#280 test 2.

    The count is what separates a run that had already done the work from a run that found
    nothing to walk. Both land nothing and hold nothing, and only ``skipped`` tells them apart.
    """
    root = _lake(fixture_lake)
    first = _run(root, _RecordingVendor(_cassette()))
    assert len(first.landed) == 1 and first.skipped == 0

    vendor = _RecordingVendor(_cassette())
    second = _run(root, vendor, now=SECOND_NIGHT)

    assert second.landed == () and second.held == ()
    assert second.skipped == 1, "a second run cannot be told from one that walked nothing"
    assert vendor.calls == []
    assert "skipped: 1" in second.render()
    # An empty roster walks nothing at all, which is the run the count above separates from.
    nothing = _run(root, _RecordingVendor(_cassette()), roster=_roster({}), now=SECOND_NIGHT)
    assert nothing.landed == () and nothing.held == () and nothing.skipped == 0


# -- 3, 4 and 5. the close cross-check --------------------------------------------------


def test_a_close_disagreeing_past_the_tolerance_is_held_and_lands_nothing(
    fixture_lake: FixtureLake,
):
    """#280 test 3.

    A pre-adjusted bar disagrees with minutely quotes the lake sealed before any adjustment
    could reach them, which is what this check exists to catch. The partition never lands,
    because the shape is gate-before-land.

    It runs at the session's own sweep, with no quotes partition for the next session, which is
    marketlake #962's second "Done when": removing the wait for the next session left the gate
    against the session's own 16:15 quote in place.
    """
    drifted = SETTLED_CLOSE * (1 + PER_EVENT_DIVIDEND)
    root = _lake(fixture_lake)
    vendor = _RecordingVendor(_cassette(daily={"candles": [_daily_candle(close=drifted)]}))

    result = _run(root, vendor)

    assert not LakePaths(root).quotes_partition_path("SPY", FOLLOWING).exists()
    assert [call["symbol"] for call in vendor.calls] == ["SPY"], "the bar was never fetched"
    assert result.unsettled == () and result.abandoned == ()
    assert result.landed == ()
    assert not _partition(root, "SPY", DAILY_FREQ).exists()
    (held,) = result.held
    assert held.finding.check == CHECK_BAR_CLOSE
    assert held.finding.computed == pytest.approx(drifted)
    assert held.finding.against == pytest.approx(SETTLED_CLOSE)
    (filed,) = _findings(root)
    assert filed["check"] == CHECK_BAR_CLOSE
    assert filed["day"] == SESSION.isoformat()
    assert filed["event"] == DAILY_FREQ, "the finding's key is the frequency, not an event"


def test_a_close_inside_the_tolerance_lands_and_is_manifested_under_the_sweep_source(
    fixture_lake: FixtureLake,
):
    """#280 test 4.

    The entry's sha is read off the bytes on disk at record time, so a partition whose file
    and entry disagree is a torn write rather than a passing test.

    The run is the session's own 18:30 sweep: SESSION's quotes are sealed and no partition
    exists for FOLLOWING, and the bar lands anyway. That is marketlake #962's first "Done when".
    Before it, this run reported SPY under ``unsettled`` and fetched nothing.
    """
    inside = SETTLED_CLOSE * (1 + SETTLED_DRIFT)
    root = _lake(fixture_lake)
    vendor = _RecordingVendor(_cassette(daily={"candles": [_daily_candle(close=inside)]}))

    result = _run(root, vendor)

    assert not LakePaths(root).quotes_partition_path("SPY", FOLLOWING).exists()
    assert [call["symbol"] for call in vendor.calls] == ["SPY"], "the bar was never fetched"
    assert result.unsettled == (), "the bar still waited for the next session to seal"
    (landed,) = result.landed
    assert landed.session == SESSION
    assert result.held == ()
    partition = _partition(root, "SPY", DAILY_FREQ)
    assert partition.exists()
    rel = partition.relative_to(root).as_posix()
    assert landed.partition == rel
    (entry,) = _entries(root, rel)
    assert entry["source"] == SWEEP_SOURCE
    assert entry["rows"] == 1
    import hashlib

    assert entry["sha256"] == hashlib.sha256(partition.read_bytes()).hexdigest()


def test_a_held_bar_files_again_on_the_next_run(fixture_lake: FixtureLake):
    """#280 test 5.

    Nothing settles the disagreement, so the next night re-derives it from the same rows. The
    repetition is the record: one file says a finding was held at some point, and two say it
    was held again last night. The partition never lands, so the manifested skip never starts
    passing over it, which is what makes the repeat possible at all.

    The second night's clock is a minute further into the evening, not the same minute. A
    withheld file's name carries its Eastern time of day to the microsecond, and a manual
    clock at one slot time composes the same name twice, whose second write raises
    ``FileExistsError``.
    """
    drifted = SETTLED_CLOSE * (1 + PER_EVENT_DIVIDEND)
    root = _lake(fixture_lake)
    cassette = _cassette(daily={"candles": [_daily_candle(close=drifted)]})

    first = _run(root, _RecordingVendor(cassette))
    second = _run(root, _RecordingVendor(cassette), now=SECOND_NIGHT)

    assert len(first.held) == len(second.held) == 1
    assert first.held[0].filed_at != second.held[0].filed_at
    assert len(_findings(root)) == 2, "the repeat is the record, so the second night files too"
    assert not _partition(root, "SPY", DAILY_FREQ).exists()


# -- 6 and 7. the no-source rule --------------------------------------------------------


def test_a_session_whose_quotes_have_no_close_row_never_reaches_the_vendor(
    fixture_lake: FixtureLake,
):
    """#280 test 6, re-pointed by marketlake #434.

    A session with gap rows and no data row has no comparison at all. The rule is still written
    over ``LoadError`` rather than over this refusal, because three causes reach it and each
    would otherwise need its own branch.

    **What moved is where the rule runs.** This used to fetch, gate and hold, spending a vendor
    request on a comparison that could not happen and filing a finding again on every run. The
    reference lives in this lake, so the walk reads it before the request and the ticker-day
    never reaches the vendor at all. ``calls`` is what says so, and asserting on ``held`` alone
    would pass just as well with the request still going out, which is the whole defect.

    It lands in ``abandoned`` because the manifest holds the session's own quotes: the lake
    sealed them and they carry no data row at 16:15, so nothing this walk can wait for changes
    that. The gate has read the session's own 16:15 row since marketlake #618.
    ``test_a_session_with_no_sealed_quotes_partition_is_contained_the_same_way`` covers the
    other side, where the lake has sealed nothing yet.

    The run continues to the next ticker, which is the containment: one unreadable session is
    not the other tickers' bars to lose.
    """
    root = _lake(
        fixture_lake,
        quotes=_sealed("SPY", "QQQ", session_rows={"SPY": [_gap_row(SESSION)]}),
        master=_master(("SPY", "QQQ")),
    )
    vendor = _RecordingVendor(_cassette(tickers=("SPY", "QQQ")))

    result = _run(root, vendor, roster=_roster({"SPY": ["1d"], "QQQ": ["1d"]}))

    assert result.abandoned == (GateSkip("SPY", DAILY_FREQ, SESSION, "SnapAbsent"),)
    assert result.unsettled == ()
    assert result.held == ()
    assert _findings(root) == [], "a skipped ticker-day filed a withheld finding"
    assert [call["symbol"] for call in vendor.calls] == ["QQQ"], (
        "the skipped ticker-day still spent a vendor request"
    )
    assert result.attempted == 1, "a ticker-day that reached no vendor was counted attempted"
    (landed,) = result.landed
    assert landed.ticker == "QQQ", "one unreadable session cost the rest of the run"
    assert not _partition(root, "SPY", DAILY_FREQ).exists()


def test_a_session_with_no_sealed_quotes_partition_is_contained_the_same_way(
    fixture_lake: FixtureLake,
):
    """#280 test 7.

    SPY's own session has no quotes partition, which a run before that session's compaction
    meets, or a run on a night compaction failed. The gate's read finds no partition, which is
    ``PartitionAbsent``, and the manifest records no seal for the session, so the ticker-day is
    pending rather than given up on. This is the half that can settle: the seal ends it. What
    lands the bar is a run that asks about this session again, and this entry point never does,
    because it fetches the one session it is given. Marketlake #422 moved the evening run to the
    span walk for that reason, and ``test_a_daily_bar_held_tonight_is_reached_again_tomorrow``
    is where the recovery is covered.
    """
    root = _lake(
        fixture_lake,
        quotes=_sealed("QQQ"),
        master=_master(("SPY", "QQQ")),
    )
    vendor = _RecordingVendor(_cassette(tickers=("SPY", "QQQ")))

    result = _run(root, vendor, roster=_roster({"SPY": ["1d"], "QQQ": ["1d"]}))

    assert result.unsettled == (GateSkip("SPY", DAILY_FREQ, SESSION, "PartitionAbsent"),)
    assert result.abandoned == (), "a session the lake never sealed was called abandoned"
    assert result.held == ()
    assert [call["symbol"] for call in vendor.calls] == ["QQQ"]
    assert [landed.ticker for landed in result.landed] == ["QQQ"]


# -- 8. the instrument resolution -------------------------------------------------------


def test_a_ticker_the_master_cannot_resolve_files_and_still_lands_its_row(
    fixture_lake: FixtureLake,
):
    """#280 test 8.

    ``instrument_id`` is nullable, so the schema already answers what becomes of a row whose
    ticker the master cannot place. The finding is filed because the master and the capture
    spans disagreeing is a reference-data fault worth reading, and the bar is not held for it
    because holding a bar over a null join key would cost the price to save the key.
    """
    root = _lake(fixture_lake, master=_master(("QQQ",)))
    vendor = _RecordingVendor(_cassette())

    result = _run(root, vendor)

    (landed,) = result.landed
    assert landed.ticker == "SPY"
    table = pa.parquet.read_table(_partition(root, "SPY", DAILY_FREQ))
    assert table.column("instrument_id").to_pylist() == [None]
    (held,) = result.held
    assert held.finding.check == CHECK_INSTRUMENT_RESOLUTION
    assert "UnresolvedSymbol" in (held.finding.exception or "")


# -- 9. the empty window ----------------------------------------------------------------


def test_an_empty_window_lands_nothing_and_is_refused_under_the_response_check(
    fixture_lake: FixtureLake,
):
    """#280 test 9.

    A session that yields no bars has two wrong answers and this picks one. A zero-row
    partition satisfies the manifested skip forever, so the session's bars would never be
    fetched again and nothing would say the file is empty because the vendor sent nothing.
    Landing nothing leaves the ticker-day to the next run, and the second run below is what
    shows the rule's implication: it fetches again rather than passing over a sealed file.

    This walk only ever fetches sessions, so an empty response here is a session that traded
    and came back with nothing. ``Calendar.is_session`` told a holiday apart before the
    request went out, which is what the payload cannot do.
    """
    root = _lake(fixture_lake)
    cassette = _cassette(daily={"candles": []})

    first = _run(root, _RecordingVendor(cassette))

    assert first.landed == ()
    assert not _partition(root, "SPY", DAILY_FREQ).exists()
    (held,) = first.held
    assert held.finding.check == CHECK_BAR_RESPONSE
    assert held.finding.computed == 0.0

    second_vendor = _RecordingVendor(cassette)
    second = _run(root, second_vendor, now=SECOND_NIGHT)
    assert second.skipped == 0, "an empty window left a partition the skip passed over"
    assert second.attempted == 1 and len(second_vendor.calls) == 1


# -- 10. the non-2xx response -----------------------------------------------------------


def test_a_non_2xx_response_lands_no_partition_and_is_refused_by_name(
    fixture_lake: FixtureLake,
):
    """#280 test 10.

    Nothing raises on a non-2xx: the seam returns the vendor's status verbatim, so a 401 or a
    429 arrives as a ``VendorResponse`` whose body carries no candles. Capture's answer is a
    gap row carrying ``http_<status>``, and bars have no gap rows, so there is no row for one
    to land in. It is refused before anything reads a body that is not a payload, which is why
    the finding names the status rather than a coverage figure.
    """
    from lake.cassette import Interaction

    start, end = _daily_window()
    cassette = Cassette(
        interactions=(
            Interaction(
                endpoint="bars",
                params=bars_params("SPY", DAILY_FREQ, start=start, end=end),
                status=429,
                body={},
            ),
        )
    )
    root = _lake(fixture_lake)

    result = _run(root, _RecordingVendor(cassette))

    assert result.landed == ()
    assert not _partition(root, "SPY", DAILY_FREQ).exists()
    (held,) = result.held
    assert held.finding.check == CHECK_BAR_RESPONSE
    assert "http_429" in (held.finding.exception or "")


# -- 11. auth death ---------------------------------------------------------------------


def test_a_vendor_auth_error_stops_the_run_before_a_later_ticker(fixture_lake: FixtureLake):
    """#280 test 11.

    A dead refresh token fails every remaining ticker-day identically, so containing it per
    ticker would turn one auth death into a page of held findings under an exit code reading
    "some findings held" rather than "the token is dead". ``VendorAuthError`` is not a
    ``VendorError`` subclass, so a catch that named only the base class would already miss it,
    and this asserts the run stops rather than that it merely does not file.
    """
    root = _lake(
        fixture_lake,
        quotes=_sealed("SPY", "QQQ"),
        master=_master(("SPY", "QQQ")),
    )
    vendor = _RecordingVendor(
        _cassette(tickers=("SPY", "QQQ")), fail_with={"SPY": VendorAuthError("refresh failed")}
    )

    with pytest.raises(VendorAuthError):
        _run(root, vendor, roster=_roster({"SPY": ["1d"], "QQQ": ["1d"]}))

    assert [call["symbol"] for call in vendor.calls] == ["SPY"], "the run reached a later ticker"
    assert _findings(root) == [], "auth death filed a finding instead of stopping the run"


def test_an_ordinary_vendor_failure_is_contained_to_its_ticker(fixture_lake: FixtureLake):
    """The other side of the same catch.

    A ``VendorError`` is this request failing rather than the credentials dying, so it is
    contained and the walk goes on. Without both tests the catch could be narrowed to nothing
    or widened to everything and one of them would still pass.
    """
    root = _lake(
        fixture_lake,
        quotes=_sealed("SPY", "QQQ"),
        master=_master(("SPY", "QQQ")),
    )
    vendor = _RecordingVendor(
        _cassette(tickers=("SPY", "QQQ")), fail_with={"SPY": VendorError("one bad request")}
    )

    result = _run(root, vendor, roster=_roster({"SPY": ["1d"], "QQQ": ["1d"]}))

    assert [call["symbol"] for call in vendor.calls] == ["SPY", "QQQ"]
    assert [landed.ticker for landed in result.landed] == ["QQQ"]
    assert len(result.held) == 1 and result.held[0].finding.symbol == "SPY"


class _SpyThroughSchwab(_RecordingVendor):
    """SPY's daily request goes through the real ``SchwabVendor`` over one canned reply, and
    every other ticker replays the cassette.

    That puts the reply shaping in ``schwab._response_from`` under test from the bars walk,
    which is where a body that is not a JSON object used to escape the per-ticker containment
    as a bare ``JSONDecodeError`` and end the run.
    """

    def __init__(self, cassette: Cassette, reply: FakeResponse) -> None:
        super().__init__(cassette)
        self._spy = SchwabVendor(FakeSchwabClient(bars={("SPY", DAILY_FREQ): reply}))

    def get_daily_bars(self, symbol, *, start, end, extended_hours=None, previous_close=None):
        if symbol != "SPY":
            return super().get_daily_bars(
                symbol, start=start, end=end, extended_hours=extended_hours
            )
        self._record(symbol, DAILY_FREQ, start, end, extended_hours)
        return self._spy.get_daily_bars(symbol, start=start, end=end)


_GATEWAY_PAGE = b"<html><body><h1>Service Unavailable</h1></body></html>"


def _two_ticker_lake(fixture_lake: FixtureLake) -> Path:
    return _lake(
        fixture_lake,
        quotes=_sealed("SPY", "QQQ"),
        master=_master(("SPY", "QQQ")),
    )


def test_a_successful_reply_that_is_not_json_is_contained_to_its_ticker(
    fixture_lake: FixtureLake,
):
    """marketlake #539. A 200 answered with an HTML page is refused as ``VendorBodyError``,
    which is a ``VendorError``, so the walk files it and goes on to QQQ. The finding's text
    comes from the exception's message, and the page itself stays out of the lake."""
    root = _two_ticker_lake(fixture_lake)
    reply = FakeResponse(200, headers={"content-type": "text/html"}, content=_GATEWAY_PAGE)
    vendor = _SpyThroughSchwab(_cassette(tickers=("SPY", "QQQ")), reply)

    result = _run(root, vendor, roster=_roster({"SPY": ["1d"], "QQQ": ["1d"]}))

    assert [landed.ticker for landed in result.landed] == ["QQQ"]
    (held,) = result.held
    assert held.finding.symbol == "SPY"
    assert held.finding.check == CHECK_BAR_RESPONSE
    assert (held.finding.exception or "").startswith("VendorBodyError: http 200")
    assert "Service Unavailable" not in json.dumps(_findings(root))


def test_a_failed_reply_that_is_not_json_is_refused_by_its_status(fixture_lake: FixtureLake):
    """marketlake #539. A 503 answered with an HTML page keeps its status through the seam,
    so the walk refuses it by name and goes on to QQQ rather than ending the run."""
    root = _two_ticker_lake(fixture_lake)
    reply = FakeResponse(503, headers={"content-type": "text/html"}, content=_GATEWAY_PAGE)
    vendor = _SpyThroughSchwab(_cassette(tickers=("SPY", "QQQ")), reply)

    result = _run(root, vendor, roster=_roster({"SPY": ["1d"], "QQQ": ["1d"]}))

    assert [landed.ticker for landed in result.landed] == ["QQQ"]
    (held,) = result.held
    assert held.finding.symbol == "SPY"
    assert held.finding.check == CHECK_BAR_RESPONSE
    assert "http_503" in (held.finding.exception or "")


# -- 12. a frequency the seam cannot fetch ----------------------------------------------


def test_a_roster_frequency_outside_the_seam_is_refused_without_reaching_the_vendor(
    fixture_lake: FixtureLake,
):
    """#280 test 12.

    ``onboard --bars`` takes any string and ``TickerConfig.bars`` stores it unvalidated, so a
    roster is free to carry a frequency nothing can fetch. It is refused before the walk
    starts rather than when the walk reaches it: the fault is identical for every ticker-day
    it names, so holding it per ticker-day would file the same finding every night forever,
    and raising it mid-walk would leave a run half done for a fault nothing in that run caused.

    Checking up front is also what makes "without reaching the vendor" true for every ticker
    rather than only for the one carrying the bad frequency.
    """
    root = _lake(fixture_lake)
    vendor = _RecordingVendor(_cassette())

    with pytest.raises(UnsupportedBarFreq) as caught:
        _run(root, vendor, roster=_roster({"SPY": ["1d"], "QQQ": ["5m"]}))

    assert caught.value.freq == "5m" and caught.value.ticker == "QQQ"
    assert vendor.calls == [], "a roster the run refuses still reached the vendor"
    assert not _partition(root, "SPY", DAILY_FREQ).exists()


# -- 13. the lock and the atomic write --------------------------------------------------


def _lock_is_free(root: Path) -> bool:
    """Whether the lake-root lock can be taken right now, without waiting for it.

    ``LOCK_NB`` is what makes this a question rather than a wait. ``flock`` conflicts between
    two descriptors even inside one process, so asking the blocking way from inside the run
    would park this process behind itself.
    """
    fd = os.open(manifest_path(root), os.O_RDONLY | os.O_CREAT, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return False
    else:
        fcntl.flock(fd, fcntl.LOCK_UN)
        return True
    finally:
        os.close(fd)


def test_the_write_and_its_entry_land_inside_one_lock_hold_and_the_fetch_outside_it(
    fixture_lake: FixtureLake, monkeypatch
):
    """#280 test 13.

    Both halves matter and neither alone carries it. The write and the manifest entry are
    inside, because ``manifest.py`` rests the backup watermark on every lake write appending
    its entry under this lock, and a writer outside it would make that false. The fetch is
    outside, because ``lake_lock`` blocks and a vendor round trip inside it would put a
    network call in front of capture's per-minute append.

    The temp path is asserted too, because "atomic" is the rename and a writer that wrote
    straight to the partition would leave a torn Parquet on a crash with nothing to say so.
    """
    root = _lake(fixture_lake)
    vendor = _RecordingVendor(_cassette())
    seen: dict[str, object] = {}

    real_write = pa.parquet.write_table

    def spy_write(table, where, *args, **kwargs):
        seen["write_path"] = Path(where)
        seen["write_locked"] = not _lock_is_free(root)
        return real_write(table, where, *args, **kwargs)

    real_record = bars.record_partition

    def spy_record(lake_root, partition, **kwargs):
        seen["record_locked"] = not _lock_is_free(root)
        return real_record(lake_root, partition, **kwargs)

    real_fetch = bars._fetch

    def spy_fetch(vendor_, ticker, window):
        seen["fetch_locked"] = not _lock_is_free(root)
        return real_fetch(vendor_, ticker, window)

    monkeypatch.setattr(bars.pq, "write_table", spy_write)
    monkeypatch.setattr(bars, "record_partition", spy_record)
    monkeypatch.setattr(bars, "_fetch", spy_fetch)

    result = _run(root, vendor)

    assert len(result.landed) == 1
    assert seen["fetch_locked"] is False, "the vendor was called while the lake lock was held"
    assert seen["write_locked"] is True, "the partition was written outside the lock"
    assert seen["record_locked"] is True, "the manifest entry was appended outside the lock"
    partition = _partition(root, "SPY", DAILY_FREQ)
    assert seen["write_path"] == temp_write_path(partition, os.getpid())
    assert seen["write_path"] != partition, "the write went straight at the partition path"
    assert not seen["write_path"].exists(), "the temp file outlived the rename"
    assert _lock_is_free(root), "the run kept the lock after it finished"


# -- 14. the command --------------------------------------------------------------------


def _tickers_file(tmp_path: Path, body: str = "SPY: {options: true, bars: [1d]}\n") -> Path:
    path = tmp_path / "tickers.yaml"
    path.write_text(body)
    return path


def test_the_command_against_a_lake_with_no_master_exits_two_with_a_named_line(
    fixture_lake: FixtureLake, tmp_path: Path, capsys
):
    """#280 test 14, first half.

    An unseeded lake is an operator mistake with a one-command fix, and a traceback names the
    wrong thing. The line names the command that fixes it.
    """
    fixture_lake.with_quotes("SPY", SESSION, _quotes_table([_quote_row(SESSION)]))
    fixture_lake.with_reference("schema_versions", _ledger_table())
    root = fixture_lake.build()
    config = write_config(tmp_path, root)

    code = bars.main(
        [
            "--config",
            str(config),
            "--tickers",
            str(_tickers_file(tmp_path)),
        ],
        clock=ManualClock(FIRST_NIGHT),
        vendor_factory=lambda *a, **k: _RecordingVendor(_cassette()),
    )

    assert code == 2
    printed = capsys.readouterr()
    assert printed.out == ""
    assert printed.err.startswith("bars: no security master at")
    assert "python -m lake.onboard" in printed.err
    assert "Traceback" not in printed.err


def test_the_command_against_a_torn_master_says_something_different(
    fixture_lake: FixtureLake, tmp_path: Path, capsys
):
    """#280 test 14, the other half of the master's two failures.

    An absent master wants the onboarding command and a torn one wants a restore. An operator
    told to seed a corrupt file is being told the wrong thing, so the two say different things
    at the same exit code.
    """
    root = _lake(fixture_lake)
    master_path(root).write_bytes(b"not a parquet file")
    config = write_config(tmp_path, root)

    code = bars.main(
        ["--config", str(config), "--tickers", str(_tickers_file(tmp_path))],
        clock=ManualClock(FIRST_NIGHT),
        vendor_factory=lambda *a, **k: _RecordingVendor(_cassette()),
    )

    assert code == 2
    printed = capsys.readouterr()
    assert "Restore it from the backup" in printed.err
    assert "python -m lake.onboard" not in printed.err
    assert "Traceback" not in printed.err


def test_the_command_exits_two_on_a_roster_frequency_nothing_can_fetch(
    fixture_lake: FixtureLake, tmp_path: Path, capsys
):
    """The refusal reaches the operator as one line naming the file they have to edit.

    It is tested through ``main`` rather than only through the core, because the exit code is
    what an operator and a scheduler both read, and the core cannot say what that is. The file
    is the tracked ``config/tickers.yaml`` and the step after the merge is ``apply``, because an
    edit to the host's copy is overwritten by the next apply.
    """
    root = _lake(fixture_lake)
    config = write_config(tmp_path, root)
    tickers = _tickers_file(tmp_path, "SPY: {options: true, bars: [5m]}\n")

    code = bars.main(
        ["--config", str(config), "--tickers", str(tickers)],
        clock=ManualClock(FIRST_NIGHT),
        vendor_factory=lambda *a, **k: _RecordingVendor(_cassette()),
    )

    assert code == 2
    err = capsys.readouterr().err
    assert len(err.splitlines()) == 1
    assert "config/tickers.yaml through a pull request" in err
    assert "python -m lake.roster apply" in err


def test_the_command_exits_two_when_the_token_is_dead(
    fixture_lake: FixtureLake, tmp_path: Path, capsys
):
    """Auth death names the reauth command rather than filing a page of held findings.

    Every remaining ticker-day fails it identically, so an exit code reading "some findings
    held" would describe the wrong condition entirely.
    """
    root = _lake(fixture_lake)
    config = write_config(tmp_path, root)

    code = bars.main(
        ["--config", str(config), "--tickers", str(_tickers_file(tmp_path))],
        clock=ManualClock(FIRST_NIGHT),
        vendor_factory=lambda *a, **k: _RecordingVendor(
            _cassette(), fail_with={"SPY": VendorAuthError("refresh failed")}
        ),
    )

    assert code == 2
    printed = capsys.readouterr()
    assert "python -m lake.reauth" in printed.err
    assert "Traceback" not in printed.err


def test_the_command_exits_one_when_a_finding_could_not_be_filed(
    fixture_lake: FixtureLake, tmp_path: Path, monkeypatch, capsys
):
    """#280 test 14, second half.

    The walk contains an unwritable report so one file does not cost the other tickers their
    bars, and this is where that stops being silent. A run that held something and filed
    nothing reads exactly like a run that found nothing, which is the silence the producer
    exists to break.
    """
    drifted = SETTLED_CLOSE * (1 + PER_EVENT_DIVIDEND)
    root = _lake(fixture_lake)
    config = write_config(tmp_path, root)

    def refuse(*args, **kwargs):
        raise PermissionError("reports/ is read-only")

    monkeypatch.setattr(bars, "write_withheld", refuse)

    code = bars.main(
        [
            "--config",
            str(config),
            "--tickers",
            str(_tickers_file(tmp_path)),
        ],
        clock=ManualClock(FIRST_NIGHT),
        vendor_factory=lambda *a, **k: _RecordingVendor(
            _cassette(daily={"candles": [_daily_candle(close=drifted)]})
        ),
    )

    assert code == 1
    printed = capsys.readouterr()
    assert "NOT filed: PermissionError" in printed.out
    assert "could not be filed: PermissionError" in printed.err


def test_the_command_runs_the_sweep_and_reports_what_it_did(
    fixture_lake: FixtureLake, tmp_path: Path, capsys
):
    """The ordinary by-hand run. ``lake.sweep`` drives the span walk rather than this one."""
    root = _lake(fixture_lake)
    config = write_config(tmp_path, root)

    code = bars.main(
        [
            "--config",
            str(config),
            "--tickers",
            str(_tickers_file(tmp_path)),
        ],
        clock=ManualClock(FIRST_NIGHT),
        vendor_factory=lambda *a, **k: _RecordingVendor(_cassette()),
    )

    assert code == 0
    printed = capsys.readouterr().out
    assert "landed:  1" in printed
    assert "held:    0" in printed
    assert "skipped: 0" in printed
    assert "SPY 1d" in printed


def test_the_command_refuses_a_day_that_is_not_a_session(
    fixture_lake: FixtureLake, tmp_path: Path, capsys
):
    """An empty response cannot tell a holiday apart from a session that yielded nothing.

    ``Calendar.is_session`` can, so the refusal happens before the request rather than after
    the payload, which is what makes the empty-window rule above mean a session that traded.

    The session comes from the clock, so a clock sitting on the Sunday is what drives it.
    """
    root = _lake(fixture_lake)
    config = write_config(tmp_path, root)
    # 20:00 ET on 2026-09-13, a Sunday.
    sunday_evening = datetime(2026, 9, 14, 0, 0, tzinfo=UTC)

    code = bars.main(
        ["--config", str(config), "--tickers", str(_tickers_file(tmp_path))],
        clock=ManualClock(sunday_evening),
        vendor_factory=lambda *a, **k: _RecordingVendor(_cassette()),
    )

    assert code == 2
    assert "is not a session" in capsys.readouterr().err


def test_the_command_names_no_session_of_its_own(fixture_lake: FixtureLake, tmp_path: Path):
    """There is no ``--date``, and its absence is the decision rather than an omission.

    A flag naming the session reads as a convenience and is a backfill selector. Nothing in
    this job consults a capture-span floor, and the security master is not the barrier it
    looks like: a session it cannot place files a finding and lands the row anyway with a null
    ``instrument_id``. So the flag would have let one typo land bars for a session the lake
    never captured. History from before capture reaches the lake only through
    ``lake.bar_import``, which refuses any session a capture span covers (marketlake #950).
    marketlake #319 owns the floor and the span of sessions a run covers.
    """
    root = _lake(fixture_lake)
    config = write_config(tmp_path, root)
    with pytest.raises(SystemExit):
        bars.main(
            [
                "--config",
                str(config),
                "--tickers",
                str(_tickers_file(tmp_path)),
                "--date",
                "2026-09-14",
            ],
            clock=ManualClock(FIRST_NIGHT),
            vendor_factory=lambda *a, **k: _RecordingVendor(_cassette()),
        )


def test_a_day_that_is_not_a_session_raises_from_the_core_too(fixture_lake: FixtureLake):
    """The same refusal under the core, so the rule is not the command's alone."""
    root = _lake(fixture_lake)
    with pytest.raises(NotASession):
        _run(root, _RecordingVendor(_cassette()), session=date(2026, 9, 13))


# -- 15. what judges a 1m partition -----------------------------------------------------


def test_a_minute_partition_is_judged_by_the_span_check_and_not_the_daily_verdict(
    fixture_lake: FixtureLake,
):
    """#280 test 15, said plainly.

    The close cross-check speaks to ``1d`` alone: it compares the official daily close, which
    is the closing-auction print, and a single minute has no such figure. So a ``1m`` partition
    is not judged on the daily verdict and it does not land unjudged either. The span check is
    what judges it, and it is a row-count check in all but name: it says the partition covers
    exactly the window that was asked for, ending at 15:59 because a candle is stamped at its
    minute's open.

    Both halves are asserted. A short ``1m`` response is refused with no daily bar anywhere in
    the run, so nothing inherited a verdict, and a complete one lands.
    """
    root = _lake(fixture_lake)
    short = {"candles": _minute_candles(last=CLOSE_ET - timedelta(minutes=30))}
    result = _run(root, _RecordingVendor(_cassette(minute=short)), roster=_roster({"SPY": ["1m"]}))

    assert result.landed == ()
    (held,) = result.held
    assert held.finding.check == CHECK_BAR_SPAN
    assert held.finding.event == MINUTE_FREQ

    whole = _run(
        root, _RecordingVendor(_cassette()), roster=_roster({"SPY": ["1m"]}), now=SECOND_NIGHT
    )
    (landed,) = whole.landed
    assert landed.freq == MINUTE_FREQ and whole.held == ()


# -- 16. the windows --------------------------------------------------------------------


def test_each_frequency_asks_for_exactly_the_window_this_issue_names(fixture_lake: FixtureLake):
    """#280 test 16, asserted off the vendor's recorded request.

    The ``1m`` window is the session itself, and the request asks for that session by name.
    Leaving the flag unset was measured false twice over. #416's first live run asked this exact
    window and received 780 minutes, and #421 then recorded the window both ways: unset it comes
    back 07:00 to 19:59 Eastern, set false it comes back 09:30 to 15:59. So the request carries
    three things and this asserts all three, the two bounds and the flag.

    The ``1d`` request carries the two bounds and no flag. The flag decides what a ``freq=1m``
    partition holds and means nothing on a daily one, so setting it there would re-key every
    daily recording for no change. The window is a day wider on each side, because #362's
    recording put the daily stamp at midnight Eastern of its session and at 01:00, both ahead of
    the 09:30 open a bracket spanning only the session would start at.

    **The two halves are asserted the same way and cannot be swapped.** A key with the flag and a
    key without it are different keys, so asserting only that the minute key holds the flag would
    pass if the daily one held it too and the daily fixtures had been re-keyed to match.
    """
    root = _lake(fixture_lake)
    vendor = _RecordingVendor(_cassette())

    _run(root, vendor, roster=_roster({"SPY": ["1m", "1d"]}))

    minute, daily = vendor.calls
    assert minute["freq"] == MINUTE_FREQ
    assert minute["start"] == OPEN_ET.astimezone(UTC).isoformat()
    assert minute["end"] == CLOSE_ET.astimezone(UTC).isoformat()
    # The flag is in the key because the request sends it, and ``previous_close`` is not because
    # the request still omits that one. ``is False`` rather than ``== False``: ``bars_params``
    # keys the value as given and never coerces it, so a ``0`` reaching here would compare equal
    # while keying a different query value than the request carried.
    assert set(minute) == {"symbol", "freq", "start", "end", "extended_hours"}
    assert minute["extended_hours"] is False
    assert minute["extended_hours"] is MINUTE_EXTENDED_HOURS
    start, end = _daily_window()
    assert daily["freq"] == DAILY_FREQ
    assert daily["start"] == start.astimezone(UTC).isoformat()
    assert daily["end"] == end.astimezone(UTC).isoformat()
    # The daily request leaves it unset, so the key omits it exactly as the request does.
    assert set(daily) == {"symbol", "freq", "start", "end"}


def test_the_window_builder_names_the_same_two_windows(fixture_lake: FixtureLake):
    """The same rule under the builder, so a test of it does not have to run a whole sweep."""
    calendar = weekday_sessions(MONDAY)
    from lake.session import SessionClock

    bounds = SessionClock(ManualClock(FIRST_NIGHT), calendar).bounds(SESSION)

    minute = bar_window(MINUTE_FREQ, bounds)
    assert (minute.start, minute.end) == (OPEN_ET, CLOSE_ET)
    assert (minute.end - minute.start) == timedelta(minutes=390)
    daily = bar_window(DAILY_FREQ, bounds)
    assert (daily.start, daily.end) == _daily_window()
    assert daily.session == SESSION


# -- 17. a refused candle stamp ---------------------------------------------------------


def test_a_candle_whose_stamp_the_transform_refuses_never_lands_a_row(
    fixture_lake: FixtureLake,
):
    """#280 test 17.

    ``bar_ts`` is the one non-null column in the journal module, and ``pq.write_table`` refuses
    a table rather than a row, so a single null stamp would cost the whole partition's write.
    The rule this issue picks is to drop the candle. The chains trade of nulling the stamp and
    overflowing the raw value under its vendor name is the one option the schema forbids.

    The stamp here is a boolean, which is the shape that matters: ``float(True)`` is ``1.0``,
    so a check or a builder doing its own arithmetic would land it as a plausible 1970
    timestamp with nothing raised and nothing to read it by.
    """
    good = _daily_candle()
    bad = dict(_daily_candle(), datetime=True)
    root = _lake(fixture_lake)

    result = _run(root, _RecordingVendor(_cassette(daily={"candles": [bad, good]})))

    (landed,) = result.landed
    assert landed.rows == 1, "the refused candle became a row"
    table = pa.parquet.read_table(_partition(root, "SPY", DAILY_FREQ))
    assert table.column("bar_ts").null_count == 0
    assert table.num_rows == 1


# -- 18. the columns --------------------------------------------------------------------


def test_a_written_partition_carries_exactly_the_pinned_columns(fixture_lake: FixtureLake):
    """#280 test 18, asserted against ``journal.schema_for`` rather than a list restated here.

    A list restated in a test drifts from the schema silently, and the schema is the thing two
    other deliverables read.
    """
    root = _lake(fixture_lake)

    _run(root, _RecordingVendor(_cassette()))

    table = pa.parquet.read_table(_partition(root, "SPY", DAILY_FREQ))
    assert table.schema.equals(journal.schema_for(journal.BARS_SURFACE))
    row = table.to_pylist()[0]
    assert row["ticker"] == "SPY" and row["freq"] == DAILY_FREQ
    assert row["schema_version"] == journal.SCHEMA_VERSION
    # The window and the flag are recorded, which is what turns this issue's window choice
    # from a decision that has to be right forever into one that can change.
    start, end = _daily_window()
    assert row["window_start"] == start.isoformat()
    assert row["window_end"] == end.isoformat()
    assert row["extended_hours"] is None
    assert row["fetch_ts"] is not None and row["fetch_end_ts"] is not None


# -- 19. the span check -----------------------------------------------------------------


def test_a_short_response_files_covered_against_requested_and_repeats(
    fixture_lake: FixtureLake,
):
    """#280 test 19 and #333's own check.

    ``lake.vendor`` and ``lake.schwab`` return the vendor's body verbatim by design, and
    ``schwab-py`` sends ``period`` alongside the explicit bounds against its own documented
    rule, so without this nothing asks whether the candles that came back cover the window
    that went out.

    The pair filed is minutes, because ``report.Withheld`` types the two fields as floats and
    a pair of instants does not fit them. The repeat is unbounded, deliberately: if the vendor
    is honouring ``period``, every request is short and stalling is better than landing a
    wrong answer quietly.
    """
    root = _lake(fixture_lake)
    short = {"candles": _minute_candles(last=CLOSE_ET - timedelta(minutes=31))}
    cassette = _cassette(minute=short)
    roster = _roster({"SPY": ["1m"]})

    result = _run(root, _RecordingVendor(cassette), roster=roster)

    assert result.landed == ()
    assert not _partition(root, "SPY", MINUTE_FREQ).exists()
    (held,) = result.held
    assert held.finding.check == CHECK_BAR_SPAN
    assert held.finding.computed == 360.0, "the pair is minutes covered"
    assert held.finding.against == 390.0, "against minutes requested"

    again = _run(root, _RecordingVendor(cassette), roster=roster, now=SECOND_NIGHT)
    assert len(again.held) == 1 and again.landed == ()
    assert len(_findings(root)) == 2


def test_a_response_covering_more_than_was_asked_for_is_refused_too(
    fixture_lake: FixtureLake,
):
    """#280 test 19, the other direction.

    The two frequencies fail opposite ways. The 1-min wrapper sends ``period=1,
    periodType=day``, narrower than any multi-session window, so its failure is short
    coverage. The daily wrapper sends ``period=20, periodType=year``, wider than any window
    this lake will ever ask for, so its failure is a response covering twenty years. A check
    that only refused short coverage would never see the second.
    """
    root = _lake(fixture_lake)
    over = {
        "candles": _minute_candles()
        + [
            bars_candle(
                CLOSE_ET + timedelta(minutes=5),
                open_=650.0,
                high=650.5,
                low=649.9,
                close=650.2,
                volume=10_000,
            )
        ]
    }

    result = _run(root, _RecordingVendor(_cassette(minute=over)), roster=_roster({"SPY": ["1m"]}))

    assert result.landed == ()
    (held,) = result.held
    assert held.finding.check == CHECK_BAR_SPAN


# -- an early close's minute reply, marketlake #1052 -------------------------------------

# The session above, declared an early close at 13:00 with the regular schedule closing at 16:00.
# Both are spelled here rather than read off ``CLOSE_ET`` or the calendar, so a rule that moved
# either constant would not move the fixture with it.
EARLY_CLOSE_ET = datetime.fromisoformat("2026-09-14T13:00:00-04:00")
REGULAR_CLOSE_ET = datetime.fromisoformat("2026-09-14T16:00:00-04:00")


def _early_close_calendar() -> FakeCalendar:
    return FakeCalendar(
        {
            SESSION: SessionTimes(
                OPEN_ET, EARLY_CLOSE_ET, early_close=True, regular_close=REGULAR_CLOSE_ET
            ),
        }
    )


def _early_close_run(root: Path, candles: list[dict], *, now: datetime = FIRST_NIGHT):
    """One ``1m`` sweep of the early-close session, replaying ``candles`` for 09:30 to 13:00.

    The recording is keyed on the window the request carries, 09:30 to the 13:00 early close,
    so a fetch that asked for the regular close instead would miss it and raise.
    """
    cassette = Cassette(
        interactions=tuple(
            bars_interactions(
                "SPY",
                MINUTE_FREQ,
                [(OPEN_ET, EARLY_CLOSE_ET, candles)],
                extended_hours=MINUTE_EXTENDED_HOURS,
            )
        )
    )
    return fetch_session_bars(
        lake_root=root,
        vendor=_RecordingVendor(cassette),
        clock=ManualClock(now),
        calendar=_early_close_calendar(),
        roster=_roster({"SPY": ["1m"]}),
        session=SESSION,
    )


def _candle_at(when: datetime) -> dict:
    return bars_candle(when, open_=650.0, high=650.5, low=649.9, close=650.2, volume=10_000)


def test_an_early_close_lands_its_session_from_a_reply_running_to_the_regular_close(
    fixture_lake: FixtureLake,
):
    """2026-11-27's reply, which the sweep held every night until marketlake #1052.

    Asked for 09:30 to the 13:00 early close with ``extended_hours=false``, Schwab's reply spanned
    390 minutes, which from the 09:30 open runs to 15:59, clipped to its regular hours. This reply
    carries a candle for each of those minutes. The 180 from 13:00 on are expected and are
    dropped, and the 210 that are left meet the ends rule: 09:30 first and 12:59 last.
    """
    root = _lake(fixture_lake)
    reply = _dense_minute_candles(OPEN_ET, REGULAR_CLOSE_ET)
    assert len(reply) == 390

    result = _early_close_run(root, reply)

    assert result.held == ()
    (landed,) = result.landed
    assert landed.freq == MINUTE_FREQ
    table = pa.parquet.read_table(_partition(root, "SPY", MINUTE_FREQ))
    assert table.num_rows == 210
    stamps = sorted(datetime.fromisoformat(ts) for ts in table.column("bar_ts").to_pylist())
    assert stamps[0] == OPEN_ET
    assert stamps[-1] == datetime.fromisoformat("2026-09-14T12:59:00-04:00")


def test_an_early_close_reply_that_stops_at_the_early_close_lands_too(fixture_lake: FixtureLake):
    """A vendor that honours the early close is not refused for leaving out the trailing hours."""
    root = _lake(fixture_lake)

    result = _early_close_run(root, _dense_minute_candles(OPEN_ET, EARLY_CLOSE_ET))

    assert result.held == ()
    assert pa.parquet.read_table(_partition(root, "SPY", MINUTE_FREQ)).num_rows == 210


@pytest.mark.parametrize(
    ("stray", "covered"),
    [
        ("2026-09-14T16:00:00-04:00", 391.0),  # at the regular close
        ("2026-09-14T16:05:00-04:00", 396.0),  # past it
        ("2026-09-14T09:29:00-04:00", 211.0),  # before the open
    ],
)
def test_an_early_close_still_refuses_a_candle_outside_the_regular_hours(
    fixture_lake: FixtureLake, stray: str, covered: float
):
    """A reply that ignored the bounds is still caught on an early close.

    Only the candles from the early close up to the regular close are expected. One at or after
    the regular close, or before the open, means the vendor did not clip to the hours the flag
    asks for, and the fetch is refused under the span check with nothing landed. The selection
    keeps such a candle, so it is the ends rule that refuses it. A candle from another session is
    the one only the bounds check sees, and the test after this drives it.
    """
    root = _lake(fixture_lake)
    reply = _dense_minute_candles(OPEN_ET, REGULAR_CLOSE_ET) + [
        _candle_at(datetime.fromisoformat(stray))
    ]

    result = _early_close_run(root, reply)

    assert result.landed == ()
    assert not _partition(root, "SPY", MINUTE_FREQ).exists()
    (held,) = result.held
    assert held.finding.check == CHECK_BAR_SPAN
    assert held.finding.event == MINUTE_FREQ
    assert held.finding.against == 210.0, "minutes requested, open to the early close"
    assert held.finding.computed == covered, "the filed span reaches the stray candle"


@pytest.mark.parametrize(
    ("stray", "covered"),
    [
        ("2026-09-11T15:59:00-04:00", 4141.0),  # the session before's last minute
        ("2026-09-15T09:30:00-04:00", 1441.0),  # the session after's first minute
    ],
)
def test_an_early_close_refuses_a_candle_from_another_session(
    fixture_lake: FixtureLake, stray: str, covered: float
):
    """A candle from a neighbouring session never reaches the selection, so the ends rule cannot
    see it. Only the bounds check does, and it still refuses the fetch.

    The filed span reaches that candle. Counted over the selection alone it would read 210
    against 210, full coverage on a bar that never landed.
    """
    root = _lake(fixture_lake)
    reply = _dense_minute_candles(OPEN_ET, REGULAR_CLOSE_ET) + [
        _candle_at(datetime.fromisoformat(stray))
    ]

    result = _early_close_run(root, reply)

    assert result.landed == ()
    (held,) = result.held
    assert held.finding.check == CHECK_BAR_SPAN
    assert (held.finding.computed, held.finding.against) == (covered, 210.0)


def test_an_early_close_reply_holding_only_its_afternoon_files_zero(fixture_lake: FixtureLake):
    """A reply of 13:00 to 15:59 alone keeps no row, so it files zero covered against 210."""
    root = _lake(fixture_lake)

    result = _early_close_run(root, _dense_minute_candles(EARLY_CLOSE_ET, REGULAR_CLOSE_ET))

    assert result.landed == ()
    (held,) = result.held
    assert held.finding.check == CHECK_BAR_SPAN
    assert (held.finding.computed, held.finding.against) == (0.0, 210.0)


def test_an_early_close_reply_missing_its_last_minute_is_still_refused(fixture_lake: FixtureLake):
    """Dropping the trailing hours does not stand in for the 12:59 candle the ends rule wants.

    The reply runs 09:30 to 15:59 with 12:59 missing, so what is left after the drop ends at
    12:58, one minute short of the early close.
    """
    root = _lake(fixture_lake)
    last_minute = datetime.fromisoformat("2026-09-14T12:59:00-04:00")
    reply = [
        candle
        for candle in _dense_minute_candles(OPEN_ET, REGULAR_CLOSE_ET)
        if candle["datetime"] != int(last_minute.timestamp() * 1000)
    ]
    assert len(reply) == 389

    result = _early_close_run(root, reply)

    assert result.landed == ()
    (held,) = result.held
    assert held.finding.check == CHECK_BAR_SPAN
    assert held.finding.computed == 209.0
    assert held.finding.against == 210.0


@pytest.mark.parametrize(
    "stray",
    [
        "2026-09-14T16:00:00-04:00",  # at the close
        "2026-09-14T13:00:00-04:00",  # inside the session, so it is kept rather than dropped
    ],
)
def test_a_regular_session_keeps_every_candle_and_refuses_one_at_the_close(stray: str):
    """On a regular session the regular close is the equity close, so nothing is dropped.

    The window builder reads the regular close off the bounds, and on a regular session it
    equals the equity close. A 16:00 candle is kept by the selection, so it moves the last stamp
    past 15:59 and the ends rule refuses the fetch. A 13:00 candle is an ordinary minute of the
    session that the selection keeps.
    """
    calendar = weekday_sessions(MONDAY)
    window = bar_window(
        MINUTE_FREQ, SessionClock(ManualClock(FIRST_NIGHT), calendar).bounds(SESSION)
    )
    assert window.regular_close == CLOSE_ET
    built = journal.bars_rows(
        {
            "candles": _dense_minute_candles(OPEN_ET, CLOSE_ET)
            + [_candle_at(datetime.fromisoformat(stray))],
            "symbol": "SPY",
            "empty": False,
        },
        ticker="SPY",
        freq=MINUTE_FREQ,
        instrument_id=1,
        fetch_ts=FIRST_NIGHT,
        fetch_end_ts=FIRST_NIGHT,
        window_start=window.start,
        window_end=window.end,
        extended_hours=window.extended_hours,
    )

    selected = bars.select_session_rows(built, window)

    assert len(selected) == len(built), "a regular session's selection dropped a candle"
    span = bars.check_bar_span(built, selected, window)
    at_close = datetime.fromisoformat(stray) == CLOSE_ET
    assert span.covers is (not at_close)
    assert span.requested == 390.0


@pytest.mark.parametrize(
    ("strays", "covered"),
    [
        # Friday 15:59 to Monday 15:59 is 3 x 1440 minutes, plus the last candle's own minute.
        (("2026-09-11T15:59:00-04:00",), 4321.0),
        # Monday 09:30 to Tuesday 09:30 is 1440 minutes, plus one.
        (("2026-09-15T09:30:00-04:00",), 1441.0),
        # Friday 15:59 to Tuesday 09:30 is 4320 + 1051 minutes, plus one.
        (("2026-09-11T15:59:00-04:00", "2026-09-15T09:30:00-04:00"), 5372.0),
    ],
)
def test_a_regular_session_files_the_span_to_a_candle_from_another_session(
    strays: tuple[str, ...], covered: float
):
    """A refused fetch on a regular session files a span that reaches the stray candle too.

    Counted over the selection alone, a full reply plus a neighbouring session's candle would file
    390 against 390, full coverage on a bar that never landed.
    """
    window = bar_window(
        MINUTE_FREQ,
        SessionClock(ManualClock(FIRST_NIGHT), weekday_sessions(MONDAY)).bounds(SESSION),
    )
    built = journal.bars_rows(
        {
            "candles": _dense_minute_candles(OPEN_ET, CLOSE_ET)
            + [_candle_at(datetime.fromisoformat(stray)) for stray in strays],
            "symbol": "SPY",
            "empty": False,
        },
        ticker="SPY",
        freq=MINUTE_FREQ,
        instrument_id=1,
        fetch_ts=FIRST_NIGHT,
        fetch_end_ts=FIRST_NIGHT,
        window_start=window.start,
        window_end=window.end,
        extended_hours=window.extended_hours,
    )

    selected = bars.select_session_rows(built, window)
    span = bars.check_bar_span(built, selected, window)

    assert len(selected) == 390
    assert (span.covers, span.covered, span.requested) == (False, covered, 390.0)


def test_a_reply_made_only_of_other_sessions_files_zero_rather_than_their_span():
    """A fetch that kept no rows files zero covered, even with candles outside the bounds.

    Counting the outside rows here would file the two neighbouring sessions' span, 5372 minutes,
    as this session's coverage.
    """
    window = bar_window(
        MINUTE_FREQ,
        SessionClock(ManualClock(FIRST_NIGHT), weekday_sessions(MONDAY)).bounds(SESSION),
    )
    built = journal.bars_rows(
        {
            "candles": [
                _candle_at(datetime.fromisoformat("2026-09-11T15:59:00-04:00")),
                _candle_at(datetime.fromisoformat("2026-09-15T09:30:00-04:00")),
            ],
            "symbol": "SPY",
            "empty": False,
        },
        ticker="SPY",
        freq=MINUTE_FREQ,
        instrument_id=1,
        fetch_ts=FIRST_NIGHT,
        fetch_end_ts=FIRST_NIGHT,
        window_start=window.start,
        window_end=window.end,
        extended_hours=window.extended_hours,
    )

    selected = bars.select_session_rows(built, window)
    span = bars.check_bar_span(built, selected, window)

    assert selected == []
    assert (span.covers, span.covered, span.requested) == (False, 0.0, 390.0)


def test_the_minute_window_carries_the_regular_close_and_the_daily_one_none():
    """The window builder reads the regular close off the bounds for ``1m`` only.

    The request still asks for the early close: the regular close rides the window and is
    never sent.
    """
    bounds = SessionClock(ManualClock(FIRST_NIGHT), _early_close_calendar()).bounds(SESSION)

    minute = bar_window(MINUTE_FREQ, bounds)
    assert (minute.start, minute.end) == (OPEN_ET, EARLY_CLOSE_ET)
    assert minute.regular_close == REGULAR_CLOSE_ET
    assert minute.reply_end == REGULAR_CLOSE_ET
    daily = bar_window(DAILY_FREQ, bounds)
    assert daily.regular_close is None
    assert daily.reply_end == daily.end


def test_a_daily_response_reaching_outside_the_bracket_is_refused(fixture_lake: FixtureLake):
    """#280 test 19 on the daily side, which is the half the ends comparison cannot reach.

    The daily wrapper sends ``period=20, periodType=year``, wider than any window this lake
    will ever ask for, so if Schwab honours it the response covers twenty years rather than
    fewer sessions. The session filter would quietly trim that to the one candle it wanted and
    land a partition off a response that ignored the bounds entirely. The bounds half of the
    check is what refuses it, and nothing else in the gate would.
    """
    root = _lake(fixture_lake)
    far_past = _daily_candle(date(2026, 8, 14), close=600.0)
    wanted = _daily_candle(SESSION)

    result = _run(root, _RecordingVendor(_cassette(daily={"candles": [far_past, wanted]})))

    assert result.landed == (), "a response ignoring the requested bounds landed a partition"
    assert not _partition(root, "SPY", DAILY_FREQ).exists()
    (held,) = result.held
    assert held.finding.check == CHECK_BAR_SPAN


def test_the_span_check_does_not_refuse_an_empty_window(fixture_lake: FixtureLake):
    """#280 test 19's carve-out, and the reason it is a carve-out.

    An empty window covers zero of its span, so a span check reaching it would refuse every
    empty response as a coverage failure and the empty-window rule would be dead code. The two
    file under different names, which is how a reader tells "the vendor sent nothing" from
    "the vendor sent less than was asked for".
    """
    root = _lake(fixture_lake)

    result = _run(root, _RecordingVendor(_cassette(daily={"candles": []})))

    (held,) = result.held
    assert held.finding.check == CHECK_BAR_RESPONSE
    assert held.finding.check != CHECK_BAR_SPAN


# -- 20. the response-level fields ------------------------------------------------------


def test_the_four_response_fields_are_dropped_and_none_overflows(fixture_lake: FixtureLake):
    """#280 test 20.

    ``symbol``, ``empty``, ``previousClose`` and ``previousCloseDate`` are response-level
    rather than per-candle, so none takes a column. If they overflowed instead, ``extra`` would
    be non-null on every bars row in the lake and the column would stop meaning "a field the
    schema does not name".

    Two of the four could not be put in front of the builder before this issue widened
    ``price_history_body``: they appear nowhere under ``tests/`` and no live recording carries
    them, because ``record.py``'s ``--bars`` takes four fields with no flag arguments. A test
    of the drop rule that could only show two of the four would pass while covering half of
    what it claimed.
    """
    root = _lake(fixture_lake)
    daily = {
        "candles": [_daily_candle()],
        "body_previous_close": 648.10,
        "body_previous_close_date": 1789012800000,
    }
    vendor = _RecordingVendor(_cassette(daily=daily))

    result = _run(root, vendor)

    assert len(result.landed) == 1
    table = pa.parquet.read_table(_partition(root, "SPY", DAILY_FREQ))
    assert table.column("extra").to_pylist() == [None]
    assert "previousClose" not in table.schema.names
    # The fixture really did carry all four, so the assertion above is about the builder
    # rather than about a body that never held them.
    body = vendor._replay._cassette.find(
        "bars", bars_params("SPY", DAILY_FREQ, start=_daily_window()[0], end=_daily_window()[1])
    ).body
    assert set(body) == {"candles", "symbol", "empty", "previousClose", "previousCloseDate"}


def test_an_unrecognized_response_field_overflows_rather_than_vanishing(
    fixture_lake: FixtureLake,
):
    """The other side of the same known-set, which is what makes it load-bearing.

    Dropping the whole response level would mean a field Schwab adds there is captured
    nowhere at all. An unrecognized one overflows onto every row instead, which is loud:
    ``extra`` non-null across a whole partition is the schema-drift signature, where a silent
    drop is nothing a reader could notice.
    """
    root = _lake(fixture_lake)
    daily = {"candles": [_daily_candle()]}
    from lake.cassette import Interaction

    start, end = _daily_window()
    body = dict({"candles": [_daily_candle()], "symbol": "SPY", "empty": False}, newVendorField=7)
    cassette = Cassette(
        interactions=(
            Interaction(
                endpoint="bars",
                params=bars_params("SPY", DAILY_FREQ, start=start, end=end),
                status=200,
                body=body,
            ),
        )
    )
    assert daily  # the default body above is what this one departs from

    _run(root, _RecordingVendor(cassette))

    table = pa.parquet.read_table(_partition(root, "SPY", DAILY_FREQ))
    assert json.loads(table.column("extra").to_pylist()[0]) == {"newVendorField": 7}


# -- 21. the order of the two checks ----------------------------------------------------


def test_a_response_missing_the_session_files_the_span_check_not_the_close_check(
    fixture_lake: FixtureLake,
):
    """#280 test 21, which is what fails if the two run in the other order.

    The close cross-check compares the candle whose stamp maps to the session, so on a
    response that dropped that session it has no candle to compare. Running it first would
    file a close-cross-check finding for a comparison that never had a bar, while the real
    cause, a response short of what was asked for, went unnamed.

    The response here carries the neighbouring session's candle, which is exactly what a check
    reading the payload rather than the selected rows would call covered.
    """
    root = _lake(fixture_lake)
    neighbour = {"candles": [_daily_candle(date(2026, 9, 15))]}

    result = _run(root, _RecordingVendor(_cassette(daily=neighbour)))

    assert result.landed == ()
    (held,) = result.held
    assert held.finding.check == CHECK_BAR_SPAN, "the close check ran on a session with no bar"
    assert held.finding.computed == 0.0 and held.finding.against == 1.0


# -- 22. the two tokens -----------------------------------------------------------------


def test_each_gate_check_files_under_its_own_token_and_the_two_differ(
    fixture_lake: FixtureLake,
):
    """#280 test 22, asserted against the constants rather than their strings.

    A test asserting the string would keep passing through a rename that left one filing site
    behind. The two tokens differing is the property: filing both gate checks under one name
    would leave a reader unable to tell a vendor that sent less than was asked for from a
    vendor whose close disagrees with the lake's own quotes.
    """
    assert CHECK_BAR_SPAN != CHECK_BAR_CLOSE

    root = _lake(fixture_lake)
    short = {"candles": _minute_candles(last=CLOSE_ET - timedelta(minutes=31))}
    drifted = {"candles": [_daily_candle(close=SETTLED_CLOSE * (1 + PER_EVENT_DIVIDEND))]}

    result = _run(
        root,
        _RecordingVendor(_cassette(minute=short, daily=drifted)),
        roster=_roster({"SPY": ["1m", "1d"]}),
    )

    filed = {finding["event"]: finding["check"] for finding in _findings(root)}
    assert filed == {MINUTE_FREQ: CHECK_BAR_SPAN, DAILY_FREQ: CHECK_BAR_CLOSE}
    assert {held.finding.check for held in result.held} == {CHECK_BAR_SPAN, CHECK_BAR_CLOSE}


# -- 23. the span is measured after the drop --------------------------------------------


def test_an_edge_candle_with_a_refused_stamp_shortens_the_span_that_is_measured(
    fixture_lake: FixtureLake,
):
    """#280 test 23.

    A candle whose stamp the epoch transform refuses never becomes a row, and one at an edge
    of the window takes that end of the coverage with it. Measuring the payload instead would
    describe a partition that was never written, and it would pass while the partition landed
    short, which is the failure the span check exists to catch arriving through the back door.

    The price is worth naming: on this branch the finding says short coverage when the cause
    was an unreadable stamp. The symptom is what is filed, not the cause.
    """
    root = _lake(fixture_lake)
    candles = _minute_candles()
    candles[-1] = dict(candles[-1], datetime=True)
    result = _run(
        root,
        _RecordingVendor(_cassette(minute={"candles": candles})),
        roster=_roster({"SPY": ["1m"]}),
    )

    assert result.landed == (), "a partition landed short of the window it recorded"
    assert not _partition(root, "SPY", MINUTE_FREQ).exists()
    (held,) = result.held
    assert held.finding.check == CHECK_BAR_SPAN
    assert held.finding.computed == 1.0, "the dropped edge candle still counted toward coverage"
    assert held.finding.against == 390.0


# -- 24. the daily selection ------------------------------------------------------------


def test_a_daily_response_lands_the_candle_whose_stamp_maps_to_the_session(
    fixture_lake: FixtureLake,
):
    """#280 test 24.

    The job selects the candle whose stamp maps to the session rather than assuming one comes
    back. The ``1d`` window is deliberately wider than the session, so a response carrying its
    neighbours is expected, and taking ``candles[0]`` would land the wrong session's bar under
    this session's date with nothing to say so.

    The stamps here are one of the two instants #362's recording caught. What the code reads
    off them is the session, which is the rule ``journal.py`` pins on the bars schema: a bar's
    session is decided by ``bar_ts``, never by when the sweep fetched it. That reading is what
    holds across the hour the stamp wanders, so selection-by-stamp is the property and the
    exact instant is not.
    """
    root = _lake(fixture_lake)
    # The neighbour comes first in the list, so an implementation taking ``candles[0]`` lands
    # the following session's bar under this session's date. Both stamps sit inside the
    # bracket, which is what makes this a selection test rather than a bounds test: a candle
    # outside the bracket is refused by the span check's other half.
    after = _daily_candle(date(2026, 9, 15), close=700.0)
    wanted = _daily_candle(SESSION, close=SETTLED_CLOSE)

    result = _run(root, _RecordingVendor(_cassette(daily={"candles": [after, wanted]})))

    (landed,) = result.landed
    assert landed.rows == 1, "more than the session's own candle landed"
    table = pa.parquet.read_table(_partition(root, "SPY", DAILY_FREQ))
    row = table.to_pylist()[0]
    assert row["close"] == SETTLED_CLOSE, "the first candle landed rather than the session's"
    assert bars.daily_session_of(row["bar_ts"]) == SESSION


@pytest.mark.parametrize(
    ("before", "at"),
    [
        ("2026-09-14T17:59:59-04:00", "2026-09-14T18:00:00-04:00"),
        ("2027-01-14T17:59:59-05:00", "2027-01-14T18:00:00-05:00"),
    ],
    ids=["daylight", "standard"],
)
def test_a_daily_stamp_names_the_next_session_from_six_in_the_evening(before: str, at: str):
    """The day boundary a daily stamp is read by is 18:00 Eastern, in both seasons.

    Marketlake #380 placed it after the latest stamp a candle carries inside its own session, the
    16:00 close, and before the earliest one on the evening before, UTC midnight at 19:00 EST. At
    18:00 the stamp's UTC date is still its own, so a reading that took the UTC date fails here too.
    The stamps are spelled with literal offsets rather than built from
    ``DAILY_STAMP_ROLLOVER_HOUR``, so moving the constant fails here. A minute stamp keeps its own
    Eastern date at the same instant, because a minute candle can sit at 19:59.
    """
    day = date.fromisoformat(before[:10])
    as_utc = [datetime.fromisoformat(stamp).astimezone(UTC).isoformat() for stamp in (before, at)]
    close = datetime.fromisoformat(f"{before[:10]}T16:00:00{before[19:]}").astimezone(UTC)

    assert bars.daily_session_of(close.isoformat()) == day, "a close stamp named the next session"
    assert bars.daily_session_of(as_utc[0]) == day
    assert bars.daily_session_of(as_utc[1]) == day + timedelta(days=1)
    assert bars.bar_session(as_utc[1], DAILY_FREQ) == day + timedelta(days=1)
    assert bars.bar_session(as_utc[1], MINUTE_FREQ) == day
    assert bars.session_of(as_utc[1]) == day


def test_a_daily_stamp_the_evening_before_lands_under_the_next_session(fixture_lake: FixtureLake):
    """The boundary, driven through the sweep rather than only through the helper.

    UTC midnight on the session is 20:00 Eastern the evening before, which is one of the
    conventions marketlake #380 lists. The stamp's own Eastern date is the day before the
    session, so a reading without the boundary lands nothing.
    """
    evening = datetime.fromisoformat("2026-09-13T20:00:00-04:00")
    assert evening.astimezone(UTC).date() == SESSION

    root = _lake(fixture_lake)
    candle = bars_candle(evening, open_=645.0, high=651.0, low=644.0, close=SETTLED_CLOSE, volume=1)
    result = _run(root, _RecordingVendor(_cassette(daily={"candles": [candle]})))

    (landed,) = result.landed
    assert landed.session == SESSION and landed.rows == 1


# The first standard-time week after 2026-11-01, where marketlake #380's slip first reaches the
# live sweep. Monday's bracket runs from Sunday's date to Tuesday's. Since marketlake #962 Monday's
# bar is fetched on Monday evening, when the response holds no Tuesday candle, so a response
# carrying Tuesday's candle beside Monday's arises on a retry of a Monday the gate or the span
# check held, run after Tuesday has traded. That retry is the case this fixture builds.
WINTER_MONDAY = date(2026, 11, 2)


@pytest.mark.parametrize(
    ("tuesday_utc_hour", "tuesday_close"),
    [(5, 700.0), (4, SETTLED_CLOSE * (1 + 1e-4))],
    ids=["stall", "next-session-candle"],
)
def test_a_standard_time_daily_stamp_at_the_daylight_offset_lands_under_its_own_session(
    fixture_lake: FixtureLake, tuesday_utc_hour: int, tuesday_close: float
):
    """Marketlake #380: 04:00 UTC in standard time is 23:00 the evening before, and still names
    its own session.

    Monday's candle is stamped at the daylight offset's midnight, out of season. Read by its own
    Eastern date it names Sunday, and the two cases are the two ways that went wrong.

    1. ``stall``: Tuesday's candle carries the usual 05:00 UTC stamp, so Monday has no candle and
       the span check refuses. Nothing lands, every night.
    2. ``next-session-candle``: Tuesday's candle slips the same way, so it reads as Monday's, the
       span check covers, and its close sits inside ``CLOSE_CROSS_TOLERANCE`` of Monday's 16:15
       quote. Tuesday's bar lands in Monday's partition and no gate refuses it.

    Both carry Wednesday's candle too, stamped 04:00 UTC, which is 23:00 Tuesday, the bracket's
    last date. A retry after Wednesday trades can receive it from a vendor clipping by the stamp's
    own date. It names Wednesday and still sits on Tuesday's date, so it is not the bounds ignored.

    The window and the quote minute are spelled as literals in standard time, so a test that
    moved with the production window builder could not pass here by accident.
    """
    quotes = {("SPY", WINTER_MONDAY): [_quote_row(WINTER_MONDAY, minute="21:15")]}
    root = _lake(fixture_lake, quotes=quotes)
    monday = bars_candle(
        datetime(2026, 11, 2, 4, 0, tzinfo=UTC),
        open_=645.0,
        high=651.0,
        low=644.0,
        close=SETTLED_CLOSE,
        volume=1,
    )
    tuesday = bars_candle(
        datetime(2026, 11, 3, tuesday_utc_hour, 0, tzinfo=UTC),
        open_=651.0,
        high=702.0,
        low=650.0,
        close=tuesday_close,
        volume=1,
    )
    start = datetime.fromisoformat("2026-11-01T09:30:00-05:00")
    end = datetime.fromisoformat("2026-11-03T16:00:00-05:00")
    wednesday = bars_candle(
        datetime(2026, 11, 4, 4, 0, tzinfo=UTC),
        open_=700.0,
        high=703.0,
        low=699.0,
        close=701.0,
        volume=1,
    )
    candles = [monday, tuesday, wednesday]
    cassette = Cassette(
        interactions=tuple(bars_interactions("SPY", DAILY_FREQ, [(start, end, candles)]))
    )

    result = fetch_session_bars(
        lake_root=root,
        vendor=_RecordingVendor(cassette),
        clock=ManualClock(datetime(2026, 11, 5, 0, 0, tzinfo=UTC)),
        calendar=weekday_sessions(WINTER_MONDAY),
        roster=_roster({"SPY": ["1d"]}),
        session=WINTER_MONDAY,
    )

    (landed,) = result.landed
    assert landed.session == WINTER_MONDAY and landed.rows == 1
    table = pa.parquet.read_table(_partition(root, "SPY", DAILY_FREQ, WINTER_MONDAY))
    assert table.column("close").to_pylist() == [SETTLED_CLOSE], "Tuesday's candle landed"


def test_a_candle_with_no_stamp_at_all_lands_no_row_either(fixture_lake: FixtureLake):
    """An absent stamp is the vendor sending nothing rather than something unusable.

    The transform returns ``None`` for it rather than raising, so it reaches the builder by a
    different path than a refused stamp does and needs its own refusal. It costs the row for
    the same reason: ``bar_ts`` is non-null, and ``pq.write_table`` refuses a table rather than
    a row, so one such candle would cost the whole partition's write.
    """
    stampless = {key: value for key, value in _daily_candle().items() if key != "datetime"}
    root = _lake(fixture_lake)

    result = _run(
        root,
        _RecordingVendor(_cassette(daily={"candles": [stampless, _daily_candle()]})),
    )

    (landed,) = result.landed
    assert landed.rows == 1
    table = pa.parquet.read_table(_partition(root, "SPY", DAILY_FREQ))
    assert table.column("bar_ts").null_count == 0


# -- the recorded convention ------------------------------------------------------------


def test_the_recorded_daily_stamps_each_name_their_own_eastern_session():
    """Marketlake #362: the daily convention, held against a recording rather than a guess.

    Nearly every daily fixture in this module stamps 05:00 UTC through ``_daily_candle``, the
    stamp every landed bar carries. This test replays the recording that first showed the
    convention, so what the suite rests on is an observed fact.

    ``tests/cassettes/spy_daily.json`` is sanitized rather than raw, which is the rule
    ``lake.record`` states twice: a recording from a real account is not committed, and a
    committed cassette is synthetic or sanitized. The two ``datetime`` stamps are the observed
    fact and are kept exactly. The prices around them are synthesized, the headers are trimmed
    to the one the other three cassettes keep, and ``token_mint_time`` is theirs.

    Two properties are asserted, and the second is why the first is worth a test.

    1. Each stamp names its own session through ``daily_session_of``, so the daily reading is
       right on real stamps and not only on the fixture's.
    2. The two stamps are 23 hours apart, not 24, and only one of them is midnight. Both are
       local midnight under *different* UTC offsets, one standard and one daylight, in a month
       that is daylight throughout, so the vendor's offset is not dependable. Mirrored into
       standard-time season the same slip crosses the Eastern date backwards, which is why
       marketlake #380 gave the daily reading its 18:00 boundary.

    **Which session each stamp names came from outside the recording, and the expectation below
    is not read off ``session_of``.** Two candles alone do not separate a stamp naming the
    session it opens from one naming the session before it, because the neighbour that would
    tell them apart fell outside the requested bracket under either reading. The first candle's
    values were crossed against a second vendor's SPY daily bar, which agrees to every decimal
    and stamps it on 2026-09-15, and that cross-check is recorded on #362. The prices here are
    synthesized, so this test cannot redo that cross-check and does not claim to.

    **This test cannot catch a reading that took the UTC date, and no daily recording could.**
    A stamp at 00:00 or 01:00 Eastern is 04:00 or 05:00 the same day in UTC, so both readings
    give the same answer on every candle here. What separates the daily reading from the UTC
    date is the hours between 18:00 Eastern and UTC midnight, which
    ``test_a_daily_stamp_names_the_next_session_from_six_in_the_evening`` drives.
    """
    vendor = CassetteVendor(load_cassette(CASSETTES / "spy_daily.json"))
    start = datetime.fromisoformat("2026-09-15T04:00:00+00:00")
    end = datetime.fromisoformat("2026-09-17T04:00:00+00:00")

    response = vendor.get_daily_bars("SPY", start=start, end=end)
    rows = journal.bars_rows(
        response.body,
        ticker="SPY",
        freq=DAILY_FREQ,
        instrument_id=None,
        fetch_ts=RECORDED_AT,
        fetch_end_ts=None,
        window_start=start,
        window_end=end,
        extended_hours=None,
    )

    sessions = [bars.daily_session_of(str(row["bar_ts"])) for row in rows]
    assert sessions == [date(2026, 9, 15), date(2026, 9, 16)], (
        "a recorded daily stamp did not name its own Eastern session"
    )

    stamps = [datetime.fromisoformat(str(row["bar_ts"])) for row in rows]
    assert stamps[1] - stamps[0] == timedelta(hours=23), "the recorded stamps were 24 apart"
    eastern = [stamp.astimezone(MARKET_TZ) for stamp in stamps]
    assert [(when.hour, when.minute) for when in eastern] == [(1, 0), (0, 0)], (
        "the recorded stamps were not the observed 01:00 and 00:00 Eastern"
    )


def _next_session_rows(*, close_price: float) -> list[dict]:
    """FOLLOWING's two close rows, both carrying ``close_price``.

    The 16:00 ``spot_close`` row is the one the gate before marketlake #618 read, so a fixture
    carrying it lets that gate make its comparison rather than abandoning the day for want of a
    row. A test that reverts the gate then fails on the comparison its docstring names.
    """
    return [
        _quote_row(FOLLOWING, close_price=close_price, close_tag="spot_close", minute="20:00"),
        _quote_row(FOLLOWING, close_price=close_price),
    ]


def test_the_close_is_read_off_the_session_itself_rather_than_the_next_one(
    fixture_lake: FixtureLake,
):
    """Marketlake #618's ex-date case, with the live lake's own SPY 2026-09-17 figures.

    This test asserted the opposite until #618. The next session's ``close_price`` is the
    previous close as the exchange republishes it, and on an ex-dividend date that is the close
    less the dividend: SPY's 2026-09-18 rows carry 760.711166, which is 762.6 less the 1.88883
    going ex that day. The vendor's close and the session's own 16:15 quote both read 762.6. A
    gate reading the next session holds this bar, and one reading the session lands it.
    """
    root = _lake(
        fixture_lake,
        quotes={
            ("SPY", SESSION): [_quote_row(SESSION, captured=762.6)],
            ("SPY", FOLLOWING): _next_session_rows(close_price=760.711166),
        },
    )

    result = _run(
        root, _RecordingVendor(_cassette(daily={"candles": [_daily_candle(close=762.6)]}))
    )

    assert result.held == (), "the gate compared against the dividend-adjusted previous close"
    assert len(result.landed) == 1


def test_the_close_is_the_regular_last_price_on_the_1615_row(fixture_lake: FixtureLake):
    """Which row and which column, and each of the two wrong answers disagrees with the bar.

    The 16:00 ``spot_close`` row is still moving: on QQQ 2026-09-14 it and the 16:15 row carry
    the same print timestamp with prices of 709.26 and 709.18. ``last`` carries extended-hours
    trades by 16:15, 760.73 against a 760.88 close on SPY 2026-09-14. So here the 16:00 row
    carries 640.0, every row's ``last`` is the fixture's 649.0, and only the 16:15
    ``regular_market_last_price`` matches the bar's 650.0. Both wrong readings are more than the
    tolerance away, so reading either holds the bar.
    """
    root = _lake(
        fixture_lake,
        quotes=_sealed(
            "SPY",
            session_rows={
                "SPY": [
                    _quote_row(SESSION, captured=640.0, close_tag="spot_close", minute="20:00"),
                    _quote_row(SESSION, captured=SETTLED_CLOSE),
                ]
            },
        ),
    )

    result = _run(root, _RecordingVendor(_cassette()))

    assert result.held == ()
    assert len(result.landed) == 1


def test_a_bar_adjusted_for_a_split_is_held_even_when_the_next_session_agrees(
    fixture_lake: FixtureLake,
):
    """The failure the close cross-check exists to catch, which the old reference let through.

    A vendor that retroactively adjusts its history for a 2-for-1 split serves the pre-split
    session's close halved. The next session's ``close_price`` is the previous close republished
    on the split's ex-date, adjusted the same way, so a gate reading it agreed with the adjusted
    bar and landed it. The session's own 16:15 quote was sealed before any adjustment existed, so
    it disagrees by half. No split has happened in the live lake, so this is the case the fixture
    has to supply. Marketlake #618.
    """
    root = _lake(
        fixture_lake,
        quotes={
            ("SPY", SESSION): [_quote_row(SESSION, captured=762.6)],
            ("SPY", FOLLOWING): _next_session_rows(close_price=381.3),
        },
    )
    vendor = _RecordingVendor(_cassette(daily={"candles": [_daily_candle(close=381.3)]}))

    result = _run(root, vendor)

    assert result.landed == (), "a split-adjusted bar landed"
    (held,) = result.held
    assert held.finding.check == CHECK_BAR_CLOSE
    assert held.finding.computed == 381.3
    assert held.finding.against == 762.6
    assert len(vendor.calls) == 1


def test_an_unreadable_stamp_at_the_reference_minute_is_filed_rather_than_counted(
    fixture_lake: FixtureLake,
):
    """A 16:15 row whose ``snap_ts`` cannot be read is the lake contradicting its writer.

    The loader answers a minute read over such a partition with ``SnapAbsent`` and names the
    stamps it could not read. Counted as an absence, the ticker-day would sit in the nightly's
    ``INFO`` census for ever with the detail thrown away. The tag read before marketlake #618
    raised a bare ``LoadError`` for the same row and the walk filed it, and this keeps that.
    """
    row = _quote_row(SESSION)
    row["snap_ts"] = f"{SESSION.isoformat()}T20:15:00"
    root = _lake(fixture_lake, quotes=_sealed("SPY", session_rows={"SPY": [row]}))
    vendor = _RecordingVendor(_cassette())

    result = _run(root, vendor)

    assert result.abandoned == () and result.unsettled == ()
    (held,) = result.held
    assert held.finding.check == CHECK_BAR_CLOSE
    assert (held.finding.exception or "").startswith("SnapAbsent")
    assert vendor.calls == []


def test_the_walk_reads_the_sessions_own_minute_when_the_next_one_closes_early(
    fixture_lake: FixtureLake,
):
    """The minute comes from the session's bounds, not the following session's.

    A regular session followed by an early close, like the Wednesday before Thanksgiving, has
    two plausible minutes in reach: its own 16:15 and the next day's 13:15. Only a walk test can
    tell which one the walk passes, because the unit test of ``_reference_minute`` takes the
    bounds it is handed. The session here carries 640.0 at 13:15 Eastern and 650.0 at 16:15, and
    the bar closes at 650.0, so reading the wrong minute holds it.
    """
    calendar = FakeCalendar(
        {
            SESSION: SessionTimes(OPEN_ET, CLOSE_ET),
            FOLLOWING: SessionTimes(
                datetime.fromisoformat("2026-09-15T09:30:00-04:00"),
                datetime.fromisoformat("2026-09-15T13:00:00-04:00"),
                early_close=True,
            ),
        }
    )
    decoy = _quote_row(SESSION, captured=640.0, minute="17:15")
    root = _lake(
        fixture_lake,
        quotes=_sealed("SPY", session_rows={"SPY": [decoy, _quote_row(SESSION)]}),
    )

    result = fetch_session_bars(
        lake_root=root,
        vendor=_RecordingVendor(_cassette()),
        clock=ManualClock(FIRST_NIGHT),
        calendar=calendar,
        roster=_roster({"SPY": ["1d"]}),
        session=SESSION,
    )

    assert result.held == (), "the walk read the following session's early-close minute"
    assert len(result.landed) == 1


def test_the_reference_minute_is_the_option_close_the_calendar_names():
    """The minute the gate reads comes from the session's bounds, so an early close moves it.

    A regular session's option close is 16:15 Eastern, and the day after Thanksgiving closes at
    13:00, so its option close is 13:15. 2026-11-27 is also in standard time, which is what makes
    the Eastern conversion visible: the same instant is 18:15 in UTC.
    """
    early = date(2026, 11, 27)
    calendar = FakeCalendar(
        {
            SESSION: SessionTimes(OPEN_ET, CLOSE_ET),
            early: SessionTimes(
                datetime.fromisoformat("2026-11-27T09:30:00-05:00"),
                datetime.fromisoformat("2026-11-27T13:00:00-05:00"),
                early_close=True,
            ),
        }
    )
    clock = SessionClock(ManualClock(FIRST_NIGHT), calendar)

    assert bars._reference_minute(clock.bounds(SESSION)) == "16:15"
    assert bars._reference_minute(clock.bounds(early)) == "13:15"


def test_a_session_the_lake_never_sealed_is_unsettled_even_when_the_next_one_is_sealed(
    fixture_lake: FixtureLake,
):
    """Which manifest entry separates waiting from giving up, after marketlake #618.

    The split exists because a manifest entry is the lake's own evidence that it sealed a
    session, and it has to be asked of the partition the gate reads. That is the session itself
    now. Here the next session is sealed and the session is not, which is the shape a compaction
    the machine slept through leaves, and launchd runs the missed job on the next wake. So the bar
    is ``unsettled`` under the class the read raised, not abandoned. Asking the next session's
    entry, as the walk did when that was the partition read, calls it a permanent loss. Since
    marketlake #962 nothing in the walk asks about the next session at all, and this keeps a
    later change from bringing that question back on the wrong side.
    """
    root = _lake(fixture_lake, quotes={("SPY", FOLLOWING): [_quote_row(FOLLOWING)]})
    vendor = _RecordingVendor(_cassette())

    result = _run(root, vendor)

    assert result.unsettled == (GateSkip("SPY", DAILY_FREQ, SESSION, "PartitionAbsent"),)
    assert result.abandoned == ()
    assert vendor.calls == []


def test_a_daily_response_carrying_no_candle_for_the_session_lands_no_row(
    fixture_lake: FixtureLake,
):
    """#280 test 24's second half.

    A response carrying none for the session lands no row for it, which is the span check
    refusing rather than a zero-row partition satisfying the skip forever.
    """
    root = _lake(fixture_lake)
    others = {"candles": [_daily_candle(date(2026, 9, 15))]}

    result = _run(root, _RecordingVendor(_cassette(daily=others)))

    assert result.landed == ()
    assert not _partition(root, "SPY", DAILY_FREQ).exists()
    assert result.held[0].finding.check == CHECK_BAR_SPAN


# -- the review's findings, each held ---------------------------------------------------


def test_a_close_of_record_that_disagrees_is_contained_to_its_ticker(fixture_lake: FixtureLake):
    """A disagreement holds the bar rather than ending the run, and is still filed.

    The close of record is one cycle and still more than one row when the partition holds two
    spellings of that instant. Those rows have to agree, and a disagreement raises rather than
    taking the first, because taking the first lets the file's own row order decide what a bar
    is judged against. What it must not do is escape: a bare ``ValueError`` falls through the
    walk's catch, which names only what this job contains, and ends the run on a traceback with
    no report at all while every later ticker loses its bars.

    **This is the one marketlake #434 must not turn into a counted skip, and the assertions say
    both halves.** A disagreement is not an absent close. It says one sealed ticker-day carries
    two values at its reference minute, which is this lake's own corruption, and nothing else
    looks for it: no battery check covers it and ``lake.bars`` is the only module reading the
    column for consistency. Folded into ``abandoned`` it would have left
    ``Nightly.disagreements`` reading zero on the night it appeared, since that count sums the
    pieces' held findings, and the sweep's one abandoned line counts the reasons rather than
    naming any entry, so a class appearing for the first time moves a census the reader can see.

    The request is still saved, which is all #434 asked for. A gate whose reference is ambiguous
    cannot pass either, so the finding is filed without a fetch.
    """
    root = _lake(
        fixture_lake,
        quotes=_sealed(
            "SPY",
            "QQQ",
            session_rows={
                "SPY": [_quote_row(SESSION, captured=650.0), _quote_row(SESSION, captured=650.01)]
            },
        ),
        master=_master(("SPY", "QQQ")),
    )

    vendor = _RecordingVendor(_cassette(tickers=("SPY", "QQQ")))
    result = _run(root, vendor, roster=_roster({"SPY": ["1d"], "QQQ": ["1d"]}))

    (held,) = result.held
    assert held.finding.symbol == "SPY"
    assert held.finding.check == CHECK_BAR_CLOSE
    assert "CloseOfRecordDisagrees" in (held.finding.exception or "")
    # The message names the session whose rows disagree, which is the session read since
    # marketlake #618 rather than the one after it.
    assert f"the {SESSION.isoformat()} close of record" in (held.finding.exception or "")
    assert held.filed_at is not None, "the lake's own corruption was not written down"
    assert [f["check"] for f in _findings(root)] == [CHECK_BAR_CLOSE]
    assert result.unsettled == () and result.abandoned == (), (
        "a disagreement was counted as a missing close of record"
    )
    assert [call["symbol"] for call in vendor.calls] == ["QQQ"], (
        "a disagreement the walk can read before the fetch still spent the request"
    )
    assert result.attempted == 1, "a ticker-day that reached no vendor was counted attempted"
    assert [landed.ticker for landed in result.landed] == ["QQQ"]


def test_a_null_or_nan_close_is_an_absence_rather_than_a_disagreement(fixture_lake: FixtureLake):
    """A null is not a competing answer, and a NaN is not a figure.

    A partition sealed before the reference column carried a value would otherwise read as a
    disagreement with the one row that does carry it. A NaN never equals itself, so two rows
    carrying one would read as two answers. Either way the comparison is left with no number
    and the bar is held for a missing input, which is what a missing column already gives.
    """
    root = _lake(
        fixture_lake,
        quotes=_sealed(
            "SPY",
            session_rows={
                "SPY": [_quote_row(SESSION, captured=None), _quote_row(SESSION, captured=650.0)]
            },
        ),
    )

    result = _run(root, _RecordingVendor(_cassette()))

    assert len(result.landed) == 1, "a null beside a real figure read as a disagreement"
    assert result.held == ()

    nan_root = _lake(
        FixtureLake(root.parent / "nanlake"),
        quotes=_sealed(
            "SPY",
            session_rows={
                "SPY": [
                    _quote_row(SESSION, captured=float("nan")),
                    _quote_row(SESSION, captured=float("nan")),
                ]
            },
        ),
    )
    nan_vendor = _RecordingVendor(_cassette())
    nan_result = _run(nan_root, nan_vendor)
    assert nan_result.landed == ()
    assert nan_result.held == ()
    # Two NaNs leave the set empty rather than holding two answers, so the read returns ``None``
    # and raises nothing. That is the outcome with no exception class to name, which is what
    # ``CLOSE_VALUE_ABSENT`` is the token for.
    assert nan_result.abandoned == (GateSkip("SPY", DAILY_FREQ, SESSION, CLOSE_VALUE_ABSENT),)
    # Spelled out once rather than imported. Every other assertion compares the constant against
    # itself, so renaming it would have moved the token that reaches the nightly file, the digest
    # and the dashboard without failing anything.
    assert str(nan_result.abandoned[0]) == f"SPY 1d {SESSION.isoformat()}: CloseValueAbsent"
    assert nan_vendor.calls == [], "a NaN reached the comparison as a figure"


def test_a_retyped_vendor_close_holds_the_bar_rather_than_ending_the_run(
    fixture_lake: FixtureLake,
):
    """Reading a retyped close is not this job handing the seam a bad argument.

    So it reads as no figure and the check holds the bar for a missing input, rather than
    ending the run on a traceback and costing every ticker after it.
    """
    root = _lake(fixture_lake)
    retyped = dict(_daily_candle(), close="n/a")

    result = _run(root, _RecordingVendor(_cassette(daily={"candles": [retyped]})))

    assert result.landed == ()
    (held,) = result.held
    assert held.finding.check == CHECK_BAR_CLOSE
    assert held.finding.computed is None


def test_a_retyped_candle_field_is_contained_to_its_ticker(fixture_lake: FixtureLake):
    """A vendor retyping a candle field costs one ticker-day, not the rest of the run.

    The batch build refuses the value, which is the right refusal on this surface: routing
    exists to keep a perishable capture minute, and a bars partition is re-fetchable. But the
    refusal has to be contained, or the loud failure costs every ticker after it rather than
    costing a re-run, which is the opposite of what the module promises.
    """
    root = _lake(
        fixture_lake,
        quotes=_sealed("SPY", "QQQ"),
        master=_master(("SPY", "QQQ")),
    )
    retyped = dict(_daily_candle(), volume="70000000")
    start, end = _daily_window()
    from lake.cassette import Interaction

    interactions = [
        Interaction(
            endpoint="bars",
            params=bars_params("SPY", DAILY_FREQ, start=start, end=end),
            status=200,
            body={"candles": [retyped], "symbol": "SPY", "empty": False},
        ),
        *bars_interactions("QQQ", DAILY_FREQ, [(start, end, [_daily_candle()])]),
    ]

    result = _run(
        root,
        _RecordingVendor(Cassette(interactions=tuple(interactions))),
        roster=_roster({"SPY": ["1d"], "QQQ": ["1d"]}),
    )

    assert [landed.ticker for landed in result.landed] == ["QQQ"], "one retyped field ended the run"
    (held,) = result.held
    assert held.finding.symbol == "SPY"


def test_a_candle_field_sharing_a_response_level_name_still_overflows(
    fixture_lake: FixtureLake,
):
    """Each level is measured against its own known-set, not against one union of the two.

    Unioning them reads as the same rule and is not. A candle carrying ``symbol`` would be
    measured against the response's set and dropped silently, and a response carrying
    ``volume`` would be measured against the candle's set and dropped too. Those are the names
    most likely to signal a real vendor change, so they are exactly the ones that must not go
    quiet.
    """
    root = _lake(fixture_lake)
    odd_candle = dict(_daily_candle(), symbol="XYZ")
    start, end = _daily_window()
    from lake.cassette import Interaction

    cassette = Cassette(
        interactions=(
            Interaction(
                endpoint="bars",
                params=bars_params("SPY", DAILY_FREQ, start=start, end=end),
                status=200,
                body={
                    "candles": [odd_candle],
                    "symbol": "SPY",
                    "empty": False,
                    "volume": 999,
                },
            ),
        )
    )

    _run(root, _RecordingVendor(cassette))

    table = pa.parquet.read_table(_partition(root, "SPY", DAILY_FREQ))
    overflow = json.loads(table.column("extra").to_pylist()[0])
    assert overflow == {"symbol": "XYZ", "volume": 999}


def test_a_refused_daily_fetch_files_a_pair_that_is_not_full_coverage(
    fixture_lake: FixtureLake,
):
    """A held fetch must not file "1.0 against 1.0".

    The typed pair exists to say what the check measured. Setting covered from the selected
    rows alone would report full coverage on a bar that never landed, and a reader could not
    tell a bounds violation from a coverage failure.
    """
    root = _lake(fixture_lake)
    far_past = _daily_candle(date(2026, 8, 14), close=600.0)

    result = _run(root, _RecordingVendor(_cassette(daily={"candles": [far_past, _daily_candle()]})))

    (held,) = result.held
    assert held.finding.check == CHECK_BAR_SPAN
    assert held.finding.against == 1.0
    assert held.finding.computed is not None and held.finding.computed > 1.0


def test_one_frequency_named_twice_is_fetched_once(fixture_lake: FixtureLake):
    """A roster is free to name a frequency twice, and the run must not spend two requests.

    The manifest is read once before the walk, so the second pass would not see the first
    one's entry: the partition would be written twice and manifested twice for one path.
    """
    root = _lake(fixture_lake)
    vendor = _RecordingVendor(_cassette())

    result = _run(root, vendor, roster=_roster({"SPY": ["1d", "1d"]}))

    assert len(vendor.calls) == 1
    assert len(result.landed) == 1
    rel = _partition(root, "SPY", DAILY_FREQ).relative_to(root).as_posix()
    assert len(_entries(root, rel)) == 1


def test_a_bad_frequency_on_a_disabled_ticker_does_not_halt_the_run(
    fixture_lake: FixtureLake,
):
    """The refusal covers exactly the entries the walk would fetch, and no more.

    Checking the whole roster reaches past this run's scope: a stale ``bars:`` line on a
    retired ticker, which nothing here would ever fetch, would halt the nightly run every
    night until someone edited a file for a ticker that is not being captured.
    """
    root = _lake(fixture_lake)
    roster = _roster({"SPY": ["1d"], "OLD": ["5m"]}, enabled={"OLD": False})

    result = _run(root, _RecordingVendor(_cassette()), roster=roster)

    assert len(result.landed) == 1
    # An enabled ticker carrying the same frequency is still refused, so the narrowing did not
    # delete the rule.
    with pytest.raises(UnsupportedBarFreq):
        _run(root, _RecordingVendor(_cassette()), roster=_roster({"SPY": ["1d"], "NEW": ["5m"]}))


def test_a_vendor_failure_files_under_the_response_token_not_the_close_one(
    fixture_lake: FixtureLake,
):
    """The token follows the cause rather than being one name for every contained failure.

    A vendor that refused the request never reached the gate, so filing it under the close
    cross-check would tell an operator the close disagreed when no close was ever read.
    """
    root = _lake(fixture_lake)
    vendor = _RecordingVendor(_cassette(), fail_with={"SPY": VendorError("refused")})

    result = _run(root, vendor)

    (held,) = result.held
    assert held.finding.check == CHECK_BAR_RESPONSE
    assert held.finding.check != CHECK_BAR_CLOSE


def test_the_span_check_refuses_to_answer_for_an_empty_candle_list():
    """The check is defined over a non-empty list, which is #333's own rule.

    An empty window covers zero of its span, so a check reaching one would refuse every empty
    response as a coverage failure and the empty-window rule that owns that case would be dead
    code. The caller refuses an empty response first, and this refuses loudly rather than
    quietly answering for a case it does not decide.
    """
    from lake.session import SessionClock

    bounds = SessionClock(ManualClock(FIRST_NIGHT), weekday_sessions(MONDAY)).bounds(SESSION)
    with pytest.raises(ValueError, match="non-empty"):
        bars.check_bar_span([], [], bar_window(MINUTE_FREQ, bounds))


def test_the_daily_margin_is_an_argument_the_window_builder_reads():
    """The bracket's width is a parameter rather than a literal, so a caller can vary it.

    marketlake #362 recorded the daily stamp and decided against narrowing the default, for the
    two reasons ``DAILY_WINDOW_MARGIN`` gives: the stamp wanders by an hour between sessions,
    and ``check_bar_span`` refuses on any row outside the bracket, so a tighter one turns a
    neighbour's candle into a refused fetch. The parameter stays because the validation battery
    asks the same question at other widths, the way the close tolerance below is an argument
    for the same reason.
    """
    from lake.session import SessionClock

    bounds = SessionClock(ManualClock(FIRST_NIGHT), weekday_sessions(MONDAY)).bounds(SESSION)
    narrowed = bar_window(DAILY_FREQ, bounds, margin=timedelta(hours=6))
    assert narrowed.start == OPEN_ET - timedelta(hours=6)
    assert narrowed.end == CLOSE_ET + timedelta(hours=6)


def test_the_daily_check_refuses_a_bracket_read_back_as_instants():
    """marketlake #416, the mechanism, against the shape the first live run measured.

    The bracket for a Tuesday starts a day before the 09:30 open, so it starts at 09:30 on the
    Monday. Schwab clips a daily response to the calendar dates its bounds fall on rather than to
    the instants, so Monday's own candle comes back stamped near Eastern midnight, hours before
    the requested instant and on the same date. Read back as an instant, that candle is outside
    the bracket and the fetch is refused. Five of seven sessions refused exactly that way on
    2026-09-16, and the two that passed had a Sunday and Labor Day as their bracket's start date,
    so no candle existed there to come back.

    The instant comparison is applied inline rather than described, so this asserts the defect
    rather than asserting around it. Reverting the daily branch of ``check_bar_span`` makes the
    two verdicts equal and the first assertion fails.
    """
    from lake.session import SessionClock

    session = date(2026, 9, 15)
    bounds = SessionClock(ManualClock(SECOND_NIGHT), weekday_sessions(MONDAY)).bounds(session)
    window = bar_window(DAILY_FREQ, bounds)
    # What the run received: the previous session's candle, the session's own, and the next
    # session's, each stamped at 01:00 Eastern of its own date.
    built = [
        {"bar_ts": f"2026-09-{day}T01:00:00-04:00", "close": close}
        for day, close in (("14", 651.0), ("15", 652.0), ("16", 653.0))
    ]

    selected = bars.select_session_rows(built, window)
    span = bars.check_bar_span(built, selected, window)
    assert span.covers is True, "the daily check still reads its bracket back as instants"
    assert (span.covered, span.requested) == (1.0, 1.0)
    assert [row["close"] for row in selected] == [652.0], "the wrong session's candle was kept"

    # The comparison the shipped code made, spelled out. The run filed exactly this pair for SPY
    # and QQQ on 2026-09-15.
    outside = [row for row in built if not window.start <= bars._instant(row) < window.end]
    assert [row["close"] for row in outside] == [651.0]
    assert float(len({bars.daily_session_of(str(row["bar_ts"])) for row in built})) == 3.0


def test_daily_containment_does_not_rest_on_the_vendors_own_day_boundary():
    """Why the fix is a date comparison rather than a bracket aligned to midnight.

    Aligning the bracket to Eastern midnight would also have covered all seven sessions, and it
    is the weaker fix. It leaves the comparison an instant one and moves the bracket's start onto
    a day boundary, which is the one place the vendor's own boundary has to be guessed. The seven
    observations cannot identify that boundary: a date-clipping vendor reproduces every filed
    number at any offset from UTC-5 through UTC+3, because the old bracket started far enough
    inside its first date that no offset could reach it. #362 measured stamps at both 00:00 and
    01:00 Eastern in a month that is daylight throughout, so the vendor's offset is not
    dependable, which ``DAILY_WINDOW_MARGIN`` said before this issue and still says.

    Measured over those nine candidate boundaries, an aligned bracket read on instants covers all
    seven under one and four of seven under the other eight. A date comparison covers all seven
    under all nine, and asks the vendor for nothing it was not already asked for.

    This holds the property that buys: every candle whose stamp names a session on the bracket's
    first or last Eastern date is contained, whatever hour the vendor chose to stamp it at. A stamp
    names its session by ``DAILY_STAMP_ROLLOVER_HOUR`` since marketlake #380, so a neighbour stamped
    the evening before its own date is contained too. So is one stamped from 18:00 on the last date,
    which names the session after it, because the vendor's clip can place a candle by the stamp's
    own date, so a stamp still dated inside the bracket is never read as the bounds ignored.
    """
    from lake.session import SessionClock

    session = date(2026, 9, 15)
    bounds = SessionClock(ManualClock(SECOND_NIGHT), weekday_sessions(MONDAY)).bounds(session)
    window = bar_window(DAILY_FREQ, bounds)
    own = {"bar_ts": f"{session.isoformat()}T01:00:00-04:00", "close": 652.0}

    stamps = (
        [
            (f"2026-09-14T{hour}-04:00", f"2026-09-16T{hour}-04:00")
            for hour in ("00:00:00", "01:00:00", "09:29:59", "13:00:00", "17:59:59")
        ]
        + [
            (f"2026-09-13T{hour}-04:00", f"2026-09-15T{hour}-04:00")
            for hour in ("18:00:00", "23:59:59")
        ]
        + [("2026-09-14T01:00:00-04:00", f"2026-09-16T{hour}-04:00") for hour in ("18:00", "23:59")]
    )
    for before, after in stamps:
        hour = after[11:19]
        neighbours = [
            {"bar_ts": before, "close": 651.0},
            {"bar_ts": after, "close": 653.0},
        ]
        built = [neighbours[0], own, neighbours[1]]
        span = bars.check_bar_span(built, bars.select_session_rows(built, window), window)
        assert span.covers is True, f"a neighbour stamped at {hour} was counted outside"
        assert (span.covered, span.requested) == (1.0, 1.0)


def test_a_refused_daily_fetch_counts_the_sessions_its_stamps_name():
    """The ``covered`` a refused daily fetch files counts sessions by the daily reading.

    The session's own candle is stamped 01:00 Eastern and the next one 20:00 the same evening,
    which is UTC midnight on the next session. Read by their Eastern dates the two would be one
    session, so a far-off candle beside them would file 2.0 rather than the 3.0 the response
    carried.
    """
    window = bars.BarWindow(
        session=SESSION,
        freq=DAILY_FREQ,
        start=OPEN_ET - DAY_MARGIN,
        end=CLOSE_ET + DAY_MARGIN,
        extended_hours=None,
    )
    built = [
        {"bar_ts": "2026-08-14T05:00:00+00:00", "close": 600.0},
        {"bar_ts": "2026-09-14T05:00:00+00:00", "close": 650.0},
        {"bar_ts": "2026-09-15T00:00:00+00:00", "close": 651.0},
    ]
    span = bars.check_bar_span(built, bars.select_session_rows(built, window), window)
    assert span.covers is False
    assert (span.covered, span.requested) == (3.0, 1.0)


def test_a_refused_minute_fetch_reads_its_evening_candle_by_its_own_date():
    """A minute selection keeps the strict reading, so an evening candle stays in the session.

    The response carries the session's open, its last regular minute and a candle at 19:59
    Eastern, the shape of marketlake #421's unflagged recording. The evening candle names the
    session under the minute reading, so the selection keeps all three. Read by the daily rule it
    would name the next session and drop out of the selection, which the length assertion catches.
    The filed pair is 630 against 390 under either reading, because the span check also counts a
    candle outside the bounds that the selection dropped (marketlake #1052), so it cannot tell the
    two readings apart.
    """
    from lake.session import SessionClock

    bounds = SessionClock(ManualClock(FIRST_NIGHT), weekday_sessions(MONDAY)).bounds(SESSION)
    window = bar_window(MINUTE_FREQ, bounds)
    built = [
        {"bar_ts": "2026-09-14T13:30:00+00:00", "close": 648.0},
        {"bar_ts": "2026-09-14T19:59:00+00:00", "close": 650.0},
        {"bar_ts": "2026-09-14T23:59:00+00:00", "close": 651.0},
    ]
    selected = bars.select_session_rows(built, window)
    assert len(selected) == 3, "the evening candle was read by the daily rule"
    span = bars.check_bar_span(built, selected, window)
    assert (span.covers, span.covered, span.requested) == (False, 630.0, 390.0)


def test_the_daily_bounds_are_dated_in_the_markets_own_zone():
    """The zone the bracket's own dates are read in, which nothing else in the suite pins.

    Daily containment compares dates, so which zone dates them decides the verdict. Every bound
    the shipped margin produces has the same date in Eastern and in UTC, because 09:30 and 16:00
    Eastern are both mid-afternoon UTC. So reading them in UTC passes the whole suite while
    meaning something different, which a mutation confirmed.

    The two margins here are chosen to separate the readings, one per bound.

    1. Thirteen hours puts the start at 20:30 Eastern on the day before the session, which is
       00:30 UTC on the session itself. Dated in Eastern the previous day is inside the bracket.
       Dated in UTC it is a day early, and the neighbour the margin reached for is refused.
    2. A day and five hours puts the end at 21:00 Eastern, which is 01:00 UTC on the day after.
       Dated in Eastern the following day is outside. Dated in UTC it is inside, and a candle
       from a session the request never asked about would land.

    Eastern is the right reading for the same reason :func:`lake.bars.session_of` gives: the
    market's own zone is what names a session, and a window dated any other way is dated by
    something that has nothing to do with the exchange.
    """
    from lake.session import SessionClock

    session = date(2026, 9, 15)
    bounds = SessionClock(ManualClock(SECOND_NIGHT), weekday_sessions(MONDAY)).bounds(session)
    own = {"bar_ts": f"{session.isoformat()}T01:00:00-04:00", "close": 652.0}

    def verdict(margin, neighbour):
        window = bar_window(DAILY_FREQ, bounds, margin=margin)
        built = [{"bar_ts": f"{neighbour}T01:00:00-04:00", "close": 999.0}, own]
        return window, bars.check_bar_span(built, bars.select_session_rows(built, window), window)

    start_side, covers_early = verdict(timedelta(hours=13), "2026-09-14")
    assert start_side.start.astimezone(MARKET_TZ).date() == date(2026, 9, 14)
    assert start_side.start.astimezone(UTC).date() == date(2026, 9, 15), "the zones agree here"
    assert covers_early.covers is True, "the start bound was dated outside Eastern"

    end_side, refuses_late = verdict(timedelta(days=1, hours=5), "2026-09-17")
    assert end_side.end.astimezone(MARKET_TZ).date() == date(2026, 9, 16)
    assert end_side.end.astimezone(UTC).date() == date(2026, 9, 17), "the zones agree here"
    assert refuses_late.covers is False, "the end bound was dated outside Eastern"
    assert refuses_late.covered == 2.0

    # **Eastern, not a fixed offset that happens to look like it.** The two margins above
    # separate Eastern from UTC and from nothing else: they put the bounds at 20:30 and 21:00, and
    # every zone from roughly UTC-8 to UTC-3 dates those identically. So a bound dated in a
    # hardcoded -5, which is Eastern with daylight saving dropped, or in America/Chicago, would
    # pass them both. That is the mistake ``DAILY_WINDOW_MARGIN`` warns about in its own words,
    # that the vendor's offset is not dependable, and it is worth refusing here rather than
    # inheriting.
    #
    # Nine hours puts the start at 00:30 Eastern on the session's own date, inside the hour where
    # a daylight offset and a standard one disagree about the date. Under -5 or Central that
    # instant is 23:30 on the previous date, which would pull the previous session in.
    zoned, refuses_early = verdict(timedelta(hours=9), "2026-09-14")
    assert zoned.start.astimezone(MARKET_TZ).date() == date(2026, 9, 15)
    assert (zoned.start - timedelta(hours=1)).astimezone(MARKET_TZ).date() == date(2026, 9, 14)
    assert refuses_early.covers is False, "the start bound was dated in a fixed offset"
    assert refuses_early.covered == 2.0

    # **Closed on the end date, not half-open at the date grain.** The 1-minute branch is
    # half-open on instants and carrying that convention across is the natural refactor to reach
    # for, so this states the choice rather than leaving it to be inferred. Eight hours past the
    # 16:00 close puts the end at exactly Eastern midnight, the one bound where subtracting a
    # microsecond before dating it would change the answer. No shipped margin reaches it.
    midnight_end, covers_that_day = verdict(timedelta(hours=8), "2026-09-16")
    assert midnight_end.end == datetime.fromisoformat("2026-09-16T00:00:00-04:00")
    assert covers_that_day.covers is True, "the end date was dated half-open"


def test_a_refused_daily_fetch_counts_sessions_rather_than_rows():
    """``covered`` is a session count, which only a duplicated stamp can tell from a row count.

    The comment above it says it counts the sessions the response actually carried, and every
    other test that reaches the refusing branch feeds one candle per Eastern date, so a row count
    and a session count agree in all of them. A vendor returning two rows for one session would
    then file an inflated figure in the withheld report with nothing to catch it, and the whole
    reason ``covered`` is not taken from ``selected`` is that an operator reading a refused fetch
    should see what actually came back.

    Three rows across two Eastern dates, one of them twice. The pair filed is 2.0 against 1.0.
    """
    from lake.session import SessionClock

    bounds = SessionClock(ManualClock(FIRST_NIGHT), weekday_sessions(MONDAY)).bounds(SESSION)
    window = bar_window(DAILY_FREQ, bounds)
    beyond = window.end.astimezone(MARKET_TZ).date() + timedelta(days=1)
    built = [
        {"bar_ts": f"{SESSION.isoformat()}T00:00:00-04:00", "close": 651.0},
        {"bar_ts": f"{beyond.isoformat()}T01:00:00-04:00", "close": 998.0},
        {"bar_ts": f"{beyond.isoformat()}T02:00:00-04:00", "close": 999.0},
    ]

    span = bars.check_bar_span(built, bars.select_session_rows(built, window), window)
    assert span.covers is False
    assert (span.covered, span.requested) == (2.0, 1.0)


def test_the_close_cross_check_reads_the_tolerance_it_is_handed():
    """The tolerance is an argument, so the battery in #138 can ask the same question wider."""
    assert bars.check_close_cross(650.0 * 1.01, 650.0, tolerance=0.05).agrees is True
    assert bars.check_close_cross(650.0 * 1.01, 650.0, tolerance=1e-6).agrees is False


# -- the mutation pass's survivors, each now held ---------------------------------------


def test_the_candle_values_land_in_their_own_columns(fixture_lake: FixtureLake):
    """Every mapped candle field reaches its column, read back off the written partition.

    Asserting the schema alone says the columns exist, not that the builder put the vendor's
    numbers in them. A map that sent four of the five fields nowhere would leave four null
    columns on every bars row in the lake, and the schema assertion would still pass.
    """
    root = _lake(fixture_lake)
    candle = bars_candle(
        datetime.fromisoformat("2026-09-14T00:00:00-04:00"),
        open_=645.5,
        high=651.25,
        low=644.75,
        close=SETTLED_CLOSE,
        volume=70_000_001,
    )

    _run(root, _RecordingVendor(_cassette(daily={"candles": [candle]})))

    row = pa.parquet.read_table(_partition(root, "SPY", DAILY_FREQ)).to_pylist()[0]
    assert row["open"] == 645.5
    assert row["high"] == 651.25
    assert row["low"] == 644.75
    assert row["close"] == SETTLED_CLOSE
    assert row["volume"] == 70_000_001
    # The volume column is an integer one, so a float that is not lossless refuses rather than
    # landing truncated. That is ``_int_column``'s rule, and bars reach it now.
    assert isinstance(row["volume"], int) and not isinstance(row["volume"], bool)


def test_a_candle_omitting_a_mapped_field_leaves_that_column_null(fixture_lake: FixtureLake):
    """An absent field stays absent rather than being written as an explicit null.

    Both land null in the column, so the difference is invisible there. What it changes is the
    overflow: a builder writing ``candle.get(vendor)`` for every mapped name would also stop
    distinguishing a field the vendor omitted from one it sent as null.
    """
    root = _lake(fixture_lake)
    partial = {key: value for key, value in _daily_candle().items() if key != "volume"}

    _run(root, _RecordingVendor(_cassette(daily={"candles": [partial]})))

    row = pa.parquet.read_table(_partition(root, "SPY", DAILY_FREQ)).to_pylist()[0]
    assert row["volume"] is None
    assert row["close"] == SETTLED_CLOSE
    assert row["extra"] is None


def test_the_row_carries_the_frequency_and_the_resolved_instrument(fixture_lake: FixtureLake):
    """Both repeat something the row could otherwise only get from its path or the master.

    ``freq`` repeats a path level so two frequencies read out and concatenated stay apart, and
    ``instrument_id`` is the corporate-actions join key, resolved per ticker-day. A test that
    only ever asserts the unresolved case leaves the resolved one saying nothing.
    """
    root = _lake(fixture_lake)

    _run(root, _RecordingVendor(_cassette()), roster=_roster({"SPY": ["1m", "1d"]}))

    minute = pa.parquet.read_table(_partition(root, "SPY", MINUTE_FREQ)).to_pylist()
    daily = pa.parquet.read_table(_partition(root, "SPY", DAILY_FREQ)).to_pylist()
    assert {row["freq"] for row in minute} == {MINUTE_FREQ}
    assert {row["freq"] for row in daily} == {DAILY_FREQ}
    assert {row["instrument_id"] for row in daily} == {1}
    assert {row["instrument_id"] for row in minute} == {1}


def test_the_landed_minute_row_records_the_flag_its_request_carried(fixture_lake: FixtureLake):
    """#421. The row says which extent the partition holds, and the daily row still says nothing.

    ``journal._BARS_FETCH_FIELDS`` gives this column its job: without it "a later change to the
    window or the flag leaves two meanings of ``freq=1m`` across history with nothing on the rows
    saying which". The sibling test above asserts the daily row's ``None`` and reads the daily
    partition only, so nothing read a landed minute row's flag.

    That gap is what makes this worth its own test rather than an extra line there. The request
    and the row are two readers of one value, and only the request is keyed into the cassette. So
    a row builder handed a literal ``None`` on the minute path still replays every fixture, still
    lands every partition and still passes every other assertion, while writing a flag the request
    did not send.

    Both frequencies in one run, because the pair is the assertion: ``False`` on the minute row
    and ``None`` on the daily one. A change setting the flag everywhere would satisfy either half
    alone.
    """
    root = _lake(fixture_lake)

    _run(root, _RecordingVendor(_cassette()), roster=_roster({"SPY": ["1m", "1d"]}))

    minute = pa.parquet.read_table(_partition(root, "SPY", MINUTE_FREQ)).to_pylist()
    daily = pa.parquet.read_table(_partition(root, "SPY", DAILY_FREQ)).to_pylist()
    # ``is False`` rather than ``== False``, because the column is a nullable boolean and a row
    # written ``0`` would compare equal to ``False`` while meaning a value the request never
    # carried. The same reason ``bars_params`` refuses to coerce its own key.
    assert [row["extended_hours"] for row in minute] == [False] * len(minute)
    assert all(row["extended_hours"] is False for row in minute)
    assert all(row["extended_hours"] is None for row in daily)


def test_the_regular_session_response_covers_the_window_end_to_end(fixture_lake: FixtureLake):
    """#421. The flagged fetch passes the ends rule rather than failing it by less.

    The recording measured 390 candles for a 390-minute window, first at 09:30:00 and last at
    15:59:00. Both are exact against the window's own bounds, because a candle is stamped at its
    minute's open, so a window closing at 16:00 is fully covered by a last stamp of 15:59.

    So this asserts equality against the window rather than a tolerance or a count, and it drives
    a dense response rather than the two-candle fixture. The two are not the same assertion: two
    candles at the right instants show the ends rule reading the ends, and 390 shows that a real
    response's interior does not disturb it, which is the shape that will actually arrive.

    The verdict's own pair is asserted rather than described. Recomputing 390 from the test's
    own stamps would be arithmetic on the fixture, and both of `covered`'s mutations survive
    that, so the check is asked for its numbers directly the way the early-close test asks.
    """
    root = _lake(fixture_lake)
    dense = {"candles": _dense_minute_candles()}

    result = _run(root, _RecordingVendor(_cassette(minute=dense)), roster=_roster({"SPY": ["1m"]}))

    assert result.held == ()
    (landed,) = result.landed
    assert landed.freq == MINUTE_FREQ
    from lake.session import SessionClock

    rows = pa.parquet.read_table(_partition(root, "SPY", MINUTE_FREQ)).to_pylist()
    assert len(rows) == 390
    stamps = sorted(datetime.fromisoformat(str(row["bar_ts"])) for row in rows)
    bounds = SessionClock(ManualClock(FIRST_NIGHT), weekday_sessions(MONDAY)).bounds(SESSION)
    window = bar_window(MINUTE_FREQ, bounds)
    assert stamps[0] == window.start
    assert stamps[-1] + timedelta(minutes=1) == window.end
    span = bars.check_bar_span(rows, bars.select_session_rows(rows, window), window)
    assert span.covers is True
    assert (span.covered, span.requested) == (390.0, 390.0)


def test_the_ends_rule_holds_on_an_early_close(fixture_lake: FixtureLake):
    """#421. A short session shortens the window, and the rule is length-independent.

    ``bar_window`` reads ``bounds.equity_close``, which ``SessionClock.bounds`` takes from
    ``Calendar.session_close``, so a 13:00 close makes a 210-minute window with no literal
    anywhere in ``lake.bars``. The ends rule compares two instants against that window's own
    bounds and never against 390, so nothing in it has to know the session was short.

    **Schwab does not honour an early close under ``extended_hours=false``.** Marketlake #1052
    measured it on 2026-11-27: the reply ran on to 15:59, clipped to the regular close. So the
    calendar here declares the regular close too, as the real one does. The last half drives a
    reply that ran on to 15:59, which lands only once the selection has dropped its afternoon, and
    one that reached the regular close, which the check still refuses.
    """
    from lake.session import SessionClock
    from tests.support.calendar import FakeCalendar, SessionTimes

    early_close = datetime.fromisoformat(f"{SESSION.isoformat()}T13:00:00-04:00")
    regular_close = datetime.fromisoformat(f"{SESSION.isoformat()}T16:00:00-04:00")
    calendar = FakeCalendar(
        {
            SESSION: SessionTimes(
                open=OPEN_ET, close=early_close, early_close=True, regular_close=regular_close
            )
        }
    )
    bounds = SessionClock(ManualClock(FIRST_NIGHT), calendar).bounds(SESSION)
    window = bar_window(MINUTE_FREQ, bounds)

    assert window.end == early_close
    assert (window.end - window.start) == timedelta(minutes=210)
    assert window.extended_hours is MINUTE_EXTENDED_HOURS

    def rows(*lasts):
        return [{"bar_ts": OPEN_ET.isoformat(), "close": 648.5}] + [
            {"bar_ts": last.isoformat(), "close": SETTLED_CLOSE} for last in lasts
        ]

    def judged(built):
        selected = bars.select_session_rows(built, window)
        return selected, bars.check_bar_span(built, selected, window)

    short = rows(early_close - timedelta(minutes=1))
    selected, covers = judged(short)
    assert covers.covers is True
    assert (covers.covered, covers.requested) == (210.0, 210.0)

    # A reply that ran on to 15:59, as the vendor's does. The afternoon is dropped, so the partition
    # ends at 12:59 rather than carrying the hours the session did not have.
    overran = rows(early_close - timedelta(minutes=1), regular_close - timedelta(minutes=1))
    selected, covers = judged(overran)
    assert covers.covers is True
    assert [row["bar_ts"] for row in selected] == [row["bar_ts"] for row in short]

    # A reply that reached the regular close ignored the bounds the vendor clips to, so it refuses.
    reached = rows(early_close - timedelta(minutes=1), regular_close)
    assert judged(reached)[1].covers is False


def test_an_unrecognized_candle_field_overflows(fixture_lake: FixtureLake):
    """The fail-open rule on the level the row is actually built from.

    The response-level half had a test and this one did not, so a builder that stopped reading
    the candle's own unrecognized fields would have gone unnoticed, which is the level most
    likely to gain a vendor field.
    """
    root = _lake(fixture_lake)
    odd = dict(_daily_candle(), newCandleStat=3)

    _run(root, _RecordingVendor(_cassette(daily={"candles": [odd]})))

    table = pa.parquet.read_table(_partition(root, "SPY", DAILY_FREQ))
    assert json.loads(table.column("extra").to_pylist()[0]) == {"newCandleStat": 3}


def test_an_ambiguous_symbol_is_contained_and_files_the_instruments_it_found(
    fixture_lake: FixtureLake,
):
    """A corrupt master costs one ticker-day, and the finding names what it resolved to.

    ``AmbiguousSymbol`` is neither a ``LoadError`` nor a ``VendorError``, so a catch naming
    only ``UnresolvedSymbol`` lets it escape ``_land`` and kill the whole run. The plural field
    is what files the several instruments one symbol claimed, and without it the operator is
    told the master is corrupt but not how.
    """
    # SPY registered twice over one date range is what a corrupt master looks like. QQQ is
    # registered once, so it resolves cleanly and the run continuing past SPY is visible.
    master = SecurityMaster()
    for ticker in ("SPY", "SPY", "QQQ"):
        master.register(
            kind=KIND_EQUITY,
            capture_start=datetime(2026, 9, 8, 17, 7, tzinfo=UTC),
            valid_from=date(2026, 9, 8),
            ticker=ticker,
        )
    root = _lake(
        fixture_lake,
        quotes=_sealed("SPY", "QQQ"),
        master=master,
    )

    result = _run(
        root,
        _RecordingVendor(_cassette(tickers=("SPY", "QQQ"))),
        roster=_roster({"SPY": ["1d"], "QQQ": ["1d"]}),
    )

    resolution = [h for h in result.held if h.finding.check == CHECK_INSTRUMENT_RESOLUTION]
    assert len(resolution) == 1, "an ambiguous symbol escaped the walk"
    assert "AmbiguousSymbol" in (resolution[0].finding.exception or "")
    assert len(resolution[0].finding.instrument_ids) == 2
    filed = [f for f in _findings(root) if f["check"] == CHECK_INSTRUMENT_RESOLUTION]
    assert filed[0]["instrument_ids"] == list(resolution[0].finding.instrument_ids)
    # The run went on, which is the containment the catch exists for.
    assert "QQQ" in [landed.ticker for landed in result.landed]


def test_a_quotes_partition_with_no_reference_column_is_an_absence(fixture_lake: FixtureLake):
    """A session sealed before the column existed skips the bar rather than ending the run.

    Reading the column anyway raises ``KeyError``, which the walk's catch does not name, so one
    old partition would cost every ticker after it.

    This is the second of the two outcomes that carry no exception class, so it files under the
    same ``CLOSE_VALUE_ABSENT`` token the NaN case does. Marketlake #434 found both: a rule
    written over the named refusals would have missed them, and each held the bar every night."""
    schema = pa.schema(
        [
            (name, QUOTES_SCHEMA.field(name).type)
            for name in QUOTES_SCHEMA.names
            if name != "regular_market_last_price"
        ]
    )
    for day in (SESSION, FOLLOWING):
        rows = [{k: v for k, v in _quote_row(day).items() if k != "regular_market_last_price"}]
        table = pa.table(
            {name: [row.get(name) for row in rows] for name in schema.names}, schema=schema
        )
        fixture_lake.with_quotes("SPY", day, table)
    fixture_lake.with_reference("schema_versions", _ledger_table())
    root = fixture_lake.build()
    _master().write(master_path(root))

    vendor = _RecordingVendor(_cassette())
    result = _run(root, vendor)

    assert result.landed == ()
    assert result.held == ()
    assert result.abandoned == (GateSkip("SPY", DAILY_FREQ, SESSION, CLOSE_VALUE_ABSENT),)
    assert vendor.calls == [], "a column the walk can miss before the fetch still spent one"


def test_a_minute_response_starting_late_is_refused(fixture_lake: FixtureLake):
    """The near end of the span, which the short-response tests only reach from the far one.

    A vendor that dropped the session's opening minutes covers as many minutes as it likes
    afterwards, and a check comparing only the far end would land it.
    """
    root = _lake(fixture_lake)
    late = {"candles": _minute_candles(first=OPEN_ET + timedelta(minutes=30))}

    result = _run(root, _RecordingVendor(_cassette(minute=late)), roster=_roster({"SPY": ["1m"]}))

    assert result.landed == ()
    (held,) = result.held
    assert held.finding.check == CHECK_BAR_SPAN
    assert held.finding.computed == 360.0 and held.finding.against == 390.0


def test_a_bar_below_the_settled_close_disagrees_too(fixture_lake: FixtureLake):
    """The comparison is absolute, so a bar under the close is as wrong as one over it.

    A split or a pre-adjustment moves the price down, which is the direction that matters most
    here, and a check that dropped the absolute value would pass every one of them.
    """
    root = _lake(fixture_lake)
    below = SETTLED_CLOSE * (1 - PER_EVENT_DIVIDEND)

    result = _run(
        root, _RecordingVendor(_cassette(daily={"candles": [_daily_candle(close=below)]}))
    )

    assert result.landed == ()
    (held,) = result.held
    assert held.finding.check == CHECK_BAR_CLOSE
    assert held.finding.computed == pytest.approx(below)
    # The boundary is inclusive. Multiplying by the tolerance and comparing does not land
    # exactly on it in binary floating point, so the ratio is computed from the two values
    # first and handed back as the tolerance. That puts the comparison exactly on the edge by
    # construction rather than by hope.
    computed, against = 650.325, 650.0
    exactly = abs(computed - against) / abs(against)
    assert bars.check_close_cross(computed, against, tolerance=exactly).agrees is True
    assert bars.check_close_cross(computed, against, tolerance=exactly / 2).agrees is False


def test_the_bar_close_is_the_last_row_by_stamp():
    """The session's close is its last bar, and file order is not what says which that is.

    The daily selection is one row today, so the ordering has nothing behind it there. It is
    still the rule the helper states, and a 1-min partition is several rows, so the reading has
    to be the stamp rather than the position. The rows here are handed over out of order, which
    is what separates the two.
    """
    rows = [
        {"bar_ts": "2026-09-14T19:59:00+00:00", "close": 651.0},
        {"bar_ts": "2026-09-14T13:30:00+00:00", "close": 648.0},
    ]
    assert bars._bar_close(rows) == 651.0
    assert bars._bar_close(list(reversed(rows))) == 651.0
    assert bars._bar_close([]) is None


def test_the_bar_close_reads_the_last_instant_rather_than_the_last_string():
    """Marketlake #386. One instant has more than one spelling, and text order is not time order.

    Sorting the raw stamps puts ``2026-09-14T18:00:00+00:00`` after
    ``2026-09-14T16:00:00-04:00`` because ``'1'`` sorts after ``'0'``, while the second names
    20:00Z and is the later instant by two hours. The gate would then compare a close the
    session did not end on.

    **The row builder cannot currently produce this pair, and that is the point.**
    ``journal.bars_rows`` mints every ``bar_ts`` from an epoch through ``epoch_ms_to_utc``, which
    pins ``tz=UTC``, so one spelling is all that reaches a row and the text sort answered
    correctly by inheriting a guarantee made two modules away. This calls the helper directly
    because that is where the stated contract, "the last by stamp", is either kept or not. A
    test routed through the builder could only ever assert the guarantee, never the rule.
    """
    rows = [
        {"bar_ts": "2026-09-14T16:00:00-04:00", "close": 757.39},
        {"bar_ts": "2026-09-14T18:00:00+00:00", "close": 700.00},
    ]
    assert bars._bar_close(rows) == 757.39
    assert bars._bar_close(list(reversed(rows))) == 757.39
    assert max(rows, key=lambda row: str(row["bar_ts"]))["close"] == 700.00, (
        "the text sort stopped disagreeing, so this test no longer separates the two readings"
    )


def test_the_bar_close_breaks_a_tie_the_way_load_bars_does():
    """Two candles at one instant resolve to the same row here and through the read layer.

    The two spellings below name one instant, so nothing about the stamps separates them and
    only the tie rule decides. ``load_bars`` sorts by instant and ``lake.settle`` takes the last
    row, and a stable sort leaves the last of an equal group, so the read layer answers with the
    row handed over last. This takes that rule rather than minting a second one: ``max`` would
    answer with the first, which is the disagreement measured on #386, gate 700.0 against view
    757.39.

    Both orderings are driven, because a rule that only holds for one of them is the file's own
    row order deciding what a bar is judged against.
    """
    first = {"bar_ts": "2026-09-14T20:00:00+00:00", "close": 651.0}
    second = {"bar_ts": "2026-09-14T16:00:00-04:00", "close": 652.0}
    assert bars._instant(first) == bars._instant(second), (
        "the two stamps stopped naming one instant"
    )

    assert bars._bar_close([first, second]) == 652.0
    assert bars._bar_close([second, first]) == 651.0

    # The read layer's own reading, spelled out rather than asserted by reference, so a change
    # to either side has to face the other.
    for rows in ([first, second], [second, first]):
        assert bars._bar_close(rows) == sorted(rows, key=bars._instant)[-1]["close"]


def test_a_stamp_carrying_no_offset_is_refused_by_every_reader_in_the_module():
    """Marketlake #385. A naive stamp names a session by the machine, so it names none.

    ``datetime.fromisoformat`` accepts it and ``astimezone`` then resolves it against the
    process's own timezone, so the same stamp answered 2026-09-16 on a machine set to Eastern
    and 2026-09-15 on one set to UTC, with nothing raised either way.

    All four readers are driven, because one strict reader beside lenient ones is the second rule
    the fix exists to remove. ``daily_session_of`` joined them with marketlake #380. The refusal
    names the offset form to pass, which is what ``docs/design.md`` asks of onboarding's own
    naive-instant refusal.
    """
    naive = "2026-09-16T01:00:00"
    with pytest.raises(bars.StampNotAnInstant, match="carries no UTC offset"):
        bars.session_of(naive)
    with pytest.raises(bars.StampNotAnInstant):
        bars.daily_session_of(naive)
    with pytest.raises(bars.StampNotAnInstant):
        bars._instant({"bar_ts": naive})
    with pytest.raises(bars.StampNotAnInstant):
        bars._bar_close([{"bar_ts": naive, "close": 651.0}])
    assert "2026-09-15T20:00:00+00:00" in str(bars.StampNotAnInstant(naive))

    # The offset-carrying stamp still reads, so the refusal narrowed nothing it should not.
    assert bars.session_of("2026-09-15T20:00:00.000+00:00") == date(2026, 9, 15)


def test_the_refusal_names_the_stamp_it_refused_and_carries_it():
    """An operator reading the line has to be told which stamp, not only that there was one.

    ``docs/design.md`` asks a refusal to name the fix. A message that named the offset form but
    not the offending value would leave a person grepping a partition for it, and the whole
    suite stayed green with the value dropped from the message. The attribute is held for the
    same reason its siblings hold theirs: ``CloseOfRecordDisagrees`` carries ``ticker`` and
    ``day``, ``UnsupportedBarFreq`` carries ``ticker`` and ``freq``.
    """
    naive = "2026-09-16T01:00:00"
    exc = bars.StampNotAnInstant(naive)
    assert naive in str(exc)
    assert exc.bar_ts == naive
    assert "StampNotAnInstant" in bars.__all__, (
        "lake.settle imports this by name, so dropping the export breaks a caller"
    )


def test_a_naive_stamp_ends_the_run_rather_than_being_held_to_its_ticker_day():
    """The class's own docstring argues this, and nothing held the argument.

    Adding ``StampNotAnInstant`` to the walk's catch left the whole suite green, so the decision
    read as taste rather than as a rule. It is a rule: every stamp inside this module is minted
    by ``journal.bars_rows`` at one offset, so one that refuses means that guarantee has broken
    for the run rather than for the ticker-day being walked. Holding it per ticker-day would
    file the same finding for every ticker and still report the run as having worked.

    The stamp is forced at the parse rather than in a fixture, because the row builder cannot
    mint a naive stamp, which is the very guarantee this asserts the breach of.
    """
    from lake.session import SessionClock

    bounds = SessionClock(ManualClock(FIRST_NIGHT), weekday_sessions(MONDAY)).bounds(SESSION)
    window = bar_window(DAILY_FREQ, bounds)
    built = [{"bar_ts": f"{SESSION.isoformat()}T00:00:00-04:00", "close": 651.0}]

    # Sanity: this shape reads fine while the guarantee holds.
    assert bars.select_session_rows(built, window)

    broken = [{"bar_ts": f"{SESSION.isoformat()}T00:00:00", "close": 651.0}]
    with pytest.raises(bars.StampNotAnInstant):
        bars.select_session_rows(broken, window)
    with pytest.raises(bars.StampNotAnInstant):
        bars.check_bar_span(broken, [], window)

    # **The clause is read out of the source, never restated here.** A hand-written copy of the
    # tuple asserts a fact about the copy: adding ``StampNotAnInstant`` to the real ``except``
    # left this green, because ``issubclass`` was being asked about a literal in this file.
    # Marketlake #434 then narrowed one clause and added a second, and the copy went stale
    # without anything failing. Parsing the walk is what makes this hold.
    import ast
    import inspect

    walk = next(
        node
        for node in ast.parse(inspect.getsource(bars)).body
        if isinstance(node, ast.FunctionDef) and node.name == "_walk"
    )
    caught = {
        ast.unparse(name)
        for handler in ast.walk(walk)
        if isinstance(handler, ast.ExceptHandler) and handler.type is not None
        for name in (handler.type.elts if isinstance(handler.type, ast.Tuple) else [handler.type])
    }
    assert caught, "the walk's except clauses were not found, so this asserts nothing"
    assert "StampNotAnInstant" not in caught, (
        "the refusal joined a per-ticker-day catch, which contradicts its own docstring"
    )
    assert "BarsError" not in caught, "the base would take StampNotAnInstant in with it"


def test_the_command_turns_a_naive_stamp_into_one_named_line(capsys, monkeypatch):
    """The refusal reaches a person as a line and exit 2, the way ``UnsupportedBarFreq`` does.

    Staying out of the per-ticker-day catch is not a reason to hand an operator a stack. This is
    the other half of the comparison the class docstring draws, and without it the analogy was
    cited and half-applied.
    """
    naive = "2026-09-16T01:00:00"

    def refuse(*args, **kwargs):
        raise bars.StampNotAnInstant(naive)

    monkeypatch.setattr(bars, "fetch_session_bars_from_config", refuse)
    assert bars.main([]) == 2
    printed = capsys.readouterr().err
    assert naive in printed
    assert "Traceback" not in printed


def test_a_candle_stamped_exactly_at_the_window_end_is_counted_outside_the_bracket():
    """Marketlake #389's guard, moved by #416 from the instant boundary to the date boundary.

    Widening ``<`` to ``<=`` in ``check_bar_span`` left the whole suite green, and the first
    test written for it stayed green too, because it asserted the right answer through the wrong
    clause. A lone candle at ``window.end`` is either filtered out of the session, which refuses
    on ``bool(selected)``, or kept in it, which refuses on ``ends_match``. Neither path ever
    reads the ``outside`` list, which is the only term the boundary changes.

    **So the shape here is a response that would otherwise land.** One candle inside the session
    and one at the edge. The selection keeps the first, so ``selected`` is not empty and the daily
    rule's other term is satisfied, and the verdict rests on whether the second candle counts as
    outside. Under a correct comparison it does and the fetch is refused. Under a widened one it
    does not and the partition lands, which is the harm #389 names.

    **What #416 changed is the grain, not the guard.** Daily containment is now measured in
    Eastern dates, because dates are what the vendor clips to, so no half-open instant boundary is
    left on this path to widen. The harm #389 named survives at the new grain and is asserted at
    both ends: a candle on the day past ``last`` refuses, and so does one on the day before
    ``first``. What is no longer a refusal is a candle *on* either bound's own date, which the old
    comparison counted outside whenever it fell past that bound's time of day. That was the defect
    #416 measured, and the last three assertions are what say so.

    ``covered`` is asserted beside ``covers`` because it is the value that moves, 2.0 against
    1.0: a response reaching outside the bracket files the sessions it actually carried, so an
    operator reading the withheld file is not told a refused fetch had full coverage.

    **``1m`` cannot separate the two and this says so rather than pretending otherwise.**
    ``window.end`` there is the equity close, which is inside the session being fetched, so a
    candle stamped at it is always selected and always sets ``last`` one minute past what
    ``ends_match`` accepts. The comparison is refused before ``outside`` is consulted, on either
    side of the boundary. The daily bracket is wider than its session, which is what puts a
    candle at ``window.end`` into a neighbour's session and leaves the boundary as the only
    term left to decide.
    """
    from lake.session import SessionClock

    bounds = SessionClock(ManualClock(FIRST_NIGHT), weekday_sessions(MONDAY)).bounds(SESSION)
    window = bar_window(DAILY_FREQ, bounds)

    first = window.start.astimezone(MARKET_TZ).date()
    last = window.end.astimezone(MARKET_TZ).date()

    def verdict(*stamps):
        built = [{"bar_ts": f"{SESSION.isoformat()}T00:00:00-04:00", "close": 651.0}] + [
            {"bar_ts": f"{stamp.isoformat()}T01:00:00-04:00", "close": 999.0} for stamp in stamps
        ]
        selected = bars.select_session_rows(built, window)
        assert [row["close"] for row in selected] == [651.0], (
            "the extra candle stopped falling outside the fetched session, so this shape no "
            "longer leaves containment as the deciding term"
        )
        return bars.check_bar_span(built, selected, window)

    # Past the last date, and before the first: both refuse, and ``covered`` moves to 2.0.
    beyond = verdict(last + timedelta(days=1))
    assert (beyond.covers, beyond.covered) == (False, 2.0)
    before = verdict(first - timedelta(days=1))
    assert (before.covers, before.covered) == (False, 2.0)

    # On either bound's own date: expected rather than wrong, and dropped by the selection. This
    # is the half marketlake #416 changed, and it is what a date comparison has in place of an
    # instant boundary. A candle at 16:00 on ``last`` used to be counted outside.
    assert verdict(last).covers is True
    assert verdict(first).covers is True
    assert verdict(first, last).covered == 1.0

    # The minute window's end is inside its own session, which is why the case above is daily.
    minute = bar_window(MINUTE_FREQ, bounds)
    assert bars.session_of(minute.end.isoformat()) == minute.session


def test_a_minute_partition_consults_no_captured_close(fixture_lake: FixtureLake, monkeypatch):
    """The close cross-check speaks to ``1d`` alone, and this is what says so.

    A single minute has no closing-auction print, so comparing one against the session's
    captured close would judge it on a figure that does not describe it. Nothing else in the
    suite would notice the gate running on both frequencies.
    """
    root = _lake(fixture_lake)
    calls: list = []
    real = bars._captured_close

    def spy(lake_root, ticker, session, minute):
        calls.append((ticker, session))
        return real(lake_root, ticker, session, minute)

    monkeypatch.setattr(bars, "_captured_close", spy)

    result = _run(root, _RecordingVendor(_cassette()), roster=_roster({"SPY": ["1m"]}))

    assert len(result.landed) == 1
    assert calls == [], "a 1m partition was judged against a daily close"


def test_two_findings_on_one_subject_file_two_files(fixture_lake: FixtureLake):
    """The sequence in the withheld file name is what keeps one run's findings apart.

    A run files under one injected clock and one pid, so the stamp and the pid are constant
    across it and the subject would be doing all the work. This walk can produce two findings
    on one subject: a resolution finding rides beside a gate finding for the same ticker, day
    and frequency. Without the sequence the second write raises ``FileExistsError``.
    """
    root = _lake(fixture_lake, master=_master(("QQQ",)))
    drifted = SETTLED_CLOSE * (1 + PER_EVENT_DIVIDEND)

    result = _run(
        root, _RecordingVendor(_cassette(daily={"candles": [_daily_candle(close=drifted)]}))
    )

    assert len(result.held) == 2, "one subject did not produce the two findings this needs"
    assert {h.finding.check for h in result.held} == {CHECK_INSTRUMENT_RESOLUTION, CHECK_BAR_CLOSE}
    filed = _findings(root)
    assert len(filed) == 2, "two findings on one subject collided on one file name"
    assert len({h.filed_at for h in result.held}) == 2


def test_the_instrument_resolves_at_the_session_rather_than_the_night_of_the_run(
    fixture_lake: FixtureLake,
):
    """A bar's observation date is its session, never when the sweep happened to fetch it.

    Resolving at the fetch date attributes the bar to whoever held the ticker that night. The
    master here opens the day after the session, so resolving at the session fails and
    resolving at the run's own date would succeed, which is what separates the two.
    """
    root = _lake(fixture_lake, master=_master(valid_from=FOLLOWING))

    result = _run(root, _RecordingVendor(_cassette()))

    (held,) = [h for h in result.held if h.finding.check == CHECK_INSTRUMENT_RESOLUTION]
    assert "UnresolvedSymbol" in (held.finding.exception or "")
    assert SESSION.isoformat() in (held.finding.exception or ""), (
        "the resolution ran at a date other than the session"
    )


def test_the_fetch_stamps_are_the_two_ends_of_the_vendor_call(fixture_lake: FixtureLake):
    """``fetch_ts`` and ``fetch_end_ts`` are the pair around the request, not one instant twice.

    They are the sweep's only per-row record of how long the vendor took, and a frozen fixture
    clock hides the difference entirely. This one advances during the call, the way a real
    round trip does.
    """
    root = _lake(fixture_lake)
    clock = ManualClock(FIRST_NIGHT)

    class _SlowVendor(_RecordingVendor):
        def get_daily_bars(self, symbol, **kwargs):
            clock.advance(0.4)
            return super().get_daily_bars(symbol, **kwargs)

    fetch = _SlowVendor(_cassette())
    fetch_session_bars(
        lake_root=root,
        vendor=fetch,
        clock=clock,
        calendar=weekday_sessions(MONDAY),
        roster=_roster({"SPY": ["1d"]}),
        session=SESSION,
    )

    row = pa.parquet.read_table(_partition(root, "SPY", DAILY_FREQ)).to_pylist()[0]
    started = datetime.fromisoformat(row["fetch_ts"])
    ended = datetime.fromisoformat(row["fetch_end_ts"])
    assert ended > started, "the two stamps read one instant twice"
    assert (ended - started).total_seconds() == pytest.approx(0.4)
    # The manifest entry stamps the request's start, so a re-fetch is dated when it was asked
    # for rather than when it came back.
    rel = _partition(root, "SPY", DAILY_FREQ).relative_to(root).as_posix()
    assert _entries(root, rel)[0]["fetched_at"] == started.isoformat()


def test_a_session_the_calendar_cannot_follow_is_gated_and_lands(fixture_lake: FixtureLake):
    """The last session a calendar knows about is gated and landed like any other.

    Before marketlake #962 this held the bar under ``NoFollowingSession``, because the walk waited
    for the calendar-next session's seal and a calendar with nothing after the session gave it
    none to wait for. The wait is gone, so the daily gate runs on every daily ticker-day, this one
    included. Bringing the hold back left the rest of the suite green, which is why this test
    stays rather than going with the branch it used to cover.
    """
    root = _lake(fixture_lake)
    only_monday = weekday_sessions(MONDAY)
    only_monday._sessions = {SESSION: only_monday._sessions[SESSION]}
    vendor = _RecordingVendor(_cassette())

    result = fetch_session_bars(
        lake_root=root,
        vendor=vendor,
        clock=ManualClock(FIRST_NIGHT),
        calendar=only_monday,
        roster=_roster({"SPY": ["1d"]}),
        session=SESSION,
    )

    (landed,) = result.landed
    assert landed.session == SESSION
    assert result.held == ()
    assert result.unsettled == () and result.abandoned == ()
    assert [call["symbol"] for call in vendor.calls] == ["SPY"]


def test_a_failed_write_leaves_no_temp_file_beside_the_partition(
    fixture_lake: FixtureLake, monkeypatch
):
    """The temp file is the write in flight, so a failure must not leave one behind.

    A leftover temp is not a torn partition, which is the point of writing through one, but it
    is an orphan the Sunday scrub reports and a file the backup carries for nothing.
    """
    root = _lake(fixture_lake)

    # The failure lands after the temp file is written, which is the only ordering that can
    # leave one behind. Failing the write itself creates nothing to clean up, so a test that
    # patched ``write_table`` would pass with the cleanup deleted.
    def boom(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr(bars.os, "replace", boom)

    with pytest.raises(OSError):
        _run(root, _RecordingVendor(_cassette()))

    partition = _partition(root, "SPY", DAILY_FREQ)
    assert not partition.exists()
    leftovers = list(partition.parent.glob("*")) if partition.parent.is_dir() else []
    assert leftovers == [], f"a temp file outlived the failed write: {leftovers}"


def test_the_window_builder_refuses_a_frequency_the_seam_cannot_fetch():
    """``bar_window`` is exported, so its own refusal is not the sweep's to provide.

    On the sweep path the roster check refuses first, which leaves this one reachable only by a
    direct call. That is exactly the caller marketlake #319 will be.
    """
    from lake.session import SessionClock

    bounds = SessionClock(ManualClock(FIRST_NIGHT), weekday_sessions(MONDAY)).bounds(SESSION)
    with pytest.raises(ValueError, match="5m"):
        bar_window("5m", bounds)


def test_the_report_renders_a_run_that_both_landed_and_held(fixture_lake: FixtureLake):
    """The sign-off block is what an operator reads, so every half has to appear in it.

    Every other render assertion sits on a run where landed equals attempted and where one
    finding carries numbers. This one lands one partition, holds a finding whose detail comes
    from its exception rather than from a pair, skips a third ticker-day at the gate, and reads
    all of it back. The skipped one is SPY, whose own session has no sealed quotes, so the gate's
    read raises ``PartitionAbsent`` and the manifest says the session is pending.

    The held half is driven by a refused request rather than by an absent close of record.
    Marketlake #434 made the second of those a skip, so it no longer produces a finding at all,
    and this test would otherwise have asserted the render of a block the run cannot fill.
    """
    root = _lake(
        fixture_lake,
        quotes=_sealed("QQQ", "XLF"),
        master=_master(("SPY", "QQQ", "XLF")),
    )

    result = _run(
        root,
        _RecordingVendor(
            _cassette(tickers=("QQQ", "XLF")), fail_with={"XLF": VendorError("refused")}
        ),
        roster=_roster({"SPY": ["1d"], "QQQ": ["1d"], "XLF": ["1d"]}),
    )

    rendered = result.render()
    assert "landed:  1" in rendered and "held:    1" in rendered
    assert result.attempted == 2, "a ticker-day skipped at the gate was counted attempted"
    assert "VendorError" in rendered, "a finding with no pair rendered no detail"
    assert "unsettled: 1" in rendered and "abandoned: 0" in rendered
    assert f"    - SPY 1d {SESSION.isoformat()}: PartitionAbsent" in rendered
    assert "QQQ 1d" in rendered
    assert "filed at" in rendered


# -- the two check functions on their own -----------------------------------------------


def test_the_close_cross_check_refuses_a_comparison_missing_either_number():
    """A check missing an input has not agreed, which is what makes a partial payload held."""
    assert bars.check_close_cross(None, 650.0).agrees is False
    assert bars.check_close_cross(650.0, None).agrees is False
    assert bars.check_close_cross(None, None).agrees is False


def test_the_close_cross_check_handles_a_reference_close_of_zero():
    """A zero reference has no relative scale, so the two agree only when both are zero.

    A division that returned "agrees" for every bar against a zeroed reference is the one
    failure nobody would notice.
    """
    assert bars.check_close_cross(0.0, 0.0).agrees is True
    assert bars.check_close_cross(650.0, 0.0).agrees is False


def test_the_close_cross_tolerance_sits_inside_the_bracket_it_was_measured_from():
    """The floor is the margin it keeps and the ceiling is the adjustment it must catch.

    The floor is 2.02 basis points, the largest move the live lake has shown in a captured close
    after the print, which ``SETTLED_DRIFT`` carries. The 16:15 row the gate reads moved 0.0 on
    every partition that carries it (marketlake #618), so this is margin for a print revised
    after 16:15. The ceiling is QQQ's 11.47 basis points for one per-event dividend. A tolerance
    outside the two either files a finding on a revised print or passes a dividend-sized
    adjustment silently.
    """
    assert SETTLED_DRIFT < CLOSE_CROSS_TOLERANCE < PER_EVENT_DIVIDEND
    assert bars.check_close_cross(650.0 * (1 + SETTLED_DRIFT), 650.0).agrees is True
    assert bars.check_close_cross(650.0 * (1 + PER_EVENT_DIVIDEND), 650.0).agrees is False
    # The constant's comment says it refuses anything above half the smallest per-event
    # dividend, which the bracket above does not reach: a tolerance widened to ten basis points
    # still sits under 11.47. So a move just past half of it is asserted as a disagreement.
    past_half = PER_EVENT_DIVIDEND / 2 * 1.05
    assert bars.check_close_cross(650.0 * (1 + past_half), 650.0).agrees is False
