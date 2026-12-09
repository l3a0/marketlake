"""The close+5 fill: the producer the guard calls, over real journal segments.

The guard decides who is owed a fill and refuses past close+5. This file covers what it
calls once it has decided, and the wiring that hands it that callable at all. Each case
runs the real ``capture.fill_option_close`` with a programmable fake vendor, a manual
clock, and a small injected plan, writing into a throwaway lake. No network and no wall
clock are crossed, so the tier is component: capture and the guard over real files, with
the vendor and the clock still fake.

Ten claims are covered.

1. The landed segment carries the option close in ``snap_ts`` and the fetch minute in
   ``fetch_ts``. Both matter, and collapsing them loses one of the two.
2. The fill goes through the chunk plan, one request per window, rather than one
   unchunked whole-chain request. A whole-chain request fails on the biggest chains,
   which are the ones most worth rescuing.
3. A window that failed rides the fill as an absence marker inside the same snapshot,
   so the fill still lands what the other windows returned.
4. A fill where every window failed writes no row at all, leaving the day's existing gap
   row to stand for the minute.
5. A fill whose windows answered 200 with no contracts writes no row either. That is a
   successful fetch that captured nothing, and landing it would leave a zero-row segment
   standing for a close nobody captured.
6. A fill that gave up a window says so in the outcome, even when the baseline is blind
   to the same window and the expiration comparison comes out empty.
7. The membership baseline is the day's own last cycle. A session that captured nothing
   is baseline-less rather than short by every series that expired earlier.
8. The landed row is the shape an ordinary cycle writes, column for column, apart from
   the coordinates and tags the fill owns.
9. The daemon's production wiring really passes the producer, and a guard the daemon
   built lands the close. It does so under both path shapes: paths passed by argument,
   and the unset paths the installed plist runs on, where every config and roster read
   has to receive ``None`` and every token read the default token path.
10. The fill computes the schema-drift signature of the segment it writes, carries it
    back, and pages it as a partial observation naming the ticker it read. A fill for one
    ticker must not clear a column another ticker is drifting, a scan that raises must
    cost the finding rather than the fill, and the daemon's own wiring must hand the fill
    the same observer its cycle hook uses.
"""

from __future__ import annotations

from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

from lake import capture, close_guard, daemon, journal, schema_drift
from lake.alert import Publisher
from lake.capture_spans import CaptureSpans, spans_path
from lake.chain_plan import ChainPlan
from lake.config import CONFIG_PATH_ENV, GuardConstants, default_config_path
from lake.manifest import latest_entries
from lake.paths import LakePaths, default_token_path
from lake.schema_drift import SCHEMA_DRIFT_EVENT, SchemaDriftObserver
from lake.security_master import SecurityMaster, master_path
from lake.session import OPTION_CLOSE, SessionClock
from lake.tickers import TICKERS_PATH_ENV, Roster, default_tickers_path
from lake.vendor import VendorResponse
from tests.support.calendar import et, weekday_sessions
from tests.support.clock import ManualClock
from tests.support.config import NTFY_TOPIC, PING_KEY, write_config
from tests.support.config_guard import is_protected
from tests.support.path_reads import FROM_TOKEN, PathReads
from tests.support.pinger import FakePinger
from tests.support.transport import FakeTransport


def _publisher(lake_root: Path, transport: FakeTransport | None = None) -> Publisher:
    """A publisher over a recording transport, holding the ping key and the topic.

    Those are the page secrets of a config without bucket keys, which this file's is.
    """
    return Publisher(
        lake_root=lake_root,
        transport=FakeTransport() if transport is None else transport,
        secrets=(PING_KEY, NTFY_TOPIC),
    )


CHAINS = journal.CHAINS_SURFACE

WEEK = date(2026, 8, 31)
DAY = date(2026, 9, 2)

# The option close this session, and the minute the fill fetches in. Five minutes apart,
# which is the whole reason the two timestamps stay separate on the row.
CLOSE = et(2026, 9, 2, 16, 15)
FILL_MINUTE = et(2026, 9, 2, 16, 18)

# Two windows: a near-term closed range and the open tail. The smallest plan that can tell
# a chunked fetch from one whole-chain request.
TWO_WINDOWS = ChainPlan(((0, 9), (10, None)))
NEAR = (DAY.isoformat(), (DAY + timedelta(days=9)).isoformat())
TAIL = ((DAY + timedelta(days=10)).isoformat(), None)

# A 502 the way Schwab's gateway rejects an over-large chain body.
TOO_BIG = VendorResponse(status=502, body={"errorcode": "protocol.http.TooBigBody"})


def _contract(exp_iso: str, put_call: str, *, bid: float, retyped: dict | None = None) -> dict:
    """One synthetic contract, enough fields for the calibrated row builder to read.

    ``retyped`` overwrites fields with values their pinned columns refuse, which is what a
    vendor retype looks like on the wire. ``openInterest`` at ``1234.7`` against the pinned
    ``int64`` is the measured case, and it is the one the drift scan reads back.
    """
    letter = "C" if put_call == "CALL" else "P"
    contract = {
        "symbol": f"SPY   {exp_iso.replace('-', '')}{letter}00650000",
        "putCall": put_call,
        "strikePrice": 650.0,
        "expirationDate": f"{exp_iso}T20:00:00.000+00:00",
        "quoteTimeInLong": 1787000099000,
        "bid": bid,
        "openInterest": 100,
        "totalVolume": 42,
    }
    contract.update(retyped or {})
    return contract


# A vendor field sent at a type its pinned column refuses, per surface column it hits.
RETYPED_OPEN_INTEREST = {"openInterest": 1234.7}
RETYPED_VOLUME = {"totalVolume": 7.5}


def _chain_body(
    expirations: list[str],
    *,
    underlying_price: float = 650.0,
    retyped: dict | None = None,
) -> dict:
    """A chain body carrying one call per named expiration."""
    call_map = {
        f"{exp}:7": {"650.0": [_contract(exp, "CALL", bid=1.0, retyped=retyped)]}
        for exp in expirations
    }
    return {
        "status": "SUCCESS",
        "underlying": None,
        "underlyingPrice": underlying_price,
        "interestRate": 4.25,
        "dividendYield": 1.28,
        "isDelayed": False,
        "isChainTruncated": False,
        "numberOfContracts": len(expirations),
        "callExpDateMap": call_map,
        "putExpDateMap": {},
    }


def _chain(expirations: list[str], **kwargs) -> VendorResponse:
    return VendorResponse(status=200, body=_chain_body(expirations, **kwargs))


# The two expirations the near window and the open tail each return.
NEAR_EXP = "2026-09-04"
TAIL_EXP = "2026-09-18"


class _WindowVendor:
    """A ``Vendor`` that answers each date range from a map, and records every call.

    ``windows`` maps a ``(from_iso, to_iso)`` range to its response, ``to_iso`` ``None``
    for the open tail. A mapped ``Exception`` is raised instead of returned. A range with
    no mapping raises, so a test never silently reaches past its setup, and a bare
    whole-chain request (no ``from_date``) raises by name, which is what pins the chunked
    route.
    """

    def __init__(self, **windows) -> None:
        self._windows = windows.pop("windows")
        self.calls: list[tuple[str, str | None, str | None]] = []

    def get_chain(self, symbol, *, from_date=None, to_date=None, strike_count=None):
        if strike_count is not None:
            raise AssertionError("the fill must make no discovery request")
        if from_date is None:
            raise AssertionError(
                "the fill asked for the whole chain in one request. The biggest chains "
                "trip the gateway body limit, and those are the ones worth rescuing."
            )
        f = from_date.isoformat()
        t = to_date.isoformat() if to_date is not None else None
        self.calls.append((symbol, f, t))
        if (f, t) not in self._windows:
            raise AssertionError(f"no canned window for range {(f, t)}")
        answer = self._windows[(f, t)]
        if isinstance(answer, Exception):
            raise answer
        return answer

    def get_quotes(self, symbols):
        raise AssertionError("the fill is the chains surface alone")

    def token_mint_time(self):
        return et(2026, 9, 1, 9, 0)


def _both_windows(retyped: dict | None = None) -> _WindowVendor:
    """A vendor whose two windows each return one expiration.

    ``retyped`` sends a known field at a type its column refuses, on every contract of
    both windows, which is the shape a vendor-wide retype takes.
    """
    return _WindowVendor(
        windows={
            NEAR: _chain([NEAR_EXP], retyped=retyped),
            TAIL: _chain([TAIL_EXP], retyped=retyped),
        }
    )


def _fill(lake_root: Path, vendor, *, ticker: str = "SPY", pid: int = 7):
    """Run the real fill for one ticker, the way the guard calls it."""
    return capture.fill_option_close(
        ManualClock(start=FILL_MINUTE),
        vendor,
        ticker,
        slot=CLOSE,
        lake_root=lake_root,
        guards=GuardConstants(),
        plan=TWO_WINDOWS,
        pid=pid,
        session_phase="post_equity_close",
    )


def _timing_lines(root: Path, day: date) -> list[dict]:
    import json

    path = LakePaths(root).timing_path(day)
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def test_a_fill_writes_its_requests_under_the_close_it_lands_at(lake_root):
    # The fill's rows carry the close as ``snap_ts`` and land under the close's own date,
    # so its timing lines do the same, one per window it fetched.
    _fill(lake_root, _both_windows())

    lines = _timing_lines(lake_root, CLOSE.date())
    assert [(line["window_start"], line["window_end"]) for line in lines] == [NEAR, TAIL]
    assert {line["snap_ts"] for line in lines} == {CLOSE.isoformat()}
    assert {line["status"] for line in lines} == {200}


def test_a_fill_that_captured_nothing_still_writes_its_requests(lake_root):
    # A fill with no body lands no segment, which is exactly the fill worth taking apart.
    # The fill has no bound, so its 503 is sent once more and both attempts get a line
    # (#558). A builtin ``TimeoutError`` is not an httpx failure and is sent once.
    vendor = _WindowVendor(
        windows={NEAR: VendorResponse(status=503, body={}), TAIL: TimeoutError("read")}
    )

    result = _fill(lake_root, vendor)

    assert not result.landed
    lines = _timing_lines(lake_root, CLOSE.date())
    assert [(line["status"], line["error_class"]) for line in lines] == [
        (503, "http_503"),
        (503, "http_503"),
        (None, "timeout_error"),
    ]


def _rows(root: Path, ticker: str = "SPY", surface: str = CHAINS) -> list[dict]:
    directory = LakePaths(root).segment_dir(surface, ticker, DAY)
    if not directory.is_dir():
        return []
    return [
        row
        for path in sorted(directory.glob("*.arrows"))
        for row in journal.read_segment(path).to_pylist()
    ]


# -- 1. the close slot and the fetch minute --------------------------------------------


def test_the_fill_lands_the_close_slot_and_keeps_its_own_fetch_minute(lake_root):
    """The two timestamps are the point of the fill, and they must not collapse.

    A reader asking for the option close must get 16:15, so the close is the row's
    ``snap_ts``. The round trip must stay measurable, so the minute the fetch really ran
    in is the row's ``fetch_ts``. Stamping either one over the other loses the other.
    """
    result = _fill(lake_root, _both_windows())

    assert result.expirations == (NEAR_EXP, TAIL_EXP)
    assert result.landed
    rows = _rows(lake_root)
    assert rows, "the fill journaled nothing"
    assert {r["snap_ts"][:16] for r in rows} == {"2026-09-02T16:15"}
    assert {r["fetch_ts"][:16] for r in rows} == {"2026-09-02T16:18"}
    # Both provenance tags are the ones the 16:15 cycle would have carried.
    assert {r["close_tag"] for r in rows} == {OPTION_CLOSE}
    assert {r["session_phase"] for r in rows} == {"post_equity_close"}
    assert {r["row_kind"] for r in rows} == {journal.ROW_KIND_DATA}


def test_the_landed_fill_is_manifested_like_any_capture_segment(lake_root):
    """A segment with no manifest entry is invisible to the scrub and to compaction."""
    _fill(lake_root, _both_windows())

    segments = [
        rel for rel in latest_entries(lake_root) if "surface=chains" in rel and "SPY" in rel
    ]
    assert len(segments) == 1, f"expected one manifested fill segment, got {segments}"


def test_a_landed_fill_is_the_close_a_second_guard_run_reads(lake_root):
    """``close_tag_rows`` must count the fill as data, or a restart refetches it.

    The guard's first question is whether the day already holds ``option_close`` data
    rows. A fill landed under the wrong tag, or as a gap, would leave that question
    answered "no" and a second run would fetch the close again, past the window.
    """
    _fill(lake_root, _both_windows())

    rows = journal.close_tag_rows(lake_root, CHAINS, "SPY", DAY, OPTION_CLOSE)
    assert rows.data > 0
    assert rows.gaps == 0


# -- 2. the chunk plan, not one whole-chain request ------------------------------------


def test_the_fill_fetches_by_the_chunk_plan_rather_than_one_whole_chain_request(lake_root):
    """The route decision, pinned where a later edit cannot quietly undo it.

    A whole-chain request trips Schwab's gateway body limit on the biggest chains, and
    those are exactly the ones a close+5 rescue matters most for. So the fill reuses the
    cycle's own window plan. The vendor refuses a request with no ``from_date`` by name,
    so a fill that collapsed to one request fails here rather than passing quietly.
    """
    vendor = _both_windows()
    _fill(lake_root, vendor)

    # The two windows are fired concurrently (#532), so they reach the vendor in either order.
    assert Counter(vendor.calls) == Counter([("SPY", *NEAR), ("SPY", *TAIL)])
    # Each row carries the plan window that fetched it, the fetch provenance the nightly
    # re-tune groups by. A one-request fill would leave both null.
    rows = _rows(lake_root)
    assert {(r["window_start"], r["window_end"]) for r in rows} == {NEAR, TAIL}


# -- 3. a window that failed ------------------------------------------------------------


def test_a_window_that_failed_rides_the_fill_as_an_absence_marker(lake_root):
    """A partial fill still lands. The window it lost is named rather than dropped.

    The near window comes back too big and cannot be split past the depth bound, so it is
    given up. The tail still returns. The fill journals the tail's contracts as data and
    one absence marker gap row carrying the failed range and its class, all in one
    snapshot. A fill that refused outright here would throw away a window that did land.

    An earlier cycle captured both expirations, so the marker names the one series the
    failed window should have carried. That is what makes the returned set load-bearing:
    the marker row holds ``expiration_date`` like a data row does, so counting gap rows
    would report the fill as having captured a series it plainly did not.
    """
    capture.run_cycle(
        ManualClock(start=et(2026, 9, 2, 15, 59)),
        _both_windows(),
        Roster.from_mapping({"SPY": {"options": True, "chain_cadence": "1m"}}),
        lake_root,
        pid=3,
        guards=GuardConstants(),
        plan=TWO_WINDOWS,
    )
    vendor = _WindowVendor(windows={NEAR: TOO_BIG, TAIL: _chain([TAIL_EXP])})
    result = capture.fill_option_close(
        ManualClock(start=FILL_MINUTE),
        vendor,
        "SPY",
        slot=CLOSE,
        lake_root=lake_root,
        guards=GuardConstants(chain_chunk_max_split_depth=0),
        plan=TWO_WINDOWS,
        pid=7,
    )

    # The marker's expiration is not a captured one, so the returned set holds the tail
    # alone. The guard compares that against the day's baseline, so counting a series the
    # fill failed to fetch would hide the very shortfall the comparison exists to find.
    assert result.expirations == (TAIL_EXP,)
    # The fetch also hands back the window it gave up, which is what lets the guard tell a
    # series it missed from one the vendor no longer offers.
    assert result.absent_expirations == frozenset({NEAR_EXP})
    rows = [r for r in _rows(lake_root) if r["snap_ts"].startswith("2026-09-02T16:15")]
    markers = [r for r in rows if r["row_kind"] == journal.ROW_KIND_GAP]
    assert len(markers) == 1
    assert (markers[0]["window_start"], markers[0]["window_end"]) == NEAR
    assert markers[0]["error_class"] == capture.CHAIN_CHUNK_FAILED
    # The marker names the series the failed window should have carried, read off the
    # prior durable batch, and that series is absent from what the fill reports capturing.
    assert markers[0]["expiration_date"].startswith(NEAR_EXP)
    # The marker carries the close slot and the close tag like every other row of the
    # snapshot, so a tagged fill tags consistently.
    assert markers[0]["snap_ts"][:16] == "2026-09-02T16:15"
    assert markers[0]["close_tag"] == OPTION_CLOSE
    # The tail's contract still landed as data beside it.
    assert [r["occ_symbol"] for r in rows if r["row_kind"] == journal.ROW_KIND_DATA] == [
        _contract(TAIL_EXP, "CALL", bid=0)["symbol"]
    ]


def test_a_partial_snapshot_reports_the_class_of_the_window_it_lost(lake_root):
    """A landed segment that does hold a failure must say so to its caller.

    ``journal_snapshot`` returns the segment it wrote, and the loop's own partial snapshot
    flags that segment with the first failed window's class, the representative signal.
    Returning null for a segment carrying absence markers would hide the failure from
    every caller of this entry, which is the shape a reader later counts on.
    """
    outcome = capture.journal_snapshot(
        lake_root,
        CHAINS,
        "SPY",
        body=_chain_body([TAIL_EXP]),
        cycle_start=FILL_MINUTE,
        fetch_ts=FILL_MINUTE,
        fetch_end_ts=FILL_MINUTE,
        slot=CLOSE,
        pid=7,
        absent_markers=[
            journal.AbsentMarker(NEAR[0], NEAR[1], "http_429", NEAR_EXP),
            journal.AbsentMarker(TAIL[0], TAIL[1], "http_401", TAIL_EXP),
        ],
    )

    # The first, not the last. The classes are deliberately different, because the reason
    # for "first" is that a rate-limit, auth death, and a transient fault must stay apart,
    # and two markers of one class could not tell which end was reported.
    assert outcome.error_class == "http_429"
    assert outcome.row_kind == journal.ROW_KIND_DATA


# -- 4. a fill that captured nothing ----------------------------------------------------


def test_a_fill_whose_every_window_failed_writes_no_row(lake_root):
    """Nothing captured means nothing written, and the caller is told so.

    The day already carries the gap row from the cycle that failed at the close, which is
    what triggered the fill. A second row for that one minute would double-count it in
    every per-slot completeness read, so the failed attempt is recorded in the guard's
    outcome rather than on disk.
    """
    vendor = _WindowVendor(
        windows={
            NEAR: VendorResponse(status=401, body={}),
            TAIL: VendorResponse(status=401, body={}),
        }
    )
    result = _fill(lake_root, vendor)

    assert not result.landed
    assert result.expirations == ()
    # The class rides back, so the refusal can say which failure it was.
    assert result.error_class == "http_401"
    assert _rows(lake_root) == []
    assert latest_entries(lake_root) == {}


def test_a_failed_fill_leaves_the_days_existing_gap_row_standing_alone(lake_root):
    """End to end through the guard: one gap row for the minute before and after.

    The 16:15 cycle ran and failed, leaving one tagged gap row. The guard sees no data
    under the tag and calls the fill, which captures nothing. The minute must still carry
    exactly the one row it already had.
    """
    _gap_row(lake_root, "SPY", CLOSE)
    before = len(_rows(lake_root))
    vendor = _WindowVendor(windows={NEAR: VendorResponse(status=500, body={}), TAIL: TOO_BIG})

    outcome = _guard(
        lake_root, at=FILL_MINUTE, fill=lambda t, s: _fill(lake_root, vendor, ticker=t)
    ).run(DAY)

    assert outcome.filled == ()
    assert outcome.refused == ("SPY: captured nothing (http_500)",)
    assert len(_rows(lake_root)) == before == 1


# -- 5. the shape an ordinary cycle writes ----------------------------------------------


def test_the_filled_row_is_the_shape_an_ordinary_cycle_writes(lake_root, tmp_path):
    """Column for column, apart from the coordinates and tags the fill owns.

    The fill lands into the same partition an ordinary cycle writes to, and compaction
    merges both into one sealed file under one schema. A column the fill filled
    differently, or left null where a cycle fills it, would only surface at that merge or
    later in a query. So the two rows are compared here instead.
    """
    cycle_root = tmp_path / "cycle"
    cycle_root.mkdir()
    capture.run_cycle(
        ManualClock(start=CLOSE),
        _both_windows(),
        Roster.from_mapping({"SPY": {"options": True, "chain_cadence": "1m"}}),
        cycle_root,
        pid=7,
        guards=GuardConstants(),
        plan=TWO_WINDOWS,
        close_tag=OPTION_CLOSE,
        session_phase="post_equity_close",
    )
    _fill(lake_root, _both_windows())

    from_cycle = sorted(_rows(cycle_root), key=lambda r: r["occ_symbol"])
    from_fill = sorted(_rows(lake_root), key=lambda r: r["occ_symbol"])

    assert from_cycle and len(from_cycle) == len(from_fill)
    assert set(from_cycle[0]) == set(from_fill[0]), "the two rows have different columns"
    # ``fetch_ts``, ``fetch_end_ts`` and ``captured_at`` differ because the fill really
    # did fetch at a different minute, which is the one thing the fill is allowed to
    # differ in. Every other column must match.
    stamps = {"fetch_ts", "fetch_end_ts", "captured_at"}
    for cycle_row, fill_row in zip(from_cycle, from_fill, strict=True):
        for column in set(cycle_row) - stamps:
            assert cycle_row[column] == fill_row[column], f"{column} differs"


def test_a_quotes_snapshot_refuses_a_chain_fetchs_windows(lake_root):
    """The two chain-only arguments belong to a chains body, and say so.

    ``journal_snapshot`` serves both surfaces. Quoting a window on a quotes body has no
    meaning, and dropping it silently would leave a caller believing provenance landed
    that never did.
    """
    with pytest.raises(ValueError, match="chains body"):
        capture.journal_snapshot(
            lake_root,
            journal.QUOTES_SURFACE,
            "SPY",
            body={"SPY": {"quote": {}}},
            cycle_start=FILL_MINUTE,
            fetch_ts=FILL_MINUTE,
            fetch_end_ts=FILL_MINUTE,
            windows=[(DAY, None)],
        )


# -- the guard around the fill ----------------------------------------------------------


def _gap_row(root: Path, ticker: str, slot: datetime) -> None:
    """One tagged chains gap row, standing for the close cycle that ran and failed."""
    batch = journal._batch(
        CHAINS,
        [
            {
                "snap_ts": slot.isoformat(),
                "ticker": ticker,
                "row_kind": journal.ROW_KIND_GAP,
                "close_tag": OPTION_CLOSE,
                "schema_version": 1,
            }
        ],
    )
    stamp = slot.strftime("%Y%m%dT%H%M%S%f")
    with journal.SegmentWriter.open(root, CHAINS, ticker, slot.date(), stamp, 1) as writer:
        writer.write_cycle(batch)


def _guard(root: Path, *, at: datetime, fill, tickers=("SPY",)) -> close_guard.CloseGuard:
    """A ``CloseGuard`` over an in-memory master and spans covering both closes."""
    master = SecurityMaster()
    spans = CaptureSpans()
    open_at = et(2026, 9, 2, 9, 30)
    for ticker in tickers:
        iid = master.register(
            kind="equity", capture_start=open_at, valid_from=open_at.date(), ticker=ticker
        )
        spans.open_span(iid, open_at, True)
    return close_guard.CloseGuard(
        lake_root=root,
        spans=lambda: spans,
        session_clock=SessionClock(clock=ManualClock(start=at), calendar=weekday_sessions(WEEK)),
        master=lambda: master,
        fill=fill,
        pid=9,
    )


def test_a_vendor_that_raises_costs_one_ticker_its_fill_and_not_the_others(lake_root):
    """Skip-not-block, through the real fill. SPY's transport dies, QQQ still lands.

    One ticker's vendor failure must never cost another its close. The fill for SPY
    raises from inside the window fetch, which the guard catches per ticker, and QQQ's
    fill runs and journals.
    """
    dead = _WindowVendor(windows={NEAR: OSError("vendor down"), TAIL: OSError("vendor down")})
    alive = _both_windows()

    def fill(ticker: str, slot: datetime):
        if ticker == "SPY":
            raise RuntimeError("vendor down")
        return _fill(lake_root, alive, ticker=ticker)

    outcome = _guard(lake_root, at=FILL_MINUTE, fill=fill, tickers=("SPY", "QQQ")).run(DAY)

    assert outcome.filled == ("QQQ",)
    assert outcome.problems == ("chains/SPY option_close: RuntimeError",)
    assert _rows(lake_root, "QQQ")
    assert _rows(lake_root, "SPY") == []
    assert dead.calls == []


def test_the_membership_baseline_is_the_intraday_cycle_and_not_the_fill_itself(lake_root):
    """The shortfall comparison reads the baseline before the fill lands, never after.

    ``latest_expirations`` answers with the newest durable batch on the ticker, and the
    fill lands one. Read after the fill, it hands back the fill's own expirations, the
    comparison compares the fill against itself, and no shortfall is ever findable. The
    intraday cycle here carried two expirations and the fill returns one, so the
    difference must be reported.
    """
    capture.run_cycle(
        ManualClock(start=et(2026, 9, 2, 15, 59)),
        _both_windows(),
        Roster.from_mapping({"SPY": {"options": True, "chain_cadence": "1m"}}),
        lake_root,
        pid=3,
        guards=GuardConstants(),
        plan=TWO_WINDOWS,
    )
    short = _WindowVendor(windows={NEAR: _chain([NEAR_EXP]), TAIL: _chain([])})

    outcome = _guard(
        lake_root, at=FILL_MINUTE, fill=lambda t, s: _fill(lake_root, short, ticker=t)
    ).run(DAY)

    assert outcome.filled == ("SPY",)
    assert outcome.shortfalls == ("SPY: 1 expirations",)


# -- 6. the daemon's own wiring ----------------------------------------------------------


def test_the_guard_the_daemon_builds_carries_a_fill(tmp_path):
    """The one line #90 exists for. A guard with no fill never refetches anything.

    ``CloseGuard`` treats an unset fill as marker-only and says "no fill fetcher", so a
    daemon built without one watches the window and never uses it, with every test still
    green. This asserts the default wiring, with no seam handed in, passes a producer.
    """
    lake_root = tmp_path / "lake"
    lake_root.mkdir()
    config = write_config(tmp_path, lake_root)
    tickers = tmp_path / "tickers.yaml"
    tickers.write_text("SPY: {options: true, chain_cadence: 1m}\n")
    clock = ManualClock(start=FILL_MINUTE)

    guard = daemon._close_guard(
        str(config),
        str(tickers),
        SessionClock(clock=clock, calendar=weekday_sessions(WEEK)),
        clock,
        observer=SchemaDriftObserver(),
        publisher=_publisher(lake_root),
    )

    assert guard is not None
    assert guard._fill is not None, "the daemon built a guard that can never refetch"


@pytest.mark.parametrize("unset", [False, True], ids=["given paths", "unset paths"])
def test_the_daemon_hands_the_guard_a_fill_that_lands_the_close(unset, tmp_path, monkeypatch):
    """The whole production path, from the loop's dispatch down to the row on disk.

    Nothing here is replaced except the one thing a test cannot have: the ``schwab-py``
    client the vendor factory builds. Everything between the tick and the segment is the
    real code. That matters because this exact wiring shipped broken twice before, where
    a seam replaced in every test could have been a production no-op with the suite green.

    The clock starts at 16:14:30, so the sixth tick is 16:20, close+5, the moment the
    dispatch fires. The 16:15 cycle writes nothing, standing for the chain that failed at
    the close, so the guard finds the option close missing and fills it.

    The unset shape is the one the installed plist runs, which passes the daemon no path
    at all. ``MARKETLAKE_CONFIG`` points the config loader at this test's config, the
    shape ``control_plane render --config`` installs. No install sets
    ``MARKETLAKE_TICKERS``, so it stands in for the default roster path, which a test must
    not write. ``_close_fill`` is the only site that forwards the loop's config and token
    paths to ``fill_option_close_from_config``. Reaching it takes a guard that fills, which
    the daemon wiring file's rig never builds, and this is the only test that reaches a
    fill with unset paths. So only this test fails when the fill receives a mangled path.
    """
    lake_root = tmp_path / "lake"
    lake_root.mkdir()
    config = write_config(tmp_path, lake_root)
    tickers = tmp_path / "tickers.yaml"
    tickers.write_text("SPY: {options: true, chain_cadence: 1m}\n")

    master = SecurityMaster()
    iid = master.register(
        kind="equity", capture_start=et(2026, 9, 2, 9, 30), valid_from=DAY, ticker="SPY"
    )
    master.write(master_path(lake_root))
    spans = CaptureSpans()
    spans.open_span(iid, et(2026, 9, 2, 9, 30), True)
    spans.write(spans_path(lake_root))

    token = tmp_path / "token.json"
    if unset:
        monkeypatch.setenv(CONFIG_PATH_ENV, str(config))
        monkeypatch.setenv(TICKERS_PATH_ENV, str(tickers))
        # The loaders find this test's files through the variables alone. A file at a
        # default path would be found without them.
        for default in (default_config_path(), default_tickers_path(), default_token_path()):
            assert not default.exists()
            assert not is_protected(default)
    given = (None, None, None) if unset else (str(config), str(tickers), str(token))

    vendor = _both_windows()
    reads = PathReads.install(monkeypatch)
    monkeypatch.setattr(capture, "SchwabVendor", reads.vendor_factory(vendor))
    monkeypatch.setattr(capture, "load_chain_plan", lambda: TWO_WINDOWS)

    clock = ManualClock(start=et(2026, 9, 2, 16, 14, 30))
    ticks = [0]

    def six() -> bool:
        ticks[0] += 1
        return ticks[0] <= 6

    daemon.run_loop_from_config(
        config_path=given[0],
        tickers_path=given[1],
        token_path=given[2],
        clock=clock,
        calendar=weekday_sessions(WEEK),
        assertion_runner=lambda args: None,
        # The loop's own cycles write nothing, so the option close is missing when the
        # guard runs. That is the chain that failed at 16:15, which close+5 exists to
        # rescue.
        cycle_runner=lambda *, slot, close_tag, session_phase: capture.CycleResult(clock.now(), ()),
        transport=FakeTransport(),
        pinger=FakePinger(),
        compaction_runner=lambda args: None,
        pull_runner=None,
        live_upload=None,
        should_continue=six,
    )

    # The day also carries the startup walk's own gap markers, one per minute the loop
    # was dead for, which are not this claim's. The fill's rows are the data rows.
    rows = [r for r in _rows(lake_root) if r["row_kind"] == journal.ROW_KIND_DATA]
    assert rows, "the daemon's guard refetched nothing, so the close+5 window went unused"
    assert {r["snap_ts"][:16] for r in rows} == {"2026-09-02T16:15"}
    assert {r["close_tag"] for r in rows} == {OPTION_CLOSE}
    # The phase the 16:15 cycle would have carried, read off the slot by the producer.
    assert {r["session_phase"] for r in rows} == {"post_equity_close"}
    # The fetch really happened at close+5, five minutes after the slot the rows carry.
    assert {r["fetch_ts"][:16] for r in rows} == {"2026-09-02T16:20"}
    # The daemon's producer went through the chunk plan, not one whole-chain request.
    # The two windows are fired concurrently (#532), so they reach the vendor in either order.
    assert Counter(vendor.calls) == Counter([("SPY", *NEAR), ("SPY", *TAIL)])

    # Every read received the path the loop was given, the fill's own included.
    reads.assert_no_reader_escaped()
    assert {read.path for read in reads.of("load_config")} == {given[0]}
    assert {read.path for read in reads.of("load_tickers")} == {given[1]}
    token_reads = {str(read.path) for read in reads.of("read_token_mint", FROM_TOKEN)}
    assert token_reads == {str(default_token_path()) if unset else str(token)}
    assert "lake.capture.fill_option_close_from_config" in reads.callers("load_config")
    assert "lake.capture.fill_option_close_from_config" in reads.callers(FROM_TOKEN)


# -- what the lenses found: a fill that captured nothing, and one that gave up a window --


def test_a_fill_whose_windows_answered_with_no_contracts_writes_nothing(lake_root):
    """A 200 carrying an empty chain is a successful fetch that captured nothing.

    Schwab reports some faults in the body rather than in the status, so a window can
    come back 200 with empty expiration maps. That is a successful window to the chunker,
    which seeds the header and merges no contract, so the reassembled body is not
    ``None``. Landing it would leave a zero-row segment and a ``rows=0`` manifest entry
    standing for a close nobody captured, and the guard would report the close as filled.
    """
    empty = VendorResponse(
        status=200, body={"status": "FAILED", "callExpDateMap": {}, "putExpDateMap": {}}
    )
    result = _fill(lake_root, _WindowVendor(windows={NEAR: empty, TAIL: empty}))

    assert not result.landed
    assert _rows(lake_root) == []
    assert latest_entries(lake_root) == {}


def test_a_fill_whose_chain_drifted_writes_nothing_and_names_the_class(lake_root):
    """A vendor payload shape change costs the close of record, and reports rather than raises.

    Both windows answer 200 carrying a strike that holds a Mapping where a list of contracts
    belongs. The merge refuses each by type, so both are given up under ``chain_schema_drift``,
    nothing is captured, and the fill writes no segment and no manifest entry. The class rides
    the result, which is what lets the guard tell this from a transient fault.

    Before marketlake #305 that shape merged, because ``list.extend`` takes any iterable, and
    the Mapping's keys reached the row builder as contracts. This call goes through
    ``journal_snapshot`` unguarded, so the ``AttributeError`` left the fill entirely and the
    guard recorded a problem rather than a refusal, with the close lost either way.
    """
    drifted = _chain_body([NEAR_EXP])
    drifted["callExpDateMap"][f"{NEAR_EXP}:7"]["650.0"] = {
        "symbol": "SPY   260904C00650000",
        "bid": 1.0,
    }
    response = VendorResponse(status=200, body=drifted)
    result = _fill(lake_root, _WindowVendor(windows={NEAR: response, TAIL: response}))

    assert not result.landed
    assert result.error_class == capture.CHAIN_SCHEMA_DRIFT
    assert _rows(lake_root) == []
    assert latest_entries(lake_root) == {}


def test_a_fill_reports_a_window_it_gave_up_even_when_the_baseline_is_blind(lake_root):
    """The membership comparison cannot see a window that failed both times.

    The window that fails at close+5 is usually the one that failed intraday, so the
    baseline is blind in exactly the same place and the expiration difference comes out
    empty. The absence rides the snapshot as a gap row carrying its own class, so the
    lake's record stands, but without this the outcome named nothing and the operator's
    only channel printed an empty string for a close of record missing a whole window.
    """
    failing = {NEAR: _chain([NEAR_EXP]), TAIL: TOO_BIG}
    capture.run_cycle(
        ManualClock(start=et(2026, 9, 2, 15, 59)),
        _WindowVendor(windows=dict(failing)),
        Roster.from_mapping({"SPY": {"options": True, "chain_cadence": "1m"}}),
        lake_root,
        pid=3,
        guards=GuardConstants(chain_chunk_max_split_depth=0),
        plan=TWO_WINDOWS,
    )

    def fill(ticker: str, slot: datetime):
        return capture.fill_option_close(
            ManualClock(start=FILL_MINUTE),
            _WindowVendor(windows=dict(failing)),
            ticker,
            slot=slot,
            lake_root=lake_root,
            guards=GuardConstants(chain_chunk_max_split_depth=0),
            plan=TWO_WINDOWS,
            pid=7,
        )

    outcome = _guard(lake_root, at=FILL_MINUTE, fill=fill).run(DAY)

    # The fill stands for the series it does hold, which is the design's rule.
    assert outcome.filled == ("SPY",)
    # And the window it lost is named, so the report has something to print.
    assert outcome.shortfalls == ("SPY: 1 windows absent",)
    assert outcome.reportable


def test_a_dark_session_is_baseline_less_rather_than_a_phantom_shortfall(lake_root):
    """The baseline is the day's own cycle. Reaching back a day invents a shortfall.

    `latest_expirations` walks a ticker's segments across every date. On a session that
    captured nothing, the post-close restart this guard exists for, an unscoped read
    reaches back to an earlier session whose same-day series have since expired. Every
    one of them reads as missing from today's fill, which is a shortfall that cannot be
    true. The design's answer for a day with no cycle to compare against is baseline-less.
    """
    # Yesterday captured a series expiring yesterday, and one that lives on.
    capture.run_cycle(
        ManualClock(start=et(2026, 9, 1, 15, 59)),
        _WindowVendor(
            windows={
                (
                    date(2026, 9, 1).isoformat(),
                    (date(2026, 9, 1) + timedelta(days=9)).isoformat(),
                ): _chain(["2026-09-01"]),
                ((date(2026, 9, 1) + timedelta(days=10)).isoformat(), None): _chain([TAIL_EXP]),
            }
        ),
        Roster.from_mapping({"SPY": {"options": True, "chain_cadence": "1m"}}),
        lake_root,
        pid=3,
        guards=GuardConstants(),
        plan=TWO_WINDOWS,
    )
    # Today captured nothing at all, and the fill lands today's chain.
    outcome = _guard(
        lake_root, at=FILL_MINUTE, fill=lambda t, s: _fill(lake_root, _both_windows(), ticker=t)
    ).run(DAY)

    assert outcome.filled == ("SPY",)
    assert outcome.baseline_less == ("SPY",)
    # 2026-09-01 expired yesterday. It cannot be missing from today's close.
    assert outcome.shortfalls == ()


# -- what the mutation lens found: guarantees the suite stated and did not hold ---------


def test_the_returned_set_is_what_landed_rather_than_what_the_body_claimed(lake_root):
    """The read-back is the point, and counting off the body would pass without it.

    The returned set is compared against ``journal.latest_expirations``, which reads the
    ``expiration_date`` column of a durable batch. So this side has to be built from that
    same column. A series whose contract carries no ``expirationDate`` lands with a null
    there, so the body's expiration map names it and the landed column does not. Counting
    map keys would report a series the fill cannot actually price, and the guard's
    shortfall comparison would go quiet on exactly the case it exists to find.
    """
    nameless = _contract(NEAR_EXP, "CALL", bid=1.0)
    del nameless["expirationDate"]
    body = _chain_body([])
    body["callExpDateMap"] = {f"{NEAR_EXP}:7": {"650.0": [nameless]}}
    vendor = _WindowVendor(
        windows={NEAR: VendorResponse(status=200, body=body), TAIL: _chain([TAIL_EXP])}
    )

    result = _fill(lake_root, vendor)

    # The body named two series. Only one of them landed with an expiration a reader can
    # resolve, and that is the one the fill reports.
    assert result.expirations == (TAIL_EXP,)
    landed = {r["expiration_date"] for r in _rows(lake_root)}
    assert None in landed, "the nameless contract did not land, so the case is not exercised"


def test_the_fill_honours_a_recalibrated_guard_constant(tmp_path, monkeypatch):
    """A machine that tuned the split-depth bound must get a tuned close+5 fill.

    The bound decides how many midpoint splits a too-big window is worth before the range
    is given up, and it is tuned for the biggest chains, which are the ones a close+5
    rescue is for. Falling back to the built-in default here would leave the fill splitting
    on a machine whose config says not to.
    """
    lake_root = tmp_path / "lake"
    lake_root.mkdir()
    config = write_config(tmp_path, lake_root, guards={"chain_chunk_max_split_depth": 0})
    vendor = _WindowVendor(windows={NEAR: TOO_BIG, TAIL: _chain([TAIL_EXP])})
    clocks: list = []

    class _Stub:
        @staticmethod
        def from_token(token_path, *, api_key, app_secret, clock=None):
            clocks.append(clock)
            return vendor

    monkeypatch.setattr(capture, "SchwabVendor", _Stub)
    monkeypatch.setattr(capture, "load_chain_plan", lambda: TWO_WINDOWS)
    clock = ManualClock(start=FILL_MINUTE)

    capture.fill_option_close_from_config(
        "SPY",
        slot=CLOSE,
        clock=clock,
        config_path=str(config),
        token_path=str(tmp_path / "token.json"),
        pid=7,
    )

    # Depth 0 gives the near window up where it stands. The built-in default of 4 would
    # halve it and ask for ranges this vendor has never heard of.
    # The two windows are fired concurrently (#532), so they reach the vendor in either order.
    assert Counter(vendor.calls) == Counter([("SPY", *NEAR), ("SPY", *TAIL)])
    # The vendor was built with the fill's own clock, which is what turns request timing on.
    assert len(clocks) == 1
    assert clocks[0] is clock


def test_the_fill_builds_its_vendor_from_the_token_and_config_it_was_given(tmp_path, monkeypatch):
    """``--token`` is a real operator flag, and the fill has to honour it like the cycle.

    The daemon takes a token path and threads it down. A fill that fell back to the
    standard location would read a different token than the cycle running beside it, and
    blank credentials would fail every fill at the one moment the window is open.
    """
    lake_root = tmp_path / "lake"
    lake_root.mkdir()
    config = write_config(tmp_path, lake_root)
    token = tmp_path / "elsewhere" / "token.json"
    seen: list[tuple] = []

    class _Stub:
        @staticmethod
        def from_token(token_path, *, api_key, app_secret, clock=None):
            seen.append((str(token_path), api_key, app_secret))
            return _both_windows()

    monkeypatch.setattr(capture, "SchwabVendor", _Stub)
    monkeypatch.setattr(capture, "load_chain_plan", lambda: TWO_WINDOWS)

    capture.fill_option_close_from_config(
        "SPY",
        slot=CLOSE,
        clock=ManualClock(start=FILL_MINUTE),
        config_path=str(config),
        token_path=str(token),
        pid=7,
    )

    assert seen == [(str(token), "api-key", "app-secret")]


def test_the_daemon_threads_its_token_path_down_to_the_fill(tmp_path, monkeypatch):
    """The same flag, through the daemon's own wiring rather than the capture entry."""
    lake_root = tmp_path / "lake"
    lake_root.mkdir()
    config = write_config(tmp_path, lake_root)
    token = tmp_path / "elsewhere" / "token.json"
    seen: list[str] = []

    class _Stub:
        @staticmethod
        def from_token(token_path, *, api_key, app_secret, clock=None):
            seen.append(str(token_path))
            return _both_windows()

    monkeypatch.setattr(capture, "SchwabVendor", _Stub)
    monkeypatch.setattr(capture, "load_chain_plan", lambda: TWO_WINDOWS)
    clock = ManualClock(start=FILL_MINUTE)

    fill = daemon._close_fill(
        str(config),
        str(token),
        SessionClock(clock=clock, calendar=weekday_sessions(WEEK)),
        clock,
        observer=SchemaDriftObserver(),
        publisher=_publisher(lake_root),
    )
    fill("SPY", CLOSE)

    assert seen == [str(token)]


def test_two_fills_of_one_close_slot_land_as_separate_segments(lake_root):
    """The writer-session stamp comes from the fetch instant, never the slot.

    ``journal_snapshot`` promises that a re-run stamps a different ``start_ts`` so the
    ``O_CREAT | O_EXCL`` create never collides. Stamping from the close slot instead would
    give two fills of one close the same segment path, and the second would raise rather
    than land. The guard reaches here when the first fill's segment will not read, which
    it deliberately treats as a reason to fill anyway.
    """
    for minute in (FILL_MINUTE, FILL_MINUTE + timedelta(minutes=1)):
        capture.fill_option_close(
            ManualClock(start=minute),
            _both_windows(),
            "SPY",
            slot=CLOSE,
            lake_root=lake_root,
            guards=GuardConstants(),
            plan=TWO_WINDOWS,
            pid=7,
        )

    segments = sorted(LakePaths(lake_root).segment_dir(CHAINS, "SPY", DAY).glob("*.arrows"))
    assert len(segments) == 2, "two fills of one close collided on a single segment name"
    assert {r["snap_ts"][:16] for r in _rows(lake_root)} == {"2026-09-02T16:15"}


# -- the membership marker: a series absent from the fill is a row, not a hole ----------


def _captured_result(*expirations: str) -> capture.FillResult:
    """A fill that landed, carrying what it captured and no window given up."""
    return capture.FillResult(expirations or ("2026-09-04",))


def _markers(root: Path, ticker: str = "SPY") -> list[dict]:
    """Every membership-marker row the guard wrote for the day."""
    return [
        r for r in _rows(root, ticker) if r["error_class"] == close_guard.OPTION_CLOSE_SERIES_ABSENT
    ]


def _intraday(lake_root: Path, expirations: list[str], *, pid: int = 3) -> None:
    """One ordinary cycle before the close, the baseline the fill is judged against."""
    capture.run_cycle(
        ManualClock(start=et(2026, 9, 2, 15, 59)),
        _WindowVendor(windows={NEAR: _chain(expirations), TAIL: _chain([])}),
        Roster.from_mapping({"SPY": {"options": True, "chain_cadence": "1m"}}),
        lake_root,
        pid=pid,
        guards=GuardConstants(),
        plan=TWO_WINDOWS,
    )


def test_a_series_the_fill_did_not_return_gets_a_row_naming_it(lake_root):
    """The reason constant exists and, until now, no code path ever wrote it.

    The intraday chain carried two near-term series. The fill's windows all succeed and it
    comes back with one, which is the case the design names: Schwab may stop serving a
    same-day-expired series by close+5. The series that vanished has to become a row,
    because completeness is counted from rows, and a series never offered reads exactly
    like one quietly dropped when both are holes.
    """
    _intraday(lake_root, [NEAR_EXP, "2026-09-11"])
    short = _WindowVendor(windows={NEAR: _chain([NEAR_EXP]), TAIL: _chain([])})

    outcome = _guard(
        lake_root, at=FILL_MINUTE, fill=lambda t, s: _fill(lake_root, short, ticker=t)
    ).run(DAY)

    assert outcome.filled == ("SPY",)
    assert outcome.shortfalls == ("SPY: 1 expirations",)
    markers = _markers(lake_root)
    assert [m["expiration_date"] for m in markers] == ["2026-09-11"]
    assert markers[0]["row_kind"] == journal.ROW_KIND_GAP


def test_a_series_the_fetch_missed_is_not_relabelled_as_one_never_offered(lake_root):
    """The two populations are the whole point of the row, and they must stay apart.

    A series inside a window the fetch gave up was missed, and the fill already marked it
    with that window's own class. A series inside a window that was fetched successfully
    is one the vendor no longer offers. A plain expiration difference holds both, so
    marking that difference would write a second row over the first and call a fetch
    failure a delisting, which is the distinction this row exists to make.
    """
    _intraday(lake_root, [NEAR_EXP])
    # The near window carried the baseline's only series and now fails outright, so the
    # difference names it while the fill has already marked it as a window it lost.
    lost = _WindowVendor(windows={NEAR: TOO_BIG, TAIL: _chain([TAIL_EXP])})

    def fill(ticker: str, slot: datetime):
        return capture.fill_option_close(
            ManualClock(start=FILL_MINUTE),
            lost,
            ticker,
            slot=slot,
            lake_root=lake_root,
            guards=GuardConstants(chain_chunk_max_split_depth=0),
            plan=TWO_WINDOWS,
            pid=7,
        )

    outcome = _guard(lake_root, at=FILL_MINUTE, fill=fill).run(DAY)

    assert outcome.filled == ("SPY",)
    # Named as a window the fetch lost, never as a series the vendor withdrew.
    assert outcome.shortfalls == ("SPY: 1 windows absent",)
    assert _markers(lake_root) == []
    # The fill's own marker still stands, carrying the window's class rather than this
    # writer's, which is how a reader tells missed from never offered.
    lost_rows = [r for r in _rows(lake_root) if r["error_class"] == capture.CHAIN_CHUNK_FAILED]
    assert [r["expiration_date"] for r in lost_rows] == [NEAR_EXP]


def test_several_absent_series_land_as_several_rows_in_one_segment(lake_root):
    """One fact per series about one minute, so one batch rather than one segment each."""
    _intraday(lake_root, [NEAR_EXP, "2026-09-11", "2026-09-14"])
    short = _WindowVendor(windows={NEAR: _chain([NEAR_EXP]), TAIL: _chain([])})

    _guard(lake_root, at=FILL_MINUTE, fill=lambda t, s: _fill(lake_root, short, ticker=t)).run(DAY)

    markers = _markers(lake_root)
    assert [m["expiration_date"] for m in markers] == ["2026-09-11", "2026-09-14"]
    holding = [
        path
        for path in LakePaths(lake_root).segment_dir(CHAINS, "SPY", DAY).glob("*.arrows")
        if any(
            r["error_class"] == close_guard.OPTION_CLOSE_SERIES_ABSENT
            for r in journal.read_segment(path).to_pylist()
        )
    ]
    assert len(holding) == 1, "the markers were split across segments"


def test_the_membership_marker_carries_the_close_slot_and_its_minutes_phase(lake_root):
    """A marker a reader can place: the close it stands for, and the tags of that minute.

    ``session_phase`` is a fact about the minute rather than about the writer, so it is
    read off the calendar the same way the fill's own data rows at this minute read it.
    Two rows of one minute disagreeing about the phase would split a reader's day.
    """
    _intraday(lake_root, [NEAR_EXP, "2026-09-11"])
    short = _WindowVendor(windows={NEAR: _chain([NEAR_EXP]), TAIL: _chain([])})

    _guard(lake_root, at=FILL_MINUTE, fill=lambda t, s: _fill(lake_root, short, ticker=t)).run(DAY)

    marker = _markers(lake_root)[0]
    assert marker["snap_ts"].startswith("2026-09-02T16:15")
    assert marker["close_tag"] == OPTION_CLOSE
    assert marker["session_phase"] == "post_equity_close"
    # The window bounds stay null. Those name a range a fetch gave up on, and this series
    # sat in a window that was fetched successfully.
    assert marker["window_start"] is None
    assert marker["window_end"] is None


def test_the_membership_marker_leaves_a_skipped_pass_from_the_option_close_its_name(lake_root):
    """The marker's segment is named for close+5, never for the 16:15 its rows record.

    Gap marking names a segment for the first minute it marks, under the daemon's pid.
    A stall from the 16:14 tick to the 16:20 one owes 16:15 alone, and the guard runs
    first on that tick, so a marker named for 16:15 took the name the overrun pass then
    picked. That pass failed ``O_EXCL`` and its 16:15 row was lost (marketlake #608).
    """
    _intraday(lake_root, [NEAR_EXP, "2026-09-11"])
    short = _WindowVendor(windows={NEAR: _chain([NEAR_EXP]), TAIL: _chain([])})

    _guard(lake_root, at=FILL_MINUTE, fill=lambda t, s: _fill(lake_root, short, ticker=t)).run(DAY)

    assert len(_markers(lake_root)) == 1
    # The name a skipped-slot pass starting at the option close picks, under the guard's
    # pid. Opening it is what that pass does first.
    stamp = et(2026, 9, 2, 16, 15).strftime("%Y%m%dT%H%M%S%f")
    with journal.SegmentWriter.open(lake_root, CHAINS, "SPY", DAY, stamp, 9):
        pass


def test_a_taken_name_moves_the_membership_marker_on_and_says_so(lake_root):
    """A segment already holding close+5's name does not cost the membership marker.

    The marker steps one microsecond on, the segment already there keeps its row, and the
    run names the step, because a taken name means a writer the guard does not know of.
    """
    _intraday(lake_root, [NEAR_EXP, "2026-09-11"])
    deadline = et(2026, 9, 2, 16, 20).strftime("%Y%m%dT%H%M%S%f")
    with journal.SegmentWriter.open(lake_root, CHAINS, "SPY", DAY, deadline, 9):
        pass
    short = _WindowVendor(windows={NEAR: _chain([NEAR_EXP]), TAIL: _chain([])})

    outcome = _guard(
        lake_root, at=FILL_MINUTE, fill=lambda t, s: _fill(lake_root, short, ticker=t)
    ).run(DAY)

    assert "chains/SPY option_close: marker name taken 1 time(s), stepped past" in (
        outcome.problems
    )
    assert len(_markers(lake_root)) == 1
    stepped = et(2026, 9, 2, 16, 20, 0, 1).strftime("%Y%m%dT%H%M%S%f")
    directory = LakePaths(lake_root).segment_dir(CHAINS, "SPY", DAY)
    assert (directory / f"seg-{stepped}-9.arrows").exists()


def test_the_equity_close_marker_stays_phaseless_because_its_minute_is_open(lake_root):
    """The two close markers differ, and deriving the phase is why that is correct.

    16:00 is the last minute of the ``open`` phase, which the column records as null, and
    16:15 sits in ``post_equity_close``. Hardcoding either answer would put one of the two
    markers wrong, so both read the calendar.
    """
    _guard(lake_root, at=FILL_MINUTE, fill=lambda t, s: _captured_result()).run(DAY)

    spot = [
        r
        for r in _rows(lake_root, "SPY", journal.QUOTES_SURFACE)
        if r["error_class"] == close_guard.SPOT_CLOSE_UNOBSERVED
    ]
    assert spot and spot[0]["snap_ts"].startswith("2026-09-02T16:00")
    assert spot[0]["session_phase"] is None


def test_a_fill_that_captured_nothing_marks_no_series(lake_root):
    """No fill, no membership question. The day's own gap row still stands alone."""
    _intraday(lake_root, [NEAR_EXP, "2026-09-11"])
    before = len(_rows(lake_root))
    dead = VendorResponse(status=401, body={})

    outcome = _guard(
        lake_root,
        at=FILL_MINUTE,
        fill=lambda t, s: _fill(
            lake_root, _WindowVendor(windows={NEAR: dead, TAIL: dead}), ticker=t
        ),
    ).run(DAY)

    assert outcome.filled == ()
    assert _markers(lake_root) == []
    assert len(_rows(lake_root)) == before


def test_a_baseline_less_fill_marks_no_series(lake_root):
    """With no same-day cycle there is nothing to be short of, so nothing is claimed."""
    outcome = _guard(
        lake_root, at=FILL_MINUTE, fill=lambda t, s: _fill(lake_root, _both_windows(), ticker=t)
    ).run(DAY)

    assert outcome.baseline_less == ("SPY",)
    assert _markers(lake_root) == []


def test_a_second_guard_run_adds_no_duplicate_markers(lake_root):
    """The fill landed, so the close is observed and the second run must say nothing."""
    _intraday(lake_root, [NEAR_EXP, "2026-09-11"])
    short = _WindowVendor(windows={NEAR: _chain([NEAR_EXP]), TAIL: _chain([])})

    def runner(ticker, slot):
        return _fill(lake_root, short, ticker=ticker, pid=11)

    first = _guard(lake_root, at=FILL_MINUTE, fill=runner).run(DAY)
    after_first = len(_markers(lake_root))
    second = _guard(lake_root, at=FILL_MINUTE, fill=runner).run(DAY)

    assert first.filled == ("SPY",)
    assert second.filled == (), "the close was already observed, so nothing was owed"
    assert len(_markers(lake_root)) == after_first == 1


def test_an_absent_series_marker_refuses_a_surface_with_no_expirations():
    """An expiration is a chains column, so naming one elsewhere is a mistake, not a drop.

    The quotes schema has no ``expiration_date``. Building the row anyway would either
    raise deep in the batch builder or quietly discard the one field the row exists to
    carry, and a marker that names no series is indistinguishable from a plain gap.
    """
    with pytest.raises(ValueError, match="expiration"):
        journal.absent_series_rows(
            journal.QUOTES_SURFACE,
            ticker="SPY",
            slot=CLOSE,
            expirations=[NEAR_EXP],
            error_class=close_guard.OPTION_CLOSE_SERIES_ABSENT,
        )


# -- what the mutation lens found: the marker row's own columns ------------------------

# Every column a membership marker is allowed to fill. Everything else on the chains
# schema stays null, which is the all-columns-null rule a gap row is built on, and the
# one exception is the expiration the row exists to name.
_MARKER_FILLED = frozenset(
    {
        "snap_ts",
        "ticker",
        "row_kind",
        "error_class",
        "suspect",
        "close_tag",
        "session_phase",
        "schema_version",
        "expiration_date",
    }
)


def test_the_membership_markers_reason_is_the_literal_downstream_readers_key_on():
    """The wire value, not the symbol. A rename is a silent break for every reader.

    A test that filters rows by ``close_guard.OPTION_CLOSE_SERIES_ABSENT`` follows the
    constant wherever it goes, so it cannot notice the string changing. The string is the
    contract: ``docs/design.md`` and ``docs/build-plan.md`` both name this literal, and a
    reader in a later slice matches on it rather than importing the module.
    """
    assert close_guard.OPTION_CLOSE_SERIES_ABSENT == "option_close_series_absent"


def test_the_row_builder_stamps_the_reason_it_was_handed(lake_root):
    """``absent_series_rows`` is a general builder, not a hardcoded one.

    Hardcoding the close guard's own class here would mislabel every row a later caller
    writes, and the mislabel would be invisible because the guard passes that same class.
    """
    batch = journal.absent_series_rows(
        CHAINS,
        ticker="SPY",
        slot=CLOSE,
        expirations=[NEAR_EXP, "2026-09-11"],
        error_class="some_other_reason",
    )

    rows = batch.to_pylist()
    assert [r["error_class"] for r in rows] == ["some_other_reason", "some_other_reason"]
    assert [r["ticker"] for r in rows] == ["SPY", "SPY"]


def test_the_membership_marker_fills_only_the_columns_it_is_entitled_to(lake_root):
    """A gap row holds no market data, and this one holds exactly one extra field.

    A filled ``fetch_ts`` would make a row that observed nothing look like it observed
    something, and a ``suspect`` flag would change what a downstream quality filter
    drops. Asserting the whole row rather than the two window bounds is what keeps a
    later edit from quietly filling one of them.
    """
    _intraday(lake_root, [NEAR_EXP, "2026-09-11"])
    short = _WindowVendor(windows={NEAR: _chain([NEAR_EXP]), TAIL: _chain([])})

    _guard(lake_root, at=FILL_MINUTE, fill=lambda t, s: _fill(lake_root, short, ticker=t)).run(DAY)

    marker = _markers(lake_root)[0]
    assert marker["error_class"] == "option_close_series_absent"
    assert marker["ticker"] == "SPY"
    assert marker["suspect"] is False
    assert marker["schema_version"] == journal.SCHEMA_VERSION
    filled = {name for name, value in marker.items() if value is not None}
    assert filled == _MARKER_FILLED, f"unexpected columns on a gap row: {filled - _MARKER_FILLED}"


def test_the_shortfall_line_counts_every_missing_series(lake_root):
    """The report is what an operator reads, so an understated count is a silent loss."""
    _intraday(lake_root, [NEAR_EXP, "2026-09-11", "2026-09-14"])
    short = _WindowVendor(windows={NEAR: _chain([NEAR_EXP]), TAIL: _chain([])})

    outcome = _guard(
        lake_root, at=FILL_MINUTE, fill=lambda t, s: _fill(lake_root, short, ticker=t)
    ).run(DAY)

    assert outcome.shortfalls == ("SPY: 2 expirations",)


def test_a_marker_write_that_fails_is_a_problem_and_never_a_shortfall(lake_root):
    """Claiming a shortfall no row records is the one lie this writer must not tell.

    The shortfall line says the absence is on record. If the write failed, it is not, and
    reporting it anyway turns a hole into something an operator reads as handled.
    """
    _intraday(lake_root, [NEAR_EXP, "2026-09-11"])
    short = _WindowVendor(windows={NEAR: _chain([NEAR_EXP]), TAIL: _chain([])})
    guard = _guard(lake_root, at=FILL_MINUTE, fill=lambda t, s: _fill(lake_root, short, ticker=t))

    def refuse(*args, **kwargs):
        raise OSError("read-only file system")

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(guard, "_series_marker", refuse)
        outcome = guard.run(DAY)

    assert outcome.shortfalls == (), "a shortfall was claimed for a row that never landed"
    assert outcome.problems == ("chains/SPY option_close: OSError",)


def test_a_calendar_that_cannot_place_the_minute_costs_the_stamp_and_not_the_marker(lake_root):
    """The phase is provenance riding a marker. The marker is the record itself.

    Losing the stamp leaves a row whose phase is null, which is recoverable from the
    slot. Losing the marker leaves a hole, which is not. The guard's own docstring
    promises that order, so something has to hold it.
    """
    _intraday(lake_root, [NEAR_EXP, "2026-09-11"])
    short = _WindowVendor(windows={NEAR: _chain([NEAR_EXP]), TAIL: _chain([])})
    guard = _guard(lake_root, at=FILL_MINUTE, fill=lambda t, s: _fill(lake_root, short, ticker=t))

    def broken(slot):
        raise RuntimeError("calendar unavailable")

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(guard._session_clock, "phase_at", broken)
        outcome = guard.run(DAY)

    markers = _markers(lake_root)
    assert [m["expiration_date"] for m in markers] == ["2026-09-11"], "the marker was lost"
    assert markers[0]["session_phase"] is None
    assert outcome.shortfalls == ("SPY: 1 expirations",)


# -- 10. the schema-drift signature the fill writes and pages ---------------------------


def _drift_fill(tmp_path, lake_root, monkeypatch, *, observer, transport, clock):
    """The daemon's own fill closure, wired to a shared observer and a real publisher.

    Nothing between the closure and the segment is replaced except the ``schwab-py``
    client the vendor factory builds, which is the one thing a test cannot have. So a
    fill that pages here is a fill that pages in production.
    """
    config = write_config(tmp_path, lake_root)
    vendors: list = []

    class _Stub:
        @staticmethod
        def from_token(token_path, *, api_key, app_secret, clock=None):
            return vendors.pop(0)

    monkeypatch.setattr(capture, "SchwabVendor", _Stub)
    monkeypatch.setattr(capture, "load_chain_plan", lambda: TWO_WINDOWS)
    fill = daemon._close_fill(
        str(config),
        str(tmp_path / "token.json"),
        SessionClock(clock=clock, calendar=weekday_sessions(WEEK)),
        clock,
        observer=observer,
        publisher=_publisher(lake_root, transport),
    )
    return fill, vendors


def _cycle_segment(ticker: str, *routed: str) -> capture.SegmentOutcome:
    """One ordinary cycle's chains segment for a ticker, drifting the named columns."""
    return capture.SegmentOutcome(
        surface=CHAINS,
        ticker=ticker,
        path=Path("segment.arrows"),
        partition=f"{CHAINS}/ticker={ticker}/date=2026-09-02/segment.arrows",
        row_kind=journal.ROW_KIND_DATA,
        rows=1,
        error_class=None,
        fetched_at=None,
        data_rows=1,
        routed_columns=routed,
    )


def test_a_fill_on_a_retyped_field_carries_the_drift_signature(lake_root):
    """The case that is silently empty today, measured end to end.

    The vendor sends ``openInterest`` as a float against the pinned ``int64``. The parser
    nulls the column and parks the raw value in ``extra``, which is the signature, and
    ``journal.routed_columns`` reads it back off the batch the fill just built. Before this
    the segment carried all three of those facts and the result carried none of them.
    """
    result = _fill(lake_root, _both_windows(RETYPED_OPEN_INTEREST))

    assert result.routed_columns == ("open_interest",)
    rows = [r for r in _rows(lake_root) if r["row_kind"] == journal.ROW_KIND_DATA]
    assert rows, "the fill landed nothing, so there was no payload to read"
    assert {r["open_interest"] for r in rows} == {None}
    assert all("openInterest" in r["extra"] for r in rows)


def test_a_fill_that_meets_no_drift_reports_none_and_lands_the_same_segment(lake_root):
    """The ordinary path, which is every fill this lake has run.

    ``extra`` is non-null on zero of the lake's sealed rows, so this is the case the scan
    answers on every real fill. It must cost the segment nothing and report nothing.
    """
    result = _fill(lake_root, _both_windows())

    assert result.routed_columns == ()
    rows = [r for r in _rows(lake_root) if r["row_kind"] == journal.ROW_KIND_DATA]
    assert rows
    assert {r["open_interest"] for r in rows} == {100}
    assert {r["extra"] for r in rows} == {None}


def test_a_drift_scan_that_raises_costs_the_finding_and_not_the_fill(lake_root, capsys):
    """A diagnostic must never cost a minute, the rule the cycle's own writer states.

    It buys more here than it does in the cycle. Onboarding calls ``journal_snapshot``
    last of all, after the master, the spans and their manifest entries have committed, so
    an unguarded raise would leave a registered capturing ticker with no sign-off report.
    The failure is not silent: it reaches the launchd log the restart script points at.
    """

    def boom(surface, batch):
        raise RuntimeError("the scan broke")

    original = journal.routed_columns
    journal.routed_columns = boom
    try:
        result = _fill(lake_root, _both_windows(RETYPED_OPEN_INTEREST))
    finally:
        journal.routed_columns = original

    assert result.landed
    assert result.routed_columns == ()
    assert "schema-drift scan failed on chains SPY: RuntimeError: the scan broke" in (
        capsys.readouterr().err
    )


def test_the_daemon_pages_a_fill_that_found_a_drift(tmp_path, monkeypatch):
    """The whole path, from the daemon's fill closure to a message on the transport.

    Capture stops at the option close, so the fill writes the session's last segment. A
    retype that starts inside the five-minute window otherwise reaches nobody until the
    next session's first cycle, about seventeen hours later, and those are the rows
    ``load_chain(snap=None)`` resolves to.

    The page says the observation was partial, because a fill reads one ticker and its
    count would be one however far the retype reaches.
    """
    lake_root = tmp_path / "lake"
    lake_root.mkdir()
    transport = FakeTransport()
    fill, vendors = _drift_fill(
        tmp_path,
        lake_root,
        monkeypatch,
        observer=SchemaDriftObserver(),
        transport=transport,
        clock=ManualClock(start=FILL_MINUTE),
    )
    vendors.append(_both_windows(RETYPED_OPEN_INTEREST))

    result = fill("SPY", CLOSE)

    assert result.routed_columns == ("open_interest",)
    assert len(transport.messages) == 1
    message = transport.messages[0]
    assert message.event == SCHEMA_DRIFT_EVENT
    assert "chains: open_interest." in message.body
    assert "Only SPY was read, not a whole cycle" in message.body


def test_the_page_names_the_ticker_the_fill_actually_read(tmp_path, monkeypatch):
    """Every other fill case here reads SPY, so a constant would pass all of them.

    A fill's page names one ticker and the observer files the finding under that name. A
    constant would file QQQ's drift under SPY, and the clearance line keys on the ticker,
    so a clean SPY cycle would then forgive a drift QQQ is still carrying.
    """
    lake_root = tmp_path / "lake"
    lake_root.mkdir()
    transport = FakeTransport()
    fill, vendors = _drift_fill(
        tmp_path,
        lake_root,
        monkeypatch,
        observer=SchemaDriftObserver(),
        transport=transport,
        clock=ManualClock(start=FILL_MINUTE),
    )
    vendors.append(_both_windows(RETYPED_OPEN_INTEREST))

    fill("QQQ", CLOSE)

    assert "Only QQQ was read" in transport.messages[0].body


def test_a_fill_does_not_clear_a_column_another_ticker_is_drifting(tmp_path, monkeypatch):
    """The load-bearing one, and the trap a one-segment ``CycleResult`` falls into.

    ``observe`` clears with ``(was - observed) & named``, where ``named`` is the cycle's
    roster, and the comment above it says a ticker the roster no longer names "drops out
    here, which is what lets a retirement clear". A fill names one ticker, so feeding its
    outcome in as a cycle result reads every other ticker as retired. Such a result
    type-checks and reads as a cycle, which is what makes it the easy wrong answer.

    Nothing would be lost on disk and no page would be missed. The cost is a duplicate,
    which is what the observer remembers tickers to prevent.

    Four steps, and the page count at the end is what proves all four of them.

    1. An ordinary cycle where QQQ drifts ``open_interest`` and SPY is clean. One page.
    2. A fill on SPY that drifts ``volume``. A second page, and QQQ's drift must survive it.
    3. A second fill on SPY drifting the same column. No page, by the transition rule.
    4. An ordinary cycle with QQQ still drifting. No page, because nothing cleared.

    Two pages in total. Feeding the observer a one-ticker cycle result costs a third at
    step 4, and paging on every fill rather than on a transition costs one at step 3.
    """
    lake_root = tmp_path / "lake"
    lake_root.mkdir()
    transport = FakeTransport()
    observer = SchemaDriftObserver()
    clock = ManualClock(start=FILL_MINUTE)
    fill, vendors = _drift_fill(
        tmp_path, lake_root, monkeypatch, observer=observer, transport=transport, clock=clock
    )
    publisher = _publisher(lake_root, transport)

    def ordinary_cycle() -> None:
        result = capture.CycleResult(
            snap_ts=CLOSE,
            segments=(_cycle_segment("QQQ", "open_interest"), _cycle_segment("SPY")),
        )
        schema_drift.page(publisher, observer.observe(result), now=CLOSE)

    ordinary_cycle()
    for minute in (FILL_MINUTE, FILL_MINUTE + timedelta(minutes=1)):
        clock.set(minute)
        vendors.append(_both_windows(RETYPED_VOLUME))
        assert fill("SPY", CLOSE).routed_columns == ("volume",)
    ordinary_cycle()

    bodies = [message.body for message in transport.messages]
    assert len(bodies) == 2, bodies
    assert sum("open_interest" in body for body in bodies) == 1
    assert sum("volume" in body for body in bodies) == 1


def test_the_daemon_shares_one_drift_observer_between_its_cycles_and_its_fill(
    tmp_path, monkeypatch
):
    """The wiring line, held from the outside rather than by the closure's own argument.

    ``run_loop_from_config`` hoists the alarm above the guard so ``_close_guard`` can hand
    the fill the same ``SchemaDriftObserver`` the cycle hook observes on. Every other test
    here builds the closure by calling ``_close_fill`` directly and passes an observer it
    made itself, so all of them pass with a private observer behind the guard and none of
    them says the daemon shares one.

    What a private observer costs is the transition rule, twice over. A column the
    morning's cycles already paged pages again from the fill, because the fill's observer
    has never seen it. The fill's own finding then never reaches the cycle observer, so
    the next morning's first cycle reads it as fresh and pages a third time.

    The 16:15 cycle here drifts ``open_interest`` and writes nothing to disk, so the guard
    still finds the option close missing and fills it at 16:20. The fill's payload drifts
    the same column. One vendor fact, and the count at the end is one page.
    """
    lake_root = tmp_path / "lake"
    lake_root.mkdir()
    config = write_config(tmp_path, lake_root)
    tickers = tmp_path / "tickers.yaml"
    tickers.write_text("SPY: {options: true, chain_cadence: 1m}\n")

    master = SecurityMaster()
    iid = master.register(
        kind="equity", capture_start=et(2026, 9, 2, 9, 30), valid_from=DAY, ticker="SPY"
    )
    master.write(master_path(lake_root))
    spans = CaptureSpans()
    spans.open_span(iid, et(2026, 9, 2, 9, 30), True)
    spans.write(spans_path(lake_root))

    vendor = _both_windows(RETYPED_OPEN_INTEREST)

    class _Stub:
        @staticmethod
        def from_token(token_path, *, api_key, app_secret, clock=None):
            return vendor

    monkeypatch.setattr(capture, "SchwabVendor", _Stub)
    monkeypatch.setattr(capture, "load_chain_plan", lambda: TWO_WINDOWS)

    clock = ManualClock(start=et(2026, 9, 2, 16, 14, 30))
    transport = FakeTransport()
    ticks = [0]

    def six() -> bool:
        ticks[0] += 1
        return ticks[0] <= 6

    def drifting_cycle(*, slot, close_tag, session_phase):
        return capture.CycleResult(clock.now(), (_cycle_segment("SPY", "open_interest"),))

    daemon.run_loop_from_config(
        config_path=str(config),
        tickers_path=str(tickers),
        token_path=str(tmp_path / "token.json"),
        clock=clock,
        calendar=weekday_sessions(WEEK),
        assertion_runner=lambda args: None,
        cycle_runner=drifting_cycle,
        transport=transport,
        pinger=FakePinger(),
        compaction_runner=lambda args: None,
        pull_runner=None,
        live_upload=None,
        should_continue=six,
    )

    drift = [m for m in transport.messages if m.event == SCHEMA_DRIFT_EVENT]
    assert len(drift) == 1, [m.body for m in drift]
    # The cycle's page, not the fill's: it names a measured reach rather than one ticker.
    assert "chains: open_interest on 1 ticker(s)" in drift[0].body
    # The fill really ran, so the silence is a shared observer rather than a fill that
    # never happened.
    # The two windows are fired concurrently (#532), so they reach the vendor in either order.
    assert Counter(vendor.calls) == Counter([("SPY", *NEAR), ("SPY", *TAIL)])


def test_the_fill_closes_the_client_it_built(tmp_path, monkeypatch):
    """A fill builds a client for one call, so it closes it when the call ends.

    Since marketlake #532 the fill's windows are fired concurrently, one connection each, and
    authlib's client frees its sockets only when the cyclic collector runs.
    """
    lake_root = tmp_path / "lake"
    lake_root.mkdir()
    config = write_config(tmp_path, lake_root)
    vendor = _both_windows()
    closes: list[int] = []
    vendor.close = lambda: closes.append(1)
    closed_at_request: list[int] = []
    get_chain = vendor.get_chain

    def recording_get_chain(*args, **kwargs):
        closed_at_request.append(len(closes))
        return get_chain(*args, **kwargs)

    vendor.get_chain = recording_get_chain

    class _Stub:
        @staticmethod
        def from_token(token_path, *, api_key, app_secret, clock=None):
            return vendor

    monkeypatch.setattr(capture, "SchwabVendor", _Stub)
    monkeypatch.setattr(capture, "load_chain_plan", lambda: TWO_WINDOWS)

    capture.fill_option_close_from_config(
        "SPY",
        slot=CLOSE,
        clock=ManualClock(start=FILL_MINUTE),
        config_path=str(config),
        token_path=str(tmp_path / "token.json"),
        pid=7,
    )

    assert closes == [1]
    # Both windows went out before the close, not after it.
    assert closed_at_request == [0, 0]
