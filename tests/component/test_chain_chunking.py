"""The windowed chain fetch, over the real filesystem.

A full SPY option chain exceeds Schwab's gateway body limit, so the capture cycle fetches
a chain by a plan of date windows and reassembles it into one snapshot. There is no
discovery request on the hot path. These run one whole cycle over real journal segments
with a programmable fake vendor, a manual clock, and a small injected plan. No network and
no wall clock are crossed. So the tier is component: one subsystem, capture, over real
files, with the vendor and clock still fake.

They cover the chunker's contract:

1. The plan's windows are each fetched by their date range, with no ``strike_count``
   discovery call, and reassembled into one chains segment. The header comes from the
   first window that succeeded.
2. Only a genuine size failure, a ``TooBigBody`` 502 or a body flagged
   ``isChainTruncated``, is split at its date midpoint and refetched until it succeeds.
3. A non-size failure, a non-2xx status or a raised exception, is recorded once with its
   own error class and never split. A transient one, such as a 5xx, is sent once more first
   (#558), and the window still carries one absent-marker.
4. A window that fails becomes one absent-marker gap row inside a tagged partial snapshot,
   carrying that window's class, while the other windows journal normally.
5. A chain where every window fails is a whole-chain gap carrying the first failed
   window's class.
6. The midpoint-split recursion honours the depth bound.
7. A body the merge cannot read is given up under its own drift class rather than the size
   class, leaves nothing half-merged behind it, and costs the whole window it arrived in
   because it is never split. A reassembled body the row builder rejects fails open to a
   whole-chain gap carrying that failure's own class, rather than leaving the cycle.
"""

from __future__ import annotations

import json
from collections import Counter
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pytest

from lake import capture, journal
from lake.chain_plan import ChainPlan
from lake.config import GuardConstants
from lake.manifest import LedgerNotUtf8, latest_entries, manifest_path
from lake.tickers import Roster
from lake.vendor import VendorError, VendorResponse
from tests.support.clock import ManualClock

CHAINS = journal.CHAINS_SURFACE
QUOTES = journal.QUOTES_SURFACE

# A clock whose seconds are non-zero, so flooring to the minute is observable. The cycle's
# session date is this instant's date, 2026-08-24, and the plan's day offsets add to it.
_CLOCK_START = datetime(2026, 8, 24, 13, 30, 45, tzinfo=UTC)
SESSION = date(2026, 8, 24)


def _d(offset: int) -> str:
    """The ISO date `offset` days after the session date, the way a window resolves."""
    return (SESSION + timedelta(days=offset)).isoformat()


# A 502 the way Schwab's gateway rejects an over-large chain body.
_TOO_BIG = VendorResponse(status=502, body={"errorcode": "protocol.http.TooBigBody"})

# A minimal batched-quote response so the cycle's quote leg lands cleanly beside the chain.
_QUOTES = VendorResponse(
    status=200,
    body={
        "SPY": {
            "assetMainType": "EQUITY",
            "realtime": True,
            "quote": {
                "bidPrice": 649.98,
                "askPrice": 650.02,
                "lastPrice": 650.0,
                "quoteTime": 1787000100000,
            },
        }
    },
)


def _roster() -> Roster:
    return Roster.from_mapping({"SPY": {"options": True, "chain_cadence": "1m"}})


def _contract(exp_iso: str, put_call: str, *, bid: float, oi: int) -> dict:
    """One synthetic contract, enough fields for the calibrated row builder to read."""
    letter = "C" if put_call == "CALL" else "P"
    return {
        "symbol": f"SPY   {exp_iso.replace('-', '')}{letter}00650000",
        "putCall": put_call,
        "strikePrice": 650.0,
        "expirationDate": f"{exp_iso}T20:00:00.000+00:00",
        "quoteTimeInLong": 1787000099000,
        "bid": bid,
        "openInterest": oi,
    }


def _chain_body(
    expirations: list[str],
    *,
    truncated: bool = False,
    underlying_price: float = 650.0,
) -> dict:
    """A chain body carrying one call and one put per named expiration."""
    call_map: dict[str, dict[str, list]] = {}
    put_map: dict[str, dict[str, list]] = {}
    count = 0
    for exp_iso in expirations:
        key = f"{exp_iso}:7"
        call_map[key] = {"650.0": [_contract(exp_iso, "CALL", bid=1.0, oi=100)]}
        put_map[key] = {"650.0": [_contract(exp_iso, "PUT", bid=0.9, oi=90)]}
        count += 2
    return {
        "status": "SUCCESS",
        "underlying": None,
        "underlyingPrice": underlying_price,
        "interestRate": 4.25,
        "dividendYield": 1.28,
        "isDelayed": False,
        "isChainTruncated": truncated,
        "numberOfContracts": count,
        "callExpDateMap": call_map,
        "putExpDateMap": put_map,
    }


def _chain_response(expirations: list[str], **kwargs) -> VendorResponse:
    return VendorResponse(status=200, body=_chain_body(expirations, **kwargs))


class _WindowVendor:
    """A programmable ``Vendor`` for the windowed chunker.

    ``windows`` maps a ``(from_iso, to_iso)`` date range to its response, so the split tree
    is driven exactly. ``to_iso`` is ``None`` for the open tail, mirroring how the fetcher
    passes ``to_date=None``. A mapped value that is an ``Exception`` is raised instead of
    returned, to model a fetch that raises. A requested range with no mapping raises, so a
    test never silently reaches past its setup. The chunker records a raise with its own
    class rather than splitting, so the deterministic tests assert ``chain_calls`` (and the
    ``_calls_for`` helper) to check the exact ranges fetched. Any ``strike_count`` call raises,
    proving the hot path makes no discovery request.
    """

    def __init__(
        self, *, windows: dict[tuple[str, str | None], VendorResponse | Exception]
    ) -> None:
        self._windows = windows
        self.chain_calls: list[tuple[str, str | None, str | None]] = []

    def get_chain(self, symbol, *, from_date=None, to_date=None, strike_count=None):
        if strike_count is not None:
            raise AssertionError("the windowed chunker must not make a strike_count call")
        f = from_date.isoformat() if from_date is not None else None
        t = to_date.isoformat() if to_date is not None else None
        self.chain_calls.append((symbol, f, t))
        key = (f, t)
        if key not in self._windows:
            raise AssertionError(f"no canned window for range {key}")
        result = self._windows[key]
        if isinstance(result, Exception):
            raise result
        return result

    def get_quotes(self, symbols):
        return _QUOTES

    def token_mint_time(self):
        return datetime(2026, 8, 23, tzinfo=UTC)


def _assert_calls(vendor: _WindowVendor, cap: int, expected: list) -> None:
    """Assert the ranges a chain fetch requested, in order where order is defined.

    At a cap of 1 the windows are fetched one at a time on the calling thread, so the
    sequence is the contract, as it was before marketlake #532. Above it the windows are
    fired concurrently and arrive at the vendor in whatever order the threads reach it, so
    what is asserted is that each range was requested exactly as often as expected.
    """
    if cap == 1:
        assert vendor.chain_calls == expected
    else:
        assert Counter(vendor.chain_calls) == Counter(expected)


def _calls_for(vendor: _WindowVendor, from_iso: str, to_iso: str | None) -> int:
    """How many times a given date range was fetched, to prove split fan-out or its absence."""
    return sum(1 for (_sym, f, t) in vendor.chain_calls if (f, t) == (from_iso, to_iso))


def _run(
    vendor: _WindowVendor,
    lake_root: Path,
    plan: ChainPlan,
    *,
    guards: GuardConstants | None = None,
    pid: int = 4242,
):
    # ``pid`` distinguishes two cycles in one lake. The manual clock restarts at the same
    # instant each call, so a second cycle needs its own pid to get its own segment name.
    return capture.run_cycle(
        ManualClock(start=_CLOCK_START),
        vendor,
        _roster(),
        lake_root,
        pid=pid,
        guards=guards,
        plan=plan,
    )


def _chain_rows(result, ticker: str = "SPY") -> list[dict]:
    return journal.read_segment(result.segment(CHAINS, ticker).path).to_pylist()


# -- 1. the plan's windows reassemble to one segment -------------------------------------


@pytest.mark.parametrize("cap", [1, 20])
def test_windows_reassemble_to_one_segment_with_the_first_success_header(lake_root, cap):
    # Two windows: a near-term closed window and the open tail. Each returns one expiration.
    # Both reassemble into one snapshot. The header comes from the first successful window,
    # so its underlying price wins over the tail's deliberately different one.
    plan = ChainPlan(((0, 9), (10, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(9)): _chain_response(["2026-08-28"], underlying_price=650.0),
            (_d(10), None): _chain_response(["2026-09-18"], underlying_price=999.0),
        },
    )
    result = _run(vendor, lake_root, plan, guards=GuardConstants(capture_max_concurrency=cap))

    # Exactly one chains segment for SPY, and it is a data segment.
    chain_segs = [s for s in result.segments if s.surface == CHAINS]
    assert len(chain_segs) == 1
    assert chain_segs[0].row_kind == journal.ROW_KIND_DATA
    assert chain_segs[0].error_class is None

    rows = _chain_rows(result)
    # All four contracts across the two windows survived, none duplicated.
    assert len(rows) == 4
    assert all(r["row_kind"] == journal.ROW_KIND_DATA for r in rows)
    assert {r["occ_symbol"] for r in rows} == {
        _contract(exp, side, bid=0, oi=0)["symbol"]
        for exp in ("2026-08-28", "2026-09-18")
        for side in ("CALL", "PUT")
    }
    # The header is the first successful window's, repeated on every row.
    assert {r["underlying_price"] for r in rows} == {650.0}
    assert {r["interest_rate"] for r in rows} == {4.25}
    # The count is the four reassembled contracts, and nothing was given up, so the chain
    # reads untruncated.
    assert {r["number_of_contracts"] for r in rows} == {4}
    assert {r["is_chain_truncated"] for r in rows} == {False}
    # Each row carries the plan window holding its expiration as fetch provenance: the near
    # expiration sits in the closed window, the far one on the open tail.
    by_exp = {r["expiration_date"]: (r["window_start"], r["window_end"]) for r in rows}
    assert by_exp["2026-08-28T20:00:00.000+00:00"] == (_d(0), _d(9))
    assert by_exp["2026-09-18T20:00:00.000+00:00"] == (_d(10), None)

    # The request trace is exactly the plan's two windows, fetched by date range, with no
    # strike_count discovery call anywhere.
    _assert_calls(
        vendor,
        cap,
        [
            ("SPY", _d(0), _d(9)),
            ("SPY", _d(10), None),
        ],
    )


# -- 2. a too-big window is split at its date midpoint -----------------------------------


@pytest.mark.parametrize("cap", [1, 20])
def test_a_too_big_window_splits_at_its_date_midpoint(lake_root, cap):
    # One closed window ten days wide. The whole-range fetch 502s, so it is halved at its
    # date midpoint and each half succeeds. All four contracts land, with no gaps. The open
    # tail is empty.
    plan = ChainPlan(((0, 10), (11, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(10)): _TOO_BIG,
            (_d(0), _d(5)): _chain_response(["2026-08-27"]),
            (_d(6), _d(10)): _chain_response(["2026-09-01"]),
            (_d(11), None): _chain_response([]),
        },
    )
    result = _run(vendor, lake_root, plan, guards=GuardConstants(capture_max_concurrency=cap))

    rows = _chain_rows(result)
    assert len(rows) == 4
    assert all(r["row_kind"] == journal.ROW_KIND_DATA for r in rows)
    assert result.segment(CHAINS, "SPY").error_class is None
    # The split is visible in the request trace: the full window, then its two date halves
    # (midpoint at offset 5), then the open tail. That sequence holds at a cap of 1. Above
    # it the tail's request runs beside the split, so only the set of ranges is asserted.
    _assert_calls(
        vendor,
        cap,
        [
            ("SPY", _d(0), _d(10)),
            ("SPY", _d(0), _d(5)),
            ("SPY", _d(6), _d(10)),
            ("SPY", _d(11), None),
        ],
    )


def test_an_is_chain_truncated_200_also_splits(lake_root):
    # A 200 flagged isChainTruncated is just as "too big" as a 502, so it splits too.
    plan = ChainPlan(((0, 1), (2, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(1)): _chain_response(["2026-08-24"], truncated=True),
            (_d(0), _d(0)): _chain_response(["2026-08-24"]),
            (_d(1), _d(1)): _chain_response(["2026-08-25"]),
            (_d(2), None): _chain_response([]),
        },
    )
    result = _run(vendor, lake_root, plan)

    rows = _chain_rows(result)
    assert len(rows) == 4
    assert all(r["row_kind"] == journal.ROW_KIND_DATA for r in rows)


def test_a_nested_fault_too_big_502_also_splits(lake_root):
    # The real Schwab gateway nests the TooBigBody errorcode under fault.detail. It is a size
    # signal too, so it splits like the top-level errorcode form the other tests use.
    nested_too_big = VendorResponse(
        status=502,
        body={"fault": {"detail": {"errorcode": "protocol.http.TooBigBody"}}},
    )
    plan = ChainPlan(((0, 1), (2, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(1)): nested_too_big,
            (_d(0), _d(0)): _chain_response(["2026-08-24"]),
            (_d(1), _d(1)): _chain_response(["2026-08-25"]),
            (_d(2), None): _chain_response([]),
        },
    )
    result = _run(vendor, lake_root, plan)

    rows = _chain_rows(result)
    assert len(rows) == 4
    assert all(r["row_kind"] == journal.ROW_KIND_DATA for r in rows)
    # The split happened: both date halves were fetched exactly once.
    assert _calls_for(vendor, _d(0), _d(0)) == 1
    assert _calls_for(vendor, _d(1), _d(1)) == 1


# -- 3. a non-size failure is classified, recorded once, and never split -----------------


@pytest.mark.parametrize(("status", "sent"), [(401, 1), (429, 2), (500, 2)])
def test_a_non_size_failure_is_recorded_once_with_its_http_class(lake_root, status, sent):
    # A ten-day window that would split if it were a size failure. A non-2xx that is not
    # TooBigBody is not a size problem, so it is recorded with its http class, never fanned
    # out into split requests. A 401 is fetched exactly once. A 500 is transient, so it is
    # sent once more (#558), and a 429 is sent once more after the volley (#533). Either
    # way the second answer, the same again, is what is recorded. The open tail
    # succeeds, so the chain is a partial snapshot with one absent-marker carrying that class.
    plan = ChainPlan(((0, 10), (11, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(10)): VendorResponse(status=status, body={"error": "boom"}),
            (_d(11), None): _chain_response(["2026-09-18"]),
        },
    )
    result = _run(vendor, lake_root, plan)

    # The failing window was fetched once, or twice for a 500 or a 429, and neither date half
    # was ever requested.
    assert _calls_for(vendor, _d(0), _d(10)) == sent
    assert _calls_for(vendor, _d(0), _d(5)) == 0
    assert _calls_for(vendor, _d(6), _d(10)) == 0

    outcome = result.segment(CHAINS, "SPY")
    assert outcome.row_kind == journal.ROW_KIND_DATA
    assert outcome.error_class == f"http_{status}"

    rows = _chain_rows(result)
    data_rows = [r for r in rows if r["row_kind"] == journal.ROW_KIND_DATA]
    gap_rows = [r for r in rows if r["row_kind"] == journal.ROW_KIND_GAP]
    # The open tail's call and put journaled normally beside the one classified marker.
    assert len(data_rows) == 2
    assert len(gap_rows) == 1
    assert gap_rows[0]["error_class"] == f"http_{status}"
    # A fresh lake has no prior batch, so this is the per-window marker: no expiration
    # named, the failed range kept as provenance.
    assert gap_rows[0]["expiration_date"] is None
    assert (gap_rows[0]["window_start"], gap_rows[0]["window_end"]) == (_d(0), _d(10))


def test_a_raised_window_fetch_is_recorded_with_its_class_and_not_split(lake_root):
    # A window whose fetch raises is a transport failure, not a size signal. It is recorded
    # once with the exception's own class and never split. The near window raises and the
    # open tail succeeds, so the chain is a partial snapshot with a vendor_error marker.
    plan = ChainPlan(((0, 10), (11, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(10)): VendorError("slow timeout"),
            (_d(11), None): _chain_response(["2026-09-18"]),
        },
    )
    result = _run(vendor, lake_root, plan)

    # The raising window was fetched once, with no split fan-out.
    assert _calls_for(vendor, _d(0), _d(10)) == 1
    assert _calls_for(vendor, _d(0), _d(5)) == 0

    gap_rows = [r for r in _chain_rows(result) if r["row_kind"] == journal.ROW_KIND_GAP]
    assert len(gap_rows) == 1
    assert gap_rows[0]["error_class"] == "vendor_error"
    assert gap_rows[0]["expiration_date"] is None
    assert (gap_rows[0]["window_start"], gap_rows[0]["window_end"]) == (_d(0), _d(10))


# -- 4. a permanently failing window becomes a tagged partial snapshot -------------------


def test_a_permanently_failing_window_yields_one_absent_marker(lake_root):
    # The near window succeeds. The open tail 502s and cannot be midpoint-split, so it is
    # given up as one failed range. The snapshot journals the near window's contracts and
    # one absent-marker for the tail, keyed by the tail's start date. It stays a data
    # segment, tagged partial, not a whole gap.
    plan = ChainPlan(((0, 9), (10, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(9)): _chain_response(["2026-08-28"]),
            (_d(10), None): _TOO_BIG,
        },
    )
    result = _run(vendor, lake_root, plan)

    outcome = result.segment(CHAINS, "SPY")
    assert outcome.row_kind == journal.ROW_KIND_DATA
    assert outcome.error_class == capture.CHAIN_CHUNK_FAILED

    rows = _chain_rows(result)
    data_rows = [r for r in rows if r["row_kind"] == journal.ROW_KIND_DATA]
    gap_rows = [r for r in rows if r["row_kind"] == journal.ROW_KIND_GAP]

    # The near window's call and put journaled normally.
    assert len(data_rows) == 2
    assert {r["expiration_date"] for r in data_rows} == {"2026-08-28T20:00:00.000+00:00"}
    assert all(r["error_class"] is None for r in data_rows)
    assert all(r["bid"] is not None for r in data_rows)

    # The chain-level fields are recomputed from the reassembly: two captured contracts,
    # and truncation true because a window was given up.
    assert all(r["number_of_contracts"] == 2 for r in data_rows)
    assert all(r["is_chain_truncated"] is True for r in data_rows)

    # The tail is one absent-marker, tagged, holding no data. This is a fresh lake with no
    # prior durable batch to name expirations from, so it is the per-window kind: no
    # expiration named, the failed range kept as provenance, its end null on the open tail.
    assert len(gap_rows) == 1
    gap = gap_rows[0]
    assert gap["error_class"] == capture.CHAIN_CHUNK_FAILED
    assert gap["expiration_date"] is None
    assert (gap["window_start"], gap["window_end"]) == (_d(10), None)
    assert gap["bid"] is None and gap["open_interest"] is None

    # A partial snapshot is still a durable, manifested segment.
    assert outcome.partition in latest_entries(lake_root)


def test_a_bounded_split_depth_gives_up_on_the_deeper_ranges(lake_root):
    # With a split-depth bound of 1, the near window 502s and splits once at its midpoint.
    # Each half is now at the bound, so a half still too big is given up wholesale rather
    # than split further. Here the first half fails and the second succeeds. The open tail
    # is empty.
    plan = ChainPlan(((0, 30), (31, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(30)): _TOO_BIG,
            (_d(0), _d(15)): _TOO_BIG,
            (_d(16), _d(30)): _chain_response(["2026-09-15"]),
            (_d(31), None): _chain_response([]),
        },
    )
    result = _run(vendor, lake_root, plan, guards=GuardConstants(chain_chunk_max_split_depth=1))

    rows = _chain_rows(result)
    data_rows = [r for r in rows if r["row_kind"] == journal.ROW_KIND_DATA]
    gap_rows = [r for r in rows if r["row_kind"] == journal.ROW_KIND_GAP]
    # The second half survived as two data rows. The first half is one per-window
    # absent-marker carrying the given-up sub-range, since a fresh lake has no prior batch.
    assert {r["expiration_date"] for r in data_rows} == {"2026-09-15T20:00:00.000+00:00"}
    assert [(r["window_start"], r["window_end"], r["expiration_date"]) for r in gap_rows] == [
        (_d(0), _d(15), None)
    ]
    assert all(r["error_class"] == capture.CHAIN_CHUNK_FAILED for r in gap_rows)


# -- 5. a whole-chain gap when every window fails ----------------------------------------


@pytest.mark.parametrize("cap", [1, 20])
def test_every_window_failing_yields_a_whole_chain_gap(lake_root, cap):
    # Two windows, a one-day near window and the open tail, both TooBigBody 502s. Neither can
    # be split, so nothing survives and the whole chain is one gap, tagged with the
    # size-failure class rather than becoming an empty snapshot.
    plan = ChainPlan(((0, 0), (1, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(0)): _TOO_BIG,
            (_d(1), None): _TOO_BIG,
        },
    )
    result = _run(vendor, lake_root, plan, guards=GuardConstants(capture_max_concurrency=cap))

    outcome = result.segment(CHAINS, "SPY")
    assert outcome.row_kind == journal.ROW_KIND_GAP
    assert outcome.error_class == capture.CHAIN_CHUNK_FAILED
    assert outcome.rows == 1
    gap = _chain_rows(result)[0]
    assert gap["row_kind"] == journal.ROW_KIND_GAP
    assert gap["bid"] is None
    # Both windows were tried by date range, with no discovery call.
    _assert_calls(
        vendor,
        cap,
        [
            ("SPY", _d(0), _d(0)),
            ("SPY", _d(1), None),
        ],
    )


@pytest.mark.parametrize("cap", [1, 20])
def test_whole_chain_gap_carries_the_first_failed_windows_class(lake_root, cap):
    # Every window returns 401. None is a size failure, so none is split and nothing is
    # captured. The whole chain gaps with the representative class, http_401, not a blanket
    # chunk-failure, so the failure model still sees auth death on the chain surface.
    plan = ChainPlan(((0, 10), (11, None)))
    unauthorized = VendorResponse(status=401, body={"error": "unauthorized"})
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(10)): unauthorized,
            (_d(11), None): unauthorized,
        },
    )
    result = _run(vendor, lake_root, plan, guards=GuardConstants(capture_max_concurrency=cap))

    outcome = result.segment(CHAINS, "SPY")
    assert outcome.row_kind == journal.ROW_KIND_GAP
    assert outcome.error_class == "http_401"
    assert outcome.rows == 1
    # Each window was tried exactly once, with no split fan-out.
    _assert_calls(
        vendor,
        cap,
        [
            ("SPY", _d(0), _d(10)),
            ("SPY", _d(11), None),
        ],
    )


def test_the_representative_class_is_the_first_failed_window_and_not_the_last(lake_root):
    """Two windows fail differently, so "first" is distinguishable from "last".

    The case above returns 401 from both windows, so it cannot tell one end from the
    other and the guarantee its name states goes unheld. The reason the first is
    representative is that auth death, a rate-limit, and a transient fault must stay
    apart in the failure model. With the near window unauthorized and the tail throttled,
    reporting the last would read as a rate-limit on a chain that is really locked out.
    """
    plan = ChainPlan(((0, 10), (11, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(10)): VendorResponse(status=401, body={"error": "unauthorized"}),
            (_d(11), None): VendorResponse(status=429, body={"error": "slow down"}),
        },
    )
    result = _run(vendor, lake_root, plan)

    outcome = result.segment(CHAINS, "SPY")
    assert outcome.row_kind == journal.ROW_KIND_GAP
    assert outcome.error_class == "http_401"


def test_a_partial_snapshots_segment_flag_is_the_first_failed_window_too(lake_root):
    """The same rule on the path where some windows did land.

    A partial snapshot journals as a data segment, and its segment flag carries the
    representative class the same way a whole-chain gap does. Two failed windows with
    different classes are what make the end being reported observable.
    """
    plan = ChainPlan(((0, 4), (5, 10), (11, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(4)): VendorResponse(status=401, body={"error": "unauthorized"}),
            (_d(5), _d(10)): VendorResponse(status=429, body={"error": "slow down"}),
            (_d(11), None): _chain_response(["2026-09-18"]),
        },
    )
    result = _run(vendor, lake_root, plan)

    outcome = result.segment(CHAINS, "SPY")
    assert outcome.row_kind == journal.ROW_KIND_DATA
    assert outcome.error_class == "http_401"


# -- 6. absence markers name expirations off the journal, never live state ---------------


def test_a_failed_window_with_a_prior_batch_yields_per_expiration_markers(lake_root):
    # Cycle one captures the chain cleanly, so the journal holds a durable prior batch. Cycle
    # two fails the near window with a 401. The markers name that window's expirations by
    # reading the prior batch: one per expiration inside the failed range. The range starts
    # at the session date, so an expiration dated before it is not marked, nor is one
    # outside the failed window. The daemon held none of this in memory.
    plan = ChainPlan(((0, 9), (10, None)))
    first = _WindowVendor(
        windows={
            (_d(0), _d(9)): _chain_response(["2026-08-20", "2026-08-28", "2026-08-30"]),
            (_d(10), None): _chain_response(["2026-09-18"]),
        },
    )
    _run(first, lake_root, plan, pid=4242)

    second = _WindowVendor(
        windows={
            (_d(0), _d(9)): VendorResponse(status=401, body={"error": "unauthorized"}),
            (_d(10), None): _chain_response(["2026-09-18"]),
        },
    )
    result = _run(second, lake_root, plan, pid=4243)

    rows = _chain_rows(result)
    gap_rows = [r for r in rows if r["row_kind"] == journal.ROW_KIND_GAP]
    assert {r["expiration_date"] for r in gap_rows} == {"2026-08-28", "2026-08-30"}
    assert {(r["window_start"], r["window_end"]) for r in gap_rows} == {(_d(0), _d(9))}
    assert {r["error_class"] for r in gap_rows} == {"http_401"}
    assert all(r["bid"] is None and r["open_interest"] is None for r in gap_rows)
    # The tail's contracts still journaled as data beside the markers, and truncation reads
    # true because a window was given up.
    data_rows = [r for r in rows if r["row_kind"] == journal.ROW_KIND_DATA]
    assert {r["expiration_date"] for r in data_rows} == {"2026-09-18T20:00:00.000+00:00"}
    assert all(r["is_chain_truncated"] is True for r in data_rows)


def test_a_prior_batch_with_nothing_inside_the_failed_window_yields_a_per_window_marker(
    lake_root,
):
    # The prior batch exists but holds only a far-dated expiration, nothing inside the failed
    # near window. The failed range still yields exactly one marker, the per-window kind, so
    # the error class is never lost.
    plan = ChainPlan(((0, 9), (10, None)))
    first = _WindowVendor(
        windows={
            (_d(0), _d(9)): _chain_response([]),
            (_d(10), None): _chain_response(["2026-09-18"]),
        },
    )
    _run(first, lake_root, plan, pid=4242)

    second = _WindowVendor(
        windows={
            (_d(0), _d(9)): VendorResponse(status=429, body={"error": "throttled"}),
            (_d(10), None): _chain_response(["2026-09-18"]),
        },
    )
    result = _run(second, lake_root, plan, pid=4243)

    gap_rows = [r for r in _chain_rows(result) if r["row_kind"] == journal.ROW_KIND_GAP]
    assert len(gap_rows) == 1
    assert gap_rows[0]["expiration_date"] is None
    assert (gap_rows[0]["window_start"], gap_rows[0]["window_end"]) == (_d(0), _d(9))
    assert gap_rows[0]["error_class"] == "http_429"


def test_a_clean_cycle_never_reads_the_journal_for_expirations(lake_root, monkeypatch):
    # The last-durable-batch read is a failure-path read only. A cycle with no failed range
    # never makes it, so the hot path stays free of any disk read for expirations.
    calls: list[tuple[object, str]] = []

    def counting(lake_root_arg, ticker):
        calls.append((lake_root_arg, ticker))
        return None

    monkeypatch.setattr(journal, "latest_expirations", counting)
    plan = ChainPlan(((0, 9), (10, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(9)): _chain_response(["2026-08-28"]),
            (_d(10), None): _chain_response(["2026-09-18"]),
        },
    )
    _run(vendor, lake_root, plan)
    assert calls == []


# -- 7. a body the merge cannot read, and one the row builder rejects ---------------------

# The four payload shapes that reach the merge's failure handler, in two families. A string
# where the vendor nests a strike map has no ``items`` to walk and raises ``AttributeError``.
# A strike whose value is not a contract list is refused by type, which covers a bare number,
# a string, and a Mapping alike. Checking the type is marketlake #305: a string and a Mapping
# are both iterable, so ``list.extend`` used to consume one a character or a key at a time and
# hand the row builder things that were never contracts, which cost the whole chain.
#
# One shape is deliberately absent. Envelope drift, a ``callExpDateMap`` that is not a mapping
# at all, is skipped outright and reaches nothing, which is marketlake #326.
_DRIFT_SHAPES = {
    "expiration_is_not_a_strike_map": "not a strike map",
    "strike_is_a_number": {"650.0": 1.0},
    "strike_is_a_string": {"650.0": "SPY   260918C00650000"},
    "strike_is_a_mapping": {"650.0": {"symbol": "SPY   260918C00650000", "bid": 1.0}},
}


def _drifted_body(good: list[str], drifted: str, shape: str, map_key: str = "call") -> dict:
    """A chain body whose ``drifted`` expiration carries a shape the merge cannot read.

    The ``good`` expirations are well formed and are inserted first, so a merge writing
    into the reassembly maps as it walked would have committed them before it raised.
    ``map_key`` picks which of the two expiration maps carries the bad shape. The merge
    walks calls before puts, so putting it on the put side means a whole readable call map
    has already been staged when the raise lands.
    """
    body = _chain_body(good)
    body[f"{map_key}ExpDateMap"][f"{drifted}:7"] = _DRIFT_SHAPES[shape]
    return body


def _drifted_response(
    good: list[str], drifted: str, shape: str, map_key: str = "call"
) -> VendorResponse:
    return VendorResponse(status=200, body=_drifted_body(good, drifted, shape, map_key))


@pytest.mark.parametrize(
    "value",
    [1.0, "SPY   260918C00650000", {"symbol": "SPY", "bid": 1.0}, ({"symbol": "SPY"},)],
    ids=["number", "string", "mapping", "tuple"],
)
def test_the_merge_refuses_a_strike_value_that_is_not_a_contract_list(value):
    """The merge's contract, tested directly rather than through what a cycle makes of it.

    The shapes above are what a payload change can put where a JSON array belongs, and the
    tuple is the one no cycle test can reach: no production path builds one, because
    ``reply.json()`` and a cassette's ``json.loads`` both yield a ``list``. It is here because
    the rule is the exact type rather than the three shapes the parametrized cycle tests
    happen to name. A check widened to accept a tuple passes the whole suite otherwise, and
    the next hand-built fixture or normalising adapter that hands the merge one would reopen
    marketlake #305 with nothing to say so.

    The class and the message are asserted because ``_fetch_window`` catches with a bare
    ``except Exception`` and reads neither, so this is the only place either is observed. A
    later refactor narrowing that catch has something to check itself against.
    """
    body = {"callExpDateMap": {"2026-09-18:7": {"650.0": value}}, "putExpDateMap": {}}
    with pytest.raises(TypeError, match="where a contract list belongs"):
        capture._collect_contracts(body, {}, {})


def test_the_merge_keys_the_reassembly_maps_by_string():
    """Both maps are keyed by ``str``, whatever the vendor's JSON decoded to.

    The reassembly maps are typed ``dict[str, dict[str, list]]`` and every reader downstream
    assumes it. A numeric strike landing beside its own string spelling would split one
    strike's contracts across two buckets, so the coercion is compared by type rather than by
    value: ``650.0`` and ``"650.0"`` are already unequal, and what matters is that neither
    key arrives as a number.
    """
    body = {"callExpDateMap": {20260918: {650.0: [{"symbol": "SPY"}]}}, "putExpDateMap": {}}
    call_map: dict = {}
    capture._collect_contracts(body, call_map, {})

    assert [type(k) for k in call_map] == [str]
    assert [type(k) for k in call_map["20260918"]] == [str]


@pytest.mark.parametrize("shape", list(_DRIFT_SHAPES))
def test_an_unreadable_body_gives_up_its_window_under_the_drift_class(lake_root, shape):
    # A ten-day near window, splittable at its midpoint, holding one well-formed expiration
    # ahead of one the merge cannot read. It is given up whole and never split, which is the
    # decision marketlake #305 took. The class is the drift class rather than the size class,
    # because the vendor's payload changed shape and no narrower chunk plan would fix that.
    # The open tail still lands as data.
    plan = ChainPlan(((0, 9), (10, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(9)): _drifted_response(["2026-08-24"], "2026-10-16", shape),
            (_d(10), None): _chain_response(["2026-09-18"]),
        },
    )
    result = _run(vendor, lake_root, plan)

    outcome = result.segment(CHAINS, "SPY")
    assert outcome.row_kind == journal.ROW_KIND_DATA
    assert outcome.error_class == capture.CHAIN_SCHEMA_DRIFT
    assert outcome.error_class != capture.CHAIN_CHUNK_FAILED

    rows = _chain_rows(result)
    gap_rows = [r for r in rows if r["row_kind"] == journal.ROW_KIND_GAP]
    assert len(gap_rows) == 1
    assert gap_rows[0]["error_class"] == capture.CHAIN_SCHEMA_DRIFT
    assert gap_rows[0]["expiration_date"] is None
    # One gap for the whole window, not a day inside it, and neither half was requested.
    assert (gap_rows[0]["window_start"], gap_rows[0]["window_end"]) == (_d(0), _d(9))
    assert _calls_for(vendor, _d(0), _d(9)) == 1
    assert _calls_for(vendor, _d(0), _d(4)) == 0
    assert _calls_for(vendor, _d(5), _d(9)) == 0

    # The open tail's two contracts are the whole data side, so the fetch still landed what
    # the other windows returned rather than dropping the chain.
    data_rows = [r for r in rows if r["row_kind"] == journal.ROW_KIND_DATA]
    assert {r["expiration_date"] for r in data_rows} == {"2026-09-18T20:00:00.000+00:00"}


@pytest.mark.parametrize("shape", list(_DRIFT_SHAPES))
def test_a_window_that_raised_mid_merge_leaves_nothing_half_written(lake_root, shape):
    """The window given up for drift contributes no row at all, good expirations included.

    The merge walks an expiration at a time, so a body whose second expiration is
    unreadable has already read the first. Committing as it walked left those contracts in
    the reassembly maps while the same window drew an absence marker saying it was never
    collected, and invented an empty bucket for the expiration it raised on. One window
    carrying both data rows and its own absence marker is the double-record the markers
    exist to prevent, so the merge stages the whole body and commits only on success.
    """
    plan = ChainPlan(((0, 0), (1, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(0)): _drifted_response(["2026-08-24"], "2026-10-16", shape),
            (_d(1), None): _chain_response(["2026-09-18"]),
        },
    )
    result = _run(vendor, lake_root, plan)

    rows = _chain_rows(result)
    expirations = {r["expiration_date"] for r in rows}
    # Neither the readable expiration ahead of the raise nor the one it raised on reached a
    # row. The only data expiration is the tail's.
    assert "2026-08-24T20:00:00.000+00:00" not in expirations
    assert not any(e is not None and e.startswith("2026-10-16") for e in expirations)
    data_rows = [r for r in rows if r["row_kind"] == journal.ROW_KIND_DATA]
    assert len(data_rows) == 2
    # The chain-level count is recomputed from what was stored, so it sees two contracts and
    # not the four a half-merge would have left.
    assert {r["number_of_contracts"] for r in data_rows} == {2}
    assert {r["is_chain_truncated"] for r in data_rows} == {True}


@pytest.mark.parametrize("shape", list(_DRIFT_SHAPES))
def test_a_half_that_drifts_after_a_size_split_is_given_up_where_it_is_seen(lake_root, shape):
    """Drift below the top level, which is the live mixture of the two failures.

    A window comes back too big and splits for size, and one half then answers 200 with a body
    the merge cannot read. The drifted half is recorded at the depth it was seen, under its own
    class rather than the size class of the split that produced it, and it recurses no further
    even though the bound would allow it. The other half still lands.

    Every other drift test here runs at depth 0, so without this one the class and the refusal
    below the top level are unconstrained: stamping the size class at ``depth > 0`` passes the
    whole suite otherwise.
    """
    plan = ChainPlan(((0, 30), (31, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(30)): _TOO_BIG,
            (_d(0), _d(15)): _drifted_response(["2026-08-24"], "2026-10-16", shape),
            (_d(16), _d(30)): _chain_response(["2026-09-15"]),
            (_d(31), None): _chain_response(["2026-09-18"]),
        },
    )
    result = _run(vendor, lake_root, plan, guards=GuardConstants(chain_chunk_max_split_depth=4))

    gap_rows = [r for r in _chain_rows(result) if r["row_kind"] == journal.ROW_KIND_GAP]
    # The drifted half, whole, under the drift class and not the size class it split out of.
    assert [(r["window_start"], r["window_end"], r["error_class"]) for r in gap_rows] == [
        (_d(0), _d(15), capture.CHAIN_SCHEMA_DRIFT)
    ]
    # It was seen at depth 1 and never recursed, though the bound of 4 left room.
    assert _calls_for(vendor, _d(0), _d(7)) == 0
    assert _calls_for(vendor, _d(8), _d(15)) == 0
    # The readable half and the tail both landed.
    data_rows = [r for r in _chain_rows(result) if r["row_kind"] == journal.ROW_KIND_DATA]
    assert {r["expiration_date"] for r in data_rows} == {
        "2026-09-15T20:00:00.000+00:00",
        "2026-09-18T20:00:00.000+00:00",
    }


@pytest.mark.parametrize("shape", list(_DRIFT_SHAPES))
def test_a_drifted_window_is_never_split_whatever_the_depth_bound(lake_root, shape):
    # The depth bound caps a too-big window's split and has nothing to cap here, because a
    # drifted window is recorded where the failure is seen and never recurses. A bound of 4,
    # the production default, makes that observable: the 30-day window is given up whole and
    # neither half is requested, where splitting it would have walked the full binary tree.
    # ``test_a_bounded_split_depth_gives_up_on_the_deeper_ranges`` holds the bound itself, on
    # the size path where it still decides something.
    plan = ChainPlan(((0, 30), (31, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(30)): _drifted_response(["2026-08-24"], "2026-10-16", shape),
            (_d(31), None): _chain_response(["2026-09-18"]),
        },
    )
    result = _run(vendor, lake_root, plan, guards=GuardConstants(chain_chunk_max_split_depth=4))

    gap_rows = [r for r in _chain_rows(result) if r["row_kind"] == journal.ROW_KIND_GAP]
    # One gap spanning the whole window, under the drift class.
    assert [(r["window_start"], r["window_end"], r["error_class"]) for r in gap_rows] == [
        (_d(0), _d(30), capture.CHAIN_SCHEMA_DRIFT)
    ]
    # Two requests for the whole fetch, the drifted window and the open tail. The same drift
    # under the old rule spent 31 on this window alone.
    assert len(vendor.chain_calls) == 2
    assert _calls_for(vendor, _d(0), _d(15)) == 0
    assert _calls_for(vendor, _d(16), _d(30)) == 0


def _retyped_expiration_response(expirations: list[str]) -> VendorResponse:
    """A body that merges cleanly and whose contract then drifts at the row builder.

    The contracts nest exactly as the vendor's do, so nothing in the merge notices. One
    contract's ``expirationDate`` arrives as an epoch integer where the pinned schema holds
    a string, which is the retyped known field the design's schema policy names. The column
    refuses it when the batch is built, one layer past the fetch, and the routing parks it
    in ``extra`` rather than costing the cycle.
    """
    body = _chain_body(expirations)
    body["callExpDateMap"][f"{expirations[0]}:7"]["650.0"][0]["expirationDate"] = 1787000000000
    return VendorResponse(status=200, body=body)


def _colliding_contract_response(expirations: list[str]) -> VendorResponse:
    """A body that merges cleanly and that the row builder then rejects outright.

    The drift is two fields at once, because the collision needs both. A contract field
    named ``chain`` is written flat into the overflow, which is exactly the key the
    chain-level values nest under, and a retyped ``underlyingPrice`` is what sends a
    chain-level value there. Merging the second into the first would hide the parser's own
    block inside a value the vendor sent, so the row refuses by name and the refusal
    propagates, which is the fail-open branch this file's second test covers.

    Two drifts used to reach this branch on their own and no longer do. A chain-level field
    routes under ``chain``, which is marketlake #152. The per-contract ``quoteTimeInLong``
    nulls its stamp and routes under its own name, which is marketlake #223. Each carries a
    value the vendor sent, and the collision above is the case where there is no honest key
    left to put one under.
    """
    body = _chain_body(expirations)
    body["underlyingPrice"] = "six hundred and fifty"
    body["callExpDateMap"][f"{expirations[0]}:7"]["650.0"][0]["chain"] = {"nested": 1}
    return VendorResponse(status=200, body=body)


def _retyped_header_response(expirations: list[str]) -> VendorResponse:
    """A body that merges cleanly and whose chain-level field then drifts at the builder.

    ``underlyingPrice`` is read off the top of the body and repeated onto every contract
    row. The column refuses the string, and the routing parks the vendor's own value under
    ``chain`` rather than costing the cycle.
    """
    body = _chain_body(expirations)
    body["underlyingPrice"] = "six hundred and fifty"
    return VendorResponse(status=200, body=body)


def test_a_body_the_row_builder_rejects_fails_open_to_a_whole_chain_gap(lake_root):
    """A reassembled body the row builder refuses becomes a gap row, and the cycle runs on.

    Every window succeeds and the snapshot reassembles, so the failure lands where the row
    builder runs rather than in the fetch. Letting it propagate would leave the cycle
    runner, leave the daemon loop, and exit the process, and the ``KeepAlive`` successor
    would reach the same minute and do it again. So it fails open: the chain is one gap row
    carrying the failure's own class, and the quote surface for the same cycle still lands.

    The drift is a collision on purpose, because collisions are what is left. A field the
    parser copies verbatim routes into ``extra`` and the cycle lands, whether it arrives on
    the contract or at the top of the body, and the two tests below cover both. A field the
    builder transforms routes now too, per marketlake #223. What still costs the chain is a
    row with no honest key to put a value under, which is the case the helper above builds.
    """
    plan = ChainPlan(((0, 9), (10, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(9)): _colliding_contract_response(["2026-08-28"]),
            (_d(10), None): _chain_response(["2026-09-18"]),
        },
    )
    result = _run(vendor, lake_root, plan)

    outcome = result.segment(CHAINS, "SPY")
    assert outcome.row_kind == journal.ROW_KIND_GAP
    # The class is the exception's own name, snake-cased, the way every raised failure is
    # classified. The overflow collision refuses the row with a ValueError.
    assert outcome.error_class == "value_error"
    assert outcome.rows == 1

    gap = _chain_rows(result)[0]
    assert gap["row_kind"] == journal.ROW_KIND_GAP
    assert gap["error_class"] == "value_error"
    assert gap["bid"] is None and gap["open_interest"] is None
    # The cycle survived the rejection: the quote surface journaled beside the gap, and the
    # gap segment is durable and manifested rather than lost with the process.
    assert result.segment(QUOTES, "SPY").row_kind == journal.ROW_KIND_DATA
    assert outcome.partition in latest_entries(lake_root)


def test_a_contract_field_the_column_refuses_lands_the_reassembled_snapshot(lake_root):
    """The same reassembled body, drifted in a contract field, costs the field alone.

    One window's contract sends ``expirationDate`` as an epoch integer where the schema
    holds a string. Both windows merge, the snapshot reassembles, and the routing nulls
    that one column and parks the epoch in ``extra``. So the partial-snapshot machinery and
    the routing compose: what the fetch reassembled still lands, and the drifted field is
    recoverable rather than gone with the minute.

    The other window's contract is untouched, which is what separates a routed field from a
    builder that nulled the column outright.
    """
    plan = ChainPlan(((0, 9), (10, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(9)): _retyped_expiration_response(["2026-08-28"]),
            (_d(10), None): _chain_response(["2026-09-18"]),
        },
    )
    result = _run(vendor, lake_root, plan)

    outcome = result.segment(CHAINS, "SPY")
    assert outcome.row_kind == journal.ROW_KIND_DATA
    assert outcome.error_class is None

    rows = _chain_rows(result)
    drifted = [row for row in rows if row["extra"] is not None]
    assert len(drifted) == 1
    assert drifted[0]["expiration_date"] is None
    assert json.loads(drifted[0]["extra"]) == {"expirationDate": 1787000000000}
    # Every other contract keeps the expiration it sent, from both windows.
    assert {row["expiration_date"] for row in rows if row["extra"] is None} == {
        "2026-08-28T20:00:00.000+00:00",
        "2026-09-18T20:00:00.000+00:00",
    }
    assert result.segment(QUOTES, "SPY").row_kind == journal.ROW_KIND_DATA
    assert outcome.partition in latest_entries(lake_root)


def test_a_chain_level_field_the_column_refuses_lands_the_reassembled_snapshot(lake_root):
    """The chain-level retype, driven through the windowed fetch it actually reaches.

    The header comes from the first window that succeeded and is repeated onto every
    contract row, so one window's retyped ``underlyingPrice`` reaches every row in the
    reassembled snapshot. All of them null that column and park the vendor's own string
    under ``chain``, and every contract keeps the fields it sent. So the chain lands whole
    and the price the design's IV inversion reads is recoverable, where before this the
    ticker gapped for the whole minute and the string was discarded.
    """
    plan = ChainPlan(((0, 9), (10, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(9)): _retyped_header_response(["2026-08-28"]),
            (_d(10), None): _chain_response(["2026-09-18"]),
        },
    )
    result = _run(vendor, lake_root, plan)

    outcome = result.segment(CHAINS, "SPY")
    assert outcome.row_kind == journal.ROW_KIND_DATA
    assert outcome.error_class is None

    rows = _chain_rows(result)
    assert len(rows) > 1, "one row could not show that the header rides the whole reassembly"
    for row in rows:
        assert row["underlying_price"] is None
        assert json.loads(row["extra"]) == {"chain": {"underlyingPrice": "six hundred and fifty"}}
    # Every contract's own fields survive, from both windows.
    assert {row["expiration_date"] for row in rows} == {
        "2026-08-28T20:00:00.000+00:00",
        "2026-09-18T20:00:00.000+00:00",
    }
    assert result.segment(QUOTES, "SPY").row_kind == journal.ROW_KIND_DATA
    assert outcome.partition in latest_entries(lake_root)


def test_an_iterable_strike_value_is_refused_rather_than_merged(lake_root):
    """Where the merge's reach ends, and why the check is a type rather than an attempt.

    ``list.extend`` accepts any iterable, so a strike arriving as a string used to merge into
    the reassembly maps one character at a time and raise nothing. The window was never given
    up and drew no marker, and the damage surfaced a layer on, when the row builder read those
    characters where contract dicts belong and the cycle failed open to a whole-chain gap. The
    price was the whole chain where the drift class costs one window, and on the two paths
    outside the loop it was the close of record and an onboarding's first segment. So the merge
    tests the type, which is marketlake #305, and this shape is given up like any other body
    the merge cannot read.
    """
    body = _chain_body(["2026-08-28"])
    body["callExpDateMap"]["2026-08-28:7"]["655.0"] = "XY"
    plan = ChainPlan(((0, 9), (10, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(9)): VendorResponse(status=200, body=body),
            (_d(10), None): _chain_response(["2026-09-18"]),
        },
    )
    result = _run(vendor, lake_root, plan)

    # Given up where it was seen: one request for the window and none for either half.
    assert _calls_for(vendor, _d(0), _d(9)) == 1
    assert _calls_for(vendor, _d(0), _d(4)) == 0

    outcome = result.segment(CHAINS, "SPY")
    # The drift class now, where this used to leave ``attribute_error`` on a whole-chain gap.
    assert outcome.error_class == capture.CHAIN_SCHEMA_DRIFT
    assert outcome.row_kind == journal.ROW_KIND_DATA

    rows = _chain_rows(result)
    gap_rows = [r for r in rows if r["row_kind"] == journal.ROW_KIND_GAP]
    assert [(r["window_start"], r["window_end"]) for r in gap_rows] == [(_d(0), _d(9))]
    # The tail still landed, so the loss is the one window rather than the chain.
    data_rows = [r for r in rows if r["row_kind"] == journal.ROW_KIND_DATA]
    assert {r["expiration_date"] for r in data_rows} == {"2026-09-18T20:00:00.000+00:00"}
    assert result.segment(QUOTES, "SPY").row_kind == journal.ROW_KIND_DATA


@pytest.mark.parametrize("shape", list(_DRIFT_SHAPES))
def test_a_raise_on_the_put_side_rolls_the_call_side_back_too(lake_root, shape):
    """The rollback covers the whole body, not just the map that raised.

    The merge walks ``callExpDateMap`` before ``putExpDateMap``, so a body whose put side
    carries the bad shape has already read every call in the window when it raises.
    Committing each map as its own walk finished would leave those calls behind, and the
    same window draws an absence marker saying it collected nothing. That is the
    double-record again, reached from the other side, so both maps commit together or
    neither does.
    """
    plan = ChainPlan(((0, 0), (1, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(0)): _drifted_response(["2026-08-24"], "2026-10-16", shape, "put"),
            (_d(1), None): _chain_response(["2026-09-18"]),
        },
    )
    result = _run(vendor, lake_root, plan)

    outcome = result.segment(CHAINS, "SPY")
    assert outcome.error_class == capture.CHAIN_SCHEMA_DRIFT

    rows = _chain_rows(result)
    data_rows = [r for r in rows if r["row_kind"] == journal.ROW_KIND_DATA]
    # The window's calls were fully read before the put side raised. None of them landed.
    assert "2026-08-24T20:00:00.000+00:00" not in {r["expiration_date"] for r in data_rows}
    assert len(data_rows) == 2
    gap_rows = [r for r in rows if r["row_kind"] == journal.ROW_KIND_GAP]
    assert [(r["window_start"], r["window_end"]) for r in gap_rows] == [(_d(0), _d(0))]


@pytest.mark.parametrize("shape", list(_DRIFT_SHAPES))
def test_every_window_drifting_yields_a_whole_chain_gap(lake_root, shape):
    # Both windows drift and neither can be split, so nothing is captured and no window
    # seeds the chain header. The chain is one whole-chain gap under the drift class rather
    # than a data segment holding no contracts. Seeding the header before the merge instead
    # of after would turn this into the latter, a segment claiming to be a snapshot of a
    # chain that was never read.
    plan = ChainPlan(((0, 0), (1, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(0)): _drifted_response([], "2026-10-16", shape),
            (_d(1), None): _drifted_response([], "2026-11-20", shape),
        },
    )
    result = _run(vendor, lake_root, plan)

    outcome = result.segment(CHAINS, "SPY")
    assert outcome.row_kind == journal.ROW_KIND_GAP
    assert outcome.error_class == capture.CHAIN_SCHEMA_DRIFT
    assert outcome.rows == 1
    gap = _chain_rows(result)[0]
    assert gap["row_kind"] == journal.ROW_KIND_GAP
    assert gap["bid"] is None


def test_a_row_builder_failure_that_is_not_a_type_error_fails_open_too(lake_root, monkeypatch):
    # The one test above feeds an ArrowTypeError, which is a TypeError subclass, so
    # narrowing the handler to TypeError would still pass it. The branch is meant to fail
    # open to whatever the row builder raises, since the cost of it escaping is the process,
    # so a second failure family outside that subtree keeps the width honest.
    def refuse(*args, **kwargs):
        raise ValueError("the builder cannot use this field")

    monkeypatch.setattr(journal, "chains_data_batch", refuse)
    plan = ChainPlan(((0, 9), (10, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(9)): _chain_response(["2026-08-28"]),
            (_d(10), None): _chain_response(["2026-09-18"]),
        },
    )
    result = _run(vendor, lake_root, plan)

    outcome = result.segment(CHAINS, "SPY")
    assert outcome.row_kind == journal.ROW_KIND_GAP
    assert outcome.error_class == "value_error"
    assert result.segment(QUOTES, "SPY").row_kind == journal.ROW_KIND_DATA


def test_an_expiration_map_that_is_not_a_mapping_is_skipped_rather_than_given_up(lake_root):
    # The merge skips an expiration map that is not a mapping instead of raising on it, so the
    # window merges the side that is still readable and lands as data. What that guard was for
    # is gone: it kept whole-envelope drift away from the split, where every half would have
    # failed identically and the recursion would have walked the full tree, and marketlake #305
    # retired the split. Refusing the envelope would now cost one window and one request. What
    # the skip still buys is the readable side of a half-retyped body, and what it still leaves
    # is a body whose two sides both drifted landing as a segment with no row in it, which is
    # marketlake #326.
    body = _chain_body(["2026-08-28"])
    body["callExpDateMap"] = "not a mapping at all"
    plan = ChainPlan(((0, 9), (10, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(9)): VendorResponse(status=200, body=body),
            (_d(10), None): _chain_response(["2026-09-18"]),
        },
    )
    result = _run(vendor, lake_root, plan)

    outcome = result.segment(CHAINS, "SPY")
    assert outcome.row_kind == journal.ROW_KIND_DATA
    assert outcome.error_class is None
    rows = _chain_rows(result)
    assert all(r["row_kind"] == journal.ROW_KIND_DATA for r in rows)
    # The readable put side of that window landed, and the calls were skipped rather than
    # raising. One put from the near window, a call and a put from the tail.
    assert len(rows) == 3
    # No split was attempted, because nothing was given up.
    assert _calls_for(vendor, _d(0), _d(9)) == 1
    assert _calls_for(vendor, _d(0), _d(4)) == 0


def test_two_windows_carrying_one_expiration_accrete_rather_than_overwrite(lake_root):
    # Windows cover disjoint date ranges, so in the ordinary case no expiration arrives
    # twice. The vendor is not bound to that, and the merge's stated rule is that it never
    # overwrites, only accretes. Two windows both returning 2026-08-28 make the rule
    # observable: one shares a strike with the other and one adds a strike of its own.
    shared = _chain_body(["2026-08-28"])
    second = _chain_body(["2026-08-28"])
    extra = _contract("2026-08-28", "CALL", bid=2.0, oi=5)
    second["callExpDateMap"]["2026-08-28:7"] = {"650.0": [extra], "660.0": [extra]}
    plan = ChainPlan(((0, 9), (10, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(9)): VendorResponse(status=200, body=shared),
            (_d(10), None): VendorResponse(status=200, body=second),
        },
    )
    result = _run(vendor, lake_root, plan)

    rows = _chain_rows(result)
    calls = [r for r in rows if r["put_call"] == "CALL"]
    puts = [r for r in rows if r["put_call"] == "PUT"]
    # Three calls: the first window's, plus the second window's two. Overwriting at the
    # strike level would drop the first, and overwriting at the expiration level would drop
    # it along with a put.
    assert len(calls) == 3
    assert sorted(r["bid"] for r in calls) == [1.0, 2.0, 2.0]
    assert len(puts) == 2
    assert {r["number_of_contracts"] for r in rows} == {5}


def test_a_merge_failure_of_any_kind_gives_up_the_window(lake_root, monkeypatch):
    """The merge handler is the last net under the fetch, so its width is load-bearing.

    ``_plan_chain`` is called from the cycle's plan loop with no ``try`` around it, and its
    own handler wraps the row builder rather than the fetch. So anything escaping the merge
    leaves the cycle runner and the daemon loop, which is the crash-loop the other branch
    exists to prevent, reached by a different door. The two shapes the merge raises today
    are an ``AttributeError`` and a ``TypeError``, and narrowing the handler to those would
    pass every other test here. A third shape drives the width directly.
    """

    def refuse(*args, **kwargs):
        raise ValueError("a shape the merge was never written for")

    monkeypatch.setattr(capture, "_collect_contracts", refuse)
    plan = ChainPlan(((0, 0), (1, None)))
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(0)): _chain_response(["2026-08-24"]),
            (_d(1), None): _chain_response(["2026-09-18"]),
        },
    )
    result = _run(vendor, lake_root, plan)

    # Every window's merge refused, so nothing was captured and the chain is a whole-chain
    # gap under the drift class rather than an exception out of the cycle.
    outcome = result.segment(CHAINS, "SPY")
    assert outcome.row_kind == journal.ROW_KIND_GAP
    assert outcome.error_class == capture.CHAIN_SCHEMA_DRIFT
    assert result.segment(QUOTES, "SPY").row_kind == journal.ROW_KIND_DATA


# -- a prior-batch read that raises (marketlake #548) ------------------------------------
#
# The read that names a failed window's expirations runs before the cycle's manifest append,
# and ``run_loop`` calls the cycle with no guard. A raise from it used to cost every surface's
# minute and end the daemon. What it raises is not a short list, so the tests drive classes
# from each source: a manifest refusal, a manifest line that is not an object, and the two a
# damaged segment raises past ``UNUSABLE_SEGMENT``.

_FAILING_NEAR = ChainPlan(((0, 9), (10, None)))


def _near_fails() -> _WindowVendor:
    return _WindowVendor(
        windows={
            (_d(0), _d(9)): VendorResponse(status=401, body={"error": "unauthorized"}),
            (_d(10), None): _chain_response(["2026-09-18"]),
        },
    )


def _prior_cycle(lake_root: Path) -> None:
    """A clean cycle, so the journal holds a prior batch naming the near window's series."""
    vendor = _WindowVendor(
        windows={
            (_d(0), _d(9)): _chain_response(["2026-08-28", "2026-08-30"]),
            (_d(10), None): _chain_response(["2026-09-18"]),
        },
    )
    _run(vendor, lake_root, _FAILING_NEAR, pid=4242)


def _raising(exc: BaseException):
    def read(*args, **kwargs):
        raise exc

    return read


def _assert_one_per_window_marker(rows: list[dict]) -> None:
    gap_rows = [r for r in rows if r["row_kind"] == journal.ROW_KIND_GAP]
    assert len(gap_rows) == 1
    assert gap_rows[0]["expiration_date"] is None
    assert (gap_rows[0]["window_start"], gap_rows[0]["window_end"]) == (_d(0), _d(9))
    assert gap_rows[0]["error_class"] == "http_401"
    data_rows = [r for r in rows if r["row_kind"] == journal.ROW_KIND_DATA]
    assert {r["expiration_date"] for r in data_rows} == {"2026-09-18T20:00:00.000+00:00"}


@pytest.mark.parametrize("cap", [1, 20])
@pytest.mark.parametrize(
    "exc",
    [
        pytest.param(pa.lib.ArrowNotImplementedError("bad type id"), id="arrow"),
        pytest.param(SystemError("error return without exception set"), id="system"),
        pytest.param(AttributeError("'list' object has no attribute 'get'"), id="attribute"),
        pytest.param(PermissionError(1, "Operation not permitted"), id="permission"),
    ],
)
def test_a_prior_read_that_raises_lands_the_minute_with_per_window_markers(
    lake_root, monkeypatch, capsys, cap, exc
):
    # The prior batch names two series inside the failed window, so a working read would
    # mark each one. The read raising instead costs that detail and nothing else: the chain
    # lands as data with one marker for the whole failed range, still carrying its class,
    # and the quotes land beside it.
    _prior_cycle(lake_root)
    monkeypatch.setattr(journal, "latest_expirations", _raising(exc))

    result = _run(
        _near_fails(),
        lake_root,
        _FAILING_NEAR,
        guards=GuardConstants(capture_max_concurrency=cap),
        pid=4243,
    )

    assert result.errors == ()
    chains = result.segment(CHAINS, "SPY")
    assert chains.row_kind == journal.ROW_KIND_DATA
    assert chains.error_class == "http_401"
    _assert_one_per_window_marker(_chain_rows(result))
    assert result.segment(QUOTES, "SPY").row_kind == journal.ROW_KIND_DATA
    err = capsys.readouterr().err
    assert "capture: SPY: the prior chains batch could not be read at " in err
    assert type(exc).__name__ in err


@pytest.mark.parametrize("cap", [1, 20])
def test_a_refused_manifest_still_stops_the_cycle_at_the_append_after_the_segments_land(
    lake_root, cap
):
    # A manifest holding a byte that will not decode refuses at every read. The prior-batch read is
    # contained, so the cycle writes its segments. Then its own manifest append reads the manifest
    # again and raises. The manifest's readers leave each caller to decide whether a raise stops it,
    # and ``lake.daemon`` decides that it does. This test records both halves, so a change to either
    # one is seen rather than inherited. The append reads before it writes, so the refusal leaves
    # the manifest exactly as it was.
    _prior_cycle(lake_root)
    ledger = manifest_path(lake_root)
    raw = ledger.read_bytes()
    damaged = raw[:10] + b"\xff" + raw[11:]
    ledger.write_bytes(damaged)
    before = set(lake_root.rglob("*.arrows"))

    with pytest.raises(LedgerNotUtf8):
        _run(
            _near_fails(),
            lake_root,
            _FAILING_NEAR,
            guards=GuardConstants(capture_max_concurrency=cap),
            pid=4243,
        )

    landed = set(lake_root.rglob("*.arrows")) - before
    by_surface = {path.parent.parent.name: path for path in landed}
    assert sorted(by_surface) == [f"surface={CHAINS}", f"surface={QUOTES}"]
    _assert_one_per_window_marker(journal.read_segment(by_surface[f"surface={CHAINS}"]).to_pylist())
    assert ledger.read_bytes() == damaged


def test_every_fallback_prints_its_own_line_and_a_working_read_prints_nothing(
    lake_root, monkeypatch, capsys
):
    # Nothing is remembered between cycles, so a second failure is reported as a second
    # event rather than folded into the first, and a read that works says nothing.
    _prior_cycle(lake_root)
    working = journal.latest_expirations
    monkeypatch.setattr(journal, "latest_expirations", _raising(SystemError("damaged")))
    _run(_near_fails(), lake_root, _FAILING_NEAR, pid=4243)
    _run(_near_fails(), lake_root, _FAILING_NEAR, pid=4244)
    assert capsys.readouterr().err.count("capture: SPY: the prior chains batch could not") == 2

    monkeypatch.setattr(journal, "latest_expirations", working)
    _run(_near_fails(), lake_root, _FAILING_NEAR, pid=4245)
    assert "prior chains batch" not in capsys.readouterr().err


def test_a_damaged_segment_the_next_cycle_shadows_is_not_reported_as_repaired(
    lake_root, monkeypatch, capsys
):
    # The fallback cycle still writes a chains data segment, and the walk reads newest first,
    # so the next failed window's read finds that one and succeeds while the damaged segment
    # sits untouched behind it. A line saying the read works again would retract the only
    # sign of the damage one minute later. The damaged segment raises from the open itself.
    _prior_cycle(lake_root)
    (damaged,) = lake_root.glob(f"journal/*/surface={CHAINS}/ticker=SPY/*.arrows")
    real_map = pa.memory_map

    def memory_map(path, *args, **kwargs):
        if Path(path) == damaged:
            raise SystemError("error return without exception set")
        return real_map(path, *args, **kwargs)

    monkeypatch.setattr(journal.pa, "memory_map", memory_map)
    first = _run(_near_fails(), lake_root, _FAILING_NEAR, pid=4243)
    _assert_one_per_window_marker(_chain_rows(first))
    second = _run(_near_fails(), lake_root, _FAILING_NEAR, pid=4244)
    _assert_one_per_window_marker(_chain_rows(second))

    err = capsys.readouterr().err
    assert err.count("capture: SPY: the prior chains batch could not be read at ") == 1
    assert "prior chains batch" in err and "again" not in err


def test_the_line_carries_the_fetch_end_and_one_line_of_message(lake_root, monkeypatch, capsys):
    # The instant is when this fetch finished, from the injected clock, so a reader of the log
    # can place it against the cycle's other lines. pyarrow's messages carry newlines, which
    # would split one event across several log lines, and a message from a damaged file
    # could forge a line of its own.
    fetch_ts = datetime(2026, 8, 24, 13, 30, 1, tzinfo=UTC)
    fetch_end_ts = datetime(2026, 8, 24, 13, 30, 7, tzinfo=UTC)
    monkeypatch.setattr(
        journal, "latest_expirations", _raising(SystemError("first\ncapture: forged\n  third"))
    )
    capture._assemble_chain(
        "SPY",
        _FAILING_NEAR.windows_for(SESSION),
        [
            capture._WindowOutcome({}, {}, ((SESSION, SESSION, "http_401"),), None),
            capture._WindowOutcome({}, {}, (), {"underlyingPrice": 1.0}),
        ],
        fetch_ts,
        fetch_end_ts,
        lake_root,
    )
    lines = capsys.readouterr().err.splitlines()
    assert lines == [
        "capture: SPY: the prior chains batch could not be read at "
        f"{fetch_end_ts.isoformat()}, so each failed window is marked once rather than per "
        "expiration: SystemError: first capture: forged third"
    ]


class _Unprintable(Exception):
    """An exception whose message itself raises, as the class ``refusal`` names."""

    def __init__(self, refusal: type[Exception]) -> None:
        super().__init__()
        self.refusal = refusal

    def __str__(self) -> str:
        raise self.refusal("no message")


class _RefusingStream:
    def write(self, text: str) -> int:
        raise OSError(28, "No space left on device")

    def flush(self) -> None:
        raise OSError(28, "No space left on device")


@pytest.mark.parametrize("where", ["message-runtime", "message-value", "stderr"])
def test_the_line_never_costs_the_minute(lake_root, monkeypatch, where):
    # The line exists to report a fallback that keeps the minute, so it must not be what
    # loses it. Building it calls the exception's ``__str__``, and printing it writes to a
    # launchd log that can sit on a full volume.
    _prior_cycle(lake_root)
    if where == "message-runtime":
        monkeypatch.setattr(journal, "latest_expirations", _raising(_Unprintable(RuntimeError)))
    elif where == "message-value":
        monkeypatch.setattr(journal, "latest_expirations", _raising(_Unprintable(ValueError)))
    else:
        monkeypatch.setattr(journal, "latest_expirations", _raising(SystemError("damaged")))
        monkeypatch.setattr("sys.stderr", _RefusingStream())

    result = _run(_near_fails(), lake_root, _FAILING_NEAR, pid=4243)

    _assert_one_per_window_marker(_chain_rows(result))


@pytest.mark.parametrize("exc", [KeyboardInterrupt(), SystemExit(1)], ids=["interrupt", "exit"])
def test_an_interrupt_during_the_read_still_stops_the_process(lake_root, monkeypatch, exc):
    # The fallback answers a read that failed, not a process being told to stop. An
    # interrupt or an exit derives from ``BaseException`` rather than ``Exception``, so it
    # passes through the containment and the loop, as it did before.
    _prior_cycle(lake_root)
    monkeypatch.setattr(journal, "latest_expirations", _raising(exc))

    with pytest.raises(type(exc)):
        _run(_near_fails(), lake_root, _FAILING_NEAR, pid=4243)


def test_a_close_fill_whose_prior_read_raises_still_lands(lake_root, monkeypatch):
    # The fill shares ``_assemble_chain`` with the loop. A raise there used to reach the
    # guard's per-ticker handler and cost the fill even when most of its windows answered.
    _prior_cycle(lake_root)
    monkeypatch.setattr(journal, "latest_expirations", _raising(SystemError("damaged")))

    result = capture.fill_option_close(
        ManualClock(start=_CLOCK_START),
        _near_fails(),
        "SPY",
        slot=_CLOCK_START.replace(second=0),
        lake_root=lake_root,
        plan=_FAILING_NEAR,
        pid=4243,
    )

    assert result.landed
    assert result.expirations == ("2026-09-18",)
    assert len(result.absent) == 1
    assert result.absent[0].expiration_date is None
    assert result.absent_expirations == frozenset()
