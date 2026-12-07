"""A chain window Schwab refused with a 429 is sent once more after the volley, marketlake #533.

Schwab refused 2.1% of chain requests with a 429 from 2026-12-01 to 2026-12-04, most of them
in the middle of the volley, and each refusal lost that minute's expirations in its window.
A request that left after a 429 had answered was rarely refused. So above a cap of 1 the
submitting thread queues each range whose first request drew a 429, and sends it once more
once the volley has left, the pause has passed since its answer, and the stagger has passed
since the previous submission. These tests cover:

1. What a re-send records: a window that lands on it, one refused again, and one whose reply
   is a 5xx, which gets no transient retry of its own.
2. When it leaves: no sooner than the pause after its 429 answered, and no closer to the
   previous submission than the stagger.
3. The bound: a re-send it refuses leaves the range under ``http_429``, and one still running
   at it fails the range under ``request_abandoned`` and is handed to ``on_abandoned``.
4. A refused split half re-sent alone, beside the half that landed.
5. A cap of 1, which sends nothing more.
"""

from __future__ import annotations

from concurrent.futures import Future
from concurrent.futures import wait as futures_wait
from datetime import datetime, timedelta

import pytest

from lake import journal
from lake.config import GuardConstants
from lake.vendor import VendorResponse
from tests.component.test_capture_bound import (
    _SPLITTABLE,
    ABANDONED,
    BOUND,
    TOO_BIG,
    _expirations,
    _lines,
    _markers,
    _rows,
    _run,
    _spy_only,
    _utc,
)
from tests.component.test_capture_bound import holding as _holding
from tests.component.test_capture_concurrency import _d
from tests.component.test_transient_retry import HOLD, START, _Late, _ScriptedVendor, _window_lines
from tests.support.clock import ManualClock

CHAINS = journal.CHAINS_SURFACE
DATA = journal.ROW_KIND_DATA
GAP = journal.ROW_KIND_GAP

# The bound tests' fixture, which releases every held call at teardown.
holding = _holding

REFUSED = VendorResponse(status=429, body={})


def _guards(cap: int = 20, **kwargs) -> GuardConstants:
    return GuardConstants(capture_max_concurrency=cap, **kwargs)


def _starts(lake_root, ticker: str, window_start) -> list[datetime]:
    """When each request for one window left, in the order the lines were written."""
    return [
        datetime.fromisoformat(line["request_start_ts"])
        for line in _lines(lake_root)
        if (line["ticker"], line["window_start"]) == (ticker, window_start)
    ]


def _ends(lake_root, ticker: str, window_start) -> list[datetime]:
    return [
        datetime.fromisoformat(line["request_end_ts"])
        for line in _lines(lake_root)
        if (line["ticker"], line["window_start"]) == (ticker, window_start)
    ]


# -- 1. what a re-send records -----------------------------------------------------------


def test_a_refused_window_lands_on_its_re_send(lake_root):
    vendor = _ScriptedVendor({("SPY", _d(0)): [REFUSED]})
    result = _run(vendor, lake_root, ManualClock(start=START), guards=_guards())

    assert vendor.calls[("SPY", _d(0))] == 2
    spy = result.segment(CHAINS, "SPY")
    assert (spy.row_kind, spy.error_class) == (DATA, None)
    rows = _rows(result, CHAINS, "SPY")
    assert _markers(rows) == []
    assert _expirations(rows) == {_d(0).isoformat(), _d(10).isoformat(), _d(31).isoformat()}
    # The refusal's line stays, and the re-send's follows it.
    assert _window_lines(lake_root, "SPY", _d(0).isoformat()) == [
        (_d(9).isoformat(), 429, "http_429"),
        (_d(9).isoformat(), 200, None),
    ]
    # One line for every other request, the quote batch included, and the re-send's.
    assert len(_lines(lake_root)) == 8


def test_a_whole_chain_refused_lands_on_its_re_sends(lake_root):
    vendor = _ScriptedVendor(
        {("SPY", _d(0)): [REFUSED], ("SPY", _d(10)): [REFUSED], ("SPY", _d(31)): [REFUSED]}
    )
    result = _run(vendor, lake_root, ManualClock(start=START), guards=_guards())

    spy = result.segment(CHAINS, "SPY")
    assert (spy.row_kind, spy.error_class) == (DATA, None)
    assert _markers(_rows(result, CHAINS, "SPY")) == []
    assert [vendor.calls[("SPY", _d(n))] for n in (0, 10, 31)] == [2, 2, 2]


def test_a_re_send_refused_again_records_the_429_and_is_not_sent_a_third_time(lake_root):
    vendor = _ScriptedVendor({("SPY", _d(0)): [REFUSED, REFUSED, REFUSED]})
    result = _run(vendor, lake_root, ManualClock(start=START), guards=_guards())

    assert vendor.calls[("SPY", _d(0))] == 2
    rows = _rows(result, CHAINS, "SPY")
    assert _markers(rows) == [(_d(0).isoformat(), _d(9).isoformat(), "http_429")]
    assert _expirations(rows) == {_d(10).isoformat(), _d(31).isoformat()}
    assert _window_lines(lake_root, "SPY", _d(0).isoformat()) == [
        (_d(9).isoformat(), 429, "http_429"),
        (_d(9).isoformat(), 429, "http_429"),
    ]


def test_a_re_send_answered_5xx_gets_no_transient_retry(lake_root):
    # A re-send is a retry already, so its 503 is recorded as it is, with no third call.
    vendor = _ScriptedVendor({("SPY", _d(0)): [REFUSED, VendorResponse(status=503, body={})]})
    result = _run(vendor, lake_root, ManualClock(start=START), guards=_guards())

    assert vendor.calls[("SPY", _d(0))] == 2
    rows = _rows(result, CHAINS, "SPY")
    assert _markers(rows) == [(_d(0).isoformat(), _d(9).isoformat(), "http_503")]
    assert _window_lines(lake_root, "SPY", _d(0).isoformat()) == [
        (_d(9).isoformat(), 429, "http_429"),
        (_d(9).isoformat(), 503, "http_503"),
    ]


def test_a_window_whose_transient_retry_drew_the_429_is_not_re_sent(lake_root):
    vendor = _ScriptedVendor({("SPY", _d(0)): [VendorResponse(status=503, body={}), REFUSED]})
    result = _run(vendor, lake_root, ManualClock(start=START), guards=_guards())

    assert vendor.calls[("SPY", _d(0))] == 2
    rows = _rows(result, CHAINS, "SPY")
    assert _markers(rows) == [(_d(0).isoformat(), _d(9).isoformat(), "http_429")]


# -- 2. when it leaves -------------------------------------------------------------------


@pytest.mark.parametrize("pause_ms", [1000, 2500])
def test_a_re_send_waits_the_pause_after_its_429_answered(lake_root, pause_ms):
    vendor = _ScriptedVendor({("SPY", _d(0)): [REFUSED]})
    _run(
        vendor,
        lake_root,
        ManualClock(start=START),
        guards=_guards(capture_rate_limit_retry_pause_ms=pause_ms),
    )

    (answered, _) = _ends(lake_root, "SPY", _d(0).isoformat())
    (_, resent) = _starts(lake_root, "SPY", _d(0).isoformat())
    assert resent - answered == timedelta(milliseconds=pause_ms)


def test_re_sends_leave_a_stagger_apart_and_after_the_volley(lake_root):
    # With no pause, only the volley and the stagger hold the re-sends back. The two refused
    # windows answer inside the volley, at once on the manual clock.
    vendor = _ScriptedVendor({("SPY", _d(0)): [REFUSED], ("QQQ", _d(0)): [REFUSED]})
    stagger = timedelta(milliseconds=300)
    _run(
        vendor,
        lake_root,
        ManualClock(start=START),
        guards=_guards(capture_stagger_ms=300, capture_rate_limit_retry_pause_ms=0),
    )

    starts = sorted(datetime.fromisoformat(line["request_start_ts"]) for line in _lines(lake_root))
    first_round, resends = starts[:7], starts[7:]
    assert len(resends) == 2
    # A pool thread stamps a request when it runs it, so the volley's stamps are no earlier
    # than its submissions. The last of them is the last submission, since nothing moves the
    # clock once the volley has left until a re-send falls due.
    assert resends[0] - first_round[-1] == stagger
    assert resends[1] - resends[0] == stagger


# -- 3. the bound ------------------------------------------------------------------------


def test_a_re_send_the_bound_refuses_leaves_the_range_under_its_429(lake_root):
    # The 429 answers half a second before the bound, so the re-send falls due past it.
    clock = ManualClock(start=START)
    late = _Late(clock, REFUSED, to=_utc(BOUND) - timedelta(milliseconds=500))
    vendor = _ScriptedVendor({("SPY", _d(0)): [late]})
    result = _run(vendor, lake_root, clock, guards=_guards())

    assert vendor.calls[("SPY", _d(0))] == 1
    rows = _rows(result, CHAINS, "SPY")
    assert _markers(rows) == [(_d(0).isoformat(), _d(9).isoformat(), "http_429")]
    assert _window_lines(lake_root, "SPY", _d(0).isoformat()) == [
        (_d(9).isoformat(), 429, "http_429"),
    ]


def test_a_re_send_held_past_the_bound_fails_its_range_and_is_handed_over(lake_root, holding):
    vendor = holding(_ScriptedVendor({("SPY", _d(0)): [REFUSED, HOLD]}))
    abandoned: list[Future] = []
    result = _run(
        vendor,
        lake_root,
        ManualClock(start=START),
        guards=_guards(),
        on_abandoned=abandoned.extend,
    )

    assert vendor.holding.is_set()
    spy = result.segment(CHAINS, "SPY")
    assert (spy.row_kind, spy.error_class) == (DATA, ABANDONED)
    rows = _rows(result, CHAINS, "SPY")
    assert _markers(rows) == [(_d(0).isoformat(), _d(9).isoformat(), ABANDONED)]
    assert _expirations(rows) == {_d(10).isoformat(), _d(31).isoformat()}
    refused, resent = [
        line
        for line in _lines(lake_root)
        if (line["ticker"], line["window_start"]) == ("SPY", _d(0).isoformat())
    ]
    assert (refused["status"], refused["error_class"]) == (429, "http_429")
    assert (resent["status"], resent["error_class"]) == (None, ABANDONED)
    assert resent["request_end_ts"] == _utc(BOUND).isoformat()

    # The re-send is the one task still running, so it is the one handed over.
    assert len(abandoned) == 1
    count = len(_lines(lake_root))
    vendor.release.set()
    assert futures_wait(abandoned, timeout=10).not_done == set()
    assert len(_lines(lake_root)) == count


# -- 4. a refused split half -------------------------------------------------------------


def test_a_refused_split_half_is_re_sent_alone_beside_the_half_that_landed(lake_root):
    vendor = _ScriptedVendor({("SPY", _d(2)): [REFUSED]}, ranges={("SPY", _d(0), _d(3)): TOO_BIG})
    result = _run(
        vendor,
        lake_root,
        ManualClock(start=START),
        roster=_spy_only(),
        plan=_SPLITTABLE,
        guards=_guards(),
    )

    rows = _rows(result, CHAINS, "SPY")
    assert _markers(rows) == []
    assert _expirations(rows) == {_d(0).isoformat(), _d(2).isoformat(), _d(4).isoformat()}
    assert _window_lines(lake_root, "SPY", _d(2).isoformat()) == [
        (_d(3).isoformat(), 429, "http_429"),
        (_d(3).isoformat(), 200, None),
    ]
    # The too-big window and its first half, each sent once.
    assert vendor.calls[("SPY", _d(0))] == 2
    assert vendor.calls[("SPY", _d(2))] == 2


def test_a_split_half_held_past_the_bound_leaves_the_half_that_landed(lake_root, holding):
    vendor = holding(
        _ScriptedVendor({("SPY", _d(2)): [REFUSED, HOLD]}, ranges={("SPY", _d(0), _d(3)): TOO_BIG})
    )
    result = _run(
        vendor,
        lake_root,
        ManualClock(start=START),
        roster=_spy_only(),
        plan=_SPLITTABLE,
        guards=_guards(),
    )

    rows = _rows(result, CHAINS, "SPY")
    assert _markers(rows) == [(_d(2).isoformat(), _d(3).isoformat(), ABANDONED)]
    assert _expirations(rows) == {_d(0).isoformat(), _d(4).isoformat()}


# -- 5. a cap of 1 -----------------------------------------------------------------------


def test_at_a_cap_of_one_a_refused_window_is_not_sent_again(lake_root):
    vendor = _ScriptedVendor({("SPY", _d(0)): [REFUSED]})
    result = _run(vendor, lake_root, ManualClock(start=START), guards=_guards(cap=1))

    assert vendor.calls[("SPY", _d(0))] == 1
    rows = _rows(result, CHAINS, "SPY")
    assert _markers(rows) == [(_d(0).isoformat(), _d(9).isoformat(), "http_429")]
