"""A chain window Schwab refused with a 429 is sent once more after the volley, marketlake #533.

Schwab refused 2.1% of chain requests with a 429 from 2026-12-01 to 2026-12-04, most of them
in the middle of the volley, and each refusal lost that minute's expirations in its window.
A request that left after a 429 had answered was rarely refused. So above a cap of 1 the
submitting thread queues each range whose first request drew a 429, and sends it once more
once the volley has left, the pause has passed since its answer, and the stagger has passed
since the previous submission. These tests cover:

1. What a re-send records: a window that lands on it, and ends its chain's fetch when it
   does, one refused again, and one whose reply is a 5xx, which gets no transient retry of
   its own.
2. When it leaves: no sooner than the pause after its 429 answered, and no closer to the
   previous submission than the stagger.
3. The bound: a re-send it refuses, or one still waiting in the pool when it passes, leaves
   the range under ``http_429``, and one still running at it fails the range under
   ``request_abandoned`` and is handed to ``on_abandoned``.
4. A refused split half re-sent alone, beside the half that landed, a re-send that splits,
   whose halves get no transient retry, and two re-sends of one window cut at the bound.
5. A cap of 1, which sends nothing more.
6. A quote batch refused with a 429, re-sent by the same rule above a cap of 1, marketlake
   #1067: what it records, when it leaves, what the bound leaves it, a 429 collected only
   after the cut, and a cap of 1.
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import Future
from concurrent.futures import wait as futures_wait
from datetime import datetime, timedelta

import pytest

from lake import capture, journal
from lake.config import GuardConstants
from lake.vendor import VendorResponse
from tests.component.test_capture_bound import (
    _SPLITTABLE,
    ABANDONED,
    BOUND,
    TOO_BIG,
    _expirations,
    _LateWakeClock,
    _lines,
    _markers,
    _rows,
    _run,
    _spy_only,
    _utc,
)
from tests.component.test_capture_bound import holding as _holding
from tests.component.test_capture_concurrency import _chain_body, _d
from tests.component.test_transient_retry import (
    HOLD,
    START,
    _Late,
    _quote_lines,
    _ScriptedVendor,
    _window_lines,
)
from tests.support.clock import ManualClock

CHAINS = journal.CHAINS_SURFACE
QUOTES = journal.QUOTES_SURFACE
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


def test_a_landed_re_send_ends_the_chain_s_fetch(lake_root):
    # The chain's ``fetch_end_ts`` is when its last response landed, and that is the re-send's.
    vendor = _ScriptedVendor({("SPY", _d(0)): [REFUSED]})
    result = _run(
        vendor,
        lake_root,
        ManualClock(start=START),
        guards=_guards(capture_rate_limit_retry_pause_ms=2500),
    )

    (answered, landed) = _ends(lake_root, "SPY", _d(0).isoformat())
    assert landed > answered
    rows = _rows(result, CHAINS, "SPY")
    assert {datetime.fromisoformat(r["fetch_end_ts"]) for r in rows} == {landed}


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
    # The 429 takes 0.4s to answer, so a pause measured from the send would show.
    clock = ManualClock(start=START)
    vendor = _ScriptedVendor({("SPY", _d(0)): [_Late(clock, REFUSED, by=0.4)]})
    _run(vendor, lake_root, clock, guards=_guards(capture_rate_limit_retry_pause_ms=pause_ms))

    (sent, resent) = _starts(lake_root, "SPY", _d(0).isoformat())
    (answered, _) = _ends(lake_root, "SPY", _d(0).isoformat())
    assert answered - sent == timedelta(milliseconds=400)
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


def test_a_re_send_due_past_the_bound_does_not_hold_the_cycle_past_it(lake_root, holding):
    # The 429 answers half a second before the bound, so its re-send falls due half a second
    # past it, while a later window is still held. The wait ends at the bound, not at the
    # re-send's due time.
    clock = ManualClock(start=START)
    late = _Late(clock, REFUSED, to=_utc(BOUND) - timedelta(milliseconds=500))
    vendor = holding(_ScriptedVendor({("SPY", _d(0)): [late], ("SPY", _d(10)): [HOLD]}))
    result = _run(vendor, lake_root, clock, guards=_guards())

    assert clock.now() == _utc(BOUND)
    assert vendor.calls[("SPY", _d(0))] == 1
    assert _markers(_rows(result, CHAINS, "SPY"))[0] == (
        _d(0).isoformat(),
        _d(9).isoformat(),
        "http_429",
    )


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


def test_a_re_send_still_waiting_in_the_pool_at_the_bound_leaves_its_429(lake_root, holding):
    # At a cap of 2 the chain's two later windows hold both pool threads, so the re-send is
    # still waiting in the pool's queue, never started, when the bound passes. It sent
    # nothing, so the range keeps the 429 that lost it. No window landed, so the chain is one
    # gap, tagged with its first failed window's class, which is that 429.
    vendor = holding(
        _ScriptedVendor(
            {("SPY", _d(0)): [REFUSED], ("SPY", _d(10)): [HOLD], ("SPY", _d(31)): [HOLD]}
        )
    )
    result = _run(
        vendor, lake_root, ManualClock(start=START), roster=_spy_only(), guards=_guards(cap=2)
    )

    assert vendor.holding.is_set()
    assert vendor.calls[("SPY", _d(0))] == 1
    spy = result.segment(CHAINS, "SPY")
    assert (spy.row_kind, spy.error_class) == (GAP, "http_429")
    assert _markers(_rows(result, CHAINS, "SPY")) == [(None, None, "http_429")]
    assert _window_lines(lake_root, "SPY", _d(0).isoformat()) == [
        (_d(9).isoformat(), 429, "http_429"),
    ]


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


def test_a_window_s_header_comes_from_its_first_round_when_a_half_landed_there(lake_root):
    # The second half lands on its re-send with another underlying price. The chain's header,
    # and so every row's ``underlying_price``, comes from the half that landed first.
    later = VendorResponse(
        status=200, body=_chain_body("SPY", _d(2).isoformat(), underlying_price=651.0)
    )
    vendor = _ScriptedVendor(
        {("SPY", _d(2)): [REFUSED, later]}, ranges={("SPY", _d(0), _d(3)): TOO_BIG}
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
    assert _expirations(rows) == {_d(0).isoformat(), _d(2).isoformat(), _d(4).isoformat()}
    assert {r["underlying_price"] for r in rows if r["row_kind"] == DATA} == {650.0}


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


def test_a_refused_first_half_is_re_sent_though_it_starts_where_its_window_does(lake_root):
    # The window and its first half share a start date, so the half's one request must be
    # told from the window's by its whole range, or the half would read as sent twice.
    vendor = _ScriptedVendor(
        {("SPY", _d(0)): [None, REFUSED]}, ranges={("SPY", _d(0), _d(3)): TOO_BIG}
    )
    result = _run(
        vendor,
        lake_root,
        ManualClock(start=START),
        roster=_spy_only(),
        plan=_SPLITTABLE,
        guards=_guards(),
    )

    # The too-big window, its refused first half, and the half's re-send.
    assert vendor.calls[("SPY", _d(0))] == 3
    rows = _rows(result, CHAINS, "SPY")
    assert _markers(rows) == []
    assert _expirations(rows) == {_d(0).isoformat(), _d(2).isoformat(), _d(4).isoformat()}


def test_the_halves_of_a_re_send_that_split_get_no_transient_retry(lake_root):
    # The re-send comes back too big and splits, and its first half answers 503. A re-send is
    # a retry already, so that half is sent once: the refusal, the too-big re-send, the 503.
    vendor = _ScriptedVendor(
        {("SPY", _d(0)): [REFUSED, TOO_BIG, VendorResponse(status=503, body={})]}
    )
    result = _run(
        vendor,
        lake_root,
        ManualClock(start=START),
        roster=_spy_only(),
        plan=_SPLITTABLE,
        guards=_guards(),
    )

    assert vendor.calls[("SPY", _d(0))] == 3
    rows = _rows(result, CHAINS, "SPY")
    assert _markers(rows) == [(_d(0).isoformat(), _d(1).isoformat(), "http_503")]
    assert _expirations(rows) == {_d(2).isoformat(), _d(4).isoformat()}


def test_two_re_sends_of_one_window_held_past_the_bound_keep_one_line_per_request(
    lake_root, holding
):
    # The window splits, both halves are refused, and both re-sends are held at the bound.
    # Each re-send's request is filed under its own range, so each gets one abandon line.
    vendor = holding(
        _ScriptedVendor(
            {("SPY", _d(0)): [None, REFUSED, HOLD], ("SPY", _d(2)): [REFUSED, HOLD]},
            ranges={("SPY", _d(0), _d(3)): TOO_BIG},
        )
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
    assert _markers(rows) == [
        (_d(0).isoformat(), _d(1).isoformat(), ABANDONED),
        (_d(2).isoformat(), _d(3).isoformat(), ABANDONED),
    ]
    for start, end in ((_d(0), _d(1)), (_d(2), _d(3))):
        lines = [
            (line["status"], line["error_class"])
            for line in _lines(lake_root)
            if (line["window_start"], line["window_end"]) == (start.isoformat(), end.isoformat())
        ]
        assert lines == [(429, "http_429"), (None, ABANDONED)]


# -- 5. a cap of 1 -----------------------------------------------------------------------


def test_at_a_cap_of_one_a_refused_window_is_not_sent_again(lake_root):
    vendor = _ScriptedVendor({("SPY", _d(0)): [REFUSED]})
    result = _run(vendor, lake_root, ManualClock(start=START), guards=_guards(cap=1))

    assert vendor.calls[("SPY", _d(0))] == 1
    rows = _rows(result, CHAINS, "SPY")
    assert _markers(rows) == [(_d(0).isoformat(), _d(9).isoformat(), "http_429")]


# -- 6. a quote batch ---------------------------------------------------------------------
#
# The quote batch is one request for every quoted ticker, so a 429 on it loses every quoted
# ticker's minute (marketlake #1067). Above a cap of 1 it is re-sent by the same rule as a
# chain window: once, after the volley, the pause after its 429 answered.


class _RefusedOnRelease(_Late):
    """A quote answer that waits for the test's release, then answers 429."""

    def __init__(self) -> None:
        self.release = None

    def __call__(self):
        assert self.release.wait(30), "the test never released the quote request"
        return REFUSED


def _quote_calls(lake_root) -> list[tuple]:
    """Each quote request line, as ``(status, error_class)``, in the order written."""
    return [(line["status"], line["error_class"]) for line in _quote_lines(lake_root)]


def _quotes(result, status: str, error_class: str | None) -> None:
    for ticker in ("SPY", "QQQ"):
        quote = result.segment(QUOTES, ticker)
        assert (quote.row_kind, quote.error_class) == (status, error_class)


def test_a_refused_quote_batch_lands_on_its_re_send(lake_root):
    vendor = _ScriptedVendor({"quotes": [REFUSED]})
    result = _run(vendor, lake_root, ManualClock(start=START), guards=_guards())

    assert vendor.quote_calls == 2
    _quotes(result, DATA, None)
    assert _quote_calls(lake_root) == [(429, "http_429"), (200, None)]
    assert {tuple(line["symbols"]) for line in _quote_lines(lake_root)} == {("SPY", "QQQ")}


def test_a_quote_re_send_refused_again_gaps_under_429_and_is_not_sent_a_third_time(lake_root):
    vendor = _ScriptedVendor({"quotes": [REFUSED, REFUSED, REFUSED]})
    result = _run(vendor, lake_root, ManualClock(start=START), guards=_guards())

    assert vendor.quote_calls == 2
    _quotes(result, GAP, "http_429")
    assert _quote_calls(lake_root) == [(429, "http_429"), (429, "http_429")]


def test_a_quote_re_send_answered_5xx_gets_no_transient_retry(lake_root):
    vendor = _ScriptedVendor({"quotes": [REFUSED, VendorResponse(status=503, body={})]})
    result = _run(vendor, lake_root, ManualClock(start=START), guards=_guards())

    assert vendor.quote_calls == 2
    _quotes(result, GAP, "http_503")
    assert _quote_calls(lake_root) == [(429, "http_429"), (503, "http_503")]


def test_a_quote_batch_whose_transient_retry_drew_the_429_is_not_re_sent(lake_root):
    vendor = _ScriptedVendor({"quotes": [VendorResponse(status=503, body={}), REFUSED]})
    result = _run(vendor, lake_root, ManualClock(start=START), guards=_guards())

    assert vendor.quote_calls == 2
    _quotes(result, GAP, "http_429")
    assert _quote_calls(lake_root) == [(503, "http_503"), (429, "http_429")]


class _RecordingVendor(_ScriptedVendor):
    """A scripted vendor that records the symbols each quote request asked for."""

    def __init__(self, script=None, **kwargs) -> None:
        super().__init__(script, **kwargs)
        self.quote_symbols: list[tuple[str, ...]] = []

    def get_quotes(self, symbols):
        with self._lock:
            self.quote_symbols.append(tuple(symbols))
        return super().get_quotes(symbols)


def test_a_quote_re_send_asks_for_every_quoted_symbol(lake_root):
    # The fake's quote body names every ticker whatever it is asked for, so only the request
    # itself shows a re-send that dropped a symbol, which would lose that ticker's minute.
    vendor = _RecordingVendor({"quotes": [REFUSED]})
    _run(vendor, lake_root, ManualClock(start=START), guards=_guards())

    assert vendor.quote_symbols == [("SPY", "QQQ"), ("SPY", "QQQ")]


def test_a_quote_re_send_that_raises_gaps_under_its_own_class_with_its_own_line(lake_root):
    # A builtin ``TimeoutError`` earns no transient retry, so it is the re-send's last word.
    vendor = _ScriptedVendor({"quotes": [REFUSED, TimeoutError("read timed out")]})
    result = _run(vendor, lake_root, ManualClock(start=START), guards=_guards())

    assert vendor.quote_calls == 2
    _quotes(result, GAP, "timeout_error")
    assert _quote_calls(lake_root) == [(429, "http_429"), (None, "timeout_error")]


def test_a_refused_quote_line_starts_when_the_request_was_sent():
    # A pool thread can start the batch after it was submitted, so the line starts at the
    # send, not the submission, the same as a batch that was not re-sent.
    t0 = _utc(BOUND) - timedelta(seconds=50)
    fetched = capture._QuoteFetch(
        REFUSED, None, t0, t0 + timedelta(seconds=2), t0 + timedelta(seconds=1)
    )
    line = capture._quote_line(("SPY", "QQQ"), fetched, "http_429")
    assert (line.start, line.end) == (t0 + timedelta(seconds=1), t0 + timedelta(seconds=2))
    assert (line.status, line.error_class) == (429, "http_429")


@pytest.mark.parametrize("status", [400, 401, 403, 428, 430, 499])
def test_only_a_429_earns_a_quote_re_send(lake_root, status):
    # Each status is scripted twice, so a re-send would land on a second refusal and show.
    refused = VendorResponse(status=status, body={})
    vendor = _ScriptedVendor({"quotes": [refused, refused]})
    result = _run(vendor, lake_root, ManualClock(start=START), guards=_guards())

    assert vendor.quote_calls == 1
    _quotes(result, GAP, f"http_{status}")
    assert _quote_calls(lake_root) == [(status, f"http_{status}")]


class _AnswerInTurn(_Late):
    """A 429 that waits for ``after`` to answer, moves the clock by ``by``, then signals ``done``.

    Two requests in one volley run on two pool threads, and each moves the shared manual
    clock, so their order would race. Chaining them fixes which answers first.
    """

    def __init__(self, clock: ManualClock, by: float, after=None) -> None:
        self.clock, self.by, self.after = clock, by, after
        self.done = threading.Event()

    def __call__(self):
        if self.after is not None:
            assert self.after.done.wait(10), "the earlier answer never came"
            # The earlier request stamps its own end just after it returns. A real pause lets
            # it do so before this one moves the clock, or both would end at the same instant.
            time.sleep(0.2)
        self.clock.advance(self.by)
        self.done.set()
        return REFUSED


def test_a_quote_re_send_and_a_chain_re_send_each_wait_their_own_pause(lake_root):
    # A chain window's 429 answers first, and the quote batch's half a second later. With no
    # stagger, each re-send leaves exactly the pause after its own 429, so neither waits
    # behind the other in the shared queue, and both land.
    clock = ManualClock(start=START)
    window = _AnswerInTurn(clock, 0.2)
    quote = _AnswerInTurn(clock, 0.5, after=window)
    vendor = _ScriptedVendor({("SPY", _d(0)): [window], "quotes": [quote]})
    result = _run(vendor, lake_root, clock, guards=_guards(capture_stagger_ms=0))

    pause = timedelta(milliseconds=1000)
    (window_answered, _) = _ends(lake_root, "SPY", _d(0).isoformat())
    (_, window_resent) = _starts(lake_root, "SPY", _d(0).isoformat())
    refused, resent = _quote_lines(lake_root)
    quote_answered = datetime.fromisoformat(refused["request_end_ts"])
    assert window_answered < quote_answered
    assert window_resent - window_answered == pause
    assert datetime.fromisoformat(resent["request_start_ts"]) - quote_answered == pause
    _quotes(result, DATA, None)
    assert _markers(_rows(result, CHAINS, "SPY")) == []


def test_a_quote_re_send_waits_the_pause_and_no_more_under_a_stagger(lake_root):
    # The volley's stagger has long passed by the time a 2.5s pause is up, so the re-send
    # leaves at the pause exactly, with no stagger added on top.
    clock = ManualClock(start=START)
    vendor = _ScriptedVendor({"quotes": [_Late(clock, REFUSED, by=0.4)]})
    _run(
        vendor,
        lake_root,
        clock,
        guards=_guards(capture_stagger_ms=50, capture_rate_limit_retry_pause_ms=2500),
    )

    refused, resent = _quote_lines(lake_root)
    assert datetime.fromisoformat(resent["request_start_ts"]) - datetime.fromisoformat(
        refused["request_end_ts"]
    ) == timedelta(milliseconds=2500)


@pytest.mark.parametrize("pause_ms", [1000, 2500])
def test_a_quote_re_send_waits_the_pause_after_its_429_answered(lake_root, pause_ms):
    # The 429 takes 0.4s to answer, so a pause measured from the send would show. With no
    # stagger the volley leaves at once, so only the pause holds the re-send back.
    clock = ManualClock(start=START)
    vendor = _ScriptedVendor({"quotes": [_Late(clock, REFUSED, by=0.4)]})
    _run(
        vendor,
        lake_root,
        clock,
        guards=_guards(capture_stagger_ms=0, capture_rate_limit_retry_pause_ms=pause_ms),
    )

    refused, resent = _quote_lines(lake_root)
    sent = datetime.fromisoformat(refused["request_start_ts"])
    answered = datetime.fromisoformat(refused["request_end_ts"])
    again = datetime.fromisoformat(resent["request_start_ts"])
    assert answered - sent == timedelta(milliseconds=400)
    assert again - answered == timedelta(milliseconds=pause_ms)


def test_a_quote_re_send_leaves_a_stagger_after_the_volley(lake_root):
    # The batch leaves first in the volley and is refused at once. With no pause, only the
    # volley and the stagger hold its re-send back, so it leaves a stagger after the last
    # chain window does.
    vendor = _ScriptedVendor({"quotes": [REFUSED]})
    _run(
        vendor,
        lake_root,
        ManualClock(start=START),
        guards=_guards(capture_stagger_ms=300, capture_rate_limit_retry_pause_ms=0),
    )

    refused, resent = (
        datetime.fromisoformat(line["request_start_ts"]) for line in _quote_lines(lake_root)
    )
    chain_starts = [
        datetime.fromisoformat(line["request_start_ts"])
        for line in _lines(lake_root)
        if line["surface"] == CHAINS
    ]
    assert len(chain_starts) == 6
    assert refused < min(chain_starts)
    assert resent - max(chain_starts) == timedelta(milliseconds=300)


def test_a_re_sent_quote_batch_s_rows_span_both_attempts(lake_root):
    # The batch's ``fetch_ts`` stays its first submission, and its ``fetch_end_ts`` runs to
    # the re-send's answer, which takes 0.7s.
    clock = ManualClock(start=START)
    vendor = _ScriptedVendor({"quotes": [REFUSED, _Late(clock, None, by=0.7)]})
    result = _run(vendor, lake_root, clock, guards=_guards(capture_stagger_ms=0))

    refused, resent = _quote_lines(lake_root)
    assert datetime.fromisoformat(resent["request_end_ts"]) - datetime.fromisoformat(
        resent["request_start_ts"]
    ) == timedelta(milliseconds=700)
    for ticker in ("SPY", "QQQ"):
        rows = _rows(result, QUOTES, ticker)
        assert {(r["fetch_ts"], r["fetch_end_ts"]) for r in rows} == {
            (refused["request_start_ts"], resent["request_end_ts"])
        }


def test_a_quote_re_send_due_past_the_bound_stays_queued_and_leaves_its_429(lake_root):
    # The 429 answers half a second before the bound, so the re-send falls due past it and
    # never leaves the queue.
    clock = ManualClock(start=START)
    late = _Late(clock, REFUSED, to=_utc(BOUND) - timedelta(milliseconds=500))
    vendor = _ScriptedVendor({"quotes": [late]})
    result = _run(vendor, lake_root, clock, guards=_guards())

    assert vendor.quote_calls == 1
    _quotes(result, GAP, "http_429")
    assert _quote_calls(lake_root) == [(429, "http_429")]
    # The batch ends at its 429's answer, where its one line ends, not at the bound.
    (refused,) = _quote_lines(lake_root)
    assert refused["request_end_ts"] == (_utc(BOUND) - timedelta(milliseconds=500)).isoformat()
    for ticker in ("SPY", "QQQ"):
        rows = _rows(result, QUOTES, ticker)
        assert {r["fetch_end_ts"] for r in rows} == {refused["request_end_ts"]}


def test_a_quote_re_send_held_past_the_bound_gaps_the_batch_and_is_handed_over(lake_root, holding):
    vendor = holding(_ScriptedVendor({"quotes": [REFUSED, HOLD]}))
    abandoned: list[Future] = []
    result = _run(
        vendor,
        lake_root,
        ManualClock(start=START),
        guards=_guards(),
        on_abandoned=abandoned.extend,
    )

    assert vendor.holding.is_set()
    _quotes(result, GAP, ABANDONED)
    refused, resent = _quote_lines(lake_root)
    assert (refused["status"], refused["error_class"]) == (429, "http_429")
    assert (resent["status"], resent["error_class"]) == (None, ABANDONED)
    assert resent["request_end_ts"] == _utc(BOUND).isoformat()
    # The abandoned line starts when the re-send left, the pause after the 429 answered, not
    # at the batch's first submission.
    assert datetime.fromisoformat(resent["request_start_ts"]) - datetime.fromisoformat(
        refused["request_end_ts"]
    ) >= timedelta(milliseconds=1000)
    # The rows start at the batch's first submission and end at the bound, when the re-send
    # was given up on.
    rows = _rows(result, QUOTES, "SPY")
    assert {(r["fetch_ts"], r["fetch_end_ts"]) for r in rows} == {
        (refused["request_start_ts"], _utc(BOUND).isoformat())
    }

    # The re-send is the one task still running, so it is the one handed over.
    assert len(abandoned) == 1
    count = len(_lines(lake_root))
    vendor.release.set()
    assert futures_wait(abandoned, timeout=10).not_done == set()
    assert len(_lines(lake_root)) == count


def test_a_quote_re_send_still_waiting_in_the_pool_at_the_bound_leaves_its_429(lake_root, holding):
    # At a cap of 2 the batch is refused at once, and two chain windows then hold both pool
    # threads, so the re-send is still waiting in the pool's queue when the bound passes. It
    # sent nothing, so the batch keeps the 429 that lost it.
    vendor = holding(
        _ScriptedVendor({"quotes": [REFUSED], ("SPY", _d(0)): [HOLD], ("SPY", _d(10)): [HOLD]})
    )
    result = _run(
        vendor, lake_root, ManualClock(start=START), roster=_spy_only(), guards=_guards(cap=2)
    )

    assert vendor.holding.is_set()
    assert vendor.quote_calls == 1
    quote = result.segment(QUOTES, "SPY")
    assert (quote.row_kind, quote.error_class) == (GAP, "http_429")
    assert _quote_calls(lake_root) == [(429, "http_429")]
    # The batch ends at its 429's answer, not at the bound a chain handed over here ends at.
    (refused,) = _quote_lines(lake_root)
    assert refused["request_end_ts"] != _utc(BOUND).isoformat()
    rows = _rows(result, QUOTES, "SPY")
    assert {r["fetch_end_ts"] for r in rows} == {refused["request_end_ts"]}


def test_a_quote_429_collected_after_the_cut_is_still_handed_over(lake_root, holding):
    # The batch is still running when the wait gives up at the bound, and answers 429 by the
    # time the fetch is cut. Its re-send can never leave, so the batch gaps under the 429
    # rather than writing no quote rows at all.
    answer = _RefusedOnRelease()
    vendor = holding(_ScriptedVendor({"quotes": [answer]}))
    answer.release = vendor.release
    clock = _LateWakeClock(START, vendor.release)
    result = _run(vendor, lake_root, clock, guards=_guards())

    assert clock.now() == _utc(BOUND)
    assert vendor.quote_calls == 1
    _quotes(result, GAP, "http_429")
    assert _quote_calls(lake_root) == [(429, "http_429")]


class _ReleaseAtTheBound(ManualClock):
    """A manual clock whose wait for the bound releases every held call and lets it finish.

    It stands for held requests that finish a moment after the bound, so every task, the
    quote re-send queued behind them included, is done by the time the fetch is cut. A wait
    that gives up at any earlier instant, such as a re-send's due time, releases nothing.
    """

    def __init__(self, start: datetime, release, bound: datetime) -> None:
        super().__init__(start)
        self._release, self._bound = release, bound

    def wait(self, futures, until):
        done = super().wait(futures, until)
        if not done and until == self._bound:
            self._release.set()
            futures_wait(futures, timeout=10)
        return done


def test_a_quote_re_send_refused_inside_its_task_leaves_the_429(lake_root, holding):
    # At a cap of 2 two chain windows hold both pool threads, so the re-send waits in the
    # pool's queue. At the bound the held windows are released, and the re-send then runs
    # past the bound, where its check before the vendor call refuses it. It sent nothing,
    # so the batch keeps the 429 that lost it rather than the abandon class.
    vendor = holding(
        _ScriptedVendor({"quotes": [REFUSED], ("SPY", _d(0)): [HOLD], ("SPY", _d(10)): [HOLD]})
    )
    clock = _ReleaseAtTheBound(START, vendor.release, _utc(BOUND))
    result = _run(vendor, lake_root, clock, roster=_spy_only(), guards=_guards(cap=2))

    assert clock.now() == _utc(BOUND)
    assert vendor.quote_calls == 1
    quote = result.segment(QUOTES, "SPY")
    assert (quote.row_kind, quote.error_class) == (GAP, "http_429")
    assert _quote_calls(lake_root) == [(429, "http_429")]


def test_a_fetch_with_no_bound_re_sends_a_refused_quote_batch_and_hands_it_over_once(
    lake_root, monkeypatch
):
    # A cycle run with no slot has no bound, so the re-send waits on the pause alone and
    # nothing cuts the fetch. The batch still lands on its re-send and is planned once.
    vendor = _ScriptedVendor({"quotes": [REFUSED]})
    handed: list[object] = []
    real = capture._CaptureCycle._plan_quote_fetch

    def counted(self, fetched):
        handed.append(fetched)
        return real(self, fetched)

    monkeypatch.setattr(capture._CaptureCycle, "_plan_quote_fetch", counted)
    result = _run(vendor, lake_root, ManualClock(start=START), slot=None, guards=_guards())

    assert vendor.quote_calls == 2
    assert len(handed) == 1
    _quotes(result, DATA, None)
    assert _quote_calls(lake_root) == [(429, "http_429"), (200, None)]


def test_at_a_cap_of_one_a_refused_quote_batch_is_not_sent_again(lake_root):
    vendor = _ScriptedVendor({"quotes": [REFUSED]})
    result = _run(vendor, lake_root, ManualClock(start=START), guards=_guards(cap=1))

    assert vendor.quote_calls == 1
    _quotes(result, GAP, "http_429")
    assert _quote_calls(lake_root) == [(429, "http_429")]
