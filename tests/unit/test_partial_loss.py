"""The partial-loss detector: chains that keep losing some of their windows (marketlake #553)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from lake.capture import CycleResult, SegmentError, SegmentOutcome
from lake.config import GuardConstants
from lake.partial_loss import (
    DEFAULT_PAGE_MINUTES,
    DEFAULT_WINDOW_MINUTES,
    PARTIAL_LOSS_EVENT,
    PARTIAL_LOSS_TITLE,
    PartialLossDetector,
    PartialLossPage,
    checked_thresholds,
    gap_rows,
    page_body,
)

ET = ZoneInfo("America/New_York")
OPEN = datetime(2026, 12, 4, 9, 30, tzinfo=ET)


def _at(minute: int, start: datetime = OPEN) -> datetime:
    return start + timedelta(minutes=minute)


def _chain(
    ticker: str,
    *,
    lost: int = 0,
    data: int = 40,
    kind: str = "data",
    data_rows: int | None | str = "auto",
    error_class: str | None = "http_429",
    surface: str = "chains",
) -> SegmentOutcome:
    """One chains segment. ``lost`` gap rows sit beside ``data`` data rows.

    A whole minute's data with nothing lost carries no class. ``data_rows`` overrides the
    count for the shapes that must never count.
    """
    rows = data + lost
    counted = data if data_rows == "auto" else data_rows
    return SegmentOutcome(
        surface=surface,
        ticker=ticker,
        path=Path("seg.arrows"),
        partition="p",
        row_kind=kind,
        rows=rows,
        error_class=error_class if lost else None,
        fetched_at=None,
        data_rows=counted,  # type: ignore[arg-type]
    )


def _cycle(at: datetime, *segments: SegmentOutcome) -> CycleResult:
    return CycleResult(at, segments)


def _run(
    detector: PartialLossDetector,
    partial: dict[str, set[int]],
    minutes: range,
    *,
    tickers: tuple[str, ...] = ("SPY", "QQQ"),
    start: datetime = OPEN,
) -> list[tuple[int, PartialLossPage]]:
    """Feed one cycle per minute and return each page with the minute it came on."""
    pages = []
    for minute in minutes:
        segments = tuple(
            _chain(t, lost=1 if minute in partial.get(t, set()) else 0) for t in tickers
        )
        page = detector.observe(_cycle(_at(minute, start), *segments))
        if page is not None:
            pages.append((minute, page))
    return pages


# -- what counts as a partial minute -------------------------------------------------


def test_a_chain_that_landed_data_beside_gap_rows_is_partial():
    assert gap_rows(_chain("SPY", lost=3)) == 3


def test_a_whole_chain_with_nothing_lost_is_not_partial():
    assert gap_rows(_chain("SPY")) is None


@pytest.mark.parametrize(
    "segment",
    [
        # A whole-chain gap: no data row landed. The watchdog pages it.
        _chain("SPY", lost=2, data=0, kind="gap"),
        # A chain that answered with no contract: a data segment of markers only.
        _chain("SPY", lost=2, data=0),
        # Counting the data rows raised, so the gap rows are unknown.
        _chain("SPY", lost=2, data_rows=None),
        # Quotes have no partial minute, whatever the counts say.
        _chain("SPY", lost=2, surface="quotes"),
    ],
    ids=["whole-gap", "contracts-absent", "data-rows-unknown", "quotes"],
)
def test_the_shapes_the_watchdog_or_nothing_owns_never_count(segment):
    assert gap_rows(segment) is None
    detector = PartialLossDetector(thresholds=(1, 30))
    for minute in range(5):
        assert detector.observe(_cycle(_at(minute), segment)) is None
    assert detector.partial_minutes("SPY") == 0


# -- when it pages ---------------------------------------------------------------------


def test_it_trips_on_the_kth_partial_minute_inside_the_window_and_not_before():
    detector = PartialLossDetector(thresholds=(6, 30))
    pages = _run(detector, {"SPY": {0, 4, 8, 12, 16, 20}}, range(21))
    assert [minute for minute, _ in pages] == [20]
    assert pages[0][1].tickers == ("SPY",)
    assert pages[0][1].most_minutes == 6


def test_five_partial_minutes_in_the_window_page_nothing():
    detector = PartialLossDetector(thresholds=(6, 30))
    assert _run(detector, {"SPY": {0, 5, 10, 15, 20}}, range(60)) == []


def test_a_partial_minute_exactly_the_window_ago_has_left_it():
    # The window runs from ``snap_ts - W`` exclusive, so at minute 30 minute 0 is gone and
    # the sixth loss finds five. One minute earlier it would have found six.
    late = PartialLossDetector(thresholds=(6, 30))
    assert _run(late, {"SPY": {0, 1, 2, 3, 4, 30}}, range(31)) == []
    assert late.partial_minutes("SPY") == 5
    early = PartialLossDetector(thresholds=(6, 30))
    assert [m for m, _ in _run(early, {"SPY": {0, 1, 2, 3, 4, 29}}, range(30))] == [29]


def test_a_stalls_skipped_slots_count_as_minutes_without_a_loss():
    # The window is in snap time, not in cycles observed, so a 30-minute stall ages the
    # history the way 30 clean minutes would. Counted in cycles, the sixth loss would trip.
    detector = PartialLossDetector(thresholds=(6, 30))
    for minute in (0, 1, 2, 3, 4):
        detector.observe(_cycle(_at(minute), _chain("SPY", lost=1)))
    assert detector.observe(_cycle(_at(35), _chain("SPY", lost=1))) is None
    assert detector.partial_minutes("SPY") == 1


def test_one_page_per_episode_however_long_it_runs():
    detector = PartialLossDetector(thresholds=(6, 30))
    pages = _run(detector, {"SPY": set(range(120)), "QQQ": set(range(10, 120))}, range(120))
    assert [minute for minute, _ in pages] == [5]


def test_the_episode_rearms_after_the_window_passes_clean():
    detector = PartialLossDetector(thresholds=(6, 30))
    first = set(range(6))
    # Clean from minute 6, so minute 5 leaves the window at minute 35 and the episode ends.
    second = set(range(35, 41))
    pages = _run(detector, {"SPY": first | second}, range(41))
    assert [minute for minute, _ in pages] == [5, 40]


def test_a_partial_minute_before_the_window_passes_clean_keeps_the_episode():
    detector = PartialLossDetector(thresholds=(6, 30))
    # Minute 34 lands before minute 5 ages out, so the episode never ends.
    pages = _run(detector, {"SPY": set(range(6)) | {34} | set(range(50, 56))}, range(56))
    assert [minute for minute, _ in pages] == [5]


def test_the_session_date_change_rearms_and_forgets():
    # A window of a day outlasts the 17 hours between Thursday's close and Friday's open,
    # so only the session-date roll can clear Thursday's minutes and end its episode.
    detector = PartialLossDetector(thresholds=(6, 1440))
    thursday = datetime(2026, 12, 3, 15, 50, tzinfo=ET)
    pages = _run(detector, {"SPY": set(range(6))}, range(6), tickers=("SPY",), start=thursday)
    assert [minute for minute, _ in pages] == [5]
    assert detector.partial_minutes("SPY") == 6
    # The next session's first loss starts from nothing.
    friday = datetime(2026, 12, 4, 9, 30, tzinfo=ET)
    assert detector.observe(_cycle(friday, _chain("SPY", lost=1))) is None
    assert detector.partial_minutes("SPY") == 1
    pages = _run(detector, {"SPY": set(range(1, 6))}, range(1, 6), tickers=("SPY",), start=friday)
    assert [minute for minute, _ in pages] == [5]


def test_a_chain_that_leaves_the_cycle_takes_its_history_with_it():
    detector = PartialLossDetector(thresholds=(6, 30))
    _run(detector, {"SPY": set(range(5))}, range(5))
    assert detector.partial_minutes("SPY") == 5
    # SPY is out of this cycle, so its five minutes go, and its return starts from one.
    detector.observe(_cycle(_at(5), _chain("QQQ")))
    assert detector.partial_minutes("SPY") == 0
    assert detector.observe(_cycle(_at(6), _chain("SPY", lost=1))) is None
    assert detector.partial_minutes("SPY") == 1


def test_a_chain_whose_segment_failed_to_write_keeps_its_history():
    detector = PartialLossDetector(thresholds=(6, 30))
    _run(detector, {"SPY": {0, 1, 2}}, range(3), tickers=("SPY",))
    # Minute 3's segment failed to write. SPY is still in the cycle, named by its error.
    failed = CycleResult(_at(3), (), errors=(SegmentError("chains", "SPY", "OSError"),))
    assert detector.observe(failed) is None
    assert detector.partial_minutes("SPY") == 3
    pages = _run(detector, {"SPY": {4, 5, 6}}, range(4, 7), tickers=("SPY",))
    assert [minute for minute, _ in pages] == [6]


def test_a_quotes_write_failure_does_not_keep_a_departed_chain():
    detector = PartialLossDetector(thresholds=(6, 30))
    _run(detector, {"SPY": {0, 1, 2}}, range(3), tickers=("SPY",))
    failed = CycleResult(_at(3), (), errors=(SegmentError("quotes", "SPY", "OSError"),))
    detector.observe(failed)
    assert detector.partial_minutes("SPY") == 0


def test_a_lowered_threshold_reports_the_most_minutes_of_any_tripped_chain():
    current = [(6, 30)]
    detector = PartialLossDetector(thresholds=lambda: current[0])
    # The larger count sits on the chain that sorts first, so taking the last tripped
    # chain's count would report 4.
    _run(detector, {"QQQ": set(range(5)), "SPY": {2, 3, 4}}, range(5))
    current[0] = (3, 30)
    page = detector.observe(_cycle(_at(5), _chain("SPY", lost=1), _chain("QQQ", lost=1)))
    assert page is not None
    assert page.tickers == ("QQQ", "SPY")
    # SPY has six, QQQ four. The page names the larger.
    assert page.most_minutes == 6


@pytest.mark.parametrize(
    ("thresholds", "pages", "apart"),
    [((6, 30), 12, 35), ((1, 30), 14, 30)],
)
def test_the_most_a_session_can_page(thresholds, pages, apart):
    # The worst pattern: a loss every minute except the W - 1 after each page, so each
    # episode ends as soon as it can and the next trips as soon as it can.
    page_minutes, window_minutes = thresholds
    detector = PartialLossDetector(thresholds=thresholds)
    sent: list[int] = []
    for minute in range(SESSION_MINUTES):
        lost = 1 if not sent or minute >= sent[-1] + window_minutes else 0
        if detector.observe(_cycle(_at(minute), _chain("SPY", lost=lost))) is not None:
            sent.append(minute)
    assert sent[0] == page_minutes - 1
    assert len(sent) == pages
    assert {b - a for a, b in zip(sent, sent[1:], strict=False)} == {apart}


def test_a_changed_threshold_applies_at_the_next_decision():
    current = [(6, 30)]
    detector = PartialLossDetector(thresholds=lambda: current[0])
    _run(detector, {"SPY": set(range(4))}, range(4))
    current[0] = (5, 30)
    assert detector.observe(_cycle(_at(4), _chain("SPY", lost=1))) is not None


def test_thresholds_are_read_only_when_there_is_something_to_decide():
    reads = []

    def thresholds() -> tuple[int, int]:
        reads.append(1)
        return (6, 30)

    detector = PartialLossDetector(thresholds=thresholds)
    _run(detector, {}, range(10))
    assert reads == []
    detector.observe(_cycle(_at(10), _chain("SPY", lost=1)))
    assert reads == [1]


def test_a_threshold_read_that_raises_propagates():
    def thresholds() -> tuple[int, int]:
        raise RuntimeError("config would not load")

    detector = PartialLossDetector(thresholds=thresholds)
    with pytest.raises(RuntimeError, match="config would not load"):
        detector.observe(_cycle(_at(0), _chain("SPY", lost=1)))


# -- what the page carries -------------------------------------------------------------


def test_the_page_names_every_tripped_chain_and_counts_every_chains_loss():
    detector = PartialLossDetector(thresholds=(2, 30))
    # IWM loses first, with a class no tripped chain records, and never trips.
    detector.observe(
        _cycle(
            _at(0),
            _chain("SPY"),
            _chain("QQQ"),
            _chain("IWM", lost=4, error_class="server_error"),
        )
    )
    detector.observe(
        _cycle(
            _at(1),
            _chain("SPY", lost=3, error_class="http_429"),
            _chain("QQQ", lost=1, error_class="read_timeout"),
            _chain("IWM"),
        )
    )
    page = detector.observe(
        _cycle(
            _at(2),
            _chain("SPY", lost=2, error_class="request_abandoned"),
            _chain("QQQ", lost=5, error_class=None),
            _chain("IWM"),
        )
    )
    assert page == PartialLossPage(
        tickers=("QQQ", "SPY"),
        most_minutes=2,
        # Since IWM's loss, which the count below includes, not the tripped chains' first.
        since=_at(0),
        # IWM did not trip, and its four rows and its class still count.
        gap_rows=4 + 3 + 1 + 2 + 5,
        classes=("http_429", "read_timeout", "request_abandoned", "server_error"),
    )


def test_the_body_names_the_lever_and_what_the_today_strip_shows():
    page = PartialLossPage(("QQQ", "SPY"), 6, _at(0), 27, ("http_429",))
    assert page_body(page) == (
        "QQQ, SPY lost expirations in 6 minutes since 09:30 ET. 27 expirations or windows "
        "lost across all chains since then, failing with http_429. Capture continues. "
        "Lowering capture_max_concurrency in config.yaml takes effect next cycle, as the "
        "runbook's When chains keep losing expirations says. In the Today strip these "
        "minutes read captured and list the class among their reasons."
    )


def test_the_body_states_since_in_et_whatever_zone_it_was_handed():
    # 14:30 UTC on 2026-12-04 is 09:30 EST, and a summer stamp reads EDT the same way.
    page = PartialLossPage(("SPY",), 6, datetime(2026, 12, 4, 14, 30, tzinfo=UTC), 6, ())
    assert "in 6 minutes since 09:30 ET." in page_body(page)
    summer = PartialLossPage(("SPY",), 6, datetime(2026, 7, 6, 13, 31, tzinfo=UTC), 6, ())
    assert "since 09:31 ET." in page_body(summer)


def test_the_body_names_four_and_counts_the_rest():
    tickers = tuple(f"T{n:03d}" for n in range(115))
    classes = tuple(f"class_{n}" for n in range(6))
    body = page_body(PartialLossPage(tickers, 30, _at(0), 9999, classes))
    assert body.startswith("T000, T001, T002, T003 and 111 more lost expirations")
    assert "failing with class_0, class_1, class_2, class_3 and 2 more." in body
    # ntfy's message limit, which the design pins every body under.
    assert len(body.encode()) < 1000


@pytest.mark.parametrize(
    ("count", "names"),
    [
        (4, "T0, T1, T2, T3 lost"),
        (5, "T0, T1, T2, T3 and 1 more lost"),
    ],
)
def test_the_body_counts_the_rest_from_the_fifth_name(count, names):
    tickers = tuple(f"T{n}" for n in range(count))
    assert page_body(PartialLossPage(tickers, 6, _at(0), 6, ())).startswith(names)


def test_a_body_with_no_recorded_class_says_none():
    body = page_body(PartialLossPage(("SPY",), 6, _at(0), 6, ()))
    assert "failing with" not in body
    assert "6 expirations or windows lost across all chains since then. Capture" in body


def test_the_title_and_event_are_pinned():
    # The design's message table carries the title. The title joins the ``Capture at
    # risk:`` family, because capture still lands data while this pages.
    assert PARTIAL_LOSS_TITLE == "Capture at risk: chains losing expirations"
    assert PARTIAL_LOSS_EVENT == "capture_partial"


# -- the thresholds --------------------------------------------------------------------


def test_the_detector_defaults_are_the_guard_constants():
    guards = GuardConstants()
    assert (guards.partial_loss_page_minutes, guards.partial_loss_window_minutes) == (6, 30)
    assert (DEFAULT_PAGE_MINUTES, DEFAULT_WINDOW_MINUTES) == (6, 30)


def test_a_recalibration_is_accepted_at_load():
    guards = GuardConstants.from_mapping(
        {"partial_loss_page_minutes": 10, "partial_loss_window_minutes": 60}
    )
    assert (guards.partial_loss_page_minutes, guards.partial_loss_window_minutes) == (10, 60)


def test_a_bad_threshold_is_not_refused_at_load():
    # ``load_config`` runs every capture cycle, so a refusal there would stop capture.
    guards = GuardConstants.from_mapping({"partial_loss_page_minutes": 0})
    assert guards.partial_loss_page_minutes == 0


@pytest.mark.parametrize(
    ("page_minutes", "window_minutes", "named"),
    [
        (0, 30, "partial_loss_page_minutes"),
        (-1, 30, "partial_loss_page_minutes"),
        (True, 30, "partial_loss_page_minutes"),
        ("6", 30, "partial_loss_page_minutes"),
        (2.5, 30, "partial_loss_page_minutes"),
        (None, 30, "partial_loss_page_minutes"),
        (6, 0, "partial_loss_window_minutes"),
        (6, True, "partial_loss_window_minutes"),
        (6, "30", "partial_loss_window_minutes"),
        # The floor is 30, so 29 is refused. ``checked_thresholds`` gives the reason.
        (1, 29, "partial_loss_window_minutes must be a whole number from 30 to 1440"),
        # Past a day decides nothing new, and a billion minutes overflows the horizon.
        (6, 1441, "from 30 to 1440, got 1441"),
        (6, 3_000_000_000, "from 30 to 1440, got 3000000000"),
        (31, 30, "exceeds"),
    ],
)
def test_a_threshold_that_cannot_page_is_refused_by_name(page_minutes, window_minutes, named):
    refusal = checked_thresholds(page_minutes, window_minutes)
    assert isinstance(refusal, str)
    assert named in refusal


@pytest.mark.parametrize("pair", [(6, 30), (1, 30), (30, 30), (10, 60), (6, 1440)])
def test_a_usable_threshold_is_returned_as_given(pair):
    assert checked_thresholds(*pair) == pair


# -- the measured sessions -------------------------------------------------------------

# The partial minutes the timing files recorded, as (minutes after 09:30 ET, failed
# windows). Read from ``lake/journal/timing/`` in the bucket on 2026-12-04: a minute is
# partial when at least one of a chain's windows failed and at least one landed, deciding
# each window by its last attempt. The timing files count windows, while a segment holds
# one gap row per refused expiration, so a replay that hands each failed window in as one
# gap row undercounts the rows the real page would have named. 2026-12-04 held 101
# partial minutes for SPY and 99 for QQQ, which the sealed partitions agree with.
SPY_2026_12_04 = (
    (0, 2), (2, 1), (5, 1), (6, 1), (10, 1), (12, 1), (16, 3), (17, 2), (20, 1), (21, 1),
    (23, 1), (24, 1), (25, 3), (32, 3), (33, 2), (34, 1), (35, 2), (39, 1), (40, 2), (41, 1),
    (45, 3), (46, 1), (47, 1), (48, 1), (49, 1), (55, 1), (60, 3), (61, 2), (62, 1), (63, 1),
    (64, 1), (66, 1), (69, 1), (70, 1), (71, 1), (75, 2), (78, 1), (81, 1), (84, 2), (86, 1),
    (87, 1), (96, 1), (97, 1), (100, 3), (101, 1), (102, 1), (105, 2), (107, 1), (110, 1),
    (113, 1), (121, 1), (125, 1), (136, 1), (145, 1), (154, 1), (156, 1), (165, 1), (170, 2),
    (175, 1), (181, 1), (182, 1), (186, 2), (190, 1), (191, 1), (195, 1), (196, 2), (201, 2),
    (202, 1), (211, 1), (215, 2), (217, 1), (221, 1), (225, 2), (226, 2), (230, 1), (231, 1),
    (237, 1), (250, 1), (251, 1), (260, 1), (271, 1), (274, 1), (281, 1), (285, 1), (290, 1),
    (291, 2), (300, 3), (301, 1), (305, 2), (316, 1), (331, 2), (332, 2), (335, 1), (340, 1),
    (351, 1), (352, 1), (355, 3), (361, 1), (362, 1), (365, 2), (376, 2),
)  # fmt: skip
QQQ_2026_12_04 = (
    (1, 1), (2, 1), (6, 1), (10, 1), (12, 2), (15, 2), (16, 1), (17, 1), (20, 3), (24, 2),
    (25, 1), (30, 1), (32, 1), (33, 1), (35, 1), (36, 1), (37, 1), (39, 1), (40, 1), (41, 2),
    (42, 1), (45, 1), (47, 1), (48, 1), (50, 2), (51, 1), (53, 1), (55, 3), (56, 1), (60, 2),
    (61, 2), (62, 1), (63, 3), (64, 1), (65, 1), (70, 1), (74, 1), (75, 2), (82, 2), (84, 1),
    (87, 1), (93, 1), (96, 1), (97, 1), (98, 1), (100, 2), (101, 1), (102, 2), (105, 1),
    (111, 1), (113, 1), (121, 1), (123, 1), (125, 1), (129, 1), (132, 1), (135, 2), (137, 1),
    (140, 1), (152, 1), (165, 1), (170, 1), (174, 1), (175, 2), (181, 2), (191, 2), (195, 1),
    (196, 3), (201, 1), (211, 1), (217, 2), (225, 2), (226, 1), (235, 1), (242, 1), (251, 1),
    (255, 1), (262, 1), (281, 1), (285, 2), (290, 1), (300, 2), (301, 2), (311, 2), (316, 2),
    (320, 1), (325, 1), (328, 2), (331, 2), (341, 1), (345, 1), (351, 1), (352, 2), (360, 1),
    (361, 1), (362, 1), (365, 2), (375, 2), (380, 1),
)  # fmt: skip
# The busiest healthy session before the growth: 4 partial minutes on SPY in 30.
SPY_2026_11_13 = ((0, 1), (1, 1), (21, 3), (30, 1), (31, 1), (35, 1), (65, 1), (151, 1))
QQQ_2026_11_13 = (
    (1, 1), (21, 1), (31, 1), (32, 1), (35, 1), (61, 1), (62, 1), (65, 1), (91, 1), (296, 3),
    (361, 2), (370, 1),
)  # fmt: skip
# The session's minutes, 09:30 through the 16:15 option close.
SESSION_MINUTES = 406


def _replay(
    detector: PartialLossDetector, start: datetime, partial: dict[str, tuple]
) -> list[tuple[datetime, PartialLossPage]]:
    lost = {ticker: dict(minutes) for ticker, minutes in partial.items()}
    pages = []
    for minute in range(SESSION_MINUTES):
        at = _at(minute, start)
        segments = tuple(
            _chain(ticker, lost=lost[ticker].get(minute, 0)) for ticker in sorted(lost)
        )
        page = detector.observe(_cycle(at, *segments))
        if page is not None:
            pages.append((at, page))
    return pages


def test_the_fixtures_hold_what_the_measurement_counted():
    assert (len(SPY_2026_12_04), len(QQQ_2026_12_04)) == (101, 99)
    assert (len(SPY_2026_11_13), len(QQQ_2026_11_13)) == (8, 12)


def test_2026_12_04_pages_at_0942_naming_spy():
    pages = _replay(PartialLossDetector(), OPEN, {"SPY": SPY_2026_12_04, "QQQ": QQQ_2026_12_04})
    first_at, first = pages[0]
    assert first_at == datetime(2026, 12, 4, 9, 42, tzinfo=ET)
    # SPY's sixth loss is at 09:42 and QQQ has five by then.
    assert first == PartialLossPage(
        tickers=("SPY",),
        most_minutes=6,
        # QQQ's first loss is at 09:31, after SPY's at 09:30.
        since=OPEN,
        # Failed windows, not gap rows. The real page counted one row per refused
        # expiration, so it said at least this many.
        gap_rows=(2 + 1 + 1 + 1 + 1 + 1) + (1 + 1 + 1 + 1 + 2),
        classes=("http_429",),
    )


def test_2026_11_13_pages_nothing_at_the_defaults():
    start = datetime(2026, 11, 13, 9, 30, tzinfo=ET)
    detector = PartialLossDetector()
    assert _replay(detector, start, {"SPY": SPY_2026_11_13, "QQQ": QQQ_2026_11_13}) == []


def test_2026_11_13_would_page_at_three_of_ten():
    # The other side of the boolean: the fixture is not one that can never page.
    start = datetime(2026, 11, 13, 9, 30, tzinfo=ET)
    detector = PartialLossDetector(thresholds=(3, 10))
    pages = _replay(detector, start, {"SPY": SPY_2026_11_13, "QQQ": QQQ_2026_11_13})
    assert pages
