"""The partial-minute replay reads timing lines and replays the partial-loss page offline.

Every fixture line is written by ``lake.timing.RequestRecord.line`` or ``CycleRecord.line``,
the writers the daemon uses, so the reader is tested against the format it will meet rather
than a copy of it. The dates and minutes are literals. 14:30 UTC is 09:30 ET in December.
"""

from __future__ import annotations

import argparse
import json
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from lake.partial_replay import (
    ChainMinute,
    ReadStats,
    busiest,
    chain_minutes,
    chain_requests,
    chain_sessions,
    main,
    parse_rule,
    replay_rule,
    timing_files,
)
from lake.timing import CycleRecord, RequestRecord

OPEN = datetime(2026, 12, 4, 14, 30, tzinfo=UTC)
NEXT_OPEN = datetime(2026, 12, 5, 14, 30, tzinfo=UTC)
EASTERN = timezone(timedelta(hours=-5))
# Three plan windows, the last an open tail.
NEAR = (date(2026, 12, 4), date(2026, 12, 8))
MID = (date(2026, 12, 9), date(2026, 12, 13))
TAIL = (date(2026, 12, 14), None)
# The halves of MID when it is split for size.
MID_FIRST = (date(2026, 12, 9), date(2026, 12, 11))
MID_LAST = (date(2026, 12, 12), date(2026, 12, 13))


def at(m: int, start: datetime = OPEN) -> datetime:
    return start + timedelta(minutes=m)


def request(
    snap_ts: datetime,
    window: tuple[date, date | None],
    error_class: str | None = None,
    *,
    ticker: str = "SPY",
    started: float = 1.0,
    status: int | None = None,
) -> dict:
    """One chain request line, as the daemon writes it."""
    start = snap_ts + timedelta(seconds=started)
    if status is None:
        status = 200 if error_class is None else 429
    record = RequestRecord(
        surface="chains",
        ticker=ticker,
        symbols=(),
        window_start=window[0],
        window_end=window[1],
        start=start,
        end=start + timedelta(seconds=1),
        status=status,
        error_class=error_class,
    )
    return record.line(snap_ts)


def cycle(snap_ts: datetime) -> dict:
    """The cycle line a capture cycle appends after its request lines."""
    return CycleRecord(
        snap_ts, snap_ts, None, snap_ts, snap_ts, snap_ts, snap_ts, None, None
    ).line()


def minute(
    snap_ts: datetime, failed: tuple[tuple[date, date | None], ...] = (), *, ticker: str = "SPY"
) -> list[dict]:
    """A whole minute of one chain: every plan window, the ``failed`` ones refused."""
    return [
        request(snap_ts, w, "http_429" if w in failed else None, ticker=ticker)
        for w in (NEAR, MID, TAIL)
    ]


def only(lines: list[dict]) -> ChainMinute:
    (result,) = chain_minutes(lines)
    return result


def counts(lines: list[dict]) -> tuple[int, int]:
    result = only(lines)
    return result.succeeded, result.failed


class TestPartialMinute:
    def test_a_minute_that_lost_one_window_of_three_is_partial(self) -> None:
        result = only(minute(OPEN, failed=(MID,)))
        assert (result.succeeded, result.failed, result.classes) == (2, 1, ("http_429",))
        assert result.partial is True
        assert result.whole is False
        assert result.no_line is False

    def test_one_success_and_one_failure_is_partial(self) -> None:
        result = only([request(OPEN, NEAR), request(OPEN, MID, "http_429")])
        assert result.partial is True

    def test_a_minute_that_lost_nothing_is_not_partial(self) -> None:
        result = only(minute(OPEN))
        assert (result.succeeded, result.failed) == (3, 0)
        assert result.partial is False
        assert result.whole is False

    def test_a_minute_that_lost_every_window_is_whole_and_not_partial(self) -> None:
        result = only(minute(OPEN, failed=(NEAR, MID, TAIL)))
        assert (result.succeeded, result.failed) == (0, 3)
        assert result.partial is False
        assert result.whole is True

    def test_a_minute_of_one_refused_window_is_whole(self) -> None:
        assert only([request(OPEN, NEAR, "http_429")]).whole is True

    def test_any_2xx_status_without_a_class_is_a_success(self) -> None:
        assert counts([request(OPEN, NEAR, status=203)]) == (1, 0)

    def test_the_classes_are_in_plan_order_not_name_order(self) -> None:
        # The lines arrive tail first, the way concurrent requests can finish.
        lines = [
            request(OPEN, TAIL, "http_429", started=1.0),
            request(OPEN, MID, None, started=2.0),
            request(OPEN, NEAR, "read_timeout", started=3.0),
        ]
        assert only(lines).classes == ("read_timeout", "http_429")

    def test_every_failed_window_keeps_its_class(self) -> None:
        lines = [
            request(OPEN, NEAR),
            request(OPEN, MID, status=502),
            request(OPEN, MID_FIRST, "http_429", started=2.0),
            request(OPEN, MID_LAST, "http_429", started=3.0),
        ]
        assert only(lines).classes == ("http_429", "http_429")

    def test_a_retry_that_succeeded_saves_its_window(self) -> None:
        lines = [
            request(OPEN, NEAR, None, started=1.0),
            request(OPEN, MID, "read_timeout", started=1.0),
            request(OPEN, MID, None, started=4.0),
        ]
        assert counts(lines) == (2, 0)

    def test_the_last_attempt_is_the_latest_start_not_the_last_line(self) -> None:
        # The retry's line was appended before the first attempt's.
        lines = [
            request(OPEN, NEAR, None, started=1.0),
            request(OPEN, MID, "read_timeout", started=4.0),
            request(OPEN, MID, None, started=1.0),
        ]
        assert counts(lines) == (1, 1)

    def test_attempts_that_started_together_are_decided_by_line_order(self) -> None:
        lines = [request(OPEN, NEAR, "read_timeout"), request(OPEN, NEAR, None)]
        assert counts(lines) == (1, 0)

    def test_the_latest_start_is_read_as_an_instant(self) -> None:
        # As text, 09:30:06-05:00 sorts before 14:30:04+00:00, but it is two seconds later.
        first = request(OPEN, NEAR, "read_timeout")
        first["request_start_ts"] = "2026-12-04T14:30:04+00:00"
        retry = request(OPEN, NEAR, None)
        retry["request_start_ts"] = "2026-12-04T09:30:06-05:00"
        assert counts([retry, first]) == (1, 0)

    def test_a_split_parent_is_set_aside_and_its_halves_decide(self) -> None:
        # If the parent counted, it would make the two refused halves a three-window loss.
        lines = [
            request(OPEN, MID, None, status=502, started=1.0),
            request(OPEN, MID_FIRST, "http_429", started=2.0),
            request(OPEN, MID_LAST, "http_429", started=3.0),
        ]
        assert counts(lines) == (0, 2)
        assert only(lines).whole is True

    def test_a_split_inside_a_minute_leaves_the_other_windows_alone(self) -> None:
        lines = [
            request(OPEN, TAIL, None),
            request(OPEN, MID, None, status=502, started=1.0),
            request(OPEN, MID_FIRST, None, started=2.0),
            request(OPEN, MID_LAST, "http_429", started=3.0),
        ]
        assert counts(lines) == (2, 1)

    @pytest.mark.parametrize("half", [MID_FIRST, MID_LAST])
    def test_a_split_with_one_half_on_file_is_decided_by_that_half(
        self, half: tuple[date, date]
    ) -> None:
        # The bound cut the other half before it was sent, so it wrote no line.
        lines = [request(OPEN, MID, status=502), request(OPEN, half, "http_429", started=2.0)]
        assert counts(lines) == (0, 1)

    def test_a_split_parent_whose_halves_were_never_sent_failed(self) -> None:
        lines = [request(OPEN, NEAR), request(OPEN, MID, status=502), request(OPEN, TAIL)]
        result = only(lines)
        assert (result.succeeded, result.failed, result.classes) == (
            2,
            1,
            ("request_abandoned",),
        )

    def test_minutes_come_back_in_time_order_then_ticker(self) -> None:
        lines = (
            minute(at(1), ticker="QQQ")
            + minute(OPEN, failed=(MID,))
            + minute(OPEN, ticker="QQQ")
            + minute(at(1))
        )
        assert [(m.snap_ts, m.ticker, m.partial) for m in chain_minutes(lines)] == [
            (OPEN, "QQQ", False),
            (OPEN, "SPY", True),
            (at(1), "QQQ", False),
            (at(1), "SPY", False),
        ]

    def test_a_minute_written_in_two_offsets_is_one_minute(self) -> None:
        lines = [request(OPEN, NEAR), request(OPEN.astimezone(EASTERN), MID, "http_429")]
        assert counts(lines) == (1, 1)


class TestMinutesWithoutALine:
    def test_a_captured_minute_between_a_chains_lines_counts_with_no_line(self) -> None:
        lines = minute(at(0)) + minute(at(2))
        results = chain_minutes(lines, [at(0), at(1), at(2), at(3)])
        assert [(m.snap_ts, m.no_line) for m in results] == [
            (at(0), False),
            (at(1), True),
            (at(2), False),
        ]
        assert results[1].partial is False
        assert results[1].whole is False

    def test_the_span_is_kept_per_session(self) -> None:
        # The first session's last line is its only one, so nothing is filled after it.
        lines = minute(at(0)) + minute(at(0, NEXT_OPEN)) + minute(at(2, NEXT_OPEN))
        captured = [at(0), at(1), at(0, NEXT_OPEN), at(1, NEXT_OPEN), at(2, NEXT_OPEN)]
        assert [m.snap_ts for m in chain_minutes(lines, captured) if m.no_line] == [
            at(1, NEXT_OPEN)
        ]

    def test_the_chain_keeps_its_history_through_a_minute_with_no_line(self) -> None:
        # At minute 2 the cycle holds QQQ and no SPY line. On the daemon SPY's gap segment
        # is still in the cycle, so its two earlier losses stay counted and minute 3 trips.
        lines = []
        for m in range(4):
            lines += minute(at(m), ticker="QQQ")
            if m != 2:
                lines += minute(at(m), failed=(MID,))
        captured = [at(m) for m in range(4)]
        (session,) = replay_rule(chain_minutes(lines, captured), 3, 30, captured)
        assert [(p.snap_ts, p.tickers) for p in session.pages] == [(at(3), ("SPY",))]


class TestBusiest:
    def test_a_minute_exactly_w_earlier_is_outside_the_window(self) -> None:
        assert busiest([OPEN, at(30)], 30) == 1

    def test_a_minute_w_less_one_earlier_is_inside(self) -> None:
        assert busiest([OPEN, at(29)], 30) == 2

    def test_the_busiest_window_is_found_wherever_it_falls(self) -> None:
        snaps = [at(m) for m in (41, 0, 40, 100, 42)]
        assert busiest(snaps, 30) == 3
        assert busiest(snaps, 120) == 5
        assert busiest([], 30) == 0

    def test_the_minutes_may_arrive_in_any_order(self) -> None:
        assert busiest([at(m) for m in (42, 41, 40, 0)], 30) == 3

    def test_the_session_row_counts_each_column(self) -> None:
        whole = [request(at(1), w, "read_timeout") for w in (NEAR, MID, TAIL)]
        lines = (
            minute(at(0), failed=(MID,))
            + whole
            + minute(at(3), failed=(TAIL,))
            + minute(at(0), ticker="QQQ")
        )
        captured = [at(m) for m in range(4)]
        rows = chain_sessions(chain_minutes(lines, captured), 30)
        assert [
            (
                r.ticker,
                r.minutes,
                r.windows,
                r.failed,
                r.partial,
                r.busiest,
                r.whole,
                r.no_line,
                r.classes,
                r.whole_classes,
            )
            for r in rows
        ] == [
            ("QQQ", 1, 3, 0, 0, 0, 0, 0, (), ()),
            ("SPY", 4, 9, 5, 2, 2, 1, 1, ("http_429",), ("read_timeout",)),
        ]
        assert {r.session for r in rows} == {date(2026, 12, 4)}

    def test_rows_are_sorted_by_ticker_within_a_session(self) -> None:
        rows = chain_sessions(chain_minutes(minute(OPEN) + minute(at(1), ticker="QQQ")), 30)
        assert [r.ticker for r in rows] == ["QQQ", "SPY"]

    def test_the_session_is_the_eastern_date(self) -> None:
        # 00:30 UTC on 12-05 is 19:30 ET on 12-04.
        late = datetime(2026, 12, 5, 0, 30, tzinfo=UTC)
        lines = minute(late, failed=(MID,))
        (row,) = chain_sessions(chain_minutes(lines), 30)
        assert row.session == date(2026, 12, 4)
        (session,) = replay_rule(chain_minutes(lines), 1, 30)
        assert session.session == date(2026, 12, 4)


def partial_at(offsets: list[int], *, start: datetime = OPEN, length: int = 60) -> list[dict]:
    """A session of ``length`` minutes in which SPY loses its middle window at ``offsets``."""
    lines: list[dict] = []
    for m in range(length):
        lines += minute(at(m, start), failed=(MID,) if m in offsets else ())
    return lines


class TestReplayRule:
    def test_it_trips_on_the_kth_partial_minute_inside_the_window(self) -> None:
        (session,) = replay_rule(chain_minutes(partial_at([0, 5, 10])), 3, 30)
        assert [(p.snap_ts, p.tickers) for p in session.pages] == [(at(10), ("SPY",))]
        assert session.first_snap == OPEN

    def test_it_replays_minutes_in_time_order_whatever_order_they_arrive(self) -> None:
        minutes = list(reversed(chain_minutes(partial_at([0, 5, 10]))))
        (session,) = replay_rule(minutes, 3, 30)
        assert [p.snap_ts for p in session.pages] == [at(10)]
        assert session.first_snap == OPEN

    def test_a_session_starts_at_its_first_captured_minute(self) -> None:
        minutes = chain_minutes(partial_at([0, 5, 10], start=at(5)))
        (session,) = replay_rule(minutes, 3, 30, [OPEN])
        assert session.first_snap == OPEN

    def test_it_does_not_trip_at_k_less_one(self) -> None:
        (session,) = replay_rule(chain_minutes(partial_at([0, 5])), 3, 30)
        assert session.pages == []

    def test_a_partial_minute_older_than_the_window_stops_counting(self) -> None:
        (session,) = replay_rule(chain_minutes(partial_at([0, 20, 30])), 3, 30)
        assert session.pages == []

    def test_an_episode_pages_once_and_re_arms_after_a_clean_window(self) -> None:
        # Losses every minute from 0 to 9 are one episode. The window then empties at minute
        # 39, so the losses from 40 start a second one.
        offsets = list(range(10)) + [40, 41, 42]
        (session,) = replay_rule(chain_minutes(partial_at(offsets)), 3, 30)
        assert [p.snap_ts for p in session.pages] == [at(2), at(42)]

    def test_each_session_is_replayed_apart(self) -> None:
        # Two losses at the end of one day and one at the start of the next fall inside a
        # window of a day, so 3 of 1,440 would trip across the roll. The detector forgets at
        # the ET date change, so neither session pages.
        lines = partial_at([0, 1], start=at(375), length=2)
        lines += partial_at([0], start=NEXT_OPEN, length=2)
        sessions = replay_rule(chain_minutes(lines), 3, 1440)
        assert [(s.session, s.pages) for s in sessions] == [
            (date(2026, 12, 4), []),
            (date(2026, 12, 5), []),
        ]

    def test_a_whole_minute_does_not_count_toward_the_rule(self) -> None:
        # Read as partial, the whole minute at 10 would be the third loss inside 30 minutes.
        lines = partial_at([0, 5], length=10)
        lines += minute(at(10), failed=(NEAR, MID, TAIL))
        (session,) = replay_rule(chain_minutes(lines), 3, 30)
        assert session.pages == []


def write(path: Path, lines: list[dict | str]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "".join((line if isinstance(line, str) else json.dumps(line)) + "\n" for line in lines)
    )
    return path


def with_cycles(lines: list[dict]) -> list[dict]:
    """The lines, then one cycle line for each minute they name, as the daemon writes them."""
    snaps = sorted({datetime.fromisoformat(line["snap_ts"]) for line in lines})
    return [*lines, *(cycle(s) for s in snaps)]


class TestReader:
    def test_it_keeps_chain_requests_and_sets_other_lines_aside(self, tmp_path: Path) -> None:
        chain = request(OPEN, NEAR)
        quotes = dict(chain, surface="quotes", ticker=None)
        future = dict(chain, v=2)
        path = write(
            tmp_path / "date=2026-12-04.jsonl",
            [chain, quotes, cycle(OPEN), future, '{"torn": ', "[]"],
        )
        stats = ReadStats()
        read = chain_requests([path], stats)
        assert read.lines == [chain]
        assert read.captured == {OPEN}
        assert (stats.unreadable, stats.unknown_version, stats.outside_cycles) == (2, 1, 0)
        assert stats.without_cycle_lines == []

    def test_a_close_fill_at_a_captured_minute_is_set_aside(self, tmp_path: Path) -> None:
        # The fill writes the slot it repairs in Eastern time, five minutes after the close.
        slot = OPEN + timedelta(hours=6, minutes=45)
        fill = request(slot.astimezone(EASTERN), MID, "http_429", started=300.0)
        path = write(tmp_path / "date=2026-12-04.jsonl", [*minute(slot), cycle(slot), fill])
        stats = ReadStats()
        read = chain_requests([path], stats)
        assert read.lines == minute(slot)
        assert stats.outside_cycles == 1
        assert counts(read.lines) == (3, 0)

    def test_an_onboarding_minute_with_no_cycle_line_is_set_aside(self, tmp_path: Path) -> None:
        evening = datetime(2026, 12, 5, 0, 38, tzinfo=UTC)
        onboarding = minute(evening, ticker="GLD")
        path = write(tmp_path / "date=2026-12-04.jsonl", [*with_cycles(minute(OPEN)), *onboarding])
        stats = ReadStats()
        read = chain_requests([path], stats)
        assert {line["ticker"] for line in read.lines} == {"SPY"}
        assert read.captured == {OPEN}
        assert stats.outside_cycles == 3

    def test_a_file_with_no_cycle_line_is_read_whole(self, tmp_path: Path) -> None:
        path = write(tmp_path / "date=2026-09-28.jsonl", minute(OPEN))
        stats = ReadStats()
        read = chain_requests([path], stats)
        assert read.lines == minute(OPEN)
        assert read.captured == {OPEN}
        assert stats.without_cycle_lines == ["date=2026-09-28.jsonl"]

    def test_a_directory_stands_for_its_timing_files(self, tmp_path: Path) -> None:
        days = [write(tmp_path / f"date=2026-12-{d:02d}.jsonl", []) for d in range(9, 2, -1)]
        write(tmp_path / "notes.txt", [])
        write(tmp_path / "old" / "date=2026-11-30.jsonl", [])
        assert timing_files([tmp_path]) == sorted(days)
        assert timing_files([days[0], tmp_path]) == sorted(days)

    def test_a_missing_path_is_an_error(self, tmp_path: Path) -> None:
        with pytest.raises(FileNotFoundError):
            timing_files([tmp_path / "absent"])


class TestCommand:
    def test_it_prints_each_chain_and_the_sessions_each_rule_pages(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        write(tmp_path / "date=2026-12-04.jsonl", with_cycles(partial_at([12, 13, 14])))
        assert main([str(tmp_path), "--window", "10", "--rule", "3/10", "--rule", "4/10"]) == 0
        out = capsys.readouterr().out
        assert (
            "2026-12-04  SPY          60      180       3        3        3      0        0  "
            "http_429" in out
        )
        assert "Rule 3 of 10 pages 1 of 1 sessions" in out
        assert "2026-12-04  1 page(s), first at 09:44 ET, 14 minutes in, naming SPY" in out
        assert "Rule 4 of 10 pages 0 of 1 sessions" in out
        assert "Set aside" not in out
        assert "Read whole" not in out

    def test_the_busiest_column_uses_the_window_given(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        write(tmp_path / "date=2026-12-04.jsonl", with_cycles(partial_at([0, 5, 10, 15])))
        main([str(tmp_path), "--window", "10"])
        out = capsys.readouterr().out
        assert "any 10 consecutive minutes" in out
        assert "      4        2      0" in out

    def test_it_counts_every_page_and_names_the_first(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        offsets = list(range(10)) + [40, 41, 42]
        write(tmp_path / "date=2026-12-04.jsonl", with_cycles(partial_at(offsets)))
        main([str(tmp_path), "--rule", "3/30"])
        assert "2026-12-04  2 page(s), first at 09:32 ET, 2 minutes in" in capsys.readouterr().out

    def test_minutes_in_count_from_each_sessions_own_start(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        write(tmp_path / "date=2026-12-04.jsonl", with_cycles(partial_at([10, 11, 12])))
        second = partial_at([10, 11, 12, 50, 51, 52], start=NEXT_OPEN)
        write(tmp_path / "date=2026-12-05.jsonl", with_cycles(second))
        main([str(tmp_path), "--rule", "3/30"])
        out = capsys.readouterr().out
        assert "Rule 3 of 30 pages 2 of 2 sessions" in out
        assert "2026-12-04  1 page(s), first at 09:42 ET, 12 minutes in, naming SPY" in out
        assert "2026-12-05  2 page(s), first at 09:42 ET, 12 minutes in, naming SPY" in out

    def test_a_page_names_every_chain_that_tripped(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        lines = []
        for m in range(3):
            lines += minute(at(m), failed=(MID,)) + minute(at(m), failed=(MID,), ticker="QQQ")
        write(tmp_path / "date=2026-12-04.jsonl", with_cycles(lines))
        main([str(tmp_path), "--rule", "3/30"])
        assert "naming QQQ, SPY" in capsys.readouterr().out

    def test_it_defaults_to_the_detector_rule(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        write(tmp_path / "date=2026-12-04.jsonl", with_cycles(partial_at([])))
        main([str(tmp_path)])
        out = capsys.readouterr().out
        assert "any 30 consecutive minutes" in out
        assert "Rule 6 of 30 pages 0 of 1 sessions" in out

    def test_whole_minutes_show_their_classes_apart(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        lines = minute(at(0), failed=(MID,)) + [
            request(at(1), w, "vendor_auth_error") for w in (NEAR, MID, TAIL)
        ]
        write(tmp_path / "date=2026-12-04.jsonl", with_cycles(lines))
        main([str(tmp_path)])
        assert "  http_429; whole: vendor_auth_error" in capsys.readouterr().out

    def test_it_names_what_it_set_aside(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        write(tmp_path / "date=2026-12-04.jsonl", [*with_cycles(minute(OPEN)), '{"torn'])
        main([str(tmp_path)])
        assert "Set aside: 1 unreadable lines, 0 lines" in capsys.readouterr().out

    def test_it_names_lines_of_an_unknown_version(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        write(
            tmp_path / "date=2026-12-04.jsonl",
            [*with_cycles(minute(OPEN)), dict(request(OPEN, NEAR), v=2)],
        )
        main([str(tmp_path)])
        assert (
            "Set aside: 0 unreadable lines, 1 lines of an unknown format version, "
            "0 chain lines at a minute no cycle line names" in capsys.readouterr().out
        )

    def test_it_names_a_file_read_whole(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        write(tmp_path / "date=2026-09-28.jsonl", minute(OPEN))
        main([str(tmp_path)])
        assert "Read whole, having no cycle line: date=2026-09-28.jsonl" in capsys.readouterr().out

    def test_a_missing_path_exits_with_a_usage_error(self, tmp_path: Path) -> None:
        with pytest.raises(SystemExit) as raised:
            main([str(tmp_path / "absent")])
        assert raised.value.code == 2

    def test_a_directory_with_no_timing_file_exits_with_a_usage_error(self, tmp_path: Path) -> None:
        write(tmp_path / "timing" / "date=2026-12-04.jsonl", minute(OPEN))
        with pytest.raises(SystemExit) as raised:
            main([str(tmp_path)])
        assert raised.value.code == 2

    @pytest.mark.parametrize("window", ["0", "1441"])
    def test_a_window_out_of_range_exits_with_a_usage_error(
        self, tmp_path: Path, window: str
    ) -> None:
        write(tmp_path / "date=2026-12-04.jsonl", with_cycles(minute(OPEN)))
        with pytest.raises(SystemExit) as raised:
            main([str(tmp_path), "--window", window])
        assert raised.value.code == 2

    @pytest.mark.parametrize("text", ["7/6", "0/30", "6/1441", "6", "6/x", "6/30/1"])
    def test_a_rule_no_chain_could_trip_or_that_does_not_parse_is_refused(self, text: str) -> None:
        with pytest.raises(argparse.ArgumentTypeError, match=r"K|W|rule"):
            parse_rule(text)

    def test_a_rule_parses_as_k_and_w(self) -> None:
        assert parse_rule("6/30") == (6, 30)
        assert parse_rule("1/1") == (1, 1)
        assert parse_rule("1/1440") == (1, 1440)
