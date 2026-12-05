"""The partial-minute replay reads timing lines and replays the partial-loss page offline.

Every fixture line is written by ``lake.timing.RequestRecord.line``, the writer the daemon
uses, so the reader is tested against the format it will meet rather than a copy of it. The
dates and minutes are literals. 14:30 UTC is 09:30 ET in December.
"""

from __future__ import annotations

import argparse
import json
from datetime import UTC, date, datetime, timedelta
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
# Three plan windows, the last an open tail.
NEAR = (date(2026, 12, 4), date(2026, 12, 8))
MID = (date(2026, 12, 9), date(2026, 12, 13))
TAIL = (date(2026, 12, 14), None)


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


class TestPartialMinute:
    def test_a_minute_that_lost_one_window_of_three_is_partial(self) -> None:
        result = only(minute(OPEN, failed=(MID,)))
        assert (result.succeeded, result.failed, result.classes) == (2, 1, ("http_429",))
        assert result.partial is True
        assert result.whole is False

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

    def test_the_first_class_is_the_earliest_window_in_plan_order(self) -> None:
        # The lines arrive tail first, the way concurrent requests can finish.
        lines = [
            request(OPEN, TAIL, "http_503", started=1.0),
            request(OPEN, MID, None, started=2.0),
            request(OPEN, NEAR, "http_429", started=3.0),
        ]
        assert only(lines).classes == ("http_429", "http_503")

    def test_a_retry_that_succeeded_saves_its_window(self) -> None:
        lines = [
            request(OPEN, NEAR, None, started=1.0),
            request(OPEN, MID, "read_timeout", started=1.0),
            request(OPEN, MID, None, started=4.0),
        ]
        result = only(lines)
        assert (result.succeeded, result.failed) == (2, 0)

    def test_the_last_attempt_is_the_latest_start_not_the_last_line(self) -> None:
        # The retry's line was appended before the first attempt's.
        lines = [
            request(OPEN, NEAR, None, started=1.0),
            request(OPEN, MID, "read_timeout", started=4.0),
            request(OPEN, MID, None, started=1.0),
        ]
        result = only(lines)
        assert (result.succeeded, result.failed) == (1, 1)

    def test_a_split_parent_is_set_aside_and_its_halves_decide(self) -> None:
        # The too-big parent records no class. If it counted as a success, two refused halves
        # beside it would read as a partial minute rather than a whole loss.
        lines = [
            request(OPEN, TAIL, None, status=502, started=1.0),
            request(OPEN, (date(2026, 12, 14), date(2027, 6, 1)), "http_429", started=2.0),
            request(OPEN, (date(2027, 6, 2), None), "http_429", started=3.0),
        ]
        result = only(lines)
        assert (result.succeeded, result.failed) == (0, 2)
        assert result.whole is True

    def test_a_split_inside_a_bounded_window_is_set_aside_too(self) -> None:
        lines = [
            request(OPEN, TAIL, None),
            request(OPEN, MID, None, status=502, started=1.0),
            request(OPEN, (date(2026, 12, 9), date(2026, 12, 11)), None, started=2.0),
            request(OPEN, (date(2026, 12, 12), date(2026, 12, 13)), "http_429", started=3.0),
        ]
        result = only(lines)
        assert (result.succeeded, result.failed) == (2, 1)

    def test_tickers_and_minutes_are_kept_apart(self) -> None:
        later = OPEN + timedelta(minutes=1)
        lines = minute(OPEN, failed=(MID,)) + minute(OPEN, ticker="QQQ") + minute(later)
        results = chain_minutes(lines)
        assert [(m.snap_ts, m.ticker, m.partial) for m in results] == [
            (OPEN, "QQQ", False),
            (OPEN, "SPY", True),
            (later, "SPY", False),
        ]


class TestBusiest:
    def test_a_minute_exactly_w_earlier_is_outside_the_window(self) -> None:
        assert busiest([OPEN, OPEN + timedelta(minutes=30)], 30) == 1

    def test_a_minute_w_less_one_earlier_is_inside(self) -> None:
        assert busiest([OPEN, OPEN + timedelta(minutes=29)], 30) == 2

    def test_the_busiest_window_is_found_wherever_it_falls(self) -> None:
        snaps = [OPEN + timedelta(minutes=m) for m in (0, 40, 41, 42, 100)]
        assert busiest(snaps, 30) == 3
        assert busiest(snaps, 120) == 5
        assert busiest([], 30) == 0

    def test_the_session_row_counts_partial_whole_and_classes(self) -> None:
        lines = (
            minute(OPEN, failed=(MID,))
            + minute(OPEN + timedelta(minutes=1), failed=(NEAR, MID, TAIL))
            + minute(OPEN + timedelta(minutes=2), failed=(TAIL,))
            + minute(OPEN, ticker="QQQ")
        )
        rows = chain_sessions(chain_minutes(lines), 30)
        assert [(r.ticker, r.partial, r.busiest, r.whole, r.classes) for r in rows] == [
            ("QQQ", 0, 0, 0, ()),
            ("SPY", 2, 2, 1, ("http_429",)),
        ]
        assert {r.session for r in rows} == {date(2026, 12, 4)}


def partial_at(offsets: list[int], *, start: datetime = OPEN, length: int = 60) -> list[dict]:
    """A session of ``length`` minutes in which SPY loses its middle window at ``offsets``."""
    lines: list[dict] = []
    for m in range(length):
        lines += minute(start + timedelta(minutes=m), failed=(MID,) if m in offsets else ())
    return lines


class TestReplayRule:
    def test_it_trips_on_the_kth_partial_minute_inside_the_window(self) -> None:
        (session,) = replay_rule(chain_minutes(partial_at([0, 5, 10])), 3, 30)
        assert [(p.snap_ts, p.tickers) for p in session.pages] == [
            (OPEN + timedelta(minutes=10), ("SPY",))
        ]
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
        assert [p.snap_ts for p in session.pages] == [
            OPEN + timedelta(minutes=2),
            OPEN + timedelta(minutes=42),
        ]

    def test_each_session_is_replayed_apart(self) -> None:
        # Two losses at the end of one day and one at the start of the next fall inside a
        # window of a day, so 3 of 1,440 would trip across the roll. The detector forgets at
        # the ET date change, so neither session pages.
        day_one = OPEN + timedelta(hours=6, minutes=15)
        lines = partial_at([0, 1], start=day_one, length=2)
        lines += partial_at([0], start=OPEN + timedelta(days=1), length=2)
        sessions = replay_rule(chain_minutes(lines), 3, 1440)
        assert [(s.session, s.pages) for s in sessions] == [
            (date(2026, 12, 4), []),
            (date(2026, 12, 5), []),
        ]

    def test_a_whole_minute_does_not_count_toward_the_rule(self) -> None:
        lines = partial_at([0, 5])
        lines += minute(OPEN + timedelta(minutes=60), failed=(NEAR, MID, TAIL))
        (session,) = replay_rule(chain_minutes(lines), 3, 30)
        assert session.pages == []


def write(path: Path, lines: list[dict | str]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "".join((line if isinstance(line, str) else json.dumps(line)) + "\n" for line in lines)
    )
    return path


class TestReader:
    def test_it_keeps_chain_requests_and_sets_other_lines_aside(self, tmp_path: Path) -> None:
        chain = request(OPEN, NEAR)
        quotes = dict(chain, surface="quotes", ticker=None)
        cycle = CycleRecord(OPEN, OPEN, None, OPEN, OPEN, OPEN, OPEN, None, None).line()
        future = dict(chain, v=2)
        path = write(
            tmp_path / "date=2026-12-04.jsonl",
            [chain, quotes, cycle, future, '{"torn": ', "[]"],
        )
        stats = ReadStats()
        assert list(chain_requests([path], stats)) == [chain]
        assert (stats.unreadable, stats.unknown_version) == (2, 1)

    def test_a_directory_stands_for_its_timing_files(self, tmp_path: Path) -> None:
        first = write(tmp_path / "date=2026-12-03.jsonl", [])
        second = write(tmp_path / "date=2026-12-04.jsonl", [])
        write(tmp_path / "notes.txt", [])
        assert timing_files([tmp_path]) == [first, second]
        assert timing_files([second, tmp_path]) == [first, second]

    def test_a_missing_path_is_an_error(self, tmp_path: Path) -> None:
        with pytest.raises(FileNotFoundError):
            timing_files([tmp_path / "absent"])


class TestCommand:
    def test_it_prints_each_chain_and_the_sessions_each_rule_pages(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        write(tmp_path / "date=2026-12-04.jsonl", partial_at([12, 13, 14]))
        assert main([str(tmp_path), "--window", "10", "--rule", "3/10", "--rule", "4/10"]) == 0
        out = capsys.readouterr().out
        assert "2026-12-04  SPY           3        3      0  http_429" in out
        assert "Rule 3 of 10 pages 1 of 1 sessions" in out
        assert "2026-12-04  1 page(s), first at 09:44 ET, 14 minutes in, naming SPY" in out
        assert "Rule 4 of 10 pages 0 of 1 sessions" in out
        assert "Set aside" not in out

    def test_it_defaults_to_the_detector_rule(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        write(tmp_path / "date=2026-12-04.jsonl", partial_at([]))
        main([str(tmp_path)])
        out = capsys.readouterr().out
        assert "busiest 30 minutes" in out
        assert "Rule 6 of 30 pages 0 of 1 sessions" in out

    def test_it_names_what_it_set_aside(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        write(tmp_path / "date=2026-12-04.jsonl", [*minute(OPEN), '{"torn'])
        main([str(tmp_path)])
        assert "Set aside: 1 unreadable lines, 0 lines" in capsys.readouterr().out

    def test_a_missing_path_exits_with_a_usage_error(self, tmp_path: Path) -> None:
        with pytest.raises(SystemExit) as raised:
            main([str(tmp_path / "absent")])
        assert raised.value.code == 2

    @pytest.mark.parametrize("text", ["7/6", "0/30", "6", "6/x", "6/30/1"])
    def test_a_rule_no_chain_could_trip_or_that_does_not_parse_is_refused(self, text: str) -> None:
        with pytest.raises(argparse.ArgumentTypeError, match=r"K|rule"):
            parse_rule(text)

    def test_a_rule_parses_as_k_and_w(self) -> None:
        assert parse_rule("6/30") == (6, 30)
        assert parse_rule("1/1") == (1, 1)
