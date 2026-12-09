"""Close tags, the session-relative dispatcher, and the close+5 guard."""

from __future__ import annotations

import errno
import os
from datetime import date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pytest

from lake import capture, close_guard, daemon, gap, journal
from lake.capture import CycleResult
from lake.capture_spans import CaptureSpans, spans_path
from lake.cassette import load_cassette
from lake.manifest import append_manifest, manifest_path, sha256_file
from lake.paths import LakePaths
from lake.security_master import SecurityMaster, master_path
from lake.session import (
    OPTION_CLOSE,
    SPOT_CLOSE,
    SessionClock,
    SessionDispatch,
)
from lake.tickers import Roster
from tests.conftest import CASSETTES
from tests.support.calendar import et, weekday_sessions
from tests.support.clock import ManualClock
from tests.support.pinger import FakePinger
from tests.support.transport import FakeTransport
from tests.support.vendor import CassetteVendor

_STAMP_FORMAT = "%Y%m%dT%H%M%S%f"

WEEK = date(2026, 8, 31)
DAY = date(2026, 9, 2)

# A span opened at the session open covers both of the day's closes (16:00 and 16:15).
_OPEN = et(2026, 9, 2, 9, 30)


def _scope(*entries):
    """Build a master and a capture-spans set for the given entries, and return readers.

    Each entry is ``(ticker, options)``, optionally with a ``start`` and an ``end``. The
    start defaults to the session open, so the span covers both closes. An ``end`` closes
    the span, standing for a ticker retired mid-session. The guard reads which instruments
    were in scope from the spans and turns each id back into a ticker through the master.
    """
    master = SecurityMaster()
    spans = CaptureSpans()
    for entry in entries:
        ticker, options = entry[0], entry[1]
        start = entry[2] if len(entry) > 2 else _OPEN
        end = entry[3] if len(entry) > 3 else None
        iid = master.register(
            kind="equity", capture_start=start, valid_from=start.date(), ticker=ticker
        )
        spans.open_span(iid, start, options)
        if end is not None:
            spans.close_span(iid, end)
    return (lambda: spans), (lambda: master)


def _captured(*expirations: str) -> capture.FillResult:
    """A fill that landed, carrying the expirations it captured and no absent window."""
    return capture.FillResult(expirations)


def _guard(root, clock, entries, *, fill=None, pid=9):
    """A ``CloseGuard`` over an in-memory master and spans built from ``entries``."""
    spans_reader, master_reader = _scope(*entries)
    return close_guard.CloseGuard(
        lake_root=root,
        spans=spans_reader,
        session_clock=clock,
        master=master_reader,
        fill=fill,
        pid=pid,
    )


def _clock(at: datetime) -> SessionClock:
    return SessionClock(clock=ManualClock(start=at), calendar=weekday_sessions(WEEK))


def _row(
    root: Path, surface: str, ticker: str, slot: datetime, *, tag: str | None, kind: str
) -> None:
    """One recorded row under a close tag, standing for a cycle that ran."""
    batch = journal._batch(
        surface,
        [
            {
                "snap_ts": slot.isoformat(),
                "ticker": ticker,
                "row_kind": kind,
                "close_tag": tag,
                "schema_version": 1,
            }
        ],
    )
    stamp = slot.strftime("%Y%m%dT%H%M%S%f")
    with journal.SegmentWriter.open(root, surface, ticker, slot.date(), stamp, 1) as writer:
        writer.write_cycle(batch)


def _rows(root: Path, surface: str, ticker: str, day: date) -> list[dict]:
    directory = LakePaths(root).segment_dir(surface, ticker, day)
    if not directory.is_dir():
        return []
    return [
        row
        for path in sorted(directory.glob("*.arrows"))
        for row in journal.read_segment(path).to_pylist()
    ]


# -- the tags themselves -------------------------------------------------------------


@pytest.mark.parametrize(
    ("hour", "minute", "expected"),
    [
        (9, 30, None),
        (12, 0, None),
        (15, 59, None),
        (16, 0, SPOT_CLOSE),
        (16, 14, None),
        (16, 15, OPTION_CLOSE),
        (16, 16, None),
    ],
)
def test_exactly_two_slots_a_day_carry_a_tag(hour, minute, expected):
    assert _clock(et(2026, 9, 2, 10, 0)).close_tag_at(et(2026, 9, 2, hour, minute)) == expected


def test_a_non_session_day_tags_nothing():
    # Saturday. The guard must not tag a minute the calendar never opened.
    assert _clock(et(2026, 9, 2, 10, 0)).close_tag_at(et(2026, 9, 5, 16, 0)) is None


def test_the_tags_follow_an_early_close_rather_than_the_wall_clock():
    from tests.support.calendar import FakeCalendar, SessionTimes

    early = FakeCalendar(
        {
            DAY: SessionTimes(
                open=et(2026, 9, 2, 9, 30),
                close=et(2026, 9, 2, 13, 0),
                early_close=True,
            )
        }
    )
    clock = SessionClock(clock=ManualClock(start=et(2026, 9, 2, 10, 0)), calendar=early)
    assert clock.close_tag_at(et(2026, 9, 2, 13, 0)) == SPOT_CLOSE
    assert clock.close_tag_at(et(2026, 9, 2, 13, 15)) == OPTION_CLOSE
    assert clock.close_tag_at(et(2026, 9, 2, 16, 0)) is None


def test_the_daemon_answers_the_close_tag_hook_from_the_calendar(tmp_path):
    from tests.support.config import write_config

    lake_root = tmp_path / "lake"
    lake_root.mkdir()
    config = write_config(tmp_path, lake_root)
    tickers = tmp_path / "tickers.yaml"
    tickers.write_text("XYZ: {options: false}\n")

    tags: list[str | None] = []
    clock = ManualClock(start=et(2026, 9, 2, 15, 58))
    ticks = [0]

    def three() -> bool:
        ticks[0] += 1
        return ticks[0] <= 3

    # A bare daemon answers None for every slot. This checks that the production entry
    # binds the calendar's answer instead.
    daemon.run_loop_from_config(
        config_path=str(config),
        tickers_path=str(tickers),
        clock=clock,
        calendar=weekday_sessions(WEEK),
        assertion_runner=lambda args: None,
        # A real cycle runner always returns a CycleResult, and the loop now hands it
        # to observers, so a fake that returned None would be lying about the contract.
        cycle_runner=lambda *, slot, close_tag, session_phase: (
            tags.append(close_tag) or CycleResult(et(2026, 9, 2, 16, 0), ())
        ),
        transport=FakeTransport(),
        pinger=FakePinger(),
        compaction_runner=lambda args: None,
        pull_runner=None,
        live_upload=None,
        should_continue=three,
    )
    # 15:59, 16:00, 16:01. A bare daemon answers None for every slot, so this checks that
    # the production entry binds the calendar's answer instead.
    assert tags == [None, SPOT_CLOSE, None]


# -- the dispatcher ------------------------------------------------------------------


def test_the_dispatcher_fires_once_at_its_moment_and_not_before():
    fired: list[date] = []
    dispatch = SessionDispatch(
        session_clock=_clock(et(2026, 9, 2, 10, 0)),
        moment=lambda bounds: bounds.option_close_deadline,
        job=fired.append,
    )
    assert dispatch.check(et(2026, 9, 2, 16, 19)) is False
    assert dispatch.check(et(2026, 9, 2, 16, 20)) is True
    assert dispatch.check(et(2026, 9, 2, 16, 21)) is False
    assert dispatch.check(et(2026, 9, 2, 23, 59)) is False
    assert fired == [DAY]


def test_the_dispatcher_serves_each_session_day_once():
    fired: list[date] = []
    dispatch = SessionDispatch(
        session_clock=_clock(et(2026, 9, 2, 10, 0)),
        moment=lambda bounds: bounds.option_close_deadline,
        job=fired.append,
    )
    for day in (2, 3, 4):
        dispatch.check(et(2026, 9, day, 16, 30))
    dispatch.check(et(2026, 9, 5, 16, 30))  # Saturday
    assert fired == [date(2026, 9, 2), date(2026, 9, 3), date(2026, 9, 4)]


def test_a_daemon_starting_after_the_moment_still_serves_that_day():
    # This is why the job hangs off a moment rather than an equality. A restart at 16:45
    # owes the day its guard, and the guard's own window rules decide what it can do.
    fired: list[date] = []
    SessionDispatch(
        session_clock=_clock(et(2026, 9, 2, 16, 45)),
        moment=lambda bounds: bounds.option_close_deadline,
        job=fired.append,
    ).check(et(2026, 9, 2, 16, 45))
    assert fired == [DAY]


# -- the unrecoverable half ----------------------------------------------------------


def test_an_unobserved_equity_close_is_marked_and_never_fetched(tmp_path):
    fetches: list[str] = []
    guard = _guard(
        tmp_path,
        _clock(et(2026, 9, 2, 16, 18)),
        [("XYZ", False)],
        fill=lambda ticker, slot: fetches.append(ticker) or _captured("2026-09-04"),
    )
    outcome = guard.run(DAY)

    assert outcome.unobserved == ("XYZ",)
    assert fetches == [], "the 16:00 moment cannot be re-observed, so nothing may fetch it"
    rows = _rows(tmp_path, "quotes", "XYZ", DAY)
    assert len(rows) == 1
    assert rows[0]["snap_ts"].startswith("2026-09-02T16:00")
    assert rows[0]["close_tag"] == SPOT_CLOSE
    assert rows[0]["error_class"] == close_guard.SPOT_CLOSE_UNOBSERVED
    assert rows[0]["row_kind"] == journal.ROW_KIND_GAP


def test_an_equity_close_that_landed_is_left_alone(tmp_path):
    _row(tmp_path, "quotes", "XYZ", et(2026, 9, 2, 16, 0), tag=SPOT_CLOSE, kind="data")
    outcome = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 18)), [("XYZ", False)]).run(DAY)
    assert outcome.unobserved == ()
    assert len(_rows(tmp_path, "quotes", "XYZ", DAY)) == 1


def test_an_equity_close_that_ran_and_failed_is_already_recorded(tmp_path):
    # A tagged gap row records the attempt. Adding a second marker for the same minute
    # would be two rows for one missed minute.
    _row(tmp_path, "quotes", "XYZ", et(2026, 9, 2, 16, 0), tag=SPOT_CLOSE, kind="gap")
    outcome = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 18)), [("XYZ", False)]).run(DAY)
    assert outcome.unobserved == ()
    assert len(_rows(tmp_path, "quotes", "XYZ", DAY)) == 1


class _FullDisk:
    """A file handle whose every write is refused, as on a disk with no room left."""

    def __init__(self, inner) -> None:
        self._inner = inner

    def write(self, data) -> int:
        raise OSError(errno.ENOSPC, "No space left on device")

    @property
    def closed(self) -> bool:
        return self._inner.closed


def test_a_spot_close_cycle_whose_write_failed_leaves_its_own_tagged_row(tmp_path, monkeypatch):
    """The cycle's gap row records the failed 16:00 write, so the guard adds nothing.

    The row carries the close tag, so ``NoSpotClose`` reads a cycle that ran and failed,
    as after a fetch failure, rather than one that never tried (marketlake #769).
    """
    refused: list[str] = []
    real_open = journal.SegmentWriter.open
    real_file = pa.PythonFile

    def open_(root, surface, ticker, *args, **kwargs):
        refused.append(f"{surface}/{ticker}")
        return real_open(root, surface, ticker, *args, **kwargs)

    def python_file(handle, mode=None):
        # Only the first quotes segment for SPY, the data write. Its gap row lands.
        first = refused[-1] == "quotes/SPY" and refused.count("quotes/SPY") == 1
        return real_file(_FullDisk(handle) if first else handle, mode=mode)

    with monkeypatch.context() as patched:
        patched.setattr(journal.SegmentWriter, "open", open_)
        patched.setattr(pa, "PythonFile", python_file)
        result = capture.run_cycle(
            ManualClock(start=et(2026, 9, 2, 16, 0, 1)),
            CassetteVendor(load_cassette(CASSETTES / "spy_minimal.json")),
            Roster.from_mapping({"SPY": {"options": False}, "QQQ": {"options": False}}),
            tmp_path,
            pid=4242,
            slot=et(2026, 9, 2, 16, 0),
            close_tag=SPOT_CLOSE,
        )
    assert result.errors == (capture.SegmentError("quotes", "SPY", "o_s_error"),)

    outcome = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 18)), [("SPY", False)]).run(DAY)

    assert outcome.unobserved == ()
    [row] = _rows(tmp_path, "quotes", "SPY", DAY)
    assert row["close_tag"] == SPOT_CLOSE
    assert row["error_class"] == capture.SEGMENT_WRITE_FAILED


def _untagged(root: Path, ticker: str, slot: datetime) -> None:
    """One untagged gap row, the shape both gap-marking passes write for a missed minute."""
    batch = journal.gap_rows(
        journal.QUOTES_SURFACE, ticker=ticker, slots=[slot], error_class=gap.DAEMON_DEAD
    )
    stamp = slot.strftime(_STAMP_FORMAT)
    with journal.SegmentWriter.open(
        root, journal.QUOTES_SURFACE, ticker, slot.date(), stamp, 1
    ) as writer:
        writer.write_cycle(batch)


@pytest.mark.parametrize(
    ("minute", "markers"),
    [
        # Gap marking recorded the close minute, so a marker would be its second row.
        (et(2026, 9, 2, 16, 0), 0),
        # A row one minute early records a different minute, and the close is still owed.
        (et(2026, 9, 2, 15, 59), 1),
    ],
)
def test_an_equity_close_gap_marking_recorded_gets_no_second_row(tmp_path, minute, markers):
    """A restart or a stall across the equity close leaves 16:00 marked, untagged.

    Gap marking writes its rows with no close tag, so the tagged read above finds nothing
    at 16:00 and cannot tell this minute from one no row records. A marker beside the
    untagged row would double-count the minute in every per-slot completeness read. Nothing
    observed the close either way, so the report still names the ticker.
    """
    _untagged(tmp_path, "XYZ", minute)
    outcome = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 20)), [("XYZ", False)]).run(DAY)

    assert outcome.unobserved == ("XYZ",), "the report lost a close nobody observed"
    assert outcome.problems == ()
    rows = _rows(tmp_path, journal.QUOTES_SURFACE, "XYZ", DAY)
    marked = [row for row in rows if row["error_class"] == close_guard.SPOT_CLOSE_UNOBSERVED]
    assert len(marked) == markers
    assert len(rows) == 1 + markers


def test_the_spot_close_marker_leaves_a_skipped_pass_from_the_close_its_name(tmp_path):
    """The marker's segment is named for close+5, never for the 16:00 its row records.

    Both writers write under the daemon's pid, and gap marking names a segment for the
    first minute it marks. A marker named for 16:00 took the name a skipped-slot pass
    starting at 16:00 picks, so that pass failed ``O_EXCL`` and 16:01 to 16:15 were left
    with no row (marketlake #608). The daemon now runs the guard after such a pass, and
    this keeps the two names apart whatever the order.
    """
    spans, master = _scope(("XYZ", False))
    clock = _clock(et(2026, 9, 2, 16, 20))
    guard = close_guard.CloseGuard(
        lake_root=tmp_path, spans=spans, session_clock=clock, master=master, pid=9
    )
    marker = gap.GapMarker(
        lake_root=tmp_path,
        roster=lambda: Roster.from_mapping({"XYZ": {"options": False}}),
        session_clock=clock,
        master=master,
        spans=spans,
        pid=9,
    )

    assert guard.run(DAY).unobserved == ("XYZ",)
    skipped = [et(2026, 9, 2, 16, 0) + timedelta(minutes=minute) for minute in range(16)]
    marked = marker.on_skipped(skipped)

    assert marked.problems == ()
    assert marked.rows == len(skipped)


@pytest.mark.parametrize("taken", [1, 7])
def test_a_taken_name_moves_the_guards_marker_on_rather_than_losing_it(tmp_path, taken):
    """A segment already holding close+5's name does not cost the guard its marker.

    In production a capture cycle stamps the UTC clock, so one that starts at the
    microsecond 12:20:00.000000 Eastern spells the marker's name under the same pid. The
    marker moves on a microsecond at a time, up to its last try, the segment already there
    keeps its row, and the run says the name was taken so the step leaves a record.
    """
    batch = journal.gap_rows(
        journal.QUOTES_SURFACE, ticker="XYZ", slots=[et(2026, 9, 2, 15, 0)], error_class="x"
    )
    for step in range(taken):
        stamp = et(2026, 9, 2, 16, 20, 0, step).strftime(_STAMP_FORMAT)
        with journal.SegmentWriter.open(
            tmp_path, journal.QUOTES_SURFACE, "XYZ", DAY, stamp, 9
        ) as writer:
            writer.write_cycle(batch)

    outcome = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 20)), [("XYZ", False)]).run(DAY)

    assert outcome.problems == (
        f"quotes/XYZ spot_close: marker name taken {taken} time(s), stepped past",
    )
    rows = _rows(tmp_path, "quotes", "XYZ", DAY)
    assert sorted(row["error_class"] for row in rows) == sorted(
        [close_guard.SPOT_CLOSE_UNOBSERVED] + ["x"] * taken
    )
    stamp = et(2026, 9, 2, 16, 20, 0, taken).strftime(_STAMP_FORMAT)
    directory = LakePaths(tmp_path).segment_dir(journal.QUOTES_SURFACE, "XYZ", DAY)
    assert (directory / f"seg-{stamp}-9.arrows").exists()


def test_a_marker_whose_every_name_is_taken_says_so_rather_than_vanishing(tmp_path):
    """Eight taken names leave the marker unwritten, and the run names the failure.

    The guard stops stepping after eight tries rather than walking on without bound. The
    close then has no marker, which the report has to say, because a missing row is the
    loss nobody counts.
    """
    batch = journal.gap_rows(
        journal.QUOTES_SURFACE, ticker="XYZ", slots=[et(2026, 9, 2, 15, 0)], error_class="x"
    )
    for step in range(8):
        stamp = et(2026, 9, 2, 16, 20, 0, step).strftime(_STAMP_FORMAT)
        with journal.SegmentWriter.open(
            tmp_path, journal.QUOTES_SURFACE, "XYZ", DAY, stamp, 9
        ) as writer:
            writer.write_cycle(batch)

    outcome = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 20)), [("XYZ", False)]).run(DAY)

    assert outcome.problems == ("quotes/XYZ spot_close: FileExistsError",)
    rows = _rows(tmp_path, "quotes", "XYZ", DAY)
    assert [row["error_class"] for row in rows] == ["x"] * 8
    directory = LakePaths(tmp_path).segment_dir(journal.QUOTES_SURFACE, "XYZ", DAY)
    assert len(list(directory.glob("*.arrows"))) == 8


def _unreadable_minute(root: Path, ticker: str) -> Path:
    """A segment the tagged read answers cleanly and the minute read cannot.

    Its one row is untagged, so the tagged read counts nothing and finds nothing wrong.
    Its ``snap_ts`` is not a time, so the read that asks which minutes are recorded
    cannot say whether this row is the close. Written by hand, because no writer produces
    a value like this.
    """
    import pyarrow as pa

    directory = LakePaths(root).segment_dir(journal.QUOTES_SURFACE, ticker, DAY)
    directory.mkdir(parents=True, exist_ok=True)
    schema = pa.schema(
        [("snap_ts", pa.string()), ("close_tag", pa.string()), ("row_kind", pa.string())]
    )
    path = directory / "20260902T160000000000-1.arrows"
    with pa.ipc.new_stream(path, schema) as writer:
        writer.write_batch(
            pa.record_batch(
                [
                    pa.array(["2026-09-02T16:00 or so"]),
                    pa.array([None], type=pa.string()),
                    pa.array([journal.ROW_KIND_GAP]),
                ],
                schema=schema,
            )
        )
    return path


def test_a_minute_the_presence_read_cannot_see_withholds_the_marker(tmp_path):
    """The file that will not say which minute it holds could be holding the close.

    The same refusal the tagged read makes, reached through the second read. The blast
    radius still stops at the one ticker, so OK gets the marker it is owed.
    """
    path = _unreadable_minute(tmp_path, "BAD")

    guard = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 20)), [("BAD", False), ("OK", False)])
    outcome = guard.run(DAY)

    assert outcome.problems == ("quotes/BAD: 1 unreadable (1 unparseable)",), outcome.problems
    assert outcome.unobserved == ("OK",), "the guard claimed a close it could not see"
    assert _segments(tmp_path, "BAD") == [path], "a marker landed beside an unreadable file"


# -- the recoverable half ------------------------------------------------------------


def test_a_missing_option_close_is_filled_at_the_close_slot(tmp_path):
    asked: list[tuple[str, datetime]] = []

    def fill(ticker: str, slot: datetime):
        asked.append((ticker, slot))
        return _captured("2026-09-04")

    outcome = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 18)), [("SPY", True)], fill=fill).run(DAY)

    assert outcome.filled == ("SPY",)
    # The fill observes the close from after it, and must be handed the close slot so
    # the rows it writes carry the close rather than the fetch minute.
    assert asked == [("SPY", et(2026, 9, 2, 16, 15))]


def test_an_option_close_that_ran_and_failed_is_still_filled(tmp_path):
    # The trigger is missing marks, not a missing cycle. A chain that failed at 16:15
    # left a tagged gap row holding nothing a reader can price against, and close+5 is
    # exactly what rescues it.
    _row(tmp_path, "chains", "SPY", et(2026, 9, 2, 16, 15), tag=OPTION_CLOSE, kind="gap")
    filled: list[str] = []
    outcome = _guard(
        tmp_path,
        _clock(et(2026, 9, 2, 16, 18)),
        [("SPY", True)],
        fill=lambda ticker, slot: filled.append(ticker) or _captured("2026-09-04"),
    ).run(DAY)
    assert outcome.filled == ("SPY",)
    assert filled == ["SPY"]


def test_an_option_close_that_landed_is_not_refetched(tmp_path):
    _row(tmp_path, "chains", "SPY", et(2026, 9, 2, 16, 15), tag=OPTION_CLOSE, kind="data")
    filled: list[str] = []
    outcome = _guard(
        tmp_path,
        _clock(et(2026, 9, 2, 16, 18)),
        [("SPY", True)],
        fill=lambda ticker, slot: filled.append(ticker) or _captured("2026-09-04"),
    ).run(DAY)
    assert outcome.filled == ()
    assert filled == []


def test_the_fill_is_refused_outright_past_close_plus_five(tmp_path):
    filled: list[str] = []
    outcome = _guard(
        tmp_path,
        _clock(et(2026, 9, 2, 16, 21)),
        [("SPY", True)],
        fill=lambda ticker, slot: filled.append(ticker) or _captured("2026-09-04"),
    ).run(DAY)
    # Past close+5 the marks are no longer the close's. The limit defines what an option
    # close means, so it is pinned in code and not in config.
    assert filled == []
    assert outcome.refused == ("SPY: past close+5",)


def test_a_fill_with_no_same_day_baseline_is_flagged_for_the_battery(tmp_path):
    outcome = _guard(
        tmp_path,
        _clock(et(2026, 9, 2, 16, 18)),
        [("SPY", True)],
        fill=lambda ticker, slot: _captured("2026-09-04"),
    ).run(DAY)
    assert outcome.baseline_less == ("SPY",)
    assert outcome.reportable


def test_a_vendor_failure_during_the_fill_never_stops_the_guard(tmp_path):
    def boom(ticker: str, slot: datetime):
        raise RuntimeError("vendor down")

    outcome = _guard(
        tmp_path,
        _clock(et(2026, 9, 2, 16, 18)),
        [("SPY", True), ("XYZ", False)],
        fill=boom,
    ).run(DAY)
    # The equity-only ticker's marker still lands.
    assert outcome.unobserved == ("SPY", "XYZ")
    assert outcome.problems == ("chains/SPY option_close: RuntimeError",)


# -- what the day reports ------------------------------------------------------------


def test_a_day_where_both_closes_landed_reports_nothing(tmp_path, capsys):
    _row(tmp_path, "quotes", "XYZ", et(2026, 9, 2, 16, 0), tag=SPOT_CLOSE, kind="data")
    outcome = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 18)), [("XYZ", False)]).run(DAY)
    assert not outcome.reportable
    daemon._report_guard(outcome)
    assert capsys.readouterr().err == ""


def test_an_unobserved_close_says_so_on_stderr(tmp_path, capsys):
    # A roster, so ``unobserved`` is what puts this line on stderr. Without one the
    # empty-roster rule reports the day and this case stops covering its own name.
    outcome = close_guard.GuardOutcome(
        DAY, unobserved=("XYZ",), spot_owed=("XYZ",), option_owed=("XYZ",)
    )
    daemon._report_guard(outcome)
    assert "unobserved=XYZ" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("field", "label"),
    [("baseline_less", "baseline-less"), ("shortfalls", "shortfall"), ("refused", "refused")],
)
def test_the_other_three_findings_reach_stderr_too(field, label, capsys):
    """Five fields are reportable and two of them have cases of their own above.

    These are the other three. Each is one line in the report's loop, and deleting any
    one of them leaves every other case here green while a whole class of finding stops
    being printed. A refusal is the one that costs most: it is how a fill that captured
    nothing is recorded at all.
    """
    # A roster, so the clause under test is the only thing that can make this reportable.
    # Without one, an empty roster reports the day on its own and every clause below could
    # be deleted with this case still green.
    outcome = close_guard.GuardOutcome(
        DAY, spot_owed=("XYZ",), option_owed=("XYZ",), **{field: ("XYZ: reason",)}
    )
    assert outcome.reportable, f"{field} alone did not count as worth reporting"

    daemon._report_guard(outcome)

    assert f"{label}=XYZ: reason" in capsys.readouterr().err


def test_a_field_with_nothing_in_it_is_left_out(capsys):
    """The empty ones are dropped, so the line says what happened rather than the schema.

    Without the filter every reportable day prints all five names with nothing after
    four of them, and the one finding that matters is buried in a row of empty keys.
    """
    daemon._report_guard(
        close_guard.GuardOutcome(DAY, unobserved=("XYZ",), spot_owed=("XYZ",), option_owed=("XYZ",))
    )

    reported = capsys.readouterr().err
    assert "unobserved=XYZ" in reported
    assert "refused=" not in reported, "an empty field was printed anyway"
    assert "problems=" not in reported


def test_the_line_says_how_many_were_owed(capsys):
    """The denominator rides every reported line, not only the line it rescues.

    A reader seeing ``unobserved=XYZ`` wants to know whether that was one ticker out of
    two or the only one there was. The file carries the tickers, because one log line
    cannot carry a roster, and this carries the two lengths.
    """
    outcome = close_guard.GuardOutcome(
        DAY, unobserved=("XYZ",), spot_owed=("XYZ", "ABC"), option_owed=("XYZ",)
    )

    daemon._report_guard(outcome)

    # Leading, not merely present. The whole reason it is there is the run whose other
    # five fields are empty, and a part at the tail of that line is a part after nothing.
    assert capsys.readouterr().err.startswith(f"close+5 {DAY.isoformat()}: owed=2/1")


def test_a_run_that_owed_nobody_and_read_both_files_still_says_something(capsys):
    """The bare-colon case, which needs an outcome with nothing else to print.

    A run that owed nobody and read both files fills none of the six lists, so without the
    ``owed=`` part its line is ``close+5 2026-09-02:`` and nothing else. That line is not
    hypothetical: the suite captured it from the daemon's production entry while this was
    being built. A reportable run that says nothing is worse than the silence it replaced.

    The fixture carries no ``sources_missing`` on purpose. With one, the line has text
    after the colon whatever ``owed=`` does, and the assertion below cannot fail.
    """
    outcome = close_guard.GuardOutcome(DAY)
    assert outcome.reportable

    daemon._report_guard(outcome)

    reported = capsys.readouterr().err.strip()
    assert reported != f"close+5 {DAY.isoformat()}:", "the line stopped at the colon"
    assert reported == f"close+5 {DAY.isoformat()}: owed=0/0"


def test_the_source_that_did_not_answer_is_named_on_the_line(capsys):
    """``sources-missing`` rides the existing loop, so it renders like the five beside it."""
    daemon._report_guard(close_guard.GuardOutcome(DAY, sources_missing=("spans", "master")))

    assert "sources-missing=spans,master" in capsys.readouterr().err


def test_a_config_that_will_not_load_still_reaches_stderr(tmp_path, capsys):
    """The reporter's fallback, which no run through the production entry reaches.

    ``_guard_reporter`` resolves the lake root so the findings can be filed. A config it
    cannot load costs the file, and the print is the half that must survive it. Nothing
    executes this branch otherwise, which is how ``pmset_assertions_probe`` and
    ``control_plane._spawn`` both shipped with a ``return`` in front of them.
    """
    reporter = daemon._guard_reporter(
        tmp_path / "no-such-config.yaml", ManualClock(start=et(2026, 9, 2, 16, 20))
    )

    reporter(close_guard.GuardOutcome(DAY, unobserved=("XYZ",)))

    assert "unobserved=XYZ" in capsys.readouterr().err


def test_a_run_that_only_had_problems_still_says_so_on_stderr(capsys):
    """Problems are the whole operator-visible output of a run that wrote nothing.

    A prologue failure and a per-ticker failure both resolve into ``problems`` and into
    nothing else. stderr is where they land, so a day whose guard could not read the
    ledger would otherwise pass in silence while the day reads short. Both halves are
    asserted, because either one alone leaves the other free to drop the field: the
    outcome has to count as reportable, and the report has to carry the field.
    """
    # The roster keeps ``problems`` the only clause on trial here. A prologue failure
    # before the sources are read owes nobody, and that day reports for two reasons at
    # once, which is a case that cannot tell which of them is doing the work.
    outcome = close_guard.GuardOutcome(
        DAY,
        problems=("prologue: KeyError: 'partition'",),
        spot_owed=("XYZ",),
        option_owed=("XYZ",),
    )

    assert outcome.reportable, "a run that failed outright judged itself not worth reporting"
    daemon._report_guard(outcome)
    assert "problems=prologue: KeyError" in capsys.readouterr().err


# -- the fill's own slot -------------------------------------------------------------


def test_a_journalled_snapshot_can_carry_a_slot_apart_from_its_fetch_minute(tmp_path):
    from lake import capture

    slot = et(2026, 9, 2, 16, 15)
    capture.journal_snapshot(
        tmp_path,
        "quotes",
        "XYZ",
        body={"XYZ": {"quote": {}}},
        cycle_start=et(2026, 9, 2, 16, 18),
        fetch_ts=et(2026, 9, 2, 16, 18),
        fetch_end_ts=et(2026, 9, 2, 16, 18) + timedelta(seconds=1),
        slot=slot,
        close_tag=OPTION_CLOSE,
        pid=3,
    )
    rows = _rows(tmp_path, "quotes", "XYZ", DAY)
    assert rows and rows[0]["snap_ts"].startswith("2026-09-02T16:15")
    assert rows[0]["close_tag"] == OPTION_CLOSE
    # The fetch minute is still recorded, so the round trip stays measurable.
    assert rows[0]["fetch_ts"].startswith("2026-09-02T16:18")


def test_the_guard_writes_the_close_minutes_before_gap_marking_claims_them(tmp_path):
    """The two writers must not both mark 16:00 on a post-close restart.

    Startup gap marking walks the day and marks every minute with no record. The guard
    is the design's sole writer of the spot_close absent-marker. Running the guard first
    puts a row at 16:00 before the marker looks, and the marker's anchor counts marker
    rows, so it stops short rather than adding a second.
    """
    from tests.support.config import write_config

    lake_root = tmp_path / "lake"
    lake_root.mkdir()
    config = write_config(tmp_path, lake_root)
    tickers = tmp_path / "tickers.yaml"
    tickers.write_text("XYZ: {options: false}\n")
    # Captured to 11:00, then the daemon died. It restarts after close+5.
    _row(lake_root, "quotes", "XYZ", et(2026, 9, 2, 11, 0), tag=None, kind="data")
    # XYZ is in scope for the whole session, so the guard finds it owes the close.
    master = SecurityMaster()
    xyz = master.register(
        kind="equity", capture_start=et(2026, 9, 2, 9, 30), valid_from=DAY, ticker="XYZ"
    )
    master.write(master_path(lake_root))
    spans = CaptureSpans()
    spans.open_span(xyz, et(2026, 9, 2, 9, 30), False)
    spans.write(spans_path(lake_root))

    clock = ManualClock(start=et(2026, 9, 2, 16, 30))
    ticks = [0]

    def once() -> bool:
        ticks[0] += 1
        return ticks[0] <= 1

    daemon.run_loop_from_config(
        config_path=str(config),
        tickers_path=str(tickers),
        clock=clock,
        calendar=weekday_sessions(WEEK),
        assertion_runner=lambda args: None,
        cycle_runner=lambda *, slot, close_tag, session_phase: CycleResult(
            et(2026, 9, 2, 16, 30), ()
        ),
        transport=FakeTransport(),
        pinger=FakePinger(),
        compaction_runner=lambda args: None,
        pull_runner=None,
        live_upload=None,
        should_continue=once,
    )

    rows = _rows(lake_root, "quotes", "XYZ", DAY)
    at_close = [r for r in rows if r["snap_ts"].startswith("2026-09-02T16:00")]
    assert len(at_close) == 1, "16:00 carries a marker from each writer"
    assert at_close[0]["close_tag"] == SPOT_CLOSE
    assert at_close[0]["error_class"] == close_guard.SPOT_CLOSE_UNOBSERVED
    stamps = [r["snap_ts"] for r in rows]
    assert len(stamps) == len(set(stamps)), "a minute is recorded twice"


# -- who owed a close ----------------------------------------------------------------


def test_a_ticker_retired_before_the_close_is_not_marked_for_one(tmp_path):
    """A span that closed before the close does not cover it, so nothing is owed.

    GONE's span ends at 15:00, before 16:00, so the guard skips it. A marker naming a
    surface no cycle writes to again is a write, not an omission. XYZ stays in scope as
    the control: without it a guard that stopped checking everything would pass.
    """
    outcome = _guard(
        tmp_path,
        _clock(et(2026, 9, 2, 16, 18)),
        [("XYZ", False), ("GONE", False, _OPEN, et(2026, 9, 2, 15, 0))],
    ).run(DAY)

    assert outcome.unobserved == ("XYZ",)
    assert _rows(tmp_path, "quotes", "GONE", DAY) == []


def test_a_ticker_retired_after_the_equity_close_still_gets_its_marker(tmp_path):
    """#77 case 1: retiring between 16:00 and close+5 must not lose the owed marker.

    The ticker leaves the roster at 16:02, but its span still covers 16:00, so the guard
    still writes the spot_close marker. Reading the roster instead of the spans would drop
    it, and ending the span at the close would drop it too under the half-open rule.
    """
    outcome = _guard(
        tmp_path,
        _clock(et(2026, 9, 2, 16, 18)),
        [("XYZ", False, _OPEN, et(2026, 9, 2, 16, 2))],
    ).run(DAY)

    assert outcome.unobserved == ("XYZ",)
    rows = _rows(tmp_path, "quotes", "XYZ", DAY)
    assert len(rows) == 1
    assert rows[0]["close_tag"] == SPOT_CLOSE
    assert rows[0]["error_class"] == close_guard.SPOT_CLOSE_UNOBSERVED


def test_a_ticker_onboarded_before_the_close_is_checked_that_same_session(tmp_path):
    """A ticker with a span covering the close is checked, however recently it opened."""
    outcome = _guard(
        tmp_path,
        _clock(et(2026, 9, 2, 16, 18)),
        [("XYZ", False), ("NEW", False)],
    ).run(DAY)

    assert outcome.unobserved == ("XYZ", "NEW")


def test_a_close_before_a_ticker_came_into_scope_is_not_marked_missing(tmp_path):
    """The front edge of scope. A span that opens after the close does not cover it.

    LATE onboards at 17:00, so its span opens after this session's closes, and the guard
    does not mark a close from before the ticker existed.
    """
    outcome = _guard(
        tmp_path,
        _clock(et(2026, 9, 2, 18, 0)),
        [("LATE", False, et(2026, 9, 2, 17, 0))],
    ).run(DAY)

    assert outcome.unobserved == ()
    assert _rows(tmp_path, "quotes", "LATE", DAY) == []


def test_each_close_is_clamped_to_its_own_moment(tmp_path):
    """A ticker onboarded between the two closes owes the later one and not the earlier.

    A span opening at 16:05 covers the 16:15 option close but not the 16:00 equity close.
    """
    fetches: list[str] = []
    outcome = _guard(
        tmp_path,
        _clock(et(2026, 9, 2, 16, 18)),
        [("SPY", True, et(2026, 9, 2, 16, 5))],
        fill=lambda ticker, slot: fetches.append(ticker) or _captured("2026-09-18"),
    ).run(DAY)

    assert outcome.unobserved == (), "16:00 was before SPY came into scope"
    assert fetches == ["SPY"], "16:15 was after it, so the option close is still owed"


def test_a_missing_spans_file_leaves_the_guard_checking_nothing(tmp_path):
    """No spans means no instrument was in scope, so the guard writes no false marker.

    A missing source is the safe direction. It records nothing rather than a close for a
    ticker it cannot place. This is the mirror of the old no-clamp rule, now that the
    spans are the guard's source of who owed a close.
    """
    _, master = _scope(("XYZ", False))
    guard = close_guard.CloseGuard(
        lake_root=tmp_path,
        spans=lambda: None,
        session_clock=_clock(et(2026, 9, 2, 16, 18)),
        master=master,
    )
    assert guard.run(DAY).unobserved == ()
    assert _rows(tmp_path, "quotes", "XYZ", DAY) == []


def test_the_spans_are_read_when_the_guard_runs_not_at_daemon_start(tmp_path):
    """A span written after the guard is built is still seen, because the reader is live.

    Onboarding and retiring write the spans while the daemon runs. XYZ is in scope and
    owes its close. LATE gets a span opening at 17:00, after this session's closes, added
    after the guard was built, so it owes nothing.
    """
    lake_root = tmp_path / "lake"
    lake_root.mkdir()
    master = SecurityMaster()
    xyz = master.register(
        kind="equity",
        capture_start=et(2026, 8, 31, 9, 30),
        valid_from=date(2026, 8, 31),
        ticker="XYZ",
    )
    master.write(master_path(lake_root))
    spans = CaptureSpans()
    spans.open_span(xyz, et(2026, 8, 31, 9, 30), False)
    spans.write(spans_path(lake_root))

    wall = ManualClock(start=et(2026, 9, 2, 18, 0))
    guard = close_guard.CloseGuard(
        lake_root=lake_root,
        spans=daemon._spans_reader(lake_root, wall),
        session_clock=_clock(et(2026, 9, 2, 18, 0)),
        master=daemon._master_reader(lake_root, wall),
    )

    # LATE is onboarded at 17:00, after the guard was built, with a span past the closes.
    later_master = SecurityMaster.read(master_path(lake_root))
    late = later_master.register(
        kind="equity", capture_start=et(2026, 9, 2, 17, 0), valid_from=DAY, ticker="LATE"
    )
    later_master.write(master_path(lake_root))
    later_spans = CaptureSpans.read(spans_path(lake_root))
    later_spans.open_span(late, et(2026, 9, 2, 17, 0), False)
    later_spans.write(spans_path(lake_root))

    outcome = guard.run(DAY)
    assert outcome.unobserved == ("XYZ",), "XYZ owed a close and LATE did not"
    assert _rows(lake_root, "quotes", "LATE", DAY) == []


def test_the_daemon_gives_the_guard_live_spans_and_the_master(tmp_path):
    """The wiring, not the guard in isolation.

    Freezing the spans or dropping the master in ``_close_guard`` would leave the guard
    checking the wrong thing, which a review found the suite did not catch. The spans file
    is written on the first cycle, after the guard is built, so a reader captured at build
    time would find no spans and mark nothing. The clock starts at 16:14:30, so the sixth
    tick is 16:20, close+5, the moment the dispatch fires.

    Three tickers, one for each outcome:

    1. XYZ has a span covering the close, so it owes a marker. It is the control, since a
       guard that checked nothing would pass the other two assertions.
    2. GONE's span closed at 15:00, before the close, so it owes nothing.
    3. LATE's span opens at 17:00, after this session's close, so it owes nothing.
    """
    from tests.support.config import write_config

    lake_root = tmp_path / "lake"
    lake_root.mkdir()
    config = write_config(tmp_path, lake_root)
    tickers = tmp_path / "tickers.yaml"
    tickers.write_text("XYZ: {options: false}\n")

    master = SecurityMaster()
    ids = {
        ticker: master.register(
            kind="equity", capture_start=started, valid_from=date(2026, 8, 31), ticker=ticker
        )
        for ticker, started in (
            ("XYZ", et(2026, 8, 31, 9, 30)),
            ("GONE", et(2026, 8, 31, 9, 30)),
            ("LATE", et(2026, 9, 2, 17, 0)),
        )
    }
    master.write(master_path(lake_root))

    clock = ManualClock(start=et(2026, 9, 2, 16, 14, 30))
    cycles = [0]

    def cycle(*, slot, close_tag, session_phase):
        cycles[0] += 1
        if cycles[0] == 1:
            # Onboarding and retiring write the spans while the daemon runs. Writing them
            # here, after the guard is built, is what a build-time reader would miss.
            spans = CaptureSpans()
            spans.open_span(ids["XYZ"], et(2026, 8, 31, 9, 30), False)
            spans.open_span(ids["GONE"], et(2026, 8, 31, 9, 30), False)
            spans.close_span(ids["GONE"], et(2026, 9, 2, 15, 0))
            spans.open_span(ids["LATE"], et(2026, 9, 2, 17, 0), False)
            spans.write(spans_path(lake_root))
        return CycleResult(clock.now(), ())

    ticks = [0]

    def six() -> bool:
        ticks[0] += 1
        return ticks[0] <= 6

    daemon.run_loop_from_config(
        config_path=str(config),
        tickers_path=str(tickers),
        clock=clock,
        calendar=weekday_sessions(WEEK),
        assertion_runner=lambda args: None,
        cycle_runner=cycle,
        transport=FakeTransport(),
        pinger=FakePinger(),
        compaction_runner=lambda args: None,
        pull_runner=None,
        live_upload=None,
        should_continue=six,
    )

    def marked(ticker: str) -> list[str]:
        return [
            r["snap_ts"]
            for r in _rows(lake_root, "quotes", ticker, DAY)
            if r["error_class"] == close_guard.SPOT_CLOSE_UNOBSERVED
        ]

    assert marked("XYZ"), "the guard never ran, so the rest proves nothing"
    assert marked("GONE") == [], "its span closed before the close, so it owed nothing"
    assert marked("LATE") == [], "its span opens after this session's close"


# -- the roster the six lists are read against -----------------------------------------


def _blind(root: Path, *, spans=None, master=None) -> close_guard.CloseGuard:
    """A guard whose sources are chosen one at a time, including not at all."""
    return close_guard.CloseGuard(
        lake_root=root,
        spans=spans if spans is not None else (lambda: None),
        session_clock=_clock(et(2026, 9, 2, 16, 18)),
        master=master if master is not None else (lambda: None),
        pid=9,
    )


def test_a_run_that_examined_nobody_says_so_rather_than_reporting_clean(tmp_path):
    """The whole of this issue in one case. A dead guard used to write a clean day.

    Neither source answers, so ``_covering`` returns nothing for both closes and no list
    can ever fill. Before the rosters, that outcome was identical to a day where every
    close landed for every ticker, and the file the daemon wrote beside it said the same.
    """
    outcome = _blind(tmp_path).run(DAY)

    assert outcome.spot_owed == ()
    assert outcome.option_owed == ()
    assert outcome.sources_missing == ("spans", "master")
    assert outcome.reportable, "a run that looked at nobody judged itself not worth reporting"


def test_the_source_that_answered_is_not_named_as_missing(tmp_path):
    """Both are named separately, because the two files are seeded by different commands.

    A reader told only that "a source is missing" has to go and look at both. Naming the
    one that did not answer is what makes the next step obvious.
    """
    spans_reader, _ = _scope(("XYZ", False))

    outcome = _blind(tmp_path, spans=spans_reader).run(DAY)

    assert outcome.sources_missing == ("master",)


def test_a_clean_day_says_who_it_checked(tmp_path):
    """The other half of the pair. Nothing to report, and now a record of the work.

    XYZ captured its equity close, so every list is empty, which is exactly the document
    the case above used to write. The rosters are the only thing separating them.
    """
    _row(tmp_path, "quotes", "XYZ", et(2026, 9, 2, 16, 0), tag=SPOT_CLOSE, kind="data")

    outcome = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 18)), [("XYZ", False)]).run(DAY)

    assert outcome.spot_owed == ("XYZ",)
    assert not outcome.reportable, "a day with a ticker in scope and nothing wrong reported"


def test_a_lake_whose_tickers_all_retired_reports_with_both_files_readable(tmp_path):
    """The case that separates the rule from a narrower one that reads only the sources.

    Both files answer, so ``sources_missing`` is empty, and no span covers either close,
    so both rosters are. A rule keyed on the sources would file this as a clean day, which
    is a guard checking nobody filing as a guard that found nothing. That is the defect
    this field exists to end, reached through retirement rather than through a missing
    file.
    """
    outcome = _guard(
        tmp_path,
        _clock(et(2026, 9, 2, 16, 18)),
        [("GONE", False, _OPEN, et(2026, 9, 2, 15, 0))],
    ).run(DAY)

    assert outcome.sources_missing == (), "a source was named missing in a readable lake"
    assert outcome.spot_owed == ()
    assert outcome.option_owed == ()
    assert outcome.reportable, "a run over a lake that owed nobody filed as a clean day"


def test_a_ticker_owing_only_the_option_close_is_not_a_run_that_examined_nobody(tmp_path):
    """Both rosters have to be empty, and this is the half that says so.

    A span opening at 16:05 covers the option close and not the equity close, so the spot
    roster is empty while the option roster is not. Judging the run on the spot roster
    alone would call that healthy day a guard that examined nobody, and the equity-only
    lake tests cover only the mirror of it.
    """
    outcome = close_guard.GuardOutcome(DAY, option_owed=("LATE",))

    assert not outcome.reportable, "a ticker owing the option close counted as nobody"


def test_the_option_roster_leaves_out_a_ticker_that_captured_no_options(tmp_path):
    """The two rosters are taken per close, and the option one is not every covering span.

    ``_covering`` answers 16:15 with every span that covers it, paired with whether that
    span captured options, and the run then skips the equity-only ones. A roster built
    from the length of that list would say two tickers owed an option close when one did.
    """
    outcome = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 18)), [("OPT", True), ("EQ", False)]).run(
        DAY
    )

    assert outcome.spot_owed == ("OPT", "EQ")
    assert outcome.option_owed == ("OPT",)


def test_a_ticker_retired_between_the_closes_owes_only_the_earlier_one(tmp_path):
    """Why the rosters are two fields and not one number for the run.

    The span ends at 16:02, so it covers the equity close and not the option close. One
    roster for the run would have to pick one of those two answers and be wrong about the
    other.
    """
    outcome = _guard(
        tmp_path,
        _clock(et(2026, 9, 2, 16, 18)),
        [("XYZ", True, _OPEN, et(2026, 9, 2, 16, 2))],
    ).run(DAY)

    assert outcome.spot_owed == ("XYZ",)
    assert outcome.option_owed == ()


def test_a_span_the_master_cannot_name_is_recorded_rather_than_dropped(tmp_path):
    """A third way to an empty roster, and the one nothing else would say.

    Every row this guard writes names a ticker, so a span whose instrument the master
    cannot name on the day is a close that will not be checked and will not be marked.
    Both sources answered here, so ``sources_missing`` is empty and the rosters alone
    would read as a lake nobody has onboarded.
    """
    master = SecurityMaster()
    spans = CaptureSpans()
    for ticker in ("LATE", "ALSO_LATE"):
        instrument = master.register(
            kind="equity", capture_start=_OPEN, valid_from=date(2026, 9, 3), ticker=ticker
        )
        spans.open_span(instrument, _OPEN, False)

    outcome = _blind(tmp_path, spans=lambda: spans, master=lambda: master).run(DAY)

    assert outcome.spot_owed == ()
    assert outcome.sources_missing == ()
    # Two spans, so the count is asserted above the value a constant would satisfy.
    assert outcome.problems == (
        f"spans: 2 covering {SPOT_CLOSE} name no ticker",
        f"spans: 2 covering {OPTION_CLOSE} name no ticker",
    )


def test_a_source_reader_that_raises_is_a_problem_rather_than_an_exit(tmp_path):
    """The docstring promises that nothing here raises. This is what tests the promise.

    The production readers swallow every error and answer ``None``, so nothing reaches
    this today. It matters because the guard runs from a hook ``run_loop`` does not wrap:
    an exception out of this method exits the process, and under ``KeepAlive`` the
    successor reaches the same minute and exits again. Keeping the calendar and the two
    readers inside the prologue's ``try`` is what holds the promise for the next reader
    who wires a stricter one.
    """

    def unreadable():
        raise OSError("spans file is unreadable")

    outcome = _blind(tmp_path, spans=unreadable).run(DAY)

    assert outcome.problems == ("prologue: OSError: spans file is unreadable",)
    assert outcome.reportable


def test_a_reader_that_raises_leaves_the_other_source_named_too(tmp_path):
    """The field says which sources did not answer, and a reader that raised did not.

    The spans reader raises and the master file is absent, so neither answered. Building
    the field by striking each source off as it answers is what gets this right. Filling
    it in after both reads would name the spans alone, because the raise skips the line
    that would have named the master, and an empty name for a file that was never there
    is the field asserting it answered.
    """

    def unreadable():
        raise OSError("spans file is unreadable")

    outcome = _blind(tmp_path, spans=unreadable).run(DAY)

    assert outcome.sources_missing == ("spans", "master"), outcome.sources_missing


def test_a_calendar_failure_does_not_claim_both_files_answered(tmp_path):
    """The prologue has calls above the sources and calls below them, and both can raise.

    The calendar is read after the two sources for this reason. A field assembled after
    every prologue call would come back empty on this path, and empty means both files
    answered, which is a claim about two files this run never opened.
    """

    class NoCalendar:
        def bounds(self, day):
            raise RuntimeError("calendar unavailable")

        def snap_slot(self):
            raise RuntimeError("calendar unavailable")

    guard = close_guard.CloseGuard(
        lake_root=tmp_path,
        spans=lambda: None,
        session_clock=NoCalendar(),
        master=lambda: None,
        pid=9,
    )

    outcome = guard.run(DAY)

    assert outcome.problems[0].startswith("prologue: RuntimeError"), outcome.problems
    assert outcome.sources_missing == ("spans", "master"), outcome.sources_missing


def test_a_prologue_failure_still_says_which_source_was_missing(tmp_path):
    """The run has two returns and the early one carries the sources too.

    ``latest_entries`` is read after the two sources and it is the call that raises in
    practice. A run that reported the unreadable ledger and stayed silent about the
    missing spans file would name the rarer of the two failures and hide the likelier.
    """
    manifest_path(tmp_path).write_text('{"source": "compaction", "rows": 406}\n')

    outcome = _blind(tmp_path).run(DAY)

    assert outcome.problems[0].startswith("prologue: ManifestError"), outcome.problems
    assert outcome.sources_missing == ("spans", "master")


# -- a day compaction has already sealed -----------------------------------------------


def _seal(root: Path, ticker: str, day: date) -> None:
    """Stand in for compaction: manifest the ticker-day's partition, drop its segments.

    Only the two facts the guard can see are reproduced, because those are the two that
    decide it: the manifest holds an entry for the partition, and the segment directory
    is empty. How compaction gets there is its own module's contract.
    """
    paths = LakePaths(root)
    partition = paths.quotes_partition_path(ticker, day)
    partition.parent.mkdir(parents=True, exist_ok=True)
    partition.write_bytes(b"sealed")
    append_manifest(
        root,
        partition=partition.relative_to(root).as_posix(),
        source="compaction",
        sha256=sha256_file(partition),
        rows=406,
        fetched_at=None,
    )
    directory = paths.segment_dir(journal.QUOTES_SURFACE, ticker, day)
    for segment in directory.glob("*.arrows"):
        segment.unlink()


def test_a_sealed_day_is_left_alone_rather_than_marked_unobserved(tmp_path):
    """A restart after the daemon sealed its own day must not claim the close went unseen.

    Compaction unlinks a ticker-day's segments once its partition is manifested, and
    ``close_tag_rows`` reads only that directory. So a guard run after the seal reads an
    empty directory and concludes nobody observed the close, for a close that was captured
    and is sitting in the partition.

    Nothing stopped that before the daemon dispatched its own compaction, because the
    seal and the daemon's life never overlapped. Now they do: seal at 16:31, die at 16:33,
    restart at 16:34, and the guard's dispatcher has forgotten it already ran. The marker
    it writes is a false claim, and the next run deletes it as debris, so a row a live
    writer wrote is silently dropped. Gap-marking skips a sealed date for this reason and
    the guard now does too.
    """
    # Captured at the equity close, the way a healthy session ends.
    _row(tmp_path, "quotes", "XYZ", et(2026, 9, 2, 16, 0), tag=SPOT_CLOSE, kind="data")
    _seal(tmp_path, "XYZ", DAY)

    guard = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 34)), [("XYZ", False)])
    outcome = guard.run(DAY)

    assert outcome.unobserved == (), "the guard called a sealed day's close unobserved"
    assert not _rows(tmp_path, "quotes", "XYZ", DAY), "a marker landed beside a sealed day"


def test_a_sealed_ticker_day_stays_in_the_roster_it_owed(tmp_path):
    """The roster answers what the spans owed, not what this run opened a file for.

    The seal happens after the roster is built, and the skip that follows is the guard
    being finished with the day rather than failing to check it. Dropping the ticker from
    the roster would make a post-seal restart look like a run that examined nobody, which
    is the one thing the roster exists to distinguish.
    """
    _row(tmp_path, "quotes", "XYZ", et(2026, 9, 2, 16, 0), tag=SPOT_CLOSE, kind="data")
    _seal(tmp_path, "XYZ", DAY)

    outcome = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 18)), [("XYZ", False)]).run(DAY)

    assert outcome.spot_owed == ("XYZ",)
    assert outcome.unobserved == (), "the sealed day was claimed unobserved"
    assert not outcome.reportable


# -- a failure that must not take the daemon down ---------------------------------------


def _drifted_segment(
    root: Path, surface: str, ticker: str, day: date, *, at: datetime | None = None
) -> None:
    """A segment that reads cleanly and holds none of the columns the guard asks for.

    This is the shape a schema change leaves behind: the file is valid Arrow IPC, so
    ``read_segment`` returns a table and the guard's own read catches nothing, and then
    asking for ``close_tag`` raises ``KeyError``. Writing it by hand rather than through
    ``SegmentWriter`` is the point, because the writer can only produce the current
    schema.
    """
    import pyarrow as pa

    directory = LakePaths(root).segment_dir(surface, ticker, day)
    directory.mkdir(parents=True, exist_ok=True)
    slot = at if at is not None else datetime.combine(day, datetime.min.time()).replace(hour=16)
    schema = pa.schema([("snap_ts", pa.string())])
    name = f"{slot.strftime(_STAMP_FORMAT)}-1.arrows"
    with pa.ipc.new_stream(directory / name, schema) as writer:
        writer.write_batch(pa.record_batch([pa.array([slot.isoformat()])], schema=schema))


def test_an_unreadable_manifest_stops_the_run_and_writes_nothing(tmp_path):
    """The ledger decides which days are sealed, so losing it must not widen the run.

    ``latest_entries`` raises ``KeyError`` on a manifest line that is valid JSON and
    carries no ``partition`` key, and ``OSError`` on a read that fails. Either way the
    guard can no longer tell a sealed ticker-day from an unsealed one.

    Treating that as "nothing is sealed" is the tempting repair and the wrong one. It
    would let this writer mark a close as unobserved on a day compaction already sealed,
    which is a false claim the next run deletes as debris, dropping a row a live writer
    wrote. So the run stops, says what broke, and leaves the day alone.
    """
    # Nothing captured the close, so a guard with a readable ledger would mark it. The
    # unreadable ledger is the only reason this run writes nothing.
    manifest_path(tmp_path).write_text('{"source": "compaction", "rows": 406}\n')

    guard = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 20)), [("XYZ", False)])
    outcome = guard.run(DAY)

    assert len(outcome.problems) == 1, outcome.problems
    assert outcome.problems[0].startswith("prologue: ManifestError"), (
        "the run did not say what broke"
    )
    assert "entry 1" in outcome.problems[0], "the report located no line, so it diagnoses nothing"
    assert outcome.unobserved == (), "the guard claimed a close went unseen without the ledger"
    assert _rows(tmp_path, "quotes", "XYZ", DAY) == [], "a marker landed on an unreadable ledger"


class _DriftedSpans:
    """A spans file that loaded and answers nothing the guard can use.

    The readers in ``daemon`` catch ``(OSError, CaptureSpansError, ValueError)`` around
    the load, so a file that parses and then misbehaves reaches the guard intact.
    """

    def spans_covering(self, instant):
        raise RuntimeError("drifted spans")


def test_a_scope_read_that_fails_is_a_prologue_failure_too(tmp_path):
    """The prologue answers two questions, so both of its reads need covering.

    Leaving only the ledger read inside the try is the natural refactor for anyone who
    reads the handler as "the ledger failed", and it passes every other test here. The
    scope read is the half that says who owed a close at all, and losing it the same way
    has to resolve the same way.
    """
    guard = close_guard.CloseGuard(
        lake_root=tmp_path,
        spans=_DriftedSpans,
        session_clock=_clock(et(2026, 9, 2, 16, 20)),
        master=SecurityMaster,
    )
    outcome = guard.run(DAY)

    assert len(outcome.problems) == 1, outcome.problems
    assert outcome.problems[0].startswith("prologue: RuntimeError"), outcome.problems
    assert outcome.unobserved == (), "a guard that cannot read scope still claimed a close"


def test_a_drifted_segment_is_reported_rather_than_marked_over(tmp_path):
    """A file that will not read is not an absent close, and the marker is a claim.

    The marker says a named ticker owed a close and nothing observed it. A drifted
    segment may hold the very row that refutes that, so counting it as zero rows would
    have the guard make a false claim, which the next run then deletes as debris and
    takes a live writer's row with it. Declining and saying so is the honest answer.

    The blast radius still has to stop at the one ticker: DRIFT is read first, and OK must
    still get the marker it is owed.
    """
    _drifted_segment(tmp_path, "quotes", "DRIFT", DAY)
    # Two, so the count in the message is a count rather than a constant that happens to
    # read right when every fixture plants exactly one bad file.
    _drifted_segment(tmp_path, "quotes", "DRIFT", DAY, at=et(2026, 9, 2, 16, 1))

    guard = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 20)), [("DRIFT", False), ("OK", False)])
    outcome = guard.run(DAY)

    assert outcome.problems == ("quotes/DRIFT: 2 unreadable (2 drifted)",), (
        "the bad ticker was not named"
    )
    assert outcome.unobserved == ("OK",), "the guard claimed a close it could not see"
    # The drifted segment itself is one row in that directory, so what must be absent is a
    # marker, not a row. A marker carries the close tag; the drifted schema has no such
    # column at all, which is why this reads with ``get``.
    planted = [row for row in _rows(tmp_path, "quotes", "DRIFT", DAY) if row.get("close_tag")]
    assert not planted, "a false marker landed beside a bad file"
    marked = [row for row in _rows(tmp_path, "quotes", "OK", DAY) if row["close_tag"]]
    assert marked, "the healthy ticker lost its marker to another ticker's bad file"


# -- the refusal covers every kind, and for a different reason per kind -----------------
#
# #104 asked for this refusal to narrow to drift, on the reading that a file whose bytes
# will not open, or one carrying a shadow append, refutes nothing. Each case below plants a
# real spot_close data row and then damages the file that holds it, so the question the
# marker turns on is answered with the row rather than argued about: every one of these
# files is hiding the close.


def _spot_close_row(root: Path, ticker: str) -> Path:
    """A readable segment holding the very spot_close data row a marker would deny.

    Returned as a path so a test can damage it afterwards. Planting the row first is what
    gives the damage cases their force. Without it they show only that a broken file
    withholds a marker, which is true of a file holding nothing too.
    """
    _row(
        root,
        journal.QUOTES_SURFACE,
        ticker,
        et(2026, 9, 2, 16, 0),
        tag=SPOT_CLOSE,
        kind=journal.ROW_KIND_DATA,
    )
    (path,) = LakePaths(root).segment_dir(journal.QUOTES_SURFACE, ticker, DAY).glob("*.arrows")
    return path


def _segments(root: Path, ticker: str, surface: str = journal.QUOTES_SURFACE) -> list[Path]:
    """Every segment under a ticker-day, counted rather than read.

    A marker is its own segment, so counting files says whether one landed without opening
    a file the test has deliberately made unopenable.
    """
    return sorted(LakePaths(root).segment_dir(surface, ticker, DAY).glob("*.arrows"))


def _invalid_utf8_segment(root: Path, surface: str, ticker: str) -> Path:
    """A valid Arrow IPC segment whose close-tag column holds bytes that are not UTF-8.

    The first row's tag is a legible ``spot_close``. It is written by hand because no
    writer produces bytes like these, and it is there so the file this plants is one that
    demonstrably holds the close while refusing to say so.

    It used to open cleanly and raise ``UnicodeDecodeError`` on the column, which filed it
    ``unparseable``. Full validation now refuses the batch at the read, because an Arrow
    string column must hold UTF-8, so it files ``corrupt`` (marketlake #552).
    """
    import pyarrow as pa

    directory = LakePaths(root).segment_dir(surface, ticker, DAY)
    directory.mkdir(parents=True, exist_ok=True)
    values = SPOT_CLOSE.encode() + b"\xff\xfe"
    offsets = pa.array([0, len(SPOT_CLOSE), len(values)], type=pa.int32())
    tags = pa.Array.from_buffers(pa.string(), 2, [None, offsets.buffers()[1], pa.py_buffer(values)])
    schema = pa.schema([("close_tag", pa.string()), ("row_kind", pa.string())])
    path = directory / "20260902T160000000000-1.arrows"
    with pa.ipc.new_stream(path, schema) as writer:
        writer.write_batch(pa.record_batch([tags, pa.array(["data", "data"])], schema=schema))
    return path


def test_a_segment_whose_bytes_are_not_utf8_withholds_the_marker(tmp_path):
    """A garbled string column is damage the read refuses, and the marker still waits.

    The file holds the close in its first row. Validation turns what used to be a column
    decode error into a refusal at the read, and the guard must answer that the same way
    it answers every other kind.
    """
    path = _invalid_utf8_segment(tmp_path, journal.QUOTES_SURFACE, "GARBLE")

    guard = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 20)), [("GARBLE", False), ("OK", False)])
    outcome = guard.run(DAY)

    assert outcome.problems == ("quotes/GARBLE: 1 unreadable (1 corrupt)",), outcome.problems
    assert outcome.unobserved == ("OK",), "the guard denied a close the garbled file holds"
    assert _segments(tmp_path, "GARBLE") == [path], "a marker landed beside a garbled file"


def test_a_segment_whose_values_will_not_decode_withholds_the_marker(tmp_path, monkeypatch):
    """The fifth kind, which the rule covers by argument and this covers by example.

    ``unparseable`` is not drift: the columns are present and the right type, and one value
    in them is unusable. It reaches the marker question the same way drift does, because
    the file opened and its rows went unread, and one of those rows is the close. Without a
    case here the refusal could be narrowed to exclude this kind alone with the suite
    green, and the comment's own sentence about covering it invites exactly that edit.

    The reader is replaced rather than fed a file. ``close_tag_rows`` reads two string
    columns and compares them, and once full validation refuses bytes that are not UTF-8,
    no valid file makes that raise. The branch still has to answer the kind, because which
    kinds the reader can produce is the reader's business and not the guard's.
    """
    path = _invalid_utf8_segment(tmp_path, journal.QUOTES_SURFACE, "GARBLE")
    real = journal.close_tag_rows

    def unparseable(root, surface, ticker, day, close_tag):
        if ticker != "GARBLE":
            return real(root, surface, ticker, day, close_tag)
        return journal.CloseTagRows(
            0, 0, (journal.UnusableSegment(path, journal.SEGMENT_UNPARSEABLE),)
        )

    monkeypatch.setattr(journal, "close_tag_rows", unparseable)
    guard = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 20)), [("GARBLE", False), ("OK", False)])
    outcome = guard.run(DAY)

    assert outcome.problems == ("quotes/GARBLE: 1 unreadable (1 unparseable)",), outcome.problems
    assert outcome.unobserved == ("OK",), "the guard denied a close the garbled file holds"
    assert _segments(tmp_path, "GARBLE") == [path], "a marker landed beside a garbled file"


def test_the_option_close_names_a_bad_file_whatever_kind_it_is(tmp_path):
    """The chains half reports rather than refuses, and it still has to name the kind.

    Only a drifted segment reaches that report today, so the branch could be narrowed to
    drift alone with the suite green and an operator would lose the line naming the file on
    every other kind. The fill running anyway is the asymmetry the comment there sets out,
    and it is unchanged: the line is what this pins.
    """
    directory = LakePaths(tmp_path).segment_dir(journal.CHAINS_SURFACE, "TORN", DAY)
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "20260902T161500000000-1.arrows").write_bytes(b"not an arrow stream at all")

    guard = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 20)), [("TORN", True)])
    outcome = guard.run(DAY)

    assert outcome.problems == ("chains/TORN: 1 unreadable (1 corrupt)",), outcome.problems
    # Still reaches the fill path, which is the half that must not change.
    assert outcome.refused == ("TORN: no fill fetcher",), outcome.refused


def test_a_segment_that_will_not_open_still_withholds_the_marker(tmp_path):
    """``corrupt`` is not the same claim as "holds nothing", which is what #104 read it as.

    The kind covers two unlike things the open stage cannot separate. One is a torn header,
    which really does hold no batch. The other is a segment that is whole and merely will
    not open right now, which holds everything it ever held. This plants the second, by
    taking the mode away from a file carrying the close. Restoring the mode reads the close
    straight back out, so the marker withheld here is a false claim avoided.
    """
    path = _spot_close_row(tmp_path, "SHUT")
    path.chmod(0o000)
    try:
        guard = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 20)), [("SHUT", False), ("OK", False)])
        outcome = guard.run(DAY)
    finally:
        path.chmod(0o600)

    assert outcome.problems == ("quotes/SHUT: 1 unreadable (1 corrupt)",), outcome.problems
    assert outcome.unobserved == ("OK",), "the guard denied a close the file it skipped holds"
    assert _segments(tmp_path, "SHUT") == [path], "a marker segment landed beside the close"
    # The proof that the refusal guards something real rather than a hypothetical. The file
    # the guard was told was corrupt answers one data row the moment it can be opened.
    rows = journal.close_tag_rows(tmp_path, journal.QUOTES_SURFACE, "SHUT", DAY, SPOT_CLOSE)
    assert (rows.data, rows.unreadable) == (1, ()), rows


def test_a_shadow_appended_segment_withholds_the_marker_too(tmp_path):
    """The tamper signature is the worst ticker-day to write a fresh claim into.

    ``read_segment`` reads every complete batch and then refuses the file, because bytes
    follow its end-of-stream marker. So the rows are legible and they are the ones under
    suspicion. Marking here would lay a new claim over a ticker-day something else has
    already written into, which is the opposite of the safe direction #104 read it as.
    """
    path = _spot_close_row(tmp_path, "TAMPER")
    with path.open("ab") as handle:
        handle.write(b"shadow bytes past the end of stream")

    guard = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 20)), [("TAMPER", False), ("OK", False)])
    outcome = guard.run(DAY)

    assert outcome.problems == ("quotes/TAMPER: 1 unreadable (1 shadow_append)",), outcome.problems
    assert outcome.unobserved == ("OK",), "the guard denied a close the tampered file holds"
    assert _segments(tmp_path, "TAMPER") == [path], "a marker landed beside a tampered file"


def test_a_segment_that_vanished_under_the_read_withholds_the_marker(tmp_path, monkeypatch):
    """The seal landing mid-run, which is the kind a narrowing would have marked over hardest.

    Compaction unlinks a ticker-day's segments once it has sealed them, and this run reads
    the ledger once in its prologue, so a seal landing after that read arrives here as a
    file listed and then gone. The rows did not disappear. They are in the partition, so a
    marker denying the close is false, and it lands in a day the next run deletes as debris
    along with any live row beside it. That is what ``_is_sealed`` exists to stop, reached
    by a race rather than by a stale read, and the answer a sealed day gets is silence.
    """
    _spot_close_row(tmp_path, "SEALED")
    real_read = journal.read_segment

    def vanishing_read(target):
        os.unlink(target)
        return real_read(target)

    monkeypatch.setattr(journal, "read_segment", vanishing_read)
    guard = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 20)), [("SEALED", False), ("OK", False)])
    outcome = guard.run(DAY)

    assert outcome.problems == ("quotes/SEALED: 1 unreadable (1 vanished)",), outcome.problems
    assert outcome.unobserved == ("OK",), "the guard claimed a close compaction had just sealed"
    assert _segments(tmp_path, "SEALED") == [], "a marker landed in a just-emptied directory"


def test_a_raise_inside_one_tickers_check_does_not_cost_the_others_their_markers(tmp_path):
    """The per-ticker catch still holds, now that no ordinary file reaches it.

    #103 added this catch when a drifted segment was the way to reach it. The readers now
    resolve that case into ``unreadable`` instead, which is better and leaves this catch
    with no reachable trigger of its own. It stays, because the next reader to grow a new
    raise path would otherwise cost every later ticker its marker, so the raise is
    injected rather than provoked.
    """
    real = journal.close_tag_rows

    def boom(root, surface, ticker, day, close_tag):
        if ticker == "BOOM":
            raise RuntimeError("a reader grew a new raise path")
        return real(root, surface, ticker, day, close_tag)

    guard = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 20)), [("BOOM", False), ("OK", False)])
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(journal, "close_tag_rows", boom)
        outcome = guard.run(DAY)

    assert outcome.problems == ("quotes/BOOM: RuntimeError: a reader grew a new raise path",)
    assert outcome.unobserved == ("OK",), "the run stopped at the first raise"
    marked = [row for row in _rows(tmp_path, "quotes", "OK", DAY) if row["close_tag"]]
    assert marked, "the healthy ticker lost its marker to another ticker's raise"


def test_the_option_close_loop_survives_a_bad_file_the_same_way(tmp_path):
    """The chains half owes the same guarantee as the quotes half, and symmetry is not proof.

    The two loops are written alike and fail alike, which is exactly why each needs its
    own case. Deleting the catch on this loop alone leaves the whole suite green when only
    the quotes side is covered, so the chains side would ship its crash path intact.

    With no fill fetcher wired, a healthy ticker's option close records a refusal. That
    refusal is what shows the run reached OK at all after DRIFT raised.
    """
    _drifted_segment(tmp_path, "chains", "DRIFT", DAY)

    guard = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 20)), [("DRIFT", True), ("OK", True)])
    outcome = guard.run(DAY)

    assert outcome.problems == ("chains/DRIFT: 1 unreadable (1 drifted)",), (
        "the bad ticker was not named"
    )
    # Both are refused for want of a fetcher, DRIFT included. That it reaches the fill
    # path at all is the point: an unreadable segment names a problem here and does not
    # call the close off, because the fill is the only thing that can still rescue it.
    assert outcome.refused == ("DRIFT: no fill fetcher", "OK: no fill fetcher"), outcome.refused
    assert set(outcome.unobserved) == {"DRIFT", "OK"}, "the quotes half was collateral damage"


def test_an_empty_segment_reads_as_absent_rather_than_unreadable(tmp_path):
    """A file created and never written to holds nothing, so it hides nothing.

    ``SegmentWriter`` opens with ``O_CREAT|O_EXCL`` and fsyncs the directory entry before
    any schema bytes land, so a process killed in between leaves a durably zero-byte
    segment, and a ``KeepAlive`` crash loop makes them in quantity. That makes this the
    likeliest bad file in the lake rather than an exotic one.

    Counting it unreadable would have withheld the option close's refetch, and the window
    shuts at close+5 with compaction sealing the day ten minutes later. Absent is not a
    softer reading of the same thing, it is the accurate one: the file holds no batches,
    so nothing in it can contradict what the fill writes.
    """
    directory = LakePaths(tmp_path).segment_dir(journal.CHAINS_SURFACE, "SPY", DAY)
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "20260902T161500000000-1.arrows").write_bytes(b"")

    asked: list[str] = []

    def fill(ticker: str, slot: datetime) -> capture.FillResult:
        asked.append(ticker)
        return _captured("2026-09-18")

    guard = _guard(tmp_path, _clock(et(2026, 9, 2, 16, 20)), [("SPY", True)], fill=fill)
    outcome = guard.run(DAY)

    assert asked == ["SPY"], "an empty file called off the only thing that could rescue the close"
    assert outcome.filled == ("SPY",), outcome
    assert outcome.problems == (), "an empty file was reported as damage rather than absence"
