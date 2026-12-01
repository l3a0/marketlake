"""The calendar seam, real side. The ExchangeCalendar adapter over the real
``exchange_calendars`` library. The expected times come from known 2026 NYSE
sessions. These assertions name times in the test, which is exactly where naming a
time is allowed."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import pandas as pd
import pytest

from lake.calendar import OPTION_CLOSE_OFFSET, Calendar, ExchangeCalendar, NotASession

REGULAR = date(2026, 8, 24)  # a plain Monday
EARLY_CLOSE = date(2026, 11, 27)  # the day after Thanksgiving
GOOD_FRIDAY = date(2026, 4, 3)  # a holiday that is not a federal holiday
CHRISTMAS = date(2026, 12, 25)
WEEKEND = date(2026, 8, 22)  # a Saturday


@pytest.fixture
def real() -> ExchangeCalendar:
    return ExchangeCalendar()


def test_real_regular_session_open_and_close(real: ExchangeCalendar):
    assert real.is_session(REGULAR) is True
    assert real.is_early_close(REGULAR) is False
    opened = real.session_open(REGULAR)
    closed = real.session_close(REGULAR)
    assert (opened.hour, opened.minute) == (9, 30)
    assert (closed.hour, closed.minute) == (16, 0)


def test_real_option_close_trails_the_equity_close(real: ExchangeCalendar):
    assert real.option_close(REGULAR) == real.session_close(REGULAR) + OPTION_CLOSE_OFFSET
    option_close = real.option_close(REGULAR)
    assert (option_close.hour, option_close.minute) == (16, 15)


def test_real_early_close_is_short(real: ExchangeCalendar):
    assert real.is_session(EARLY_CLOSE) is True
    assert real.is_early_close(EARLY_CLOSE) is True
    closed = real.session_close(EARLY_CLOSE)
    option_close = real.option_close(EARLY_CLOSE)
    assert (closed.hour, closed.minute) == (13, 0)
    assert (option_close.hour, option_close.minute) == (13, 15)


def test_real_regular_close_is_the_session_close_on_a_regular_day(real: ExchangeCalendar):
    """The regular schedule's close, which is the equity close when nothing shortens the day."""
    assert real.regular_close(REGULAR) == real.session_close(REGULAR)
    closed = real.regular_close(REGULAR)
    assert (closed.hour, closed.minute) == (16, 0)
    assert closed.utcoffset() == timedelta(hours=-4)


def test_real_regular_close_stays_at_four_on_an_early_close(real: ExchangeCalendar):
    """Marketlake #1052: the vendor clips a minute reply here, not at the early close.

    2026-11-27 is in standard time, so the regular close is 21:00 UTC and the early close 18:00.
    """
    closed = real.regular_close(EARLY_CLOSE)
    assert (closed.hour, closed.minute) == (16, 0)
    assert closed == datetime(2026, 11, 27, 21, 0, tzinfo=UTC)
    assert real.session_close(EARLY_CLOSE) == datetime(2026, 11, 27, 18, 0, tzinfo=UTC)


def test_real_regular_close_reads_the_schedule_entry_in_force_and_its_offset(
    real: ExchangeCalendar,
):
    """XNYS carries one undated 16:00 entry and no offset, so this drives the rest of the rule.

    The schedule here changes on 2026-11-27 itself, from 15:00 to 16:00, and closes the day after
    the session. 16:00 Eastern on 2026-11-28 is 21:00 UTC.
    """
    from datetime import time
    from types import SimpleNamespace

    real._cal = SimpleNamespace(
        is_session=lambda session: True,
        close_times=((None, time(15, 0)), (pd.Timestamp("2026-11-27"), time(16, 0))),
        close_offset=1,
        tz="America/New_York",
    )
    assert real.regular_close(EARLY_CLOSE) == datetime(2026, 11, 28, 21, 0, tzinfo=UTC)
    assert real.regular_close(date(2026, 11, 26)) == datetime(2026, 11, 27, 20, 0, tzinfo=UTC)

    real._cal = SimpleNamespace(
        is_session=lambda session: True,
        close_times=((pd.Timestamp("2026-12-01"), time(16, 0)),),
        close_offset=0,
        tz="America/New_York",
    )
    with pytest.raises(ValueError, match="before every regular close"):
        real.regular_close(EARLY_CLOSE)


@pytest.mark.parametrize("day", [GOOD_FRIDAY, CHRISTMAS, WEEKEND])
def test_real_non_sessions(real: ExchangeCalendar, day: date):
    assert real.is_session(day) is False
    assert real.is_early_close(day) is False
    with pytest.raises(NotASession):
        real.session_open(day)
    with pytest.raises(NotASession):
        real.option_close(day)
    with pytest.raises(NotASession):
        real.regular_close(day)


def test_real_calendar_satisfies_the_protocol(real: ExchangeCalendar):
    assert isinstance(real, Calendar)
