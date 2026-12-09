"""The daemon loop: the market-hours resident that fires the capture cycle.

The capture primitive in ``lake.capture`` runs one cycle and returns. This module is the
loop that calls it once a minute across a trading session. It is the long-lived daemon
the design names, kept running by the host's service manager: launchd, macOS's built-in
one, on the Mac, and systemd on a Linux VM. Under launchd's ``KeepAlive`` or systemd's
``Restart=always`` an exiting process is restarted within seconds, so a daemon that
exited at the close would relaunch-loop all night. This loop therefore never exits on its
own. Outside the capture window it idles and keeps ticking.

The service manager also keeps what the daemon prints, which this module calls the daemon's
log: two files launchd writes on the Mac, one for stdout and one for stderr, and the unit's
journal on Linux, read with ``journalctl -u``. Each host's restart script names it.

Each minute the loop does three things, in order.

1. **Align to the minute top.** It waits through the injected clock until the next
   whole minute, and waits again if it wakes short of it. While it waits, it hands each
   cycle still in flight to the observer hook as that cycle finishes. The wait is computed
   from the clock's own ``now``, never from the wall clock, so a test with a manual clock
   steps the loop deterministically and a sleep costs no real time.
2. **Consult the session clock.** ``SessionClock.phase`` says where the current minute
   sits in the session. The capture window is the open through the option close. Off it
   the loop idles.
3. **Start one cycle** on a thread of its own, through the injected cycle runner, for the
   minute the loop read and stamped with the two provenance tags the loop owns. The loop
   does not wait for it. Each cycle builds its own vendor and pool and files under its
   own minute, so a slow request in one minute costs no other minute anything
   (marketlake #565).

Six hooks let the loop-coupled deliverables plug in without touching the loop. Each
has a no-op default, so the loop ships standalone.

- ``on_start(slot)`` is called exactly once, before the first tick, with the minute the
  daemon started in. Startup gap-marking (D10) plugs in here. Gap-marking writes an
  explicit marker row for each minute a dead daemon missed, so the gap is recorded rather
  than silently absent.
- ``on_tick(slot)`` is handed every minute the loop sees, session or not. D14's power
  assertion and D13's idle heartbeat plug in here, because each needs a minute the loop is
  awake for rather than a minute it captures on.
- ``close_tag_for(slot)`` is asked, once per capture slot, what ``close_tag`` the minute
  carries. The close-tag decision (D11) plugs in here: ``spot_close`` at the equity close
  and ``option_close`` at the option close. The default answers ``None``.
- ``on_cycle(slot, result)`` is handed each cycle's ``CycleResult`` once the cycle
  finishes, on the loop thread and in slot order. The watchdog (D13), which counts
  consecutive session minutes without a durable data cycle, plugs in here. So does the
  schema-drift observer, which reads the columns the parser refused off the same result
  and pages when a vendor retype starts, and the partial-loss detector, which pages when
  chains keep losing some of their windows while still landing data (marketlake #553).
- ``on_skipped(slots)`` is handed the capture slots the loop missed, in order, when the
  loop thread itself woke late, inside the tick that found them. The same gap-marking
  writer plugs in here, so a slot the loop slept through is recorded rather than left a
  hole.
- ``on_missed(slots)`` is handed the same slots again, once every cycle that started
  before the stall has reached ``on_cycle``. The watchdog charges a stall here, because
  it counts minutes in slot order. Added by marketlake #644.

Two provenance tags ride every row of a cycle. The loop is the first piece that consults
the session clock per minute, so it is the piece that stamps them.

- ``close_tag`` is whatever ``close_tag_for`` answered for the slot.
- ``session_phase`` is ``post_equity_close`` on a slot past the equity close and at or
  before the option close. Those are the minutes when the options still trade but the
  underlying has closed. Every other row carries null.

The daemon holds no expiration state and no cached plan. The production cycle runner
reloads the config, the roster, the token, and the chain plan on every call, so a nightly
plan rewrite takes effect the next minute and a re-auth is picked up the next cycle. The
token is the one input that can outlive a call. A refreshed token whose write to
``token.json`` failed stays in the process, and each cycle uses it while it is newer than
the file (marketlake #860). A re-auth writes a later mint time, so it still wins the next
cycle.

A slow cycle never delays or shifts a later sample, because the loop never waits for one
cycle before firing the next. A cycle ends when its own requests are done, or at the bound
``lake.capture`` puts on them (marketlake #597). What the loop can still miss is a minute
its own thread was not awake for: the machine slept, the process was suspended, the wall
clock jumped, or a tick's hooks ran past the next top. The loop then aligns to the next
minute top from wherever the clock stands. The minutes it missed fire no cycle and are
never caught up. They must still be recorded. The design counts completeness from
rows, never from holes, and the loop is the only piece that can see the skip. So the loop
keeps the slot of the previous tick. On each tick of a session date it walks the minutes
strictly between that slot and the current one, keeps the ones inside the capture window,
the open through the option close, and hands them to ``on_skipped``. Under normal cadence
the two slots are adjacent and nothing is reported. The memory covers every tick, not only
the ones that fired a cycle, and it spans days. Within one incarnation the loop reports
every capture slot it slept through, across as many session days as the stall covered. A
lid closed Monday afternoon and opened Tuesday morning reports Monday's tail and Tuesday's
head. Non-session days contribute nothing, and a night jump that touches no capture slot
reports nothing. A restart seeds the memory from one read of the minute the daemon starts
in, and hands that same minute to ``on_start``. Startup gap-marking owns every owed minute
through it, and the loop owns every minute after it. So the two writers never overlap: the
loop reports what it slept through while alive, and startup marking reports what happened
while it was dead. One read rather than two, because a second read can fall past a minute
top the first did not, and both writers would then claim that minute.

An ``on_cycle`` that runs past the top while the loop waits is the one hook that skips
nothing. The loop reads its slot as soon as the hook returns, so that minute's cycle fires
late, with that much less of its bound left. A minute is skipped only when the hook also
runs past the top after it.

The loop's other state is the queue of cycles still in flight, in slot order. It exists
only while cycles run, and a restart that loses it loses those minutes' cycles, which the
successor's startup marking records like any other minute a dead daemon missed. The loop
keeps neither the expiration set nor the chain plan, because the cycle reads the plan
fresh from its file and the expiration set off the journal on its failure path.

Results reach ``on_cycle``, and stalls reach ``on_missed``, in slot order, because four
readers on the loop thread count minutes in order.

1. The watchdog counts consecutive session minutes and rolls its counters on the session
   date, so a later minute seen first would reset a counter the earlier one should raise.
2. The out-of-span line remembers the previous set and prints when it changes, so a later
   cycle seen first would print one change twice (marketlake #554).
3. The watchdog charges a stall against the out-of-span set the last cycle named
   (marketlake #570).
4. The partial-loss detector keeps each chain's partial minutes in arrival order and drops
   them from the front as they age out of its window, so a later minute seen first would
   hold an older one past its window (marketlake #553).

So the loop hands on only from the front of the queue, and a later cycle that finished
first waits for the earlier one. A stall joins the same queue. A tick with skipped slots
puts an entry holding them behind the cycles already in flight, and that entry goes to
``on_missed`` when it reaches the front. So the cycle that ran before a stall reaches the
watchdog ahead of the stall's minutes. Handed on after them, a cycle that landed data
resets the counters the stall raised, and the next failing minute pages nothing.

The tick itself waits for none of those cycles, so the minute's cycle still starts at its
top. A cycle past its bound can still be waiting on the lake-root lock for its manifest
append. On 2026-10-05 a tick that waited for every cycle in flight sat behind cycles
queued on that lock from 13:26 to 13:36 ET and started no cycle meanwhile (marketlake
#644).

``on_missed`` runs on the loop thread as soon as the stall's entry reaches the front of
the queue, wherever the loop hands on. That is one of four places.

1. Inside the tick that found the stall, before ``on_tick``, when nothing ahead of the
   stall is still in flight, or when the tick is at or past close+5 and waits for every
   cycle, as the next paragraph says.
2. While the loop waits for a later minute top, after the minute's cycle has started.
3. Inside a later tick, before that tick's ``on_tick``.
4. In the wait for every cycle in flight when the loop leaves.

One kind of tick does wait for every cycle in flight, and hands each on, before any hook
runs: a tick at or past its day's close+5 deadline, the moment the close+5 guard is
dispatched at. The guard refills an option close only when no data row holds it, so a
guard that ran ahead of a 16:15 cycle still writing would fetch a second close. No capture
slot starts at or after close+5, so this wait never delays a capture start. It is not
always short. A 16:15 cycle queued on the lake-root lock holds it, and the guard behind
it, past the guard's own deadline, and the guard then refuses its fill (marketlake #650).

Inside a tick ``on_tick`` still runs before ``on_skipped``, and both run before the
minute's cycle starts. The close+15 compaction's one-tick wait relies on that order.

A cycle that raises propagates out of the loop once it reaches the front of the queue. The
loop first waits for every other cycle in flight and hands none of them on, so their rows
are whole on disk and the successor's startup marking reads them as recorded. The price is
that the process exits up to one bound plus one transport timeout after the raise. Most of
that delay would come anyway, since the interpreter joins a cycle's pool threads at exit.
The production entry reloads config and the token per cycle, so a raise there means a
broken machine, not a vendor hiccup, and the loop has no channel of its own to report it.
A token file that cannot be read is the exception: the cycle records every surface as a
``token_file_unreadable`` gap instead of raising. Under ``token_store: store`` or an
unknown value, the daemon then pulls the token parameter on it (marketlake #702).
The process exits non-zero, the service manager logs it and relaunches it, and the
successor's startup gap-marking records the minutes lost. A vendor failure never reaches
here: the cycle resolves it into gap rows and returns normally.

Leaving the loop through ``should_continue`` waits for every cycle in flight and hands each
on. The daemon never leaves that way, and every test of the loop does.

The launchd plist that runs the daemon is deliberately not here. It is D14's.

Nothing is pinged or backed up per minute, unlike the slice-1 runner, with two exceptions.
The two session-relative jobs the loop dispatches own the rest. The close+15 compaction
seals the day, syncs the lake to the backup target except on a ``shadow`` host, and pings
the ``compaction`` check, once a day. The exceptions are these.

1. The dead-man ping, which reports that the daemon is running rather than that anything
   landed.
2. The live upload in ``lake.live_upload`` (marketlake #943), which sends each quotes
   segment to the bucket as its manifest entry lands, on a primary with a bucket target.
   Three things make it safe beside capture.

   1. It runs on a thread of its own, so no cycle and no hook waits on a request.
   2. It takes no lock, because it reads ``manifest.jsonl`` read-only.
   3. It sends nothing the nightly upload relies on. Its keys sit under a sibling prefix,
      and it never sends ``manifest.jsonl``.

   Its alarm rides ``on_tick``, on the loop thread, so a thread that dies is still
   reported.
"""

from __future__ import annotations

import argparse
import sys
import threading
from collections import deque
from collections.abc import Callable, Sequence
from concurrent.futures import Future
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Protocol

from lake import control_plane, outbox, partial_loss, token_store
from lake.alert import REFUSED, Message, Publisher, Transport
from lake.bucket import connect as bucket_connect
from lake.calendar import MARKET_TZ, Calendar, ExchangeCalendar, NotASession
from lake.capture import (
    CycleResult,
    FillResult,
    fill_option_close_from_config,
    run_cycle_from_config,
)
from lake.capture_spans import CaptureSpans, CaptureSpansError, spans_path
from lake.clock import Clock, SystemClock
from lake.close_guard import CloseGuard
from lake.close_guard import GuardOutcome as CloseGuardOutcome
from lake.config import Config, ConfigError, input_errors_exit, load_config
from lake.control_plane import (
    AssertionHolder,
    AssertionRunner,
    holiday_compaction_moment,
    read_token_mint,
)
from lake.deadman import CAPTURE_SLUG, DeadMan
from lake.gap import GapMarker, MarkingReport, surfaces_for
from lake.journal import CHAINS_SURFACE
from lake.live_upload import LiveUpload, NotStarted, UploadAlarm, not_started_message
from lake.live_upload import prepare as prepare_live_upload
from lake.metadata import stamp_assertion_pid, stamp_cycle, stamp_ping
from lake.paths import default_token_path
from lake.reference_read import read_or_none
from lake.report import write_close_guard
from lake.runner import Pinger
from lake.schema_drift import SchemaDriftObserver
from lake.schema_drift import page as page_schema_drift
from lake.schema_versions import check_running_version
from lake.security_master import SecurityMaster, SecurityMasterError, master_path
from lake.session import (
    CAPTURE_PHASES,
    TICK,
    SessionClock,
    SessionDispatch,
    SessionPhase,
    missed_slots,
    skipped_slots,
)
from lake.tickers import Roster, TickersError, load_tickers
from lake.watchdog import TOKEN_DEAD, Page, Surface, Watchdog, whole_daemon_cause

# The loop's cadence: one tick per minute, on the minute top.

# The step of the day-walk a multi-day stall is accounted by.


# Starts the close+15 compaction. The real one spawns ``python -m lake.compact``. A test
# injects a callable that records the arguments. It mirrors ``AssertionRunner``, which is
# how this loop already spawns ``caffeinate``, but unlike that one it is required rather
# than defaulted: a caller who forgot it would run a real compaction over whatever config
# the daemon was pointed at.
CompactionRunner = Callable[[Sequence[str]], object]

# Starts one ``python -m lake.token_store pull`` while capture is down on a dead token
# (marketlake #702). It is shaped like ``CompactionRunner`` and required for the same
# reason: a caller who forgot it would read the real token parameter and write a real
# ``token.json``. ``None`` is the host that pulls nothing, which is any host whose
# ``token_store`` is ``file`` or ``both``.
PullRunner = Callable[[Sequence[str]], object]

# How far apart two pulls spawned in one auth death must be, measured in slots. A pull's
# SSM client gives up after about two minutes, three attempts of a 10-second connect and a
# 30-second read, so two spawns from this daemon do not overlap.
PULL_SPACING = timedelta(minutes=5)

# Builds the live upload's client and hands back the upload, a ``NotStarted`` naming why a
# host that should run one could not, or ``None`` on a host that runs none (marketlake #943).
# The real one is ``live_upload.prepare`` over ``bucket.connect``. It is required for the
# reason ``CompactionRunner`` is: a caller who forgot it would PUT a throwaway lake's
# segments to whatever bucket the config named. ``None`` starts no upload, which is what
# every test passes unless it is about the upload.
LiveUploadStarter = Callable[[Config, Clock], LiveUpload | NotStarted | None]


class CycleRunner(Protocol):
    """Runs one capture cycle for the loop's slot, stamped with its two provenance tags.

    All three are passed by keyword. ``slot`` is the minute the loop decided, and the
    cycle files every row under it rather than reading the clock for a minute of its own.
    Two reads can straddle a minute top, and then the rows land under one minute while
    the tags were chosen for another (marketlake #572). In production this is a closure
    over ``run_cycle_from_config``. A test injects a fake that records the call.
    """

    def __call__(
        self, *, slot: datetime, close_tag: str | None, session_phase: str | None
    ) -> CycleResult: ...


# -- the six hooks -----------------------------------------------------------


def _no_start(slot: datetime) -> None:
    """The default startup hook. Nothing runs before the first tick."""


def _no_close_tag(slot: datetime) -> str | None:
    """The default close-tag hook. No minute carries a tag until D11 plugs in."""
    return None


def _ignore_cycle(slot: datetime, result: CycleResult) -> None:
    """The default cycle observer. The result is dropped."""


def _ignore_skipped(slots: list[datetime]) -> None:
    """The default skipped-slot hook. Bare hooks record nothing, so the slots stay holes."""


def _ignore_missed(slots: list[datetime]) -> None:
    """The default missed-slot hook. Bare hooks charge no counter for a stall."""


def _ignore_tick(slot: datetime) -> None:
    """The default tick observer. It fires every minute, session or not."""


@dataclass(frozen=True)
class DaemonHooks:
    """The six seams the loop-coupled deliverables plug into.

    Every field is a callable with a no-op default, so ``DaemonHooks()`` is a complete,
    standalone set. ``slot`` in each signature is the snap slot, the Eastern-time minute
    the cycle fired for, as ``SessionClock.snap_slot`` reports it. The one exception is
    ``on_start``, whose ``slot`` is the minute the daemon started in, the same value the
    loop seeds its previous slot with. ``slots`` in ``on_skipped`` are the capture slots
    the loop missed, in order, the same kind of value. ``on_missed`` is handed the same
    slots once the cycles that started before the stall have reached ``on_cycle``, so the
    watchdog, which rides it, sees every minute in slot order.
    """

    on_start: Callable[[datetime], None] = _no_start
    on_tick: Callable[[datetime], None] = _ignore_tick
    close_tag_for: Callable[[datetime], str | None] = _no_close_tag
    on_cycle: Callable[[datetime, CycleResult], None] = _ignore_cycle
    on_skipped: Callable[[list[datetime]], None] = _ignore_skipped
    on_missed: Callable[[list[datetime]], None] = _ignore_missed


# -- the loop ------------------------------------------------------------------


def next_minute_top(now: datetime) -> datetime:
    """The next minute top after ``now``. Always later than ``now``.

    Flooring ``now`` to the minute and adding one minute gives the next top. An instant
    already on a top waits a full minute, so the loop never fires twice for one slot.
    Zeroing the seconds and microseconds is flooring, the one time-of-day construction
    the calendar-seam scanner allows outside the calendar module.
    """
    return now.replace(second=0, microsecond=0) + TICK


@dataclass(frozen=True)
class _Missed:
    """A stall's place in the queue: the capture slots one tick found missed, in order."""

    slots: tuple[datetime, ...]


# The cycles still in flight, oldest first, each with the slot it was fired for, and
# between them the stalls waiting for the cycles ahead of them to be handed on.
_InFlight = deque[tuple[datetime, "Future[CycleResult | _Missed]"]]


def _missed_entry(slots: list[datetime]) -> Future[_Missed]:
    """An entry already settled with ``slots``, for the back of the queue.

    Settled, so a stall never holds up the hand-on. It goes to ``on_missed`` as soon as
    every cycle ahead of it has gone to ``on_cycle``, and the waits that look at the
    front of the queue return at once for it.
    """
    future: Future[_Missed] = Future()
    future.set_running_or_notify_cancel()
    future.set_result(_Missed(tuple(slots)))
    return future


def _start_cycle(
    cycle_runner: CycleRunner,
    *,
    slot: datetime,
    close_tag: str | None,
    session_phase: str | None,
) -> Future[CycleResult]:
    """Start one cycle on a thread of its own and return the future it settles.

    A thread per cycle rather than a place in a shared executor. An executor with a cap
    would queue a minute's cycle behind cycles still finishing their writes, which is the
    wait this module exists not to have. The bound on each request keeps the count small
    on an ordinary day, about two at once. It does not bound a cycle's tail. Each cycle
    takes the lake-root lock for its manifest append. On 2026-10-05 the holds grew under
    load, later cycles queued behind them, and 33 cycles were in flight at the peak
    (marketlake #644). Nothing pauses new cycles while such a queue drains, and each
    queued cycle keeps its vendor's sockets until it returns (marketlake #651).

    The thread is not a daemon thread, so an exit waits for the cycle's writes rather than
    cutting them off. Anything the cycle raises is kept on the future and raised again on
    the loop thread, where a raising cycle has always ended the process.
    """
    future: Future[CycleResult] = Future()
    future.set_running_or_notify_cancel()

    def run() -> None:
        try:
            result = cycle_runner(slot=slot, close_tag=close_tag, session_phase=session_phase)
        except BaseException as exc:  # noqa: BLE001 - raised again on the loop thread
            future.set_exception(exc)
        else:
            future.set_result(result)

    threading.Thread(target=run, name=f"cycle {slot.isoformat()}", daemon=False).start()
    return future


def _settle(clock: Clock, future: Future[CycleResult | _Missed]) -> None:
    """Wait for ``future`` to finish, however long that takes."""
    while not future.done():
        clock.wait([future], None)


def _hand_on(
    in_flight: _InFlight,
    clock: Clock,
    hooks: DaemonHooks,
    *,
    drain: bool,
) -> None:
    """Hand on every finished entry at the front of the queue, oldest first.

    A cycle goes to ``on_cycle``, and a stall's missed slots go to ``on_missed``. A cycle
    still running at the front stops the hand-on, because a later entry cannot go before
    it. With ``drain`` the loop waits for it instead, and so waits for every cycle in
    flight. A cycle that raised, once it reaches the front, waits for every other cycle in
    flight, hands none of them on, and raises.
    """
    while in_flight:
        slot, future = in_flight[0]
        if not future.done():
            if not drain:
                return
            _settle(clock, future)
        exc = future.exception()
        if exc is not None:
            for _slot, other in in_flight:
                _settle(clock, other)
            raise exc
        in_flight.popleft()
        result = future.result()
        if isinstance(result, _Missed):
            hooks.on_missed(list(result.slots))
        else:
            hooks.on_cycle(slot, result)


def _wait_for_top(
    clock: Clock,
    top: datetime,
    in_flight: _InFlight,
    hooks: DaemonHooks,
) -> None:
    """Wait through ``clock`` until it reads ``top`` or later, handing on entries as they finish.

    It waits on the front of the queue alone. A later cycle cannot be handed on before the
    front, and a wait on a set that holds a finished cycle returns at once, so waiting on
    the whole queue would spin. With nothing in flight it sleeps.

    It never returns short of ``top``. ``SystemClock`` times its sleep and its wait on the
    monotonic timer, while ``now`` reads the wall clock, so a wait computed from the wall
    clock can end a few milliseconds short of its top. A sleep did twice on 2026-09-11. A
    loop that read its slot there took the minute it had already served, and at a session
    boundary that loses the open minute or moves a close tag onto the wrong minute
    (marketlake #572). So ``now`` is read again after every wait, and a clock still short of
    the top waits the remainder. A wait that overshoots returns as it is. The remainder has
    no bound, so a wall clock stepped backward waits until it reaches the top again.
    """
    while True:
        _hand_on(in_flight, clock, hooks, drain=False)
        now = clock.now()
        if now >= top:
            return
        if in_flight:
            clock.wait([in_flight[0][1]], top)
        else:
            clock.sleep((top - now).total_seconds())


def _at_or_past_close_guard(session_clock: SessionClock, slot: datetime) -> bool:
    """Whether ``slot`` is at or past its day's close+5 deadline. Never on a non-session day.

    That deadline is the moment ``SessionDispatch`` fires the close+5 guard at, so a tick
    that answers yes is one whose ``on_tick`` may run the guard.
    """
    try:
        return slot >= session_clock.bounds(slot.date()).option_close_deadline
    except NotASession:
        return False


def _forever() -> bool:
    """The default ``should_continue``. The production loop never stops on its own."""
    return True


def run_loop(
    session_clock: SessionClock,
    cycle_runner: CycleRunner,
    *,
    clock: Clock,
    hooks: DaemonHooks | None = None,
    should_continue: Callable[[], bool] = _forever,
) -> None:
    """Run the market-hours loop until ``should_continue`` says stop.

    Before the first tick, read the snap slot once, remember it as the previous tick's
    slot, and hand it to ``on_start``, which fires once. One read, for the reason step 2
    gives for the tick: a second read can fall past a minute top the first did not, and
    startup marking and ``on_skipped`` would then both claim that minute. Then each
    iteration:

    1. Wait through the clock until the next minute top, computed from ``clock.now``, and
       wait again while the clock still reads short of it. While waiting, hand each cycle
       in flight to ``on_cycle`` as it finishes, oldest first, and each stall queued
       behind them to ``on_missed``. The top is never earlier
       than the minute after the previous tick's slot, so a wall clock stepped backward,
       during the wait or during a tick, makes the loop wait rather than serve a minute it
       already served.
    2. Read the snap slot once and take its phase with ``phase_at``. One read, because two
       reads can fall on either side of a minute top when a long wait lands just before
       one, and the loop would then decide capture on one minute and serve another.
    3. When the tick has capture slots missed since the previous tick to report, across
       days if the loop slept that long, put an entry holding them at the back of the
       queue. Then hand on every finished entry at the front of the queue. The tick does
       not wait for a cycle still running, so the stall reaches ``on_missed`` after the
       cycles ahead of it, whenever they finish.
    4. When the slot is at or past its day's close+5 deadline, wait for every cycle in
       flight and hand each on.
    5. Hand the slot to ``on_tick``. It fires every minute, session or not, because the
       power assertion the control plane holds is owed on holidays too.
    6. Hand the missed slots to ``on_skipped``, still after ``on_tick``, then remember this
       tick's slot.
    7. Off the capture window, idle: nothing else runs this tick.
    8. On a capture slot, ask ``close_tag_for`` for the minute's tag, derive
       ``session_phase`` from the phase, and start one cycle for the slot with both on a
       thread of its own. The loop does not wait for it. The cycle files under this slot
       rather than a minute of its own, so a hook that runs past the next top cannot move
       its rows.

    ``should_continue`` is checked at the top of each iteration. It defaults to forever.
    A test binds it to a manual clock to bound a simulated session. Leaving the loop
    waits for every cycle in flight and hands each on. A cycle that raised ends the loop
    when it reaches the front of the queue, after every other cycle in flight finishes,
    and none of those is handed on.
    """
    hooks = hooks if hooks is not None else DaemonHooks()
    in_flight: _InFlight = deque()
    # The slot of the previous tick, seeded before ``on_start`` runs so the handoff
    # between startup marking and the loop is exact rather than a matter of timing.
    # The seed is handed to ``on_start`` rather than read again there, and startup
    # marking bounds itself at this same minute plus one. A second read could land a
    # minute later and mark that minute ``daemon_dead`` while the first tick hands it to
    # ``on_skipped`` as ``slot_overrun``, two rows for one minute. If the pass then
    # outlives its minute, the first tick lands later than that bound and the minutes
    # in between belong to neither producer. Seeding here hands them to ``on_skipped``,
    # which is true to what happened: the daemon was alive and busy. Seeding also costs
    # nothing when the pass is quick, because adjacent slots yield no missed minutes.
    last_slot = session_clock.snap_slot()
    hooks.on_start(last_slot)
    while should_continue():
        _wait_for_top(clock, max(next_minute_top(clock.now()), last_slot + TICK), in_flight, hooks)
        slot = session_clock.snap_slot()
        phase = session_clock.phase_at(slot)
        skipped = missed_slots(session_clock, last_slot, slot)
        if skipped:
            # Behind the cycles already in flight, so the watchdog sees each of them before
            # the stall, and the tick waits for none of them (marketlake #644).
            in_flight.append((skipped[0], _missed_entry(skipped)))
        drain = bool(in_flight) and _at_or_past_close_guard(session_clock, slot)
        _hand_on(in_flight, clock, hooks, drain=drain)
        hooks.on_tick(slot)
        if skipped:
            hooks.on_skipped(skipped)
        last_slot = slot
        if phase not in CAPTURE_PHASES:
            continue
        close_tag = hooks.close_tag_for(slot)
        session_phase = phase.value if phase is SessionPhase.POST_EQUITY_CLOSE else None
        in_flight.append(
            (
                slot,
                _start_cycle(
                    cycle_runner, slot=slot, close_tag=close_tag, session_phase=session_phase
                ),
            )
        )
    _hand_on(in_flight, clock, hooks, drain=True)


# -- the production entry ------------------------------------------------------


def _skips_an_equity_close(session_clock: SessionClock, skipped: list[datetime]) -> bool:
    """Whether ``skipped`` includes any session day's equity close.

    Asked once per day the slots touch rather than once per slot, because an overnight
    stall hands over hundreds of slots and each lookup asks the calendar. Every skipped
    slot is a capture slot of a session day, so ``bounds`` never refuses one.
    """
    missed = set(skipped)
    return any(
        session_clock.bounds(day).equity_close in missed for day in {s.date() for s in skipped}
    )


def _past_close_plus_five(session_clock: SessionClock, slot: datetime) -> bool:
    """Whether ``slot`` falls after its day's close+5 deadline, where the fill is refused.

    A day the calendar refuses owes no guard run at all, so it counts as past.
    """
    try:
        return slot > session_clock.bounds(slot.date()).option_close_deadline
    except NotASession:
        return True


def _report(report: MarkingReport, pass_name: str) -> None:
    """Print what a marking pass did, so a pass that failed is not silent.

    The daemon's log, which the service manager captures from stderr, is the only place a
    startup pass can be seen from. A pass that marked the right thing, one that marked
    nothing because a segment could not be read, and one that stopped at the walk-back
    cap all look identical on disk. Only the quiet case stays quiet: a pass with rows
    and no findings prints nothing, so the ordinary restart adds no noise.
    """
    if not report.problems and not report.truncated:
        return
    parts = [f"gap {pass_name}: rows={report.rows}"]
    if report.truncated:
        parts.append(f"truncated={','.join(report.truncated)}")
    if report.problems:
        parts.append(f"problems={'; '.join(report.problems)}")
    print(" ".join(parts), file=sys.stderr)


# How many of the tickers the spans leave out the page names before it counts the rest.
# The body has a byte budget, and a spans file restored from an old backup can leave out
# most of the roster at once.
_OUT_OF_SPAN_NAMED = 4


def _out_of_span_body(page: Page) -> str:
    """What the out-of-span page says: how many, for how long, and which.

    It names up to ``_OUT_OF_SPAN_NAMED`` tickers and counts the rest. The cause page, the
    sampler page and the folded lake writes page leave their names out. The cause page
    fires only when every surface failed, every quotes ticker the sampler page leaves out
    pages some other way, and a refused write is a fact about the disk rather than about
    the tickers it refused. This set is part of the roster, so the names say which part. Like the
    ``capture:`` line it names the possible causes and prescribes no repair, because
    re-running ``retire`` or ``onboard`` is the wrong repair for some of them. It carries
    no class, since nothing was attempted for these tickers, and no dead-man follow-on,
    since the tickers still captured keep the dead-man fed.
    """
    names = ", ".join(page.tickers[:_OUT_OF_SPAN_NAMED])
    rest = len(page.tickers) - _OUT_OF_SPAN_NAMED
    if rest > 0:
        names = f"{names} and {rest} more"
    # The minutes are the longest any of them has been out, since the set folds tickers
    # that left at different times. The log's line names every one, past the cap.
    return (
        f"{len(page.tickers)} enabled ticker(s) outside every capture span, the longest "
        f"for {page.minutes} session minutes, so not captured: {names}. A retire, onboard "
        "or rejoin that stopped midway leaves this, and so does a spans file that no "
        "longer matches the lake. The daemon log's capture: lines name each change"
    )


class _OutOfSpanLine:
    """Say which enabled tickers the capture spans left out, when that changes.

    A cycle names them in ``CycleResult.out_of_span``. Nothing fetches for them, and when
    they are every enabled ticker the dead-man goes unfed, so healthchecks pages with a
    body that names no cause (marketlake #554). This line is where the cause is read.

    Three rules place it.

    1. **It prints on a change, and once a session.** A line a cycle would be about 400 a
       session for one standing state. But the dead-man pages again every morning while
       the state stands, so the line also prints at the first cycle of each session date
       that still has tickers left out, the rollover the watchdog keys its counters on.
    2. **It lives here, not in the cycle.** The previous set is state that outlives a
       cycle, and ``run_cycle_from_config`` rebuilds everything every minute. ``on_cycle``
       sees the cycles in slot order, so a change is a change once.
    3. **It never raises.** ``run_loop`` wraps no hook, so a ``print`` that raises on a
       full log volume would end the daemon. A line that cannot be written is dropped.

    When only some enabled tickers are left out, the watchdog pages them once they pass
    its threshold, and that page names the same causes (marketlake #570). This line still
    carries what the page cannot: every ticker past the page's cap of four, and when each
    change happened.

    It prescribes no repair. The files cannot tell a retire that stopped midway, which
    owes nothing, from an onboard or a rejoin that stopped midway, or a spans file that
    no longer matches the lake, which owe every minute. Re-running either command is the
    wrong repair for one of them.
    """

    def __init__(self) -> None:
        self._last: tuple[str, ...] = ()
        self._day: date | None = None

    def observe(self, slot: datetime, out_of_span: tuple[str, ...]) -> None:
        day = slot.astimezone(MARKET_TZ).date()
        changed = out_of_span != self._last
        new_session = bool(out_of_span) and day != self._day
        self._last = out_of_span
        if not changed and not new_session:
            return
        self._day = day
        try:
            print(self._line(slot, out_of_span), file=sys.stderr)
        except Exception:  # noqa: BLE001 - a lost line must never end the daemon
            pass

    @staticmethod
    def _line(slot: datetime, out_of_span: tuple[str, ...]) -> str:
        if not out_of_span:
            # Not "inside a span again". The set also empties when a missing master or
            # spans file widens the roster, and when the last enabled ticker is retired,
            # and neither puts a ticker back inside a span.
            return (
                f"capture: {slot.isoformat()}: no enabled ticker is left out by the capture spans"
            )
        return (
            f"capture: {slot.isoformat()}: {len(out_of_span)} enabled ticker(s) outside every "
            f"capture span, so not captured: {', '.join(out_of_span)}. A retire, onboard or "
            "rejoin that stopped midway leaves this, and so does a spans file that no longer "
            "matches the lake"
        )


def _master_reader(lake_root: Path | str, clock: Clock) -> Callable[[], SecurityMaster | None]:
    """A reader that returns the security master as it stands, or ``None``.

    The master answers when a ticker came into scope, and onboarding writes it while the
    daemon runs. A copy loaded at daemon start therefore cannot place the one ticker the
    scope clamp exists for, the one onboarded mid-session, so the clamp silently does
    nothing for exactly that case.

    ``None`` means the file is absent or unreadable, and what a caller does with that
    differs by caller. Gap marking treats it as no clamp, which only widens what gets
    marked. The close+5 guard cannot: every row it writes names a ticker, and the master
    is what turns a span's instrument id into one, so a missing master leaves it checking
    nobody and writing no marker for a close that was owed. That is a missing record, and
    it is the failure `close_guard.GuardOutcome.sources_missing` exists to put in the
    report rather than leave silent. The reader never raises, because both callers run
    from hooks ``run_loop`` does not guard.

    Read per pass rather than per ticker. The callers each read once and hand the result
    down, so one pass judges every ticker against one master.

    Absent and unreadable get the same answer and not the same silence. A master that is
    there and cannot be read prints one line through ``reference_read``, with ``clock``'s
    instant, when it first fails and when it next reads (marketlake #536).
    """
    path = master_path(lake_root)

    def read() -> SecurityMaster | None:
        return read_or_none(
            path,
            SecurityMaster.read,
            (OSError, SecurityMasterError, ValueError),
            now=clock.now,
        )

    return read


def _spans_reader(lake_root: Path | str, clock: Clock) -> Callable[[], CaptureSpans | None]:
    """A reader that returns the capture spans as they stand, or ``None``.

    The spans file says which instruments were in scope at a given minute, and onboarding
    and retiring write it while the daemon runs. Reading it per pass, not at daemon start,
    is what lets the guard see a ticker onboarded or retired mid-session.

    ``None`` means the file is absent or unreadable. The guard treats that as no ticker in
    scope, so a missing file writes no false marker. The reader never raises, because it
    runs from hooks ``run_loop`` does not guard. An unreadable file prints its line the way
    :func:`_master_reader`'s does.
    """
    path = spans_path(lake_root)

    def read() -> CaptureSpans | None:
        return read_or_none(
            path,
            CaptureSpans.read,
            (OSError, CaptureSpansError, ValueError),
            now=clock.now,
        )

    return read


def _gap_marker(
    config_path: str | Path | None,
    tickers_path: str | Path | None,
    session_clock: SessionClock,
    clock: Clock,
) -> GapMarker | None:
    """The gap marker for this daemon, or ``None`` when it cannot be built.

    Marking is a record of what was missed, not a capture, and the security master is
    optional, so a missing one is not worth refusing to start over. Returning ``None``
    leaves the hooks bare and the loop unchanged.

    A config or roster that will not load returns ``None`` here too. Through
    ``run_loop_from_config`` that shape is never reached, because ``_alarm`` reads the
    same two files and refuses. The branch is kept for a direct caller.

    The marker gets a reader rather than the roster loaded here, so a pass marks the
    tickers in scope when it runs rather than the ones configured at daemon start. The
    load above still happens, because it decides whether marking is wired at all. The
    reader carries no fallback, for the reason the watchdog's ``on_missed`` read carries
    none: a stale roster marking minutes the file no longer names is the failure the
    re-read exists to prevent.
    """
    try:
        config = load_config(config_path)
        # Called for the refusal, not for the value. The marker reads the roster itself,
        # per pass, so what this load decides is whether marking is wired at all.
        load_tickers(tickers_path)
    except (ConfigError, TickersError):
        return None
    return GapMarker(
        lake_root=config.lake_root,
        roster=lambda: load_tickers(tickers_path),
        session_clock=session_clock,
        master=_master_reader(config.lake_root, clock),
        spans=_spans_reader(config.lake_root, clock),
    )


def _report_guard(outcome: CloseGuardOutcome) -> None:
    """Print what the guard found, so a close nobody observed is not silent.

    Three of the design's rules for this guard end in "flags the nightly report", and
    no report exists yet. The daemon's log, its captured stderr, is one of the two
    places these land until one does. The other is the file ``_guard_reporter`` writes,
    and the two differ on purpose: stderr keeps an exception's own message and the file
    keeps its class. A day where both closes landed prints nothing here and still writes
    its file, because an absent file has to mean the guard never ran.

    The two rosters print as lengths, ``owed=2/2``, and they print on every line rather
    than only on the line they rescue. One log line cannot carry a hundred symbols, which
    is why the file gets the tickers and this gets the count. It leads the line because a
    run that owed nobody and read both files fills none of the six lists below, so without
    it that run prints ``close+5 2026-09-16:`` and stops, which is a colon and no sentence.

    ``sources-missing`` needs no special case. It is a list of strings like the five after
    it and it drops out of the line on an ordinary day, the same as they do.
    """
    if not outcome.reportable:
        return
    parts = [
        f"close+5 {outcome.day.isoformat()}:",
        f"owed={len(outcome.spot_owed)}/{len(outcome.option_owed)}",
    ]
    for name, values in (
        ("sources-missing", outcome.sources_missing),
        ("unobserved", outcome.unobserved),
        ("baseline-less", outcome.baseline_less),
        ("shortfall", outcome.shortfalls),
        ("refused", outcome.refused),
        ("problems", outcome.problems),
    ):
        if values:
            parts.append(f"{name}={','.join(values)}")
    print(" ".join(parts), file=sys.stderr)


def _guard_reporter(
    config_path: str | Path | None,
    clock: Clock,
) -> Callable[[CloseGuardOutcome], None]:
    """Where one close+5 run's outcome goes: stderr, and a file the nightly report reads.

    A factory rather than a plain function, because the write needs the lake root and
    ``_report_guard`` never had one. The dispatch site builds its job from a lambda over
    a day and holds no config, so the root is resolved here once, the way ``_close_fill``
    and ``_gap_marker`` resolve theirs.

    A config that will not load leaves the stderr print alone. Through
    ``run_loop_from_config`` that shape is never reached, because ``_alarm`` reads the
    same file and refuses, and the guard beside this one returns ``None`` on it. The
    branch is kept for a direct caller, and it costs the file rather than the report.

    Printing runs first. The write is the half that can fail, and a failure there must
    not take the findings off stderr with it.
    """
    try:
        lake_root = load_config(config_path).lake_root
    except ConfigError:
        return _report_guard

    def report(outcome: CloseGuardOutcome) -> None:
        _report_guard(outcome)
        write_close_guard(lake_root, outcome, now=clock.now())

    return report


def _close_fill(
    config_path: str | Path | None,
    token_path: str | Path | None,
    session_clock: SessionClock,
    clock: Clock,
    *,
    observer: SchemaDriftObserver,
    publisher: Publisher,
) -> Callable[[str, datetime], FillResult]:
    """The close+5 guard's fill: refetch one ticker's option close and journal it.

    The guard decides who is owed a fill and refuses past close+5. This is what it calls
    once it has decided. It hands back a ``FillResult``: the expirations the fill
    captured, the date windows its fetch gave up on, and the representative error class.
    The guard needs all three. The windows are what separate a series the fetch missed
    from one the vendor no longer offers, and marking those the same way would call a
    collection failure a delisting.

    Nothing is built until a fill is actually owed. The vendor is constructed inside
    ``fill_option_close_from_config``, on the call, so a missing token file costs the fill
    nothing until one is owed, and then costs that fill alone. A missing option close is
    rare, so that construction normally never happens at all.

    The two provenance tags are the ones the 16:15 cycle would have carried. The close
    tag is ``option_close`` by definition, stamped by the fill itself. The session phase
    is read off the slot the same way ``_serve_slot`` reads it off a capture minute, so
    the filled row and the cycle it replaces agree.

    The fill's own schema-drift page is sent from here, and the two seams it needs are why
    this factory takes them. Capture stops at the option close, so the fill writes the
    session's last segment, and a retype that starts inside the five-minute window reaches
    nobody until the next session's first cycle. That is about seventeen hours midweek and
    the whole weekend across a Friday close.

    It pages for itself rather than through ``on_cycle``. That hook feeds four alarms off
    one ``CycleResult``. The watchdog's per-ticker counters take one, the dead-man takes
    another through ``landed_data``, this page is the third, and the partial-loss detector
    is the fourth. A one-ticker fill result
    handed to it would charge the watchdog against a roster of one and feed the dead-man a
    capture at a slot no cycle ran. The drift observer is not that hook's only consumer,
    so the fill takes the observer alone and calls the pager itself.

    It goes in through ``observe_partial`` rather than through ``observe``, for the reason
    that method's own docstring gives.

    The page is stamped at ``clock.now()`` rather than at the slot, which is where the
    guard's own report is stamped too. The slot is the option close and this observation
    was made about five minutes after it, and the publisher buckets its daily cap by the
    market date, which both instants share.

    The page is guarded, and the consequence is what makes it worth the branch rather than
    the odds. ``Publisher.publish`` never raises, so what is left is the two prints to
    stderr, which under launchd is a captured file that a full disk can refuse. A raise
    here would leave the guard's own catch to read a fill whose rows are already on disk
    as a failed one, so it would report the close unfilled and write none of that ticker's
    absent markers. The cycle hook leaves the same call unguarded because there a raise
    costs the tick and says so.
    """

    def fill(ticker: str, slot: datetime) -> FillResult:
        phase = session_clock.phase_at(slot)
        result = fill_option_close_from_config(
            ticker,
            slot=slot,
            clock=clock,
            config_path=config_path,
            token_path=token_path,
            session_phase=phase.value if phase is SessionPhase.POST_EQUITY_CLOSE else None,
        )
        try:
            page_schema_drift(
                publisher,
                observer.observe_partial(CHAINS_SURFACE, ticker, result.routed_columns),
                now=clock.now(),
            )
        except Exception as exc:  # noqa: BLE001 - a diagnostic must never cost a fill
            print(
                f"capture: schema-drift page failed for {ticker}: {type(exc).__name__}: {exc}",
                file=sys.stderr,
            )
        return result

    return fill


def _close_guard(
    config_path: str | Path | None,
    tickers_path: str | Path | None,
    session_clock: SessionClock,
    clock: Clock,
    token_path: str | Path | None = None,
    *,
    observer: SchemaDriftObserver,
    publisher: Publisher,
) -> CloseGuard | None:
    """The close+5 guard for this daemon, or ``None`` when it cannot be built.

    A config or roster that will not load returns ``None``. Through
    ``run_loop_from_config`` that shape is never reached, because ``_alarm`` reads the
    same two files and refuses. The branch is kept for a direct caller.

    The guard gets a spans reader and a master reader rather than values. The spans say
    which instruments were in scope at each close's minute, and the master turns a span's
    id back into a ticker. Both answer at the moment the guard runs rather than at daemon
    start, so a ticker onboarded or retired mid-session is judged against the moment. A
    missing spans file leaves the guard checking nothing, which writes no false marker.

    The fill is wired here too. Without it the guard finds a missing option close, says
    "no fill fetcher", and returns, so the five-minute window the whole close+5 rule
    exists for is watched and never used. The observer and the publisher pass straight
    through to it, because the segment a fill writes carries a schema-drift signature that
    nothing else in this process would ever read.
    """
    try:
        config = load_config(config_path)
        # Called for the refusal, not for the value. The guard reads the spans itself,
        # once per run, so what this load decides is whether the guard is wired at all.
        load_tickers(tickers_path)
    except (ConfigError, TickersError):
        return None
    return CloseGuard(
        lake_root=config.lake_root,
        spans=_spans_reader(config.lake_root, clock),
        session_clock=session_clock,
        master=_master_reader(config.lake_root, clock),
        fill=_close_fill(
            config_path,
            token_path,
            session_clock,
            clock,
            observer=observer,
            publisher=publisher,
        ),
    )


def compaction_command(config_path: str | Path | None) -> list[str]:
    """The argv that runs the close+15 job in its own process.

    ``sys.executable`` rather than a bare ``python``, so the child runs the same
    interpreter the daemon does. The service manager starts the daemon from the venv, and a
    bare name would resolve against whatever ``PATH`` the manager happens to hand it.

    The config path is forwarded when the daemon was given one, and omitted otherwise so
    the child falls back to the same standard location the daemon did. Nothing else is
    passed. The child reads the config itself, which is what keeps the lake root, the
    backup target, the guard constants and the check URL current without the daemon
    holding a copy of any of them.
    """
    args = [sys.executable, "-m", "lake.compact"]
    if config_path is not None:
        args += ["--config", str(config_path)]
    return args


def _spawn_compaction(args: Sequence[str]) -> object:
    """Start the close+15 job and return without waiting. The live ``CompactionRunner``."""
    import subprocess  # lazy: only the live daemon spawns

    return subprocess.Popen(list(args))


def _start_compaction(runner: CompactionRunner, args: Sequence[str]) -> None:
    """Start the close+15 job in its own process, and never take the daemon down.

    The job runs beside the daemon rather than inside it. The design gives compaction
    and its backup roughly 25 minutes, and the dead-man's idle heartbeat rides the same
    per-minute hook a job running here would block. Those two cannot both hold on one
    thread: a compaction outrunning the 5-minute grace would page "capture down" about a
    healthy daemon, which is the one page reserved for a daemon that is actually gone.
    A separate process keeps the loop ticking through it.

    Serialisation is already the lake-root lock's job, and that lock was written for
    exactly this shape. The design's manifest protocol has it covering the scheduled run,
    a launchd sleep-missed catch-up, and a hand-invoked one, which are three processes
    contending for one lake. This adds a fourth caller, not a new mechanism.

    Nothing is waited on, so a failing run is not reported from here. It cannot be: the
    child outlives this call by design. The child pings the ``compaction`` check itself,
    after its backup, or with no backup on a ``shadow`` host, so a run that died sends
    nothing and healthchecks pages on the silence. The spawn passes no streams, so the
    child writes to the daemon's own stdout and stderr, and its lines land in the daemon's
    log.

    This is one of two compaction runs on a weekday, and the only one the daemon starts.
    The other follows the 18:30 vendor sweep, which replaces its own process with
    ``python -m lake.compact --after-vendor-sweep``. That run pings ``evening-upload`` rather
    than ``compaction`` and writes to the eod-sweep job's log rather than this one.

    A spawn that never started is the one failure this call can still see, and it is
    caught by ``_dispatched`` rather than here. The two spellings named the same event,
    because this call does nothing but spawn, and one place deciding what a dispatched
    job's failure costs is worth more than the word "spawn" in the message.
    """
    runner(args)


def token_pull_command(config_path: str | Path | None, token_path: str | Path | None) -> list[str]:
    """The argv that pulls the token parameter into ``token.json`` in its own process.

    The interpreter is ``sys.executable``, as ``compaction_command`` uses. ``--config`` and
    ``--token`` are forwarded when the daemon was given them and left out otherwise, so the
    child reads the same two files the daemon does. Both are flags of the ``pull``
    subcommand and go after it, since the parser refuses either one placed before it. The
    installed daemon job passes neither, so the live argv ends at ``pull`` and the child
    resolves both from ``HOME``, as the daemon does.
    """
    args = [sys.executable, "-m", "lake.token_store", "pull"]
    if config_path is not None:
        args += ["--config", str(config_path)]
    if token_path is not None:
        args += ["--token", str(token_path)]
    return args


def _spawn_token_pull(args: Sequence[str]) -> object:
    """Start one token pull and return without waiting. The live ``PullRunner``.

    No environment, working directory or stream is passed, so the child inherits the
    daemon's, and its ``token_store:`` line lands in the daemon's log. Nothing waits on it.
    CPython reaps a finished child on the next ``Popen`` the process makes, so at most one
    finished pull waits as a zombie however long auth death lasts.
    """
    import subprocess  # lazy: only the live daemon spawns

    return subprocess.Popen(list(args))


def _start_token_pull(runner: PullRunner, args: Sequence[str], slot: datetime) -> None:
    """Start one token pull, and never take the daemon down.

    This runs from ``on_cycle``, which no wrapper guards, unlike the session-relative
    jobs ``_dispatched`` wraps. A fork the VM refuses would otherwise end the loop,
    and the service manager would restart it into the same refusal. So a failed spawn
    prints one line and the next pull is tried a spacing later. A spawn that started
    prints one line too, so the daemon's log says why a ``token_store:`` line follows.
    Both prints are guarded, since a stderr that refuses must not cost the loop either.
    """
    try:
        runner(args)
    except Exception as exc:  # noqa: BLE001 - a pull that never started costs only itself
        line = f"token pull did not start: {type(exc).__name__}"
    else:
        line = "capture is down on a dead token, so a token pull started"
    try:
        print(f"daemon: {slot.isoformat()}: {line}", file=sys.stderr)
    except Exception:  # noqa: BLE001 - nowhere left to report it
        pass


def _dispatched(name: str, job: Callable[[date], None]) -> Callable[[date], None]:
    """Wrap a session-relative job so its failure costs the job and never the daemon.

    Everything session-relative is dispatched from the tick hook, or for the close+5
    guard on a tick that wakes from a stall across the equity close, from the skipped-slot
    hook later in that tick.
    ``run_loop`` wraps no hook in a try. So a job that raises exits the process, and under
    ``KeepAlive`` the successor reaches the same minute, runs the same job against the same
    lake, and raises again. A deterministic failure at a fixed moment therefore becomes a
    crash loop with capture dead inside it, which inverts the design's order of precedence:
    capture is the un-buy-backable thing, and every other job is arranged not to block it.

    The trade is only right for a job whose own failure is cheap. Both jobs here qualify.
    A close+5 run that could not finish costs markers, and a marker stands for a minute
    already gone. A compaction that never started costs a seal, and the ``compaction``
    check pages on the silence while the next run sweeps the day it missed. The loop's
    other hooks are deliberately left bare for the opposite reason: the watchdog and the
    dead-man ride them, so swallowing a failure there would silence the very thing that
    reports trouble, while a crash loop is at least loud through the missed dead-man ping.

    Reporting is one line on stderr, which lands in the daemon's log.
    The close+5 guard's findings already go there through ``_report_guard``, so a run that
    failed outright lands beside the runs that merely had something to say.

    One thing is given up by catching here, and it is worth naming rather than leaving for
    a reader to find. The crash was itself a retry: each ``KeepAlive`` successor built a
    fresh ``SessionDispatch`` whose served day was unset, so ``on_start`` re-ran the job.
    A transient failure therefore got another attempt, at the price of every capture
    minute in between. Now the day is served once, because ``SessionDispatch.check`` marks
    it before calling in. That is the right trade for a deterministic failure, which would
    only fail again, and it does spend a transient failure's one chance.
    """

    def run(day: date) -> None:
        try:
            job(day)
        except Exception as exc:  # noqa: BLE001 - a raise here would crash-loop the daemon
            print(f"{name}: {day.isoformat()}: {type(exc).__name__}: {exc}", file=sys.stderr)

    return run


def _idle_stamp(
    config_path: str | Path | None,
    tickers_path: str | Path | None,
    token_path: str | Path | None,
    session_clock: SessionClock,
) -> Callable[[datetime], None] | None:
    """The idle minute's journal metadata stamp, or ``None`` when it cannot be built.

    A capture cycle stamps its own mint time off the vendor it fetched with. Off the
    capture window no cycle runs and no client exists, so the mint comes from the token
    file instead. The next cycle builds its client from that file, or from a refreshed
    token this process holds when the file's write failed (marketlake #860). A refresh
    carries the mint time over unchanged, so either way the two agree. The dashboard still
    never reads it. One timestamp crosses, never a secret.

    Sunday evening is the minute this exists for. The re-auth ritual mints a fresh token
    on a day that captures nothing, and the design wants the panel showing that mint the
    same night rather than on Monday.

    A minute the loop captures in is left to the cycle's own stamp, which is the split
    the idle heartbeat already makes for the same reason. A roster or a token file that
    will not read costs the minute's stamp and nothing else, so a machine mid-re-auth
    never takes the daemon down.
    """
    try:
        config = load_config(config_path)
    except ConfigError:
        return None

    def stamp(slot: datetime) -> None:
        if session_clock.in_capture_window():
            return
        try:
            roster = load_tickers(tickers_path)
            # Resolved on each stamp rather than once at daemon start, the way the capture
            # cycle resolves its own token path.
            token = Path(token_path) if token_path is not None else default_token_path()
            minted = read_token_mint(token)
        except Exception:  # noqa: BLE001 - the stamp is the least important thing here
            # Deliberately broad. `load_tickers` now folds every way its file can fail
            # into `TickersError`, but `read_token_mint` raises `ValueError` and this
            # runs on the Sunday evening when the token is being replaced. No hook is
            # wrapped in a try, so anything escaping here exits the process, and
            # KeepAlive relaunches straight into the same tick. The stamp is
            # informational, so losing a minute of it is the correct price and the
            # docstring above promises exactly that. The watchdog's ``on_missed`` hook
            # makes the opposite call on the same file, deliberately: a roster it cannot
            # read would have it charge the wrong counters, so there it is fatal.
            return
        try:
            # Only the enabled entries, matching what a live cycle would actually cover.
            # A disabled ticker still names an entry, and stamping it here would leave
            # it in the dashboard's ticker list through every idle minute until the next
            # live cycle overwrites the stamp with the filtered roster.
            stamp_cycle(
                config.lake_root,
                at=slot,
                token_minted_at=minted,
                roster=Roster(roster.enabled),
            )
        except Exception:  # noqa: BLE001 - a raise here would exit the daemon
            # Broad for the reason the read above is. This runs from a hook ``run_loop``
            # does not wrap, so anything escaping exits the process and KeepAlive
            # relaunches straight into the same tick. A full disk and a read-only lake
            # root raise ``OSError``, and this covers whatever else a write can raise
            # rather than betting that list is complete. The stamp is worth a lost minute
            # and never the daemon.
            return

    return stamp


def _assertion_pid_stamp(
    config_path: str | Path | None,
) -> Callable[[int | None], None] | None:
    """The tick hook that keeps the stamped ``caffeinate`` pid current, or ``None``.

    The 08:30 self-check runs in its own process, so the only way it learns which
    ``caffeinate`` is the daemon's is to read a pid the daemon wrote down. This is the
    writing down. It rides the same tick hook that holds the assertion, one call later,
    so the pid stamped is the one the holder settled on this minute.

    Every minute is a chance to stamp, and ``stamp_assertion_pid`` writes only when the
    file disagrees. A daemon that restarts mid-window spawns a new child and stamps its
    pid on the first tick, so the dead one never stands. A window that closes clears the
    stamp. In between, a whole ten-hour window costs one write, which is what keeps this
    off the hot path of a file two other writers already rewrite every minute. Nothing is
    remembered here, so the file is the only thing that decides, and a stamp that goes
    missing underneath the daemon comes back on the next tick.

    On a Linux host the runner spawns nothing and hands back no process, so the pid is
    always ``None``. On a fresh lake this never writes. A lake restored from the Mac's
    backup carries the Mac's last pid, and the first tick clears it.

    A config that will not load answers ``None`` here, mirroring ``_idle_stamp``'s own
    guard on the same file. Neither guard is reachable from the production entry, because
    ``_alarm`` below re-loads the same config and raises rather than returning. They are
    kept so that neither helper depends on the order the entry happens to build things in.
    """
    try:
        config = load_config(config_path)
    except ConfigError:
        return None

    def stamp(pid: int | None) -> None:
        try:
            stamp_assertion_pid(config.lake_root, pid=pid)
        except Exception:  # noqa: BLE001 - a raise here would exit the daemon
            # Broad for the reason ``_idle_stamp``'s own write is: this runs from a hook
            # ``run_loop`` does not wrap, so anything escaping exits the process and
            # KeepAlive relaunches straight into the same tick. A full disk and a
            # read-only lake root raise ``OSError``, and this covers whatever else a
            # write can raise rather than betting that list is complete. The next tick
            # retries, because nothing here records that this one was skipped.
            return

    return stamp


def _alarm(
    config_path: str | Path | None,
    tickers_path: str | Path | None,
    session_clock: SessionClock,
    transport: Transport,
    pinger: Pinger,
) -> tuple[Watchdog, Publisher, DeadMan, SchemaDriftObserver, partial_loss.PartialLossDetector]:
    """The watchdog, its publisher, the dead-man feed, and the two other cycle observers.

    The other two are the schema-drift observer and the partial-loss detector.

    Both seams are handed in. Neither is defaulted here, because a default reaching a
    public endpoint is one a caller gets without asking, and the caller that most needs
    to be asked is a test. ``main`` is the only caller in this module that gets them from
    ``outbox``.

    A config or roster that will not load raises. Standing the alarm down instead was
    the older behaviour, and it hid the failure twice over: the daemon ran on with no
    dead-man and no watchdog, and the same test took one path on a machine that had a
    config and another on a machine that did not. A loader that fails is fatal to the
    cycle runner on its first tick anyway, so raising here loses nothing and says why.
    """
    config = load_config(config_path)
    # The roster is loaded and thrown away. Nothing here needs it, and every consumer
    # re-reads the file for itself. What the call buys is the refusal below, at startup,
    # where a broken roster is one named line rather than a traceback three hooks deep.
    load_tickers(tickers_path)
    publisher = Publisher(
        lake_root=config.lake_root,
        transport=transport,
        # The values that must never reach a phone, checked against the page itself.
        secrets=config.page_secrets(),
    )
    lake_root = config.lake_root
    deadman = DeadMan(
        pinger=pinger,
        url=config.healthchecks_url(CAPTURE_SLUG),
        session_clock=session_clock,
        # The panel's dead-man line reads the lake, so a landed ping is written there.
        recorder=lambda at: stamp_ping(lake_root, at=at),
        # The same publisher the watchdog pages through. A ping healthchecks refuses
        # leaves this check unarmed, and nothing else in the lake would ever say so.
        publisher=publisher,
    )
    # The page threshold is read live rather than baked in. The watchdog calls this each
    # time it decides whether to page, so an operator who recalibrates
    # ``watchdog_page_minutes`` mid-session sees it on the next cycle, not the next
    # restart. That matches the chain chunker's split-depth bound, which the cycle already
    # reads off the config every minute. The price is a config read on the alerting path,
    # the same one the watchdog's ``on_missed`` hook pays for the roster.
    #
    # The drift observer is built here rather than at its one call site, beside the two
    # other observers that carry state between cycles. It needs nothing from the config,
    # and what the placement buys is that every observer of a cycle result the loop closes
    # over is constructed in one function. The missing half of the schema policy's page, tracked
    # in #265, is a second detection on this same observer, so a second home for the state
    # would be a second thing to keep in step.
    #
    # The partial-loss detector reads its two thresholds live for the watchdog's reason,
    # through ``_partial_loss_thresholds`` (marketlake #553).
    return (
        Watchdog(page_minutes=lambda: load_config(config_path).guards.watchdog_page_minutes),
        publisher,
        deadman,
        SchemaDriftObserver(),
        partial_loss.PartialLossDetector(thresholds=_partial_loss_thresholds(config_path)),
    )


def _partial_loss_thresholds(config_path: str | Path | None) -> Callable[[], tuple[int, int]]:
    """Read the partial-loss thresholds from the config at each decision, checked.

    ``load_config`` leaves the two thresholds unchecked, because it runs on every capture
    cycle and a refusal there would stop capture over a setting only this page reads. So
    they are checked here. A value that fails the check prints one line naming it, once
    per distinct refusal, and the decision uses the pinned defaults, so a typo leaves the
    page armed rather than silencing it or stopping capture. A config that will not load
    at all raises, as the watchdog's threshold read does, and the cycle runner has
    already raised on the same file by then.
    """
    refused: set[str] = set()

    def read() -> tuple[int, int]:
        guards = load_config(config_path).guards
        checked = partial_loss.checked_thresholds(
            guards.partial_loss_page_minutes, guards.partial_loss_window_minutes
        )
        if isinstance(checked, tuple):
            return checked
        if checked not in refused:
            refused.add(checked)
            print(
                f"partial_loss: {checked}; deciding with the defaults, "
                f"{partial_loss.DEFAULT_PAGE_MINUTES} of {partial_loss.DEFAULT_WINDOW_MINUTES}",
                file=sys.stderr,
            )
        return partial_loss.DEFAULT_PAGE_MINUTES, partial_loss.DEFAULT_WINDOW_MINUTES

    return read


def _report_schema_version(
    config_path: str | Path | None,
    publisher: Publisher,
    now: datetime,
) -> None:
    """Page once at startup when the running schema version is not recorded in the lake.

    Marketlake #130. ``record_schema_version`` is hand-invoked beside a deliberate
    ``journal.SCHEMA_VERSION`` bump and nothing forces the run, so a version can reach the
    lake with its shape recorded nowhere and every read of its rows then refuses. Startup is
    the moment the daemon first runs the new code, since a resident process carries the tree
    it was started with until it restarts.

    It reports and never refuses to start. A daemon that will not start captures nothing, and
    under ``KeepAlive`` the successor reaches the same check, so a missing row in a reference
    table would cost the session rather than the row. Capture is worth more than a current
    ledger.

    Once per process, because the check runs once and the condition cannot change inside one.
    The price is named rather than hidden: that is the same in-process rule the watchdog and
    the assertion holder keep, so a daemon crash-looping under ``KeepAlive`` sends this again
    on each relaunch. A durable marker would be new state under the lake root that nothing
    prunes, and a crash loop is already an outage the ``capture`` dead-man pages for, so the
    repeats add noise to an alarm that is already sounding rather than raising a false one.

    The recurring reminder is the vendor sweep's report line, not a second page from here. A
    page a night until someone runs a command is its own outage.

    A ledger this process was refused permission to open prints its detail and pages nobody.
    That is the one verdict the "cannot change inside one" above does not cover. On
    2026-09-19 this check was the daemon's first read of the lake after a reboot, a few
    seconds before the owner's login session existed, and it came back ``EPERM`` for a file
    every later read opened (marketlake #536). ``schema_versions._inaccessible_check`` gives
    why a refusal that lasts pages anyway, through the ``compaction`` check.

    A config that will not load returns quietly. Through ``run_loop_from_config`` that shape
    is never reached, because ``_alarm`` reads the same file and refuses first.
    """
    try:
        lake_root = load_config(config_path).lake_root
    except ConfigError:
        return
    check = check_running_version(lake_root)
    if check.ok:
        return
    if not check.pages:
        print(f"schema_version: {check.detail}", file=sys.stderr)
        return
    # Published before anything is printed, which is ``_page_sunday_daemon_finding``'s
    # bargain. A publisher that answered ``REFUSED`` found one of its own secrets in the body
    # and redacted its record for that reason, so stderr must not print the fuller detail and
    # undo the redaction.
    delivery = publisher.publish(
        Message(event=check.event, title=check.title, body=check.page_body), now=now
    )
    if delivery.reason == REFUSED:
        print(f"schema_version: {check.event} page refused: it carried a secret", file=sys.stderr)
        return
    # The uncapped detail, and the one place the absolute path is named. The page body is
    # capped for the design's byte budget and the nightly report line keeps machine paths out
    # of a file the dashboard may read, so this log is the only reader that gets the whole of
    # it.
    print(f"schema_version: {check.detail}", file=sys.stderr)
    if not delivery.sent:
        kept = "written down" if delivery.recorded else "lost"
        print(f"schema_version: page not sent: {delivery.reason}, {kept}", file=sys.stderr)


def _page_live_upload_not_started(refusal: NotStarted, publisher: Publisher, now: datetime) -> None:
    """Page once that the live upload could not start, and say so when the page did not go.

    Once per process, as ``_report_schema_version`` is, because the build runs once and its
    verdict cannot change inside one process. The starter has already printed the reason.
    """
    delivery = publisher.publish(not_started_message(refusal), now=now)
    if not delivery.sent:
        print(f"live_upload: not-started page not sent: {delivery.reason}", file=sys.stderr)


def run_loop_from_config(
    *,
    config_path: str | Path | None = None,
    tickers_path: str | Path | None = None,
    token_path: str | Path | None = None,
    hooks: DaemonHooks | None = None,
    clock: Clock | None = None,
    calendar: Calendar | None = None,
    assertion_runner: AssertionRunner | None = None,
    cycle_runner: CycleRunner | None = None,
    transport: Transport,
    pinger: Pinger,
    compaction_runner: CompactionRunner,
    pull_runner: PullRunner | None,
    live_upload: LiveUploadStarter | None,
    should_continue: Callable[[], bool] = _forever,
) -> None:
    """Run the loop wired from the real clock, calendar, and config. It never returns.

    This is the entry ``python -m lake.daemon`` calls. The clock defaults to the system
    clock and the calendar to the NYSE calendar from ``exchange_calendars``. The cycle
    runner is a closure over ``run_cycle_from_config``, which reloads the config, the
    roster, the token, and the chain plan on every call. The per-cycle re-read the
    design wants comes from that wiring rather than from anything this entry caches for
    the cycle. Nothing below holds a roster for the daemon's life. The gap marker and the
    close guard each take a reader and call it when a pass or a run starts, and both also
    read the security master there, because onboarding writes both files while the daemon
    runs. The watchdog's ``on_missed`` hook reads the roster file on every call. None of
    the three has a fallback, so a read that fails is fatal to the daemon.

    The caffeinate power assertion is held here rather than left to a caller. The
    design's chain is the wake alarm, then ``KeepAlive`` starting the daemon, then the
    assertion keeping an open laptop awake, and this is the link that holds it. On a Linux
    host ``main`` passes ``_hold_nothing`` as ``assertion_runner``, because a VM never
    sleeps. The holder then records each window as held, so ``assertion_lost`` never fires,
    and the pid it stamps is ``None``.

    ``transport``, ``pinger`` and ``compaction_runner`` are required, and none has a live
    default. Each one reaches past this process: a real ntfy POST, a real healthchecks GET,
    and a spawned compaction child that goes on to ``rsync`` the whole lake. A default would
    hand every caller the live object without being asked. A test that forgot to pass one
    used to get exactly that, and a page sent from a test is a page a person receives.
    ``main`` passes the pair ``outbox.senders`` returns and the real spawn. Every other
    caller supplies its own. Under a ``shadow`` role that pair records each ping and page
    under ``journal/outbox/`` rather than sending it, and nothing in this loop can tell.

    ``pull_runner`` is required for the same reason, and may be ``None``. It spawns
    ``python -m lake.token_store pull``, which reads the real token parameter and writes
    the real ``token.json`` (marketlake #702). The cycle hook spawns one on a cycle that
    ``watchdog.whole_daemon_cause`` reads as ``TOKEN_DEAD``, without waiting for the
    watchdog's threshold, and then at most once per ``PULL_SPACING`` of slots while such
    cycles last. The spacing reads the cycle's slot rather than a clock, a good cycle in
    between does not reset it, and a restart forgets it. A host that re-authed elsewhere
    therefore resumes capture at the first pull after the token parameter changed, not on
    the next cycle. ``main`` passes ``None`` under ``token_store: file`` or ``both``, and
    the cycle hook then pulls nothing.

    ``live_upload`` is required for the same reason, and may be ``None``. It builds the
    bucket client the live upload sends each quotes segment with, and hands back the
    upload, or ``None`` on a host that runs none (marketlake #943). On a host that should run
    one and could not start it, it hands back a ``NotStarted``, and this pages once through
    ``publisher`` before the loop starts. It is called once, here,
    before ``run_loop`` starts any cycle, because building a client hides every ``AWS_*``
    variable from the whole process for the length of the build. The thread it hands back
    is started here and asked to stop when the loop returns. Its alarm rides ``on_tick``
    last, after every other tick hook, so a caller's own hook has run by the time it reads
    the upload's state. ``main`` passes ``live_upload.prepare`` over ``bucket.connect``.

    ``plan_path`` names the machine-derived chunk plan the close+15 re-tune rewrites. It
    defaults to the same file the capture cycle reads, so the two never disagree about
    which plan is in force. A test points it at its own, because this one is written
    rather than only read.

    ``cycle_runner`` defaults to the real capture cycle. A test passes its own, which
    is the only way to observe what this entry binds without reaching a vendor: every
    hook the loop-coupled deliverables bind fires on a capture slot.

    ``AssertionHolder`` rides ``on_tick``, so the assertion is taken when a window
    opens and again for each new day the daemon lives through. Any hook the caller
    passed still runs. The pid of the ``caffeinate`` it holds is stamped into the journal
    metadata on the same hook, because the 08:30 self-check runs in its own process and
    matching that pid is the only way it can tell the daemon's holder from anyone else's.

    The journal metadata stamp rides ``on_tick`` as well, for the minutes off the
    capture window. On a capture minute the cycle stamps itself, off it there is no
    vendor to ask, and the two together are what keep the Now panel's token age and
    ticker list current on every day the daemon is awake.

    Gap marking rides ``on_start`` and ``on_skipped`` the same way. Both hand their
    missed slots to one ``GapMarker``, so a restart and a live stall leave the same
    kind of record. Marking needs the lake root, the roster, and the security master.
    Only the lake root is fixed here. The roster and the master are both read per pass,
    because onboarding writes both while the daemon runs and a copy from startup answers
    for the wrong moment. A master that cannot be read leaves marking unclamped rather
    than off, which only ever widens what gets marked. A config or roster that will not
    load is fatal instead, because the alarm needs both and a daemon with no dead-man
    cannot report its own death.

    The close+15 compaction is dispatched from the tick hook as well, one tick past its
    moment, so the day seals after every writer that can still add a row to it.

    Both session-relative jobs are dispatched through ``_dispatched``, so a job that
    raises is reported and the loop keeps ticking. Capture outranks both of them. A
    close+5 run that failed costs markers for minutes already gone, and a compaction that
    never started is paged for by the ``compaction`` check's own silence, while a crash
    loop costs every minute the daemon is down.
    """
    clock = clock if clock is not None else SystemClock()
    calendar = calendar if calendar is not None else ExchangeCalendar()
    session_clock = SessionClock(clock, calendar)

    hooks = hooks if hooks is not None else DaemonHooks()
    # Built here, ahead of every hook, because the close+5 guard below needs two of its
    # four pieces. The guard's fill pages its own schema drift, so it takes the observer
    # and the publisher at construction. Nothing else moves with it: the three wrappers
    # that close over a hook still capture it where they are wired, in the order the
    # comments below give.
    #
    # It is also the one loader here that refuses rather than standing down. Every other
    # config or roster read in this function returns ``None`` and carries on: the
    # assertion pid stamp, the idle stamp, the gap marker, the guard, and the guard's
    # reporter. Building the alarm first means a file that will not load raises before any
    # of them reach it, naming the same reason each of them would have swallowed. Through
    # ``main`` the move is not even observable, because it wraps this call in
    # ``input_errors_exit`` and a raise from anywhere inside is one named line and exit 2.
    watchdog, publisher, deadman, schema_drift, partial_detector = _alarm(
        config_path, tickers_path, session_clock, transport, pinger
    )
    # Marketlake #130, and it sits here for two reasons. The publisher above is the one
    # surface a 01:32 restart reaches, since the daemon's stdout goes to a log nobody
    # reads at that hour. And it runs before any hook is wired, so the report leaves before
    # startup gap-marking takes the lake-root lock.
    _report_schema_version(config_path, publisher, clock.now())
    # The live upload's client is built here, on this thread and before the loop starts any
    # cycle, for the reason the docstring gives. A build that fails prints one line inside
    # the starter and hands back a ``NotStarted``, which pages once here, and capture runs
    # on without the upload.
    started = live_upload(load_config(config_path), clock) if live_upload is not None else None
    upload = started if isinstance(started, LiveUpload) else None
    if isinstance(started, NotStarted):
        _page_live_upload_not_started(started, publisher, clock.now())
    upload_alarm = UploadAlarm(upload, publisher, clock) if upload is not None else None
    holder = AssertionHolder(runner=assertion_runner)
    caller_on_tick = hooks.on_tick
    pid_stamp = _assertion_pid_stamp(config_path)

    def on_tick(slot: datetime) -> None:
        holder.hold(slot)
        # After the hold, so a window that just opened stamps the child it just spawned
        # rather than the ``None`` that preceded it.
        if pid_stamp is not None:
            pid_stamp(holder.child_pid(slot))
        caller_on_tick(slot)

    hooks = replace(hooks, on_tick=on_tick)

    # The idle stamp rides ``on_tick`` too, and it skips the capture window because the
    # cycle stamps there off its own vendor. So the panel's token line stays current on
    # a Sunday evening, when the ritual mints a token and no cycle runs to carry it.
    stamper = _idle_stamp(config_path, tickers_path, token_path, session_clock)
    if stamper is not None:
        stamp_on_tick = hooks.on_tick

        def on_tick_stamped(slot: datetime) -> None:
            stamper(slot)
            stamp_on_tick(slot)

        hooks = replace(hooks, on_tick=on_tick_stamped)

    marker = _gap_marker(config_path, tickers_path, session_clock, clock)
    if marker is not None:
        caller_on_start = hooks.on_start
        caller_on_skipped = hooks.on_skipped

        def on_start(slot: datetime) -> None:
            _report(marker.on_start(slot), "startup")
            caller_on_start(slot)

        def on_skipped(slots: list[datetime]) -> None:
            _report(marker.on_skipped(slots), "skipped")
            caller_on_skipped(slots)

        hooks = replace(hooks, on_start=on_start, on_skipped=on_skipped)

    # Every session-relative job is dispatched from in here, because the host's scheduler,
    # launchd's calendar intervals or systemd's timers, fires only at fixed wall-clock
    # times and cannot express a close-relative time. The
    # close+5 guard is the first of them, and the close+15 compaction below is the
    # second.
    #
    # This wraps the gap marker's hooks rather than the other way round, and the order is
    # load-bearing. On a post-close restart the guard owns the two close minutes, and it
    # must write them before startup marking walks the day, or the day's 16:00 and 16:15
    # would carry a marker from each writer.
    #
    # The same order holds for ``on_skipped``. ``run_loop`` calls it after ``on_tick``, so
    # a guard dispatched from the tick a stall woke on would run before that tick's
    # overrun markers. A lid closed after 15:55 and opened at 16:25 is that case. The
    # guard would find 16:00 unrecorded and mark it, and the skipped-slot pass, which
    # reads no journal rows, would then mark it again. So on a tick whose skipped slots
    # include an equity close, the dispatch waits for ``on_skipped`` and runs after the
    # marker's pass, where the guard finds 16:00 recorded and adds nothing.
    #
    # Only then. The wait puts the marker's pass, which past the option close waits on the
    # lake-root lock, in front of the guard, and the fill checks the clock itself. A stall
    # that skipped only 16:11 to 16:15 and woke at 16:20 would otherwise risk its
    # option-close fill for nothing, because 16:00 already holds its row and the guard's
    # order cannot matter there.
    guard = _close_guard(
        config_path,
        tickers_path,
        session_clock,
        clock,
        token_path,
        observer=schema_drift,
        publisher=publisher,
    )
    if guard is not None:
        report_guard = _guard_reporter(config_path, clock)
        dispatch = SessionDispatch(
            session_clock=session_clock,
            moment=lambda bounds: bounds.option_close_deadline,
            job=_dispatched("close+5", lambda day: report_guard(guard.run(day))),
        )
        guard_on_start = hooks.on_start
        guard_on_tick = hooks.on_tick
        guard_on_skipped = hooks.on_skipped
        # The previous tick's slot, seeded from the one ``run_loop`` hands ``on_start``, so
        # this asks ``missed_slots`` exactly what the loop is about to ask it. And the slot
        # whose dispatch waits for ``on_skipped``, or ``None`` when none does.
        guard_last: datetime | None = None
        guard_waiting: datetime | None = None

        def on_start_guarded(slot: datetime) -> None:
            nonlocal guard_last
            guard_last = slot
            # The clock is read again here, after the seed, so a restart past close+5 runs
            # the guard before startup marking walks the day. A machine that slept between
            # the two reads wakes with ``now`` past the seed, and the first tick then owes
            # every capture slot in between as an overrun. When those include an equity
            # close, running the guard here puts its 16:00 marker beside the overrun
            # marker the tick writes, two rows for one minute (marketlake #608).
            #
            # So the guard leaves its run to that tick, which waits for the markers as it
            # does after any stall across the close, but only once the wake is past
            # close+5's own minute. The first tick lands a minute after the wake, and
            # inside that minute the option-close fill is still allowed and the tick's
            # would be refused. A close nobody fetched can never be bought back, while a
            # second marker row at 16:00 double-counts the minute but leaves both rows
            # readable under one ``snap_ts``, so a wake inside that minute runs the guard
            # here and pays the second row. A tick that wakes from a stall pays neither,
            # because it runs the guard later in its own minute.
            now = clock.now()
            woke = now.astimezone(MARKET_TZ).replace(second=0, microsecond=0)
            owed = missed_slots(session_clock, slot, woke + TICK)
            if not (
                _skips_an_equity_close(session_clock, owed)
                and _past_close_plus_five(session_clock, woke)
            ):
                dispatch.check(now)
            guard_on_start(slot)

        def on_tick_guarded(slot: datetime) -> None:
            nonlocal guard_last, guard_waiting
            last, guard_last = guard_last, slot
            if _skips_an_equity_close(session_clock, missed_slots(session_clock, last, slot)):
                guard_waiting = slot
            else:
                dispatch.check(slot)
            guard_on_tick(slot)

        def on_skipped_guarded(slots: list[datetime]) -> None:
            nonlocal guard_waiting
            try:
                guard_on_skipped(slots)
            finally:
                # In a ``finally`` because the marker's pass can raise and a caller's own
                # hook runs inside it. Before the deferral the guard had already run by the
                # time either could raise, so a raise there must not cost the run now. The
                # guard then finds 16:00 unrecorded and marks it, and the successor's
                # startup marking counts that row. The alarm's roster read no longer wraps
                # this hook. It rides ``on_missed``, which can run before this tick's hooks
                # or after them, so a roster that will not load can end the daemon before
                # the guard runs or after it. The guard reads no roster, so it runs the
                # same either way, and when the exit comes first a successor started the
                # same day runs it from ``on_start``.
                waiting, guard_waiting = guard_waiting, None
                if waiting is not None:
                    dispatch.check(waiting)

        hooks = replace(
            hooks,
            on_start=on_start_guarded,
            on_tick=on_tick_guarded,
            on_skipped=on_skipped_guarded,
        )

    # Close+15 compaction, dispatched one tick after its moment. Sealing a day is the one
    # act here that cannot be taken back, so it runs after every writer that can still
    # add a row to that day, and the one-tick wait is what puts it there.
    #
    # Three writers come before it, and the tick alone does not order all three. Startup
    # marking runs from ``on_start``, before the first tick. The close+5 guard runs from the
    # tick hook above, so it is already wrapped inside this one. On a tick that wakes from a
    # stall across the equity close it runs from ``on_skipped`` instead, later in that same
    # tick, and the seal still follows it because the check below reads the previous tick's
    # slot. The third is the loop's own skipped-slot marking, and it is the one that decides
    # this: ``run_loop`` calls ``on_skipped`` *after* ``on_tick``, so a compaction
    # dispatched from the tick it woke on would seal the day a minute before those markers
    # were written.
    #
    # A lid closed at 16:10 and opened at 17:00 is that case, and it is an ordinary
    # laptop day rather than an exotic one. The waking tick owes markers for 16:11
    # through 16:15. Sealing first would strand them beside a manifested partition,
    # where the next run deletes them as debris, and the day would then read five
    # minutes short with no row saying why. Completeness is counted from rows and never
    # inferred from holes, so that is a silent loss of exactly what marking exists to
    # record.
    #
    # Waiting a tick costs one minute against a job the design schedules fifteen minutes
    # past the close, and it buys the same ordering for all three writers at once.
    compaction_args = compaction_command(config_path)
    compaction = SessionDispatch(
        session_clock=session_clock,
        moment=lambda bounds: bounds.compaction,
        # A day with no session still owes this job. The design has compaction and the
        # sweep run and no-op-ping at their regular wall-clock times on a non-session
        # weekday, because a job that correctly no-ops still pings and silence always
        # means broken rather than idle. Without the fallback the ``compaction`` check
        # would go down every holiday on a daemon doing exactly the right thing.
        fallback=holiday_compaction_moment,
        # The day is the dispatcher's, not the job's. ``compact`` sweeps every date under
        # ``journal/`` whose close+5 has passed, so a day left unsealed by an earlier
        # death is recovered by the next run rather than needing a dispatch of its own.
        job=_dispatched(
            "compaction", lambda day: _start_compaction(compaction_runner, compaction_args)
        ),
    )
    compaction_on_tick = hooks.on_tick
    # The previous tick's slot, and the only state this holds across ticks. It is ``None``
    # until the second tick, so a daemon started past close+15 compacts on its second
    # minute rather than its first. That start is also the one moment startup marking has
    # just walked the day, which is the ordering above again.
    previous_slot: datetime | None = None

    def on_tick_compacting(slot: datetime) -> None:
        nonlocal previous_slot
        compaction_on_tick(slot)
        last, previous_slot = previous_slot, slot
        if last is None:
            return
        # Never inside a capture window. A stall that starts just past one day's close+15
        # and ends inside the next session leaves the dispatch owed on a minute the loop
        # is capturing, and the seal would then run in front of a live fetch. The day it
        # skips is swept by the next run outside the window, which is the catch-up the
        # job already does for every date under ``journal/``.
        if session_clock.phase_at(slot) in CAPTURE_PHASES:
            return
        compaction.check(last)

    hooks = replace(hooks, on_tick=on_tick_compacting)

    hooks = replace(hooks, close_tag_for=session_clock.close_tag_at)

    # The watchdog rides the cycle observer and the missed-slot hook, because the loop
    # runs no cycle for a slot it slept through and those are the minutes the daemon was
    # worst off. It charges a stall from ``on_missed`` rather than ``on_skipped``, so the
    # stall reaches it behind every cycle that started before it while the tick waits for
    # none of them (marketlake #644). The dead-man rides the cycle observer and every
    # tick, so an idle weekday keeps feeding the check that pages on silence. Each wrapper
    # below calls the hook it replaces, so a hook the caller passed still runs.
    alarm_on_cycle = hooks.on_cycle
    alarm_on_missed = hooks.on_missed
    alarm_on_tick = hooks.on_tick

    def report_lost_assertion(now: datetime) -> None:
        """Page when the power assertion could not be taken, once per window.

        This is the one failure in the loop where the daemon must speak before it can no
        longer speak at all. AC idle sleep on the capture machine is one minute, and the
        design rejected ``pmset disablesleep`` in favour of this assertion, so nothing
        else keeps the machine awake. A minute after the spawn fails the machine can be
        asleep, and a sleeping machine sends nothing: not this page, not the dead-man's
        ping, not a cycle.

        So this page is not a second copy of the dead-man's. The ``capture`` check does
        page on the silence that follows, but only once the loss is already running. This
        one can leave the machine while it is still awake to send it, and the design's
        tier test asks whether waiting compounds the loss. Here every minute asleep is a
        minute that cannot be bought back.

        Once per window rather than once per minute, because the holder retries every
        minute and a page that repeats six hundred times is a page nobody reads.

        On a Linux host this never pages, because ``_hold_nothing`` never fails and never
        hands back a child that could die.
        """
        if holder.took_over_dead_child():
            # Reported, not paged. The machine was unheld for at most the minute between
            # two ticks, and it is held again now. A page for a lapse that healed itself
            # before anyone could read it is the cry-wolf shape the page-now tier cannot
            # afford. A chronic one shows as a line every window, in the log the restart
            # script already sends the operator to.
            print(
                f"assertion: {now.isoformat()}: re-took a caffeinate that had gone",
                file=sys.stderr,
            )
        failure = holder.pending_failure()
        if failure is None:
            return
        window, exc = failure
        detail = f"{type(exc).__name__}: {exc}"
        # On stderr as well as on the phone, the bargain ``_dispatched`` already makes.
        # After this the holder retries every minute in silence, so without this line a
        # permanent failure leaves the daemon's log, the one the restart script tells the
        # operator to read, with nothing in it.
        print(f"assertion: {now.isoformat()}: {detail}", file=sys.stderr)
        delivery = publisher.publish(
            Message(
                event="assertion_lost",
                title="Capture at risk: power assertion not held",
                body=(
                    f"caffeinate would not start at {now.isoformat()}, in the window "
                    f"opening {window.start.isoformat()}: {detail}. The machine may "
                    "idle-sleep and stop capturing."
                ),
            ),
            now=now,
        )
        # Told either way, so a publisher that refuses does not turn one lost assertion
        # into a page every minute for the rest of the window. What it refused is on
        # stderr and journalled under ``reports/``, which the Now panel counts.
        holder.mark_reported(window)
        if not delivery.sent:
            print(f"assertion: page not sent: {delivery.reason}", file=sys.stderr)

    def raise_pages(pages: list[Page], now: datetime) -> None:
        for page in pages:
            if page.tickers:
                # The tickers the spans leave out, which have no surface and no class.
                publisher.publish(
                    Message(event="capture_down", title=page.title, body=_out_of_span_body(page)),
                    now=now,
                )
                continue
            # The title says what went quiet. The class says why, and without it a rate
            # limit that starves one ticker reads as that ticker being dead. A page with
            # no class says nothing rather than guessing: a slept-through slot attempted
            # no request, and a collapsed sampler page or a lake writes page whose
            # surfaces disagreed has no one class to name. One class is not recorded
            # anywhere: ``contracts_absent``, a chain that answered with no contract,
            # which the watchdog derives and the lake never carries (marketlake #326).
            #
            # A cause page also says since when, in ET, and ends with a line telling the
            # operator that the ``capture`` dead-man's DOWN is coming for the same outage,
            # as the design's message table pins for every cause page: token dead, rate
            # limited, and the cause form of lake writes failing (marketlake #789). Both key
            # on ``since``, which only a cause page sets, and never on the class, because a
            # per-surface page can carry ``http_401`` while the dead-man stays fed. The zone
            # is a literal ET, since ``%Z`` prints EDT half the year. The body is plain
            # text, so the check's name carries no backticks (marketlake #747).
            body = f"{page.minutes} session minutes without a durable cycle"
            if page.since is not None:
                body = f"{body} since {page.since.astimezone(MARKET_TZ).strftime('%H:%M')} ET"
            if page.cause is not None:
                body = f"{body}, failing with {page.cause}"
            # A folded page says how much it folded, the rule compaction's drift page
            # already follows. Four pages here fold.
            #
            # 1. The sampler page stands for every quotes ticker a failed batched request
            #    explains.
            # 2. The cause page stands for every surface that failed the same way.
            # 3. The stall page stands for every surface a stall charged.
            # 4. The writes page without ``since`` stands for every write failure that
            #    tripped in the same minute (marketlake #789).
            #
            # Without the count, one page for two and one page for four hundred read
            # identically. A page standing for one surface carries none, and on every page
            # but the stall page the title itself says which surface that is.
            #
            # The names are left out, except on the folded writes page below, because
            # listing them costs the body's byte budget as the roster grows and tells the
            # operator nothing the other pages do not.
            # The cause page fires only when every surface failed, so its names restate
            # the roster. The sampler page fires only when every quotes ticker failed, and
            # each ticker it leaves out is either covered by a cause page or failing its
            # own write, which pages on its own, or folds into the writes page with the
            # other write failures tripping that minute, once it reaches the threshold
            # (marketlake #771). The sampler's set holds one quotes surface per ticker, so
            # it counts tickers. The cause page and the writes page can span both surfaces
            # of a ticker, so they count surfaces.
            if len(page.surfaces) > 1:
                folded = "tickers" if page.sampler_collapse else "surfaces"
                body = f"{body}, one page for {len(page.surfaces)} {folded}"
            # The folded writes page can stand for any two or more surfaces, not the whole
            # roster, so its count alone cannot say where to look. It names up to
            # ``_OUT_OF_SPAN_NAMED`` of them the way the out-of-span page names tickers
            # (marketlake #789).
            if page.write_fold:
                names = ", ".join(str(key) for key in page.surfaces[:_OUT_OF_SPAN_NAMED])
                rest = len(page.surfaces) - _OUT_OF_SPAN_NAMED
                if rest > 0:
                    names = f"{names} and {rest} more"
                body = f"{body}: {names}"
            if page.since is not None:
                body = f"{body}. Expect Capture dead-man is DOWN in about 5 min: same outage."
            publisher.publish(
                Message(event="capture_down", title=page.title, body=body),
                now=now,
            )

    out_of_span_line = _OutOfSpanLine()
    pull_args = token_pull_command(config_path, token_path)
    # The slot of the last pull this daemon spawned, and the only state the pull keeps. A
    # restart forgets it, so a successor pulls on its first dead-token cycle.
    last_pull: datetime | None = None

    def pull_if_token_dead(slot: datetime, result: CycleResult) -> None:
        nonlocal last_pull
        if pull_runner is None or whole_daemon_cause(result) != TOKEN_DEAD:
            return
        if last_pull is not None and slot - last_pull < PULL_SPACING:
            return
        last_pull = slot
        _start_token_pull(pull_runner, pull_args, slot)

    def on_cycle(slot: datetime, result: CycleResult) -> None:
        raise_pages(watchdog.observe(result), slot)
        # A chain that keeps losing some of its windows lands data every minute, so the
        # watchdog resets on it and the dead-man stays fed. This is the page that hears it
        # (marketlake #553).
        lossy = partial_detector.observe(result)
        if lossy is not None:
            publisher.publish(
                Message(
                    event=partial_loss.PARTIAL_LOSS_EVENT,
                    title=partial_loss.PARTIAL_LOSS_TITLE,
                    body=partial_loss.page_body(lossy),
                ),
                now=slot,
            )
        # A cycle that landed real data is the strongest evidence of life, and real data
        # means a data row, so a chain segment carrying only absence markers or nothing
        # at all does not count (marketlake #326). A cycle over an empty enabled roster
        # is different: every ticker retired, so there was nothing to fetch, and that is
        # the daemon idle by design rather than broken.
        # Both feed the check. A non-empty roster where every fetch failed writes gap
        # segments and neither condition holds, so it stays unfed, which is what lets
        # the dead-man ping go silent for capture that is truly stuck. So does a roster
        # the capture spans emptied while its tickers are still enabled: nothing was
        # fetched, but those tickers owe their minutes, so the cycle does not report
        # ``nothing_to_capture`` and the line below names them (marketlake #554).
        landed_data = any(seg.landed_data for seg in result.segments)
        if landed_data or result.nothing_to_capture:
            deadman.captured(slot)
        # A dead token, or a token file the cycle could not read, is repaired by a token
        # newer than this host's, and on a host with no browser only the token parameter
        # holds one. So the pull goes out on the first such cycle rather than at the page.
        pull_if_token_dead(slot, result)
        out_of_span_line.observe(slot, result.out_of_span)
        # The vendor's payload changing shape, read off the batches this cycle just built.
        # It pages once when a column starts drifting rather than once a minute for as
        # long as it does, because a cycle a minute against a forty-a-day cap would spend
        # the whole cap in forty minutes.
        page_schema_drift(publisher, schema_drift.observe(result), now=slot)
        alarm_on_cycle(slot, result)

    def on_missed(slots: list[datetime]) -> None:
        # The roster is re-read here rather than closed over. The cycle runner re-reads
        # it every cycle, and the design has the watchdog counters read that same
        # snapshot. So a ticker onboarded mid-session starts being charged with no
        # restart, and one retired mid-session stops.
        # A read that fails takes the daemon down, and nothing here softens that. The
        # price is real and worth naming. On a capture slot it costs little, because the
        # waking minute's cycle reads the same file and raises on it too. This hook runs
        # once the cycles ahead of the stall are handed on, so its read can come before
        # that cycle's or after it. Off the capture window it costs the rest of the
        # daemon's life: the loop runs no cycle there, so a fallback would have carried
        # it to the next capture minute, which across a Friday close is the whole
        # weekend. A stall spanning a close reaches exactly that case, since the waking
        # tick queues the window's tail and starts no cycle.
        # The price is the one the design already pays on either side of this hook.
        # ``_alarm`` refuses to build on a roster that will not load, and the cycle
        # runner raises on one every minute of the session. What a fallback bought back
        # was a stale roster charging counters the file no longer names, which is the
        # failure the per-cycle re-read exists to prevent. A dead daemon is the external
        # dead-man's to report, and it does.
        # Only the enabled entries are charged. A ticker disabled in place still names
        # an entry here, but its capture span is already closed, so charging it would
        # page for a surface nothing owes any more, the same reasoning gap-marking's
        # roster read applies. An enabled entry the spans leave out is handed over too,
        # and the watchdog leaves out the tickers the last cycle named as out of span,
        # counting the slots toward their own page instead (marketlake #570). That set
        # comes from the cycle, so this hook reads no spans.
        watched = [
            Surface(surface, entry.ticker)
            for entry in load_tickers(tickers_path).enabled
            for surface in surfaces_for(entry)
        ]
        raise_pages(watchdog.missed(watched, slots), slots[-1])
        alarm_on_missed(slots)

    def on_tick(slot: datetime) -> None:
        deadman.idle(slot)
        alarm_on_tick(slot)
        # After the chain, not before it. Each wrapper does its own work and then calls
        # inward, so the innermost runs last, and ``holder.hold`` is the innermost. Asking
        # before this point asks about a minute the spawn has not been attempted in yet,
        # which sent the page a tick late. One tick is the whole margin: AC idle sleep on
        # the capture machine is one minute, so the minute this page is late by is the
        # minute the machine can spend asleep.
        report_lost_assertion(slot)
        # Last of all, so every hook above, a caller's own included, has run this minute.
        # It reads a copy of the upload's state and never waits on the upload's thread.
        if upload_alarm is not None:
            upload_alarm.check(slot)

    hooks = replace(hooks, on_cycle=on_cycle, on_missed=on_missed, on_tick=on_tick)

    def run_a_cycle(
        *, slot: datetime, close_tag: str | None, session_phase: str | None
    ) -> CycleResult:
        return run_cycle_from_config(
            clock=clock,
            config_path=config_path,
            tickers_path=tickers_path,
            token_path=token_path,
            slot=slot,
            close_tag=close_tag,
            session_phase=session_phase,
        )

    if upload is not None:
        upload.start()
    try:
        run_loop(
            session_clock,
            cycle_runner if cycle_runner is not None else run_a_cycle,
            clock=clock,
            hooks=hooks,
            should_continue=should_continue,
        )
    finally:
        # A daemon thread never holds the process open, so this matters only to a caller
        # whose loop returns, which is every test and never production.
        if upload is not None:
            upload.stop()


# -- the command-line entry ----------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m lake.daemon",
        description="The market-hours capture daemon. It runs until stopped.",
    )
    parser.add_argument("--config", help="Path to config.yaml (defaults to the standard location).")
    parser.add_argument(
        "--tickers", help="Path to tickers.yaml (defaults to the standard location)."
    )
    parser.add_argument("--token", help="Path to token.json (defaults to the standard location).")
    return parser


def _hold_nothing(args: Sequence[str]) -> None:
    """The assertion runner on a host that never sleeps: it spawns nothing.

    ``AssertionHolder`` treats a runner that hands back no process as one that held, so
    the window counts as held, ``pending_failure`` stays ``None`` and ``assertion_lost``
    never pages, and ``child_pid`` answers ``None``, so the pid stamp stays empty.

    The price is a holder that believes it holds something, which no operator sees: the
    only readers of the pid, the self-check and the Sunday job, stop asking on Linux. An
    optional holder that skipped the hold, the pid stamp and ``report_lost_assertion``
    together was considered and refused. It costs three edits instead of this one and
    changes nothing an operator sees.
    """
    return None


def main(argv: Sequence[str] | None = None) -> int:
    """The ``python -m lake.daemon`` entry. Loops forever, so it returns only when stopped.

    On macOS the loop holds a ``caffeinate`` assertion through the holder's default spawn.
    On any other host it passes ``_hold_nothing``, because a VM never sleeps and has no
    ``caffeinate`` to spawn. ``control_plane.is_macos`` decides which.
    """
    args = build_parser().parse_args(argv)
    # The senders come from ``outbox``, the only construction site in the package. The
    # config is read here as well as inside the loop, because the ntfy topic names the
    # transport and the transport is wired from out here now. They are built once, so a
    # change of ``role`` reaches the daemon only through a restart.
    #
    # The role is printed at every start, under both roles. ``role=primary`` is the line
    # that gives a misspelled key away, because ``Config.from_mapping`` ignores an unknown
    # key and ``rol: shadow`` loads as a primary. That costs one line per restart, against
    # ``_report``'s rule that an ordinary restart adds no noise.
    #
    # The wrapper puts this entry in the same class as every other one that reads an
    # operator file. A missing config or roster is an operator mistake, so it earns one
    # named line and exit 2 rather than a traceback. That matters more here than
    # elsewhere: the service manager restarts the daemon, under launchd's ``KeepAlive`` or
    # systemd's ``Restart=always``, so a traceback would repeat every few seconds in the
    # log the operator is told to read.
    #
    # ``token_store`` is read once here, as ``role`` is, so a change reaches the daemon
    # through a restart. Under ``store`` or an unknown value the daemon pulls the token
    # parameter in auth death, and under ``file`` or ``both`` it pulls nothing, because
    # that host ran the re-auth itself (marketlake #702). An unknown value prints the line
    # ``mode_of`` gives, the way the re-auth prints it.
    with input_errors_exit("daemon"):
        config = load_config(args.config)
        sends = outbox.senders(config, process="daemon", clock=SystemClock())
        print(f"daemon: role={sends.role}", file=sys.stderr)
        mode, unknown = token_store.mode_of(config)
        if unknown is not None:
            print(f"daemon: {unknown}", file=sys.stderr)
        pulls = mode in (token_store.STORE, token_store.UNRECOGNISED)
        run_loop_from_config(
            config_path=args.config,
            tickers_path=args.tickers,
            token_path=args.token,
            transport=sends.transport,
            pinger=sends.pinger,
            compaction_runner=_spawn_compaction,
            pull_runner=_spawn_token_pull if pulls else None,
            live_upload=partial(prepare_live_upload, connect=bucket_connect),
            assertion_runner=None if control_plane.is_macos() else _hold_nothing,
        )
    return 0


__all__ = [
    "TICK",
    "PULL_SPACING",
    "CycleRunner",
    "DaemonHooks",
    "LiveUploadStarter",
    "PullRunner",
    "build_parser",
    "main",
    "next_minute_top",
    "run_loop",
    "run_loop_from_config",
    "skipped_slots",
    "token_pull_command",
]


if __name__ == "__main__":
    raise SystemExit(main())
