"""The evening vendor sweep: the 18:30 weekday job, the nightly digest, and the Friday wake.

Three pieces shipped before this one and none of them had a scheduler or anywhere to report.
This is the job that runs them every weekday evening, the file that records what happened, the
message that says it in one screen, and the two alarms that were already written expecting it
to exist.

Run it with ``python -m lake.sweep``. The host's scheduler runs it at 18:30 Monday through
Friday: launchd on macOS, under ``control_plane.eod_sweep_job``, and systemd on Linux. Its
health check is the ``eod-sweep`` slug.

What one run does, in the design's own order.

1. The corporate-actions poll, so today's split flags before bars land. Two walks over sealed
   rows: ``actions.extract_dividends`` reads quotes and ``splits.detect_splits`` reads chains.
   The split walk takes the calendar as well, because whether two sealed sessions are adjacent
   is the calendar's answer and not the manifest's. Marketlake #431. It runs through
   ``split_checkpoint.walk_splits``, which resumes a ticker whose chains days were trimmed
   from the split checkpoint, and when the window key ``lake_window_sessions`` is set the run
   writes tonight's checkpoint after the walk, cut at the chains window's edge. Marketlake #786
   and #953.
2. The bar walk, ``bars.backfill_bars``. The close cross-check is inside it, against the
   session's own 16:15 quote since marketlake #618, and tonight's daily bar lands tonight
   since marketlake #962. The walk still covers every session the capture spans hold
   unlanded rather than only the one the clock is in, so a bar held on an earlier night is
   attempted again and an evening the sweep missed is recovered. Marketlake #422.
3. The validation battery, ``battery.judge``, which judges the sealed chains and quotes
   partitions and writes a quarantine verdict for what fails. The design places it between the
   bar fetch and the Friday branch, which is where this list puts it.
4. The Friday branch, which sets the Sunday one-shot wake and reads it back. It runs on macOS
   only. A Linux VM never sleeps, so it sets no wake and never calls ``sudo``.
5. The ping.
6. The AWS cost read, ``aws_cost.run``, on a host whose ``config.yaml`` names the cost export
   in ``cost_export``. It writes its own file under ``reports/aws_cost/`` and a line in the
   nightly report. Marketlake #913, and the paragraph on it below.
7. The dated report file under ``reports/``.
8. The digest, at priority 2.
9. The hand-off. ``main`` replaces this process with ``python -m lake.compact
   --after-vendor-sweep``, which uploads what the steps above wrote and pings the
   ``evening-upload`` check. Marketlake #833.

**The disk-runway check runs ahead of step 1**, right after the schema-version check and
before any walk, and on a holiday too. ``lake.runway`` computes the runway and this job is
its second consumer after the dashboard's Lake panel. Under ``runway.HEADROOM_WEEKS`` it
files an ``action`` line, and under ``runway.PAGE_FLOOR_WEEKS`` it also pages, once per run
and every night it stays that short, with no state kept between runs. Running first means
the page goes out even when a later raise loses the report file, and it puts the line at
the top of the digest, which is truncated at ``DIGEST_BYTE_CAP``. Marketlake #438.

**The bucket check runs right after the runway check**, ahead of step 1 and on a holiday too,
on a primary whose ``backup_target`` is a bucket. It reads how far the bucket's manifest copy
reaches through ``bucket.capture_owed``, and it pages every run while a captured file dated
before the last compacted session stays past that point. A failed upload pages once, on the
transition of the ``compaction`` and ``evening-upload`` checks, and nothing in this repository
repeats that page. healthchecks.io pushes only on the transition, and its reminders go by
email, which the account has off. So this job is what keeps saying so, and a run holds no state
between nights: the page clears when the watermark passes the file, through the upload, or
through a restore from the bucket, whose manifest ends where the copy ends. A read that could
not answer pages too, under its own title, because an alarm that cannot look must
not read as healthy. ``python -m lake.sweep --bucket-check`` runs this step alone and sends
what it finds, which is how an operator confirms a repair and how the drill reaches the
phone. ``infra/README.md``'s "Captured data not in the bucket" holds the repair and the
drill. Marketlake #996.

**The cost read runs after the ping and outside the session's walks**, on a holiday too,
because it reads AWS's export rather than the lake's own data. After the ping, so its S3
timeouts cannot delay it, and before the nightly file is built, so its line still reaches
that file. The whole step, its writer included, sits inside one ``except Exception``. A
failed read is an ``action`` line, and ``no_export``, ``no_delivery`` and ``refreshing`` are
``info`` lines, since ``no_export`` is expected every night before the first delivery. The
line carries the exception's type, never its message, because the digest reaches ntfy.sh.
It never reaches ``problems``, so it never withholds the ping, and it sends no page, because
cost cannot lose a captured minute. The digest can drop the line, since a holiday's carries
none and a session's is cut at ``DIGEST_BYTE_CAP``, so the dashboard's Cost panel is where
the operator meets the cost state. A scheduled job of its own is the kind of machinery the
design has rejected before, so the read joins this one.

The battery is ``lake.battery``, at step 3 above. Marketlake #406 built its spine and the
real-time entitlement check, and marketlake #407 added the other three to the same module. The
job scopes the run to the session it is about, and trading-calendar coverage is outside that
scoping on purpose: it walks the whole capture span, because a session with no partition is a
session on which nothing ran, so a check scoped to tonight could never see the night it missed.
Its census is one line in ``report`` whatever it finds.

**Its failure does not withhold the ping, and that is a decision rather than the default.** The
``eod-sweep`` row says a missed ping means the day's official bars or actions are missing, and a
battery that could not run leaves the day *unjudged* instead. That is ``_counted``'s line from
the other side: the work the check watches did happen. So the battery's own trouble rides
``report`` and its findings ride the file, while a quarantine is the run working rather than
failing and withholds nothing either.

**Why the privileged half lives here and not in the control plane.** That module's docstring
opens by refusing it: "It executes nothing privileged. No ``sudo``, no ``pmset`` write, no
``launchctl`` bootstrap, and no ``tmutil`` write runs from here." The Friday branch runs
``sudo pmset schedule``. So the control plane keeps rendering this job and reasoning about its
alarms, and it hands over the argument list through ``pmset_schedule_args`` rather than the
printed line, which carries no ``sudo`` and quotes its argument for a shell.

**When the run pings, and when it stays silent.** The design's standing rule is that every
ping fires only after the job's success condition, and that silence always means broken. The
``eod-sweep`` row says a missed ping means the day's official bars or actions are missing. So
a piece that did not finish withholds the ping, which is ``sunday_maintenance``'s shape one job
over. A held finding is the opposite: a gate refusing to land a row is the run working, and
``report.py`` already says this ping "says the run happened whether or not it found anything".
``Nightly`` keeps the two apart in the two fields ``SundayOutcome`` keeps them in, ``problems``
and ``report``, because one list would let a held finding silence the check.

**A catch-up run must not ping green.** ``RunAtLoad`` being off does not stop launchd firing a
missed 18:30 occurrence on the next wake, and ``control_plane.sunday_job`` says that coalescing
"has nothing to do with ``RunAtLoad``". Such a run fires at the 08:25 wake, against a session
whose close has not happened. On Linux the sweep's timer carries ``Persistent=true``, so a VM
that was down at 18:30 runs it once it is back up, which can be the next morning too. Every
ticker would fail the bar span check and the run would ping green while the missed evening's
bars stayed missing forever. So the bar fetch runs only once
the session's equity close has passed, and a run that skipped it for that reason stays silent.
The guard cannot refuse a real run, because the job fires at 18:30 against a 16:00 close, or
13:00 on an early close. Recovering the evening that was missed is the walk's own doing now:
marketlake #422 pointed this job at #319's span walk, so the next run that does fire reaches
every session still unlanded rather than only the one its clock sits on.

**A holiday runs none of the data work.** The schedule is Monday through Friday on both hosts, so
a non-session weekday is a holiday, and the design has "compaction and the sweep no-op on an
empty journal". The one-line digest settles it: a run whose walks found something would have
nowhere to say so. The walks read every sealed ticker-day rather than today's, or every one
after a trimmed ticker's saved cutoff, so a holiday run would re-derive yesterday's held
findings and file each one again under ``reports/withheld/`` for no new information. The run
still pings, and the Friday branch still sets the wake, which the design's pmset table states
directly. One side effect is worth naming: a holiday never builds the vendor, so it never
reads the token.

**Why the run hands off to compaction, and when it does not.** Without this hand-off the
close+15 compaction would be the only upload, and it runs two hours before this job writes
its bars partitions, its actions ledger lines and its reference-table updates. That output
would then reach the bucket about 22 hours later, and a restore made in between would be a
day behind on bars and actions. So ``main`` ends a run with ``os.execv`` on ``python -m lake.compact
--after-vendor-sweep``. An ``exec`` replaces this program with compaction's inside the same
process. That hands back all of this run's memory first, and it leaves compaction as the
job's own main process, so launchd and systemd track it with no change to the plist or the
unit. A child this run waited on would stack on its memory, and a detached one would be
killed with the job's process group when this run exited.

``sweep`` decides the hand-off and carries the answer on ``SweepOutcome``, because only it
holds the clock and the calendar. Three conditions must all hold.

1. The ``eod-sweep`` ping landed, or was recorded on a shadow. The gate is the ping rather
   than ``SweepOutcome.ok``, because ``ok`` also needs every held finding filed, the report
   file written and the digest delivered. Those three leave ``eod-sweep`` green, and gating
   the upload on them would turn ``evening-upload`` red for a fact outside the upload.
2. The day's compaction moment has passed, or the day is not a session. That is the runway
   check's own gate, read from the same variable. A catch-up run can land inside capture,
   and compaction started from here does not inherit the daemon's refusal to compact
   there.
3. The day is a weekday, the rule ``control_plane.holiday_compaction_moment`` uses. A VM down
   across Friday 18:30 sweeps on the weekend, and that output waits for Monday's close+15
   rather than being the first weekend upload. On a Sunday evening it could overlap the
   Sunday scrub, which takes no lock.

A weekday holiday passes all three, so ``evening-upload`` hears a ping every weekday, as
``compaction`` and ``eod-sweep`` do. ``main`` prints one line before the ``exec`` naming the
hand-off, and one line naming what held it back when it does not hand off. It flushes both
streams first, because an ``exec`` discards whatever Python still holds in a buffer and a
piped hand run would lose the sign-off block. After a hand-off the job's exit status is
compaction's.

**Every seam is injected and only ``main`` builds one.** That is ``control_plane.main``'s rule
and its reason, which is that a ``main`` accepting them lets a test omit one and reach the real
effect. So :func:`sweep` requires nine and defaults none: the clock, the calendar, the vendor
source, the pinger, the publisher, the schedule reader, the schedule setter, the cost
export's client source and the bucket source. Required means a caller must say, not that the
answer cannot be ``None``. The schedule setter and reader may each be ``None`` on a host with
no wake to set or read back, which is Linux, and ``sweep_from_config`` picks that from
``control_plane.is_macos``. A ``None`` setter skips the Friday branch, and a ``None`` reader
skips only its read-back. The cost source is ``None`` on a host with no ``cost_export``, and
``sweep_from_config`` then never calls ``bucket.connect``. Otherwise it is a thunk, like the
vendor source, called inside the cost step's containment. Built in ``sweep_from_config``
instead, a refused bucket setting would end the run inside ``input_errors_exit`` with no
ping, no nightly file and no hand-off. The bucket source follows the cost source for that
reason, and it is ``None`` on a shadow host and on a path target, where no bucket copy is
owed. The whole module runs offline in a test, with no network and no shelling out.

The ``exec`` is not a seam ``main`` accepts either. ``main`` builds the argument list itself
and calls ``os.execv`` through the module, so a test patches ``os.execv``, and
``tests/conftest.py`` refuses it in every test that does not.
"""

from __future__ import annotations

import os
import shlex
import subprocess
import sys
import traceback
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any

from lake import aws_cost, control_plane, outbox
from lake.actions import ActionsError, ExtractionReport, extract_dividends
from lake.alert import REFUSED, Message, Publisher, undelivered
from lake.bars import (
    CHECK_BAR_MINUTE_CLOSE,
    PERMANENT_ABANDON_REASONS,
    BackfillReport,
    BarsReport,
    SpansAbsent,
    StampNotAnInstant,
    UnsupportedBarFreq,
    backfill_bars,
    read_capture_spans,
)
from lake.battery import BatteryReport, judge, wrote_line
from lake.calendar import MARKET_TZ, Calendar, ExchangeCalendar, NotASession
from lake.capture_spans import CaptureSpansError
from lake.clock import Clock, SystemClock
from lake.config import BucketTarget, Config, GuardConstants
from lake.control_plane import (
    EOD_SWEEP_SLUG,
    PMSET_BINARY,
    AlarmCheck,
    ScheduleReader,
    check_alarms,
    expected_one_shot,
    next_sunday_wake,
    parse_pmset_schedule,
    pmset_schedule_args,
    read_pmset_schedule,
)
from lake.manifest import ManifestError, is_quarantined, latest_quarantine
from lake.paths import BARS, CHAINS, QUOTES, default_token_path
from lake.report import (
    ACTION,
    BARS_PIECE,
    DIVIDENDS_PIECE,
    HEALTHY,
    INFO,
    SPLITS_PIECE,
    Nightly,
    PieceOutcome,
    ReportLines,
    redacted,
    write_nightly,
)
from lake.runner import PING_FAILURES, Pinger, escalate_ping_failure
from lake.runway import Runway, assess
from lake.schema_versions import check_running_version
from lake.schwab import SchwabVendor, VendorAuthError
from lake.security_master import SecurityMasterError
from lake.session import COMPACTION_DELAY
from lake.split_checkpoint import Checkpoint, SplitWalk, walk_splits, write_checkpoint
from lake.splits import SplitReport
from lake.tickers import Roster, load_tickers
from lake.vendor import Vendor
from lake.window import (
    SURFACE_KEYS,
    WINDOW_KEY,
    EdgeNotFound,
    SurfaceWindows,
    surface_windows,
    window_edge,
)

# The nightly summary's wire shape, per the design's message table. Priority 2 is the silent
# tier: it lands in the notification drawer without interrupting, which is what makes one
# message every weekday evening a liveness signal for the channel rather than a page.
NIGHTLY_EVENT = "nightly_summary"
NIGHTLY_PRIORITY = 2

# What a holiday no-op sends, verbatim from the design's message table.
HOLIDAY_BODY = "Holiday, no session"

# The disk-runway page's wire shape, per the design's message table. The title takes the
# house form for a path that can lose captured minutes: a full lake volume stops compaction
# from sealing, and the day's journal lives on the same volume. It pages at the default
# ``alert.PAGE_PRIORITY``, which ``Message`` carries without being told.
DISK_RUNWAY_EVENT = "sweep_disk_runway"
DISK_RUNWAY_TITLE = "Capture at risk: lake disk runway short"

# Where the page sends the operator, by heading rather than by URL: the runbook's step that
# grows the lake volume through a reviewed pull request.
DISK_RUNWAY_REPAIR = "infra/README.md, Rerun the bootstrap, A larger lake volume"

# The bucket check's two pages, per the design's message table. Both take the house form for
# a path that can lose captured minutes: what stays off the bucket is on the VM's volume alone
# once its live copies expire. Both go out every run, for the reason ``_check_bucket_copy``
# gives, at the default ``alert.PAGE_PRIORITY``.
BUCKET_BEHIND_EVENT = "sweep_bucket_behind"
BUCKET_BEHIND_TITLE = "Capture at risk: captured data not in the bucket"
BUCKET_UNCHECKED_EVENT = "sweep_bucket_unchecked"
BUCKET_UNCHECKED_TITLE = "Capture at risk: bucket copy not checked"

# Where both pages send the operator, by heading rather than by URL.
BUCKET_REPAIR = "infra/README.md, Captured data not in the bucket"

# How long a live quotes segment's bytes last after upload, in days: the ``live`` rule's seven
# at the key and 90 as a noncurrent version, in ``infra/live/bucket.tf``.
LIVE_COPY_DAYS = 97

# How far back the bucket check looks for the last compacted session, counting today, so the
# walk reaches 13 days back. The longest run of days with no session from 2006 to 2029 is 4. A
# calendar that names none in the window raises, which pages that the check could not answer.
_LAST_SESSION_SEARCH_DAYS = 14

# Bytes in a GiB. The report line and the page print GiB because the Lake panel's
# ``bytes()`` divides by 1024, so the three surfaces print the same figure for one disk.
_GIB = 1 << 30

# The design's budget for the digest: one screen, under this many bytes. The digest carries
# counts and the report file carries the detail, which is what makes the budget hold on a
# night with many findings rather than only on the nights that have none.
DIGEST_BYTE_CAP = 1000

# Python's ``date.weekday()`` numbering. The setter runs on Friday alone.
_PY_FRIDAY = 4

# Connects to the backup bucket, as ``(target, client)``. It is a thunk for the reason the
# module docstring gives the cost source, so a refused bucket setting lands inside
# ``_check_bucket_copy`` rather than ending the run.
BucketSource = Callable[[], tuple[BucketTarget, Any]]

# Builds the vendor. It is a thunk rather than a factory taking a token path, so a holiday
# run never calls it and so never reads the token at all. ``main`` builds the real one.
VendorSource = Callable[[], Vendor]

# Runs the Sunday one-shot ``pmset`` write. The real one shells out under ``sudo``. A test
# injects a callable, which is what keeps the suite off the machine's power schedule.
ScheduleSetter = Callable[[date], None]

# The conditions that end one walk rather than the run. Each is the same set that walk's own
# command turns into one line and an exit code, so the sweep says what the command would have
# said instead of handing the operator a stack trace in the job's error log.
#
# **``OSError`` is in both tuples although no command names it, and marketlake #435 is why.**
# Every walk opens a reference file before it walks anything, and both readers deliberately catch
# ``FileNotFoundError`` alone: ``bars.read_capture_spans`` says so in its own words, because
# reporting a permission failure as "no capture spans" would send an operator to the seeder, which
# reads the same file and fails the same way. That reasoning is right for a command, where a
# person is watching a terminal, and wrong here. Measured: ``chmod 000`` on the master makes
# ``sweep()`` raise, and the run writes no report file and sends no ping.
#
# What makes that the one failure that cannot be deferred on evidence is that it destroys the
# evidence. The escape costs the battery, the report file, the digest and the ping, and on a
# Friday the Sunday one-shot wake, so the canary and the weekly scrub do not run either. The ping
# is the alarm, and this silences the alarm and then silences the thing that would have noticed
# the alarm stopped. ``CLAUDE.md`` puts the dead-man, the watchdog, the canary and the backup
# outside its zero-count rule for exactly this shape.
#
# **What this does not cover, so the entry is not read as wider than it is.** No httpx exception
# subclasses ``OSError``, measured across its whole hierarchy, so a refused connection or a read
# timeout still escapes this. That is the likelier 18:30 failure of the two, and marketlake #450
# owns it: the fix is to wrap a transport error into ``VendorError`` at the ``SchwabVendor`` seam,
# where ``bars._walk`` already contains it per ticker-day. What ``OSError`` does catch from the
# vendor side is the arm that reaches the socket directly, such as ``ssl.SSLError`` and
# ``ConnectionResetError``, and those are caught here rather than per ticker-day, which is #446.
#
# The record surface was already built for this refusal. ``PieceOutcome.refusal_class`` reasons
# about an ``OSError`` reaching it and drops the message, "because an ``OSError`` says the
# filename it failed on, which is an absolute path on the capture machine". So the digest carries
# the class and the path stays on the job's own stdout. Nothing there needed changing; the
# refusal simply never arrived.
#
# **The price is named rather than hidden.** A refusal caught here ends the whole walk, and the
# ledger walks are ordered by ticker, so an ``OSError`` raised deep in one costs every ticker
# after it. That is the objection marketlake #352's own test records against widening this tuple,
# and it answered a per-ticker condition at the per-ticker level instead. This is a net under
# that, not a replacement for it: a reference-file read happens before any ticker is walked, so
# its blast radius is the whole walk however it is caught, and for anything raised deeper a
# refused piece is still strictly better than a lost evening. Containing the deeper ones where
# they belong is marketlake #446.
# ``ManifestError`` as the class rather than one of its members, the lesson ``_BARS_REFUSALS``
# below already writes down. Both walks read through ``lake.loader``, which resolves the
# quarantine ledger on every partition it opens and publishes a damaged one as this error. Six
# shapes reach here, three from each layer of that read. ``manifest.read_quarantine`` refuses the
# whole file, as ``manifest.TornLedger`` for a read that stopped with verdicts written behind it,
# as ``manifest.LedgerNotUtf8`` for bytes that do not decode, and as
# ``manifest.LedgerHasByteOrderMark`` for a byte-order mark, which is valid UTF-8 and so reaches
# neither of the other two.
# ``manifest.latest_quarantine_by_check`` refuses one entry above it, three ways: a line that
# parses and names no partition, one whose ``partition`` cannot be a dict key, and one whose
# ``check`` cannot be. Executed against
# `8fb1fda`, the line naming no partition already took this whole run down, and with it the
# battery, the report file, the digest, the ping and the Friday wake, on a lake whose only fault
# was one bad line in a ledger these walks do not even write. Marketlake #469 made the torn read
# likely enough to matter, since a crash mid-append needs no hand-malformed line, and marketlake
# #495 added the bytes that do not decode, which until then escaped this tuple as a
# ``ValueError``. Marketlake #506 added the byte-order mark, which escaped both: it decodes, so
# it is not #495, and on a one-entry ledger it read as a torn tail and lifted the quarantine
# rather than refusing at all.
#
# **The one shape this tuple could not reach was closed at the raise rather than by widening
# here, and marketlake #514 is that change.** An entry whose ``partition`` cannot be a dict key
# raised a bare ``TypeError`` out of ``manifest.latest_quarantine_by_check``, which is neither a
# ``ManifestError`` nor an ``OSError``, so it escaped this tuple the way the non-decodable bytes
# did before marketlake #495. Executed against `ba348f3`, a ledger holding ``{"partition": []}``
# took this whole run down. It is now a ``ManifestError`` and lands here with its five siblings.
# So the six above are what reaches this tuple rather than every way the ledger can be damaged.
#
# **This answers ``manifest._latest_by_partition``'s own sentence rather than ignoring it.**
# That docstring says raising is safe because the two callers that must survive it already
# catch it, and that "every other caller is a place where stopping is correct". These walks
# are a third surviving caller, and the difference is what stopping costs here. There it is one
# read that answers wrongly. Here it is every later step of the 18:30 job, none of which reads
# a ledger at all. The walk still stops: it is refused, named in ``problems``, and it withholds
# the ping, which is what the ``eod-sweep`` row already means by a missed ping. What it no
# longer does is take the battery and the Friday wake down with it.
#
# **A damaged *manifest* ledger still stops this run, one step later.** Marketlake #514 gave
# ``manifest._latest_by_partition`` the same guard, so the two walks above are contained for it
# too, through ``actions.surface_ticker_days``. The bars backfill below is not: ``lake.bars``
# resolves the same ledger through ``manifest.latest_entries`` and ``_BARS_REFUSALS`` carries no
# ``ManifestError``, so the run dies there before the report file is written and the walks'
# recorded refusal reaches nobody. The claim above is therefore redeemed for the quarantine
# ledger and not for the manifest. Marketlake #517 owns that tuple entry. It is not marketlake
# #447, whose three pieces are detecting a torn fragment, reporting it through the Sunday scrub
# and correcting ``append_line``'s docstring, and which has never carried this.
#
# **``ActionsError`` and ``SecurityMasterError`` as the classes, and marketlake #497 is why.**
# This tuple used to name ``MasterAbsent`` and ``MasterUnreadable``, one member of each family,
# beside two entries that already named their class. Two siblings reach here and both are raised
# by a read that runs before any ticker is walked, so both took the whole 18:30 job down.
# ``UnsupportedSchemaVersion`` comes out of ``SecurityMaster.read`` through ``from_table``, which
# ``actions.read_master`` does not fold because it keeps its ``FileNotFoundError`` arm narrow on
# purpose. ``LedgerLineError`` comes out of ``entry_key``, reached through ``actions.latest``,
# which both walks call once for the run to compare every ticker-day against one snapshot.
# Executed against `9e767ab`, one ledger line naming no ``type`` raised out of ``sweep()`` and
# the run wrote no report file and sent no ping.
#
# **This does not widen a blast radius, which is the objection marketlake #446 owns.** The
# members that are per-ticker are already contained per-ticker, in both walks:
# ``extract_dividends`` catches ``(UnresolvedSymbol, AmbiguousSymbol)`` and ``detect_splits``
# catches them at both of its ``resolve_instrument`` call sites. ``occ_mapping.write_mappings``'s
# caller draws a related line one level down, re-raising ``MasterAbsent`` and ``MasterUnreadable``
# and containing ``SecurityMasterError`` per boundary. So what reaches this tuple is by
# construction the kind whose blast radius is the whole walk however it is caught. That site
# sorts by member rather than by class, which is marketlake #509 rather than this change.
#
# **The price is named rather than hidden.** Naming ``ActionsError`` means a future
# ``UnresolvedSymbol`` escaping that per-ticker catch would be caught here and cost every ticker
# after it its dividends, where today it would end the run. The cost is the blast radius and not
# the reporting: a refusal writes the report file and withholds the ping, where an escape writes
# no file and sends nothing, so this path says strictly more than the one it replaces. What is
# lost is the exit code and the eleven tickers. That is the standing cost of naming a class
# instead of listing members, and this tuple already pays it for ``ManifestError`` while the one
# below pays it for ``CaptureSpansError``.
#
# The members are replaced rather than joined. ``except`` treats every entry identically, so a
# subclass beside its base buys nothing, and a redundant name reads as though it did.
#
# **One family still escapes this tuple and it is not one of these.** ``SchemaVersionsError`` is
# marketlake #494. It is named so this entry is not read as covering every way a ledger can fail.
#
# A ledger byte that is not UTF-8 used to escape here too, as a ``ValueError``, and no longer
# does. Marketlake #495 closed that for the quarantine ledger and #499 for the manifest and the
# corporate-actions ledger, each refusing as its own module's class, so ``ManifestError`` and
# ``ActionsError`` above already carry them. What that does not buy is the run: the bar walk
# below reads the manifest too and ``_BARS_REFUSALS`` names no ``ManifestError``, so a damaged
# manifest ledger is collected here and still ends the job there. Marketlake #517 is that half.
#
# The level below sorts these same two families by member rather than by class, at
# ``splits.py``'s mapping write, so a sibling lands in the per-boundary arm the re-raise exists
# to keep it out of. That is marketlake #509 and it is not fixed here, because it decides
# whether a condition ends a walk rather than what this job records.
_LEDGER_REFUSALS = (ActionsError, SecurityMasterError, ManifestError, OSError)
# ``CaptureSpansError`` as the class rather than one of its members, which is the lesson
# ``bars.main`` already wrote down for itself: naming ``SpansUnreadable`` alone left its sibling
# ``UnsupportedSpansSchemaVersion`` reaching the operator as a stack, and a spans file from a
# newer version of this code is the one shape of it a person actually meets. The 18:30 job reads
# that file for the first time under marketlake #422, so it inherits the lesson rather than
# rediscovering it. Escaping here would cost the battery, the report file, the digest, the ping
# and, on a Friday, the Sunday wake.
#
# **``SecurityMasterError`` here is the same hole as the tuple above, and marketlake #497 is
# still why.** ``lake.bars`` has its own ``_read_master`` folding ``FileNotFoundError`` alone, so
# ``UnsupportedSchemaVersion`` escaped this tuple too. Measured: widening the tuple above alone
# left a master stamped with a version this code does not read still taking the whole run down,
# from the bar walk rather than the ledger walks. Fixing one tuple would have been this file
# repeating its own lesson one tuple over.
#
# **``ActionsError`` here changes nothing today, and it is named for uniformity rather than for
# a failure.** The only member of that family this walk can raise is ``MasterAbsent``, which the
# tuple already carried. ``lake.bars`` never resolves the actions ledger, so ``LedgerLineError``
# cannot arise, and ``UnresolvedSymbol`` is contained per ticker-day beside ``AmbiguousSymbol``
# at the resolve. Measured under #497: replacing this entry with ``MasterAbsent`` leaves the
# suite green, and that is an equivalence rather than a gap. It is written here because the
# alternative is one tuple naming a class and its sibling naming a member, which reads as an
# oversight, and because a walk that later reads an adjusted view would meet the ledger through
# ``loader._in_view``.
#
# ``SpansAbsent`` stays beside ``CaptureSpansError`` because it is a ``BarsError`` and the class
# beside it does not cover it.
_BARS_REFUSALS = (
    ActionsError,
    SecurityMasterError,
    SpansAbsent,
    CaptureSpansError,
    StampNotAnInstant,
    UnsupportedBarFreq,
    NotASession,
    VendorAuthError,
    OSError,
)

# The ``bars abandoned`` reasons that say the sealed partition holds no usable close are
# ``bars.PERMANENT_ABANDON_REASONS``, and a census line naming only these is ``INFO``. The set
# lives in ``bars`` since marketlake #947, because the walk reads it too: a daily bar abandoned for
# one of these is gated against its session's 1-minute bars instead, so it is counted here only
# while that partition is missing as well. ``bars.GateSkip`` carries the reason as the
# class-shaped token, which ``bars`` calls "what separates a quarantine somebody can sign off from
# a gap nothing can rebuild". The other three want a human. ``PartitionAbsent`` is a manifested
# partition gone from disk, which wants a restore, ``PartitionQuarantined`` a sign-off, and
# ``PartialRead`` a schema change (marketlake #530). A chains, quotes or bars partition comes back
# from the bucket through ``python -m lake.bucket restore-range`` (marketlake #784), which is also
# what brings back a trimmed 1-minute partition the fallback needs.
#
# ``SnapAbsent`` took ``NoSpotClose``'s place when marketlake #618 moved the gate's reference
# onto the session's own 16:15 row, read by minute. A gap row at that minute is the same
# permanent absence the old read met at 16:00, and the live lake's six abandoned ticker-days
# carry it. Without it here the census line would turn to ``ACTION`` on the first night.


def set_sunday_wake(sunday: date) -> None:
    """The real setter: ``sudo -n /usr/bin/pmset schedule wakeorpoweron "<date> 19:55:00"``.

    ``-n`` is what makes this safe inside a LaunchDaemon. A daemon has no terminal, so a
    missing or drifted sudoers drop-in would otherwise leave the job waiting on a password
    nobody can type. With ``-n`` sudo refuses instead and the run reports it, which withholds
    the ping, and that is the only way an unset one-shot is ever found: by Sunday evening a
    wake that fired and one that was never set look the same.

    The binary is named by the full path the drop-in grants. The three arguments come from
    ``control_plane.pmset_schedule_args``, so the string ``sudo`` joins them into is the one
    that module's anchored rule matches.
    """
    subprocess.run(
        ["sudo", "-n", PMSET_BINARY, *pmset_schedule_args(sunday)],
        check=True,
        capture_output=True,
        text=True,
        stdin=subprocess.DEVNULL,
    )


def count_gaps(lake_root: Path | str, day: date) -> int | None:
    """How many gap rows the day's sealed capture surfaces hold, or ``None``.

    A gap row is any row whose ``row_kind`` is ``gap``, so this is not a count of missed
    minutes. A minute a surface missed whole writes one gap row. A chain that lost some of its
    date windows in a minute that still landed data writes one absence-marker gap row per
    expiration it lost, or one per lost window holding no known expiration, beside its data
    rows. So one partial chain minute can add a dozen. At the option close, the close guard
    adds one ``option_close_series_absent`` gap row for each expiration the intraday chain
    carried and the close+5 fill did not. On 2026-12-04 the count was 825, all
    ``http_429`` absence markers on SPY and QQQ chains, and no minute was missed whole
    (marketlake #553). The digest prints this number as ``gaps``, and relabelling it is
    marketlake #1062.

    ``None`` means no partition for that day exists, which is a different answer from zero and
    has to stay one. Compaction seals at close+15, an hour and a half before this job runs, so
    an absent partition at 18:30 says the seal did not happen rather than that the day was
    clean. Reporting zero would read as a perfect day.

    ``row_kind`` is read straight from Parquet rather than through the loader, and the reason
    is that this is a count of a column rather than a read of rows for meaning. The loader
    returns one snapshot per ticker-day, which is the wrong shape for a whole day's marker
    rows, and it exposes no count. The read is cheap for the same reason it is narrow: the
    column is dictionary-encoded and nothing else is touched. Counting both of the lake's
    chain partitions for 2026-09-16, 9,915,616 rows, took 0.09 seconds.

    A quarantined partition is counted like any other. Quarantine is a verdict about whether
    data can be trusted, and this is a count of what capture failed to collect, which a later
    verdict does not change. ``lake.battery`` runs earlier in this same invocation, so the
    condition can now arise on a night the battery quarantines something, and the answer is
    unchanged by it.
    """
    import pyarrow.compute as pc

    from lake.journal import ROW_KIND_COLUMN, ROW_KIND_GAP
    from lake.parquet_footer import read_whole

    root = Path(lake_root)
    total = 0
    found = False
    for surface in (CHAINS, QUOTES):
        for partition in sorted((root / surface).glob(f"ticker=*/date={day.isoformat()}.parquet")):
            found = True
            table = read_whole(partition, columns=[ROW_KIND_COLUMN])
            column = table[ROW_KIND_COLUMN]
            total += pc.sum(pc.equal(column, ROW_KIND_GAP)).as_py() or 0
    return total if found else None


def count_quarantined(lake_root: Path | str) -> int:
    """How many partitions the quarantine ledger currently withholds.

    ``lake.battery`` is what writes the verdicts this counts, and it runs earlier in this same
    job, so the number is this evening's rather than last evening's. A lake with no
    ``quarantine.jsonl`` reads as no entries, which is what keeps this from raising on a fresh
    lake.

    A damaged ledger raises rather than reading low, because any count this reader could
    still take from one would say nothing. From a torn read it is the entries in front of the
    damage and reads low, from bytes that do not decode there is nothing to count, and from a
    byte-order mark it is either low by the verdict the mark discarded or right about a partition
    no reader asks about. Six shapes raise as a ``manifest.ManifestError``, the six the comment
    above ``_LEDGER_REFUSALS`` enumerates, so this names the class rather than one of its members.
    One of them is an entry whose ``partition`` cannot be a dict key, which raised a bare
    ``TypeError`` until marketlake #514.
    :func:`_counted` catches every one of them, because it catches bare ``Exception``, and
    reports the line.

    This is the whole ledger's open count rather than tonight's new findings. From the first
    verdict until a human signs it off, every night's file carries a standing non-zero number.
    That is quarantine being loud on purpose. What separates a new finding from an old one is
    :attr:`lake.battery.BatteryReport.appended`, which this run reports as the line
    ``battery wrote N quarantine lines`` under ``Nightly.report``.
    """
    root = Path(lake_root)
    return sum(1 for entry in latest_quarantine(root).values() if is_quarantined(entry))


def _subjects(held: Sequence) -> tuple[str, ...]:
    """Each held finding as ``<symbol> <observed_on> <check>``, for the report file.

    The three fields are the ones a reader needs to find the finding's own file under
    ``reports/withheld/``, which is keyed on ``observed_on``. What the gate computed and what
    it compared against stay out, because that pair is in the withheld file already and this
    one is a summary.
    """
    return tuple(
        f"{item.finding.symbol} {item.finding.observed_on.isoformat()} {item.finding.check}"
        for item in held
    )


def _ledger_outcome(report: ExtractionReport | SplitReport) -> PieceOutcome:
    """One corporate-actions walk's result, reduced to the plain values the file carries.

    ``skipped`` is read as a field on both reports. It used to be read through a ``getattr``
    default, because only ``SplitReport`` carried it and ``ExtractionReport`` did not, which
    meant the dividends piece reported zero skips on every night by construction. Marketlake
    #352 gave the dividend walk the same record, so the default has nothing left to cover and
    a defensive one that cannot fire is a line the next reader has to reason about.
    """
    return PieceOutcome(
        landed=len(report.appended),
        held=len(report.held),
        unfiled=len(report.unfiled),
        unchanged=report.unchanged,
        skipped=len(report.skipped),
        subjects=_subjects(report.held),
    )


def _dividend_outcome(report: ExtractionReport) -> PieceOutcome:
    """The dividend walk's result, which is :func:`_ledger_outcome`'s plus its ``frozen`` count.

    ``frozen`` is passed here rather than read in :func:`_ledger_outcome`, because only
    ``ExtractionReport`` carries it, and that function's docstring records why a field one
    report lacks is not read through a ``getattr`` default.
    """
    return replace(_ledger_outcome(report), frozen=report.frozen)


def _bars_outcome(report: BarsReport | BackfillReport) -> PieceOutcome:
    """The bar walk's result, reduced the same way.

    Either report shape answers, because the four values read here are named the same on both.
    The nightly run hands it a ``BackfillReport`` and a by-hand single-session fetch still hands
    it a ``BarsReport``, and neither spelling is this function's to choose.

    ``unwalked`` is the one field only the backfill carries and it is deliberately not folded in.
    It names a ticker-day the plan could not resolve, which is reference data disagreeing rather
    than a walk that did not finish, so it belongs on the report's detail lines and not in a count
    that decides whether the piece refused.
    """
    return PieceOutcome(
        landed=len(report.landed),
        held=len(report.held),
        unfiled=len(report.unfiled),
        skipped=report.skipped,
        subjects=_subjects(report.held),
    )


def _counted(what: str, read: Callable[[], int | None], report: ReportLines) -> int | None:
    """One summary count, or ``None`` with a line saying why it could not be read.

    The three counts are a summary of the run rather than the run itself, so a failure
    here must not cost the record. They sit between the work and the ping, and an
    uncontained raise would take the report file and the digest with it while the check
    read green, which is the silence ``report.py`` exists to end. The partitions most
    likely to be unreadable are the ones a battery would quarantine, and
    :func:`count_gaps` opens every one of them on purpose.

    The failure is report-tier rather than a problem. The work the check watches did
    happen, so a count nobody could take must not withhold the ping.
    """
    try:
        return read()
    except Exception as exc:  # noqa: BLE001 - a summary must not cost the record
        report.add(f"{what} unreadable: {type(exc).__name__}: {exc}", ACTION)
        return None


def _refused(exc: BaseException) -> PieceOutcome:
    """A walk that stopped on one of its named conditions."""
    return PieceOutcome(refusal=f"{type(exc).__name__}: {exc}")


@dataclass(frozen=True)
class SweepOutcome:
    """What one sweep run did, for the command's sign-off block.

    ``filed_at`` is the report file, or ``None`` when the write failed, in which case
    ``filing_error`` names the class that refused it. That failure does not withhold the ping,
    because the work the check watches did happen. It costs an exit code and a line in the
    digest, which is the shape ``compact`` gives a schema-drift file it could not write.

    ``digest`` is the message that was built, whether or not it was sent, and ``delivered``
    says which. A digest that did not go is recorded under ``reports/alerts/`` like any other
    lost page, and **no run ever counts it**. ``undelivered`` is read before the digest is
    published, so this run cannot see its own loss, and it is keyed on the day the page
    failed, so the next evening reads a different directory. Every other page this job can
    raise is counted, because the refused-ping escalation happens before that read. The
    digest is the one message whose own failure no count reaches, which is why ``ok`` has to
    carry it.

    That matters more here than the arithmetic suggests. A topic quiet for weeks because
    nothing broke looks exactly like a dead subscription, and this message is the design's
    answer to that. A night where it silently did not go is the night the answer stops
    working.

    ``battery`` is what :func:`lake.battery.judge` returned, or ``None`` on a holiday and on a
    run whose battery refused. :meth:`render` prints its census, because a night that judged
    nothing and a night that judged the lake and found it clean are different answers and a
    block that printed neither would render them the same. ``lake.battery.render`` states that
    rule for the hand run and this is the same rule for the job's own block.

    ``hand_off`` says whether :func:`main` replaces this process with the evening upload, and
    ``held_back`` names the conditions that stopped it when it does not. The module docstring
    lists the three. Both default to no hand-off, so an outcome built anywhere but
    :func:`sweep` never starts an upload. Neither reaches ``Nightly``, so the report file and
    the dashboard read the same night they read before marketlake #833.
    """

    nightly: Nightly
    digest: Message
    delivered: bool
    battery: BatteryReport | None = None
    filed_at: Path | None = None
    filing_error: str | None = None
    hand_off: bool = False
    held_back: str | None = None

    @property
    def ok(self) -> bool:
        """Whether nothing about this run needs a person to look at it.

        Five conditions, and ``delivered`` is here for the reason the class docstring
        gives: it is the only failure this job can have that no count anywhere reaches.
        """
        return (
            not self.nightly.problems
            and self.nightly.pinged
            and self.nightly.unfiled == 0
            and self.filed_at is not None
            and self.delivered
        )

    def render(self) -> str:
        """A human-readable sign-off block."""
        nightly = self.nightly
        lines = [
            f"Vendor sweep for {nightly.day.isoformat()}"
            f" ({'session' if nightly.session else 'holiday'})"
        ]
        for name, outcome in nightly.pieces:
            if outcome.refusal is not None:
                lines.append(f"  {name}: did not run, {outcome.refusal}")
            else:
                lines.append(
                    f"  {name}: landed {outcome.landed} held {outcome.held}"
                    f" unchanged {outcome.unchanged} skipped {outcome.skipped}"
                    + ("" if outcome.frozen is None else f" frozen {outcome.frozen}")
                )
        if self.battery is None:
            lines.append("  battery: did not run")
        else:
            lines.append(
                f"  battery: judged {self.battery.judged}"
                f" quarantined {self.battery.quarantined} clean {self.battery.cleared}"
                f" insufficient_history {self.battery.insufficient_history}"
                f" out_of_scope {self.battery.out_of_scope}"
                # **The three counts that say what happened to the ledger**, rather than what
                # the checks answered. The docstring above claims this block follows "the same
                # rule" as ``battery.render``, and while the block printed ten of that
                # function's thirteen counts the claim was not true. Marketlake #477 made it
                # true.
                #
                # **What they add is the zero.** ``judge`` appends one report line per
                # deferred, per withheld and per released partition, and the loop below prints
                # every one of them, so a night that honoured a sign-off already said so by
                # name here, in the report file and in the push. What no line can say is that
                # nothing happened, because an absent line reads the same whether the run
                # looked or not. That is this block's own rule one field along.
                # ``quarantined`` cannot stand in for ``deferred``: it counts quarantined
                # findings, which read the same whether or not a sign-off held.
                #
                # ``released`` is additionally the one no later run reproduces.
                # ``decide_partition`` computes it as ``held_before and not held_after``, and
                # ``held_before`` is the ledger as this run found it, so a hand run tomorrow
                # reads a ledger already showing the partition readable and reports zero. Its
                # line survives in the report file and its count does not.
                #
                # This spends no digest bytes. ``digest_body`` takes ``Nightly``, which carries
                # no battery field, so the 1000-byte cap is untouched by anything added here.
                f" deferred {self.battery.deferred}"
                f" withheld {self.battery.withheld}"
                f" released {self.battery.released}"
                f" scope_unknown {self.battery.scope_unknown}"
                f" unreadable {self.battery.unreadable}"
                f" sessions_owed {self.battery.sessions_owed}"
                f" sessions_missing {self.battery.sessions_missing}"
                # Printed only above zero, so a lake that never trims renders this line exactly
                # as it did before marketlake #782. ``battery.BatteryReport`` gives the reason.
                + (
                    f" sessions_trimmed {self.battery.sessions_trimmed}"
                    if self.battery.sessions_trimmed
                    else ""
                )
                + f" wrote {len(self.battery.appended)}"
            )
        lines.append(
            f"  gaps={'unsealed' if nightly.gaps is None else nightly.gaps}"
            f" quarantined={nightly.quarantined}"
            f" disagreements={nightly.disagreements}"
            f" pages_lost={nightly.pages_lost}"
        )
        for problem in nightly.problems:
            lines.append(f"  problem: {problem}")
        for line in nightly.report:
            lines.append(f"  report: {line}")
        if self.filed_at is None:
            lines.append(f"  report file NOT written: {self.filing_error}")
        else:
            lines.append(f"  report file: {self.filed_at}")
        lines.append(
            f"  digest sent={self.delivered} pinged={nightly.pinged} slug={EOD_SWEEP_SLUG}"
        )
        return "\n".join(lines)


def digest_body(nightly: Nightly) -> str:
    """The one-screen digest, under :data:`DIGEST_BYTE_CAP` bytes.

    A holiday sends the one line the design's message table pins and nothing else.

    Otherwise it carries counts and never a list of findings. The design's budget is one
    screen, and a digest that listed what was held would sit under the cap on every night
    anyone tested it and over the cap on the night that mattered. The per-finding detail is in
    the report file, and the pile under ``reports/withheld/`` is where each finding's own
    record already sits.

    Three things beyond the four counts earn their bytes. A walk that did not run says so with
    its reason, because that is what withheld the ping. A ping that did not land says so,
    because otherwise the only signal is a check going quiet, which reads as a dead machine. A
    report file that could not be written says so, because this message is then the only copy
    of these numbers that exists.
    """
    if not nightly.session:
        return HOLIDAY_BODY

    gaps = "unsealed" if nightly.gaps is None else str(nightly.gaps)
    lines = [
        f"gaps {gaps}, quarantined {nightly.quarantined},"
        f" disagreements {nightly.disagreements}, pages lost {nightly.pages_lost}"
    ]
    for name, outcome in nightly.pieces:
        if outcome.refusal is not None:
            # The class alone, for the reason ``PieceOutcome.refusal_class`` gives. The
            # fuller string stays on the job's own stdout, which ``render`` below prints.
            lines.append(f"{name}: did not run, {outcome.refusal_class}")
        else:
            lines.append(
                f"{name}: landed {outcome.landed}, held {outcome.held},"
                f" unchanged {outcome.unchanged}, skipped {outcome.skipped}"
                + ("" if outcome.frozen is None else f", frozen {outcome.frozen}")
            )
    if not nightly.pinged:
        lines.append("ping did not land")
    for line in nightly.report:
        # Redacted for the reason ``PieceOutcome.refusal_class`` gives, which names the
        # digest explicitly. A report-tier line is composed as a place and then an
        # exception, so ``redacted``'s keep-two-fields rule is the one that fits it,
        # and it is the same rule the report file applies to the same list.
        lines.append(f"report: {redacted(line)}")
    body = "\n".join(lines)
    # The cap is the design's, and a body over it is truncated rather than dropped. A digest
    # that did not arrive is indistinguishable from a dead subscription, which is the one
    # thing this message exists to rule out.
    encoded = body.encode("utf-8")
    if len(encoded) <= DIGEST_BYTE_CAP:
        return body
    ellipsis = "…"
    room = DIGEST_BYTE_CAP - len(ellipsis.encode("utf-8"))
    return encoded[:room].decode("utf-8", "ignore") + ellipsis


def _runway_figures(runway: Runway) -> tuple[str, str]:
    """The count and date, then the free space, the reserve and the rate, as two phrases.

    Neither carries ``": "``. ``report.redacted`` keeps only the first two fields of a line
    split on it, so a number after a second one would vanish from the report file and the
    digest. The rate takes two places because a session is well under one GiB.
    """
    days = runway.capture_days_left
    unit = "capture day" if days == 1 else "capture days"
    filled = runway.exhausts_on.isoformat() if runway.exhausts_on is not None else "undated"
    free = runway.free if runway.free is not None else 0
    return (
        f"{days} {unit} left, fills {filled}",
        f"{free / _GIB:.1f} GiB free less a {runway.reserve / _GIB:.1f} GiB journal reserve,"
        f" at {runway.peak / _GIB:.2f} GiB a session",
    )


def _page_disk_runway(publisher: Publisher, runway: Runway, *, now: datetime) -> None:
    """Page that the runway is under the floor, and echo it to stderr.

    No path, no URL and no value from the config directory, per the design's rules for
    every body, and well under its 1,000-byte budget whatever the numbers are. The echo
    follows ``battery.page_delayed_feed``: stderr carries the body unless the publisher
    refused it for carrying a secret, because printing it then would undo the redaction.
    """
    count, space = _runway_figures(runway)
    body = f"{count}: {space}. Grow the lake volume: {DISK_RUNWAY_REPAIR}."
    _page(
        publisher,
        Message(event=DISK_RUNWAY_EVENT, title=DISK_RUNWAY_TITLE, body=body),
        name="disk-runway",
        now=now,
    )


def _page(publisher: Publisher, message: Message, *, name: str, now: datetime) -> None:
    """Send one page and echo it to stderr, unless the publisher refused it for a secret."""
    delivery = publisher.publish(message, now=now)
    if delivery.reason == REFUSED:
        print(f"sweep: {name} page refused: it carried a secret", file=sys.stderr)
        return
    print(f"sweep: {message.title}: {message.body}", file=sys.stderr)
    if not delivery.sent:
        kept = "written down" if delivery.recorded else "lost"
        print(f"sweep: {name} page not sent: {delivery.reason}, {kept}", file=sys.stderr)


def _check_disk_runway(
    lake_root: Path,
    *,
    day: date,
    now: datetime,
    calendar: Calendar,
    publisher: Publisher | None,
    report: ReportLines,
) -> None:
    """File the runway in the nightly report when short or unreadable, and page under the floor.

    The value is ``lake.runway``'s and is never recomputed here, so the panel and this line
    read the same number off the same rule.

    A reading that failed is a line rather than a pass. ``assess`` raises nothing for a bad
    read: it names a device that would not read in ``space_error`` and counts the paths the
    walk could not read in ``usage.refused``, and ``short`` reads False in both cases. So
    each of those files its own ``action`` line, and so does anything ``assess`` lets
    through. A healthy night files nothing.

    The page goes through the publisher, never through ``problems``. A problem withholds the
    ping, which healthchecks would report as missing bars, and it pages only on the
    transition to down, so a runway that stayed short would never page again and would hide
    a real sweep failure behind it. ``publisher`` is ``None`` only in a test, the guard
    ``battery.judge``'s delayed-feed page carries. The page goes out every night the runway
    stays critical: the sweep is its own process and runs once a night, so it cannot spend
    a capture page's place under ``alert.DEFAULT_DAILY_CAP``.
    """
    try:
        runway = assess(lake_root, today=day, calendar=calendar)
        if runway.space_error is not None:
            report.add(f"disk runway unreadable: {runway.space_error}", ACTION)
        usage = runway.usage
        if usage.refused > 0:
            # Each named refusal carries its own ``": "``, so it is rewritten as
            # ``quotes (PermissionError)`` to keep the count inside the second field.
            named = []
            for refusal in usage.refusals:
                where, separator, kind = refusal.partition(": ")
                named.append(f"{where} ({kind})" if separator else refusal)
            more = usage.refused - len(named)
            if more > 0:
                named.append(f"{more} more")
            noun = "path" if usage.refused == 1 else "paths"
            report.add(
                f"disk runway walk refused: {usage.refused} {noun}, {', '.join(named)}",
                ACTION,
            )
        if runway.short:
            count, space = _runway_figures(runway)
            report.add(f"disk runway short: {count}, {space}", ACTION)
        if runway.critical and publisher is not None:
            _page_disk_runway(publisher, runway, now=now)
    except Exception as exc:  # noqa: BLE001 - a runway that cannot be read must not cost the record
        report.add(f"disk runway unreadable: {type(exc).__name__}: {exc}", ACTION)


def _last_compacted_session(now: datetime, calendar: Calendar) -> date:
    """The latest session whose compaction moment has passed. Raises when none is found.

    The moment is the one the runway check waits for, the option close plus
    ``COMPACTION_DELAY``. So at 18:30 on a session it is that session, on a holiday it is the
    session before, and on a catch-up run the morning after a missed evening it is the session
    the upload last had a chance at.
    """
    today = now.astimezone(MARKET_TZ).date()
    for back in range(_LAST_SESSION_SEARCH_DAYS):
        day = today - timedelta(days=back)
        if calendar.is_session(day) and calendar.option_close(day) + COMPACTION_DELAY <= now:
            return day
    raise LookupError(f"no compacted session in the {_LAST_SESSION_SEARCH_DAYS} days to {today}")


def _check_bucket_copy(
    lake_root: Path,
    *,
    bucket_source: BucketSource | None,
    now: datetime,
    calendar: Calendar,
    publisher: Publisher | None,
    report: ReportLines,
) -> None:
    """Page while a captured file dated before the last compacted session stays off the bucket.

    A file from the last compacted session itself sends no page yet. That session's upload may
    still be the one the ``compaction`` and ``evening-upload`` checks are about to answer for,
    and those two page first. So the first page here lands on the next session's evening, and
    it lands every weekday after that until the watermark passes the file. A file not yet late
    still files an ``INFO`` line, which names the oldest such day, so the bucket never reads as
    current while it holds fewer captured files than the manifest records. A night with nothing
    owed writes one ``HEALTHY`` line, because an alarm that reads zero needs a record that it
    looked.

    The answer comes from the bucket and the lake's manifest on every run, and nothing is
    kept between runs. The check neither withholds the ping nor reaches ``problems``, for the
    reasons ``_check_disk_runway`` gives: a held ping would report missing bars, and its
    transition would page once. The upload's own failure has already spent that transition,
    which is why this page repeats. The sweep is its own process, so it cannot spend a capture
    page's place under ``alert.DEFAULT_DAILY_CAP``.

    The connection, the read and the calendar walk raise into one containment, the settings
    refused while connecting and a damaged lake manifest included, because a raise here would
    take the digest, the ping and the hand-off with it, and the hand-off is the upload that
    might clear the debt. What it catches becomes the same page as a bucket that could not
    answer, under the exception's type alone, since the page reaches ntfy.sh. The stack trace
    goes to stderr, where the job's journal keeps it for whoever repairs it.

    It speaks only while this job runs. A run stopped before it, by a config or roster that
    will not load, leaves the debt to the ``eod-sweep`` check's own page.
    """
    if bucket_source is None:
        return
    from lake.bucket import CaptureOwed, capture_owed  # lazy: only a bucket target needs it

    try:
        target, client = bucket_source()
        owed = capture_owed(lake_root, target, client)
        last = _last_compacted_session(now, calendar)
    except Exception as exc:  # noqa: BLE001 - an alarm that cannot run must say so, not stop the job
        print(traceback.format_exc(), file=sys.stderr, end="")
        owed = CaptureOwed(unknown=type(exc).__name__)
    if owed.unknown is not None:
        report.add(f"bucket copy not checked: {owed.unknown}", ACTION)
        if publisher is not None:
            body = (
                f"The sweep could not compare the lake's manifest with the bucket's copy: "
                f"{owed.unknown}. Captured data may be off the bucket: {BUCKET_REPAIR}."
            )
            _page(
                publisher,
                Message(event=BUCKET_UNCHECKED_EVENT, title=BUCKET_UNCHECKED_TITLE, body=body),
                name="bucket-check",
                now=now,
            )
        return
    late = [day for day, _ in owed.files if day < last]
    if not late:
        if owed.files:
            count, oldest = len(owed.files), owed.files[0][0].isoformat()
            report.add(f"bucket copy owes {count} from {oldest}", INFO)
        else:
            report.add("bucket copy current", HEALTHY)
        return
    count = len(late)
    noun = "file" if count == 1 else "files"
    oldest = late[0].isoformat()
    report.add(f"bucket copy behind: {count} captured {noun}, oldest {oldest}", ACTION)
    if publisher is not None:
        body = (
            f"{count} captured {noun} off the bucket, oldest {oldest}. The upload is not "
            f"landing. Chains have no other copy, and quotes' live copies expire about "
            f"{LIVE_COPY_DAYS} days after upload: {BUCKET_REPAIR}."
        )
        _page(
            publisher,
            Message(event=BUCKET_BEHIND_EVENT, title=BUCKET_BEHIND_TITLE, body=body),
            name="bucket-check",
            now=now,
        )


def _checkpoint_edge(
    stored: Mapping[str, object],
    guards: GuardConstants | None,
    *,
    calendar: Calendar,
    day: date,
    report: ReportLines,
) -> date | None:
    """Tonight's checkpoint edge, the chains window's, or ``None`` when none is written tonight.

    ``stored`` maps each window key to its stored value, unjudged. ``window.surface_windows``
    judges them together, and ``None`` from it is a host without ``lake_window_sessions``,
    which is every host that does not trim, whatever its per-surface keys hold. Each key it
    refuses files one ``action`` line naming the key. A refused ``lake_window_sessions`` or
    chains key writes no checkpoint, because the trim refuses the whole run on it, and a refused
    quotes or bars key still writes one (marketlake #953).

    The edge is the chains window's, never the narrowest or ``lake_window_sessions``'s, because
    the trim cuts chains at it and a bars window that keeps every session counts no edge at all.
    Once it is counted, :func:`_check_surface_edges` counts each other window the trim will.
    Nothing here withholds the ping, because no captured data is at risk, and a night with no
    checkpoint lets marketlake #438's runway alarm cover the growth.
    """
    resolved = surface_windows(stored, guards or GuardConstants())
    if resolved is None:
        return None
    for why in resolved.refused.values():
        report.add(f"lake window refused: {why}", ACTION)
    if resolved.run_refusal is not None:
        return None
    chains = resolved.windows[CHAINS]
    assert chains is not None, "the judge refuses all on the chains key"
    edge = _window_edge(chains, calendar=calendar, day=day, report=report)
    if edge is not None:
        _check_surface_edges(resolved, chains, calendar=calendar, day=day, report=report)
    return edge


def _window_edge(
    sessions: int, *, calendar: Calendar, day: date, report: ReportLines
) -> date | None:
    """The chains window's edge tonight, or ``None`` with an ``action`` line when it cannot be.

    ``sessions`` was judged already, so this judges nothing and files no refusal of its own.
    """
    try:
        return window_edge(calendar, day, sessions)
    except EdgeNotFound as exc:
        report.add(f"lake window edge not found: {exc}", ACTION)
        return None
    except Exception as exc:  # noqa: BLE001 - a calendar that cannot answer must not cost the record
        # ``window_edge`` turns every refusal it knows into ``EdgeNotFound``. This is the
        # backstop for one it does not, the way the Friday wake contains the same calendar.
        report.add(f"lake window edge not found: {type(exc).__name__}", ACTION)
        return None


def _check_surface_edges(
    resolved: SurfaceWindows, chains: int, *, calendar: Calendar, day: date, report: ReportLines
) -> None:
    """File a line for each quotes or bars edge tonight's trim will not be able to count.

    Only a numeric window that differs from the chains window has an edge of its own. The line
    names the key the window was read from, so a window inherited from ``lake_window_sessions``
    names that key, and quotes and bars inheriting one window file one line. The checkpoint is
    untouched, because the trim keeps only that surface whole, and compaction's own line reaches
    only the daemon's log. Any exception counts, since a hex window the judge passed raises
    ``ValueError`` in the count's own message, and an escape from here would cost the night's
    report file and ping.
    """
    counted: set[tuple[str, int]] = set()
    for surface in (QUOTES, BARS):
        sessions = resolved.windows.get(surface)
        if sessions is None or sessions == chains:
            continue
        key = resolved.sources[surface]
        if (key, sessions) in counted:
            continue
        counted.add((key, sessions))
        try:
            window_edge(calendar, day, sessions)
        except EdgeNotFound as exc:
            report.add(f"lake window edge not found: {key}, {exc}", ACTION)
        except Exception as exc:  # noqa: BLE001 - as in ``_window_edge``
            report.add(f"lake window edge not found: {key}, {type(exc).__name__}", ACTION)


def _file_split_refusals(
    split_report: SplitReport, *, problems: list[str], report: ReportLines
) -> None:
    """File each ticker the split walk refused, as a problem and as one bounded report line.

    Each problem withholds the ping and carries the refusal's full text, repair included.
    ``digest_body`` renders no problem line, so without the report line the phone would read
    "ping did not land" with no reason. The report line names the tickers, which the roster
    bounds, and holds one ``": "``, so ``report.redacted`` keeps it whole.
    """
    refused = split_report.refused
    for refusal in refused:
        problems.append(f"splits did not run for {refusal.ticker}: {refusal.reason}")
    if refused:
        names = ", ".join(refusal.ticker for refusal in refused)
        report.add(f"splits refused {len(refused)} ticker(s): {names}", ACTION)


def _write_split_checkpoint(
    root: Path,
    walked: SplitWalk,
    *,
    day: date,
    now: datetime,
    problems: list[str],
    report: ReportLines,
) -> None:
    """Write tonight's split checkpoint, or file why it was not written.

    A failed write withholds the ping, since the trim then reads last night's checkpoint and a
    night of it repeating is a fault worth a page. The write is contained broadly, the way the
    battery is, because what can raise here reaches past the ledger families
    ``_LEDGER_REFUSALS`` names, ``ArrowInvalid`` among them.

    A lake with no chains day has no ticker to save, and writes nothing.
    """
    if walked.blocked:
        problems.append(
            "split checkpoint not written: the checkpoint on disk cannot be read and a ticker "
            "still needs it, so it is kept for the repair"
        )
        report.add("split checkpoint not written: CheckpointUnreadable", ACTION)
        return
    if not walked.entries:
        return
    try:
        write_checkpoint(
            root,
            Checkpoint(session_day=day, entries=walked.entries),
            recorded_at=now,
            guard=not walked.replaces_unreadable,
        )
    except Exception as exc:  # noqa: BLE001 - a failed write must not cost the record
        problems.append(f"split checkpoint not written: {type(exc).__name__}: {exc}")
        report.add(f"split checkpoint not written: {type(exc).__name__}", ACTION)


def _friday_wake(
    *,
    now: datetime,
    calendar: Calendar,
    schedule_setter: ScheduleSetter,
    schedule_reader: ScheduleReader | None,
) -> tuple[list[str], ReportLines]:
    """Set the Sunday one-shot and read it back. Returns the problems and the report lines.

    The set runs on a Friday alone, holiday no-ops included, which the design's pmset table
    states directly. Its failure is a problem and withholds the ping, because nothing else in
    the system sets that wake and the Sunday read-back cannot catch a missed one.

    The read-back's verdict is report-tier rather than a page, which is the rule
    ``SundayOutcome.report`` carries: pmset alarm drift rides the nightly report "because the
    pre-open self-check already catches a missed wake an hour before the bell". So drift lands
    in the file and does not withhold the ping.

    ``expected_one_shot`` is what makes the read-back meaningful. It expects the one-shot only
    between the Friday sweep that sets it and its own firing, so the check is asking about the
    wake this run just set rather than about one that fired days ago.

    A ``None`` reader skips the read-back and adds no report line, the way the Sunday job
    skips its own. ``sweep_from_config`` resolves the setter and the reader one at a time,
    so a caller passing only a setter would otherwise add ``pmset read-back unreadable`` to
    every Friday's report.
    """
    problems: list[str] = []
    report = ReportLines()

    try:
        sunday = next_sunday_wake(now, calendar)
    except Exception as exc:  # noqa: BLE001 - a calendar that cannot answer is the same failure
        # Inside the ``try`` because the docstring above promises containment and this
        # call can raise too. ``next_sunday_wake`` walks forward for the next session and
        # gives up after fourteen days, and the calendar package refuses a date past its
        # own right bound. Either way nothing set the wake, which is what the message says.
        problems.append(f"sunday one-shot wake not set: {type(exc).__name__}: {exc}")
        return problems, report

    try:
        schedule_setter(sunday)
    except Exception as exc:  # noqa: BLE001 - every failure here is the operator's to see
        # ``stderr`` is text under the real setter, which passes ``text=True``, and bytes
        # under a caller that does not. Decoding rather than interpolating is what keeps a
        # ``b'...'`` repr out of the operator's line.
        detail = getattr(exc, "stderr", None) or ""
        if isinstance(detail, bytes):
            detail = detail.decode("utf-8", "replace")
        problems.append(
            f"sunday one-shot wake not set for {sunday.isoformat()}: "
            f"{type(exc).__name__}: {detail.strip() or exc}"
        )
        return problems, report

    if schedule_reader is None:
        return problems, report

    try:
        schedule = parse_pmset_schedule(schedule_reader())
    except Exception as exc:  # noqa: BLE001 - an unreadable read-back is a finding, not a crash
        alarms = AlarmCheck(
            repeat_ok=False,
            one_shot_ok=False,
            problems=(f"pmset read-back unreadable: {type(exc).__name__}: {exc}",),
        )
    else:
        alarms = check_alarms(schedule, one_shot_date=expected_one_shot(now, calendar))
    # pmset alarm drift, every line of it: a wake that will not fire wants a human.
    for line in alarms.problems:
        report.add(line, ACTION)
    return problems, report


def _read_aws_cost(
    cost_client: aws_cost.ClientSource | None,
    root: Path,
    *,
    now: datetime,
    report: ReportLines,
) -> None:
    """Read the cost export, file its report and add its line, all inside one containment.

    ``None`` is a host with no export, which runs no read and writes no file. ``aws_cost.run``
    turns a failed read into a ``failed`` entry, so a failure still writes a file that says
    so. A missing file means the read never ran or its file was not written, and a write that
    failed adds its own ``ACTION`` line to the nightly report. The outer catch is the backstop
    for anything ``run`` did not expect. Nothing here touches ``problems``, so nothing
    here can withhold the ping, which has already been sent.
    """
    if cost_client is None:
        return
    try:
        entry = aws_cost.run(cost_client, root, now=now)
        line = aws_cost.report_line(entry)
        if line is not None:
            report.add(*line)
        try:
            aws_cost.write_cost_report(root, entry, now=now)
        except Exception as exc:  # noqa: BLE001 - a lost cost file must not cost the record
            report.add(f"aws cost report not written: {type(exc).__name__}", ACTION)
    except Exception as exc:  # noqa: BLE001 - cost cannot lose a captured minute
        report.add(f"aws cost read failed: {type(exc).__name__}", ACTION)


def _held_back(*, pinged: bool, compacted: bool, day: date) -> str | None:
    """What stops tonight's hand-off to the evening upload, or ``None`` when nothing does.

    Every condition that failed is named, joined into one phrase, so the line ``main`` prints
    says the whole reason. ``compacted`` is the runway check's gate, computed once in
    :func:`sweep` and handed here rather than worked out a second time.
    """
    reasons = []
    if not pinged:
        reasons.append(f"the {EOD_SWEEP_SLUG} ping did not land")
    if not compacted:
        reasons.append("the day's compaction moment has not passed")
    if day.weekday() not in control_plane._PY_WEEKDAYS:
        reasons.append(f"{day.isoformat()} is a weekend")
    return ", ".join(reasons) if reasons else None


def sweep(
    *,
    lake_root: Path | str,
    clock: Clock,
    calendar: Calendar,
    roster: Roster,
    vendor_source: VendorSource,
    pinger: Pinger,
    ping_url: str,
    publisher: Publisher | None,
    schedule_reader: ScheduleReader | None,
    schedule_setter: ScheduleSetter | None,
    cost_client: aws_cost.ClientSource | None,
    bucket_source: BucketSource | None,
    guards: GuardConstants | None = None,
    window_sessions: int | str | None = None,
    window_sessions_chains: int | str | None = None,
    window_sessions_quotes: int | str | None = None,
    window_sessions_bars: int | str | None = None,
) -> SweepOutcome:
    """Run one evening sweep. Every seam is required, and the module docstring says why.

    ``window_sessions`` is ``Config.lake_window_sessions`` as loaded, unjudged. It is a setting
    rather than a seam, so it defaults to ``None``, an absent key, the way ``guards`` does. The
    three ``window_sessions_*`` keywords are the per-surface keys, as loaded and unjudged, and
    default to absent the same way (marketlake #953).

    ``publisher`` alone may be ``None``, which sends no digest and escalates no refused ping.
    That is what lets a test drive the run without a page reaching anywhere, and it is the
    same allowance ``escalate_ping_failure`` already makes. ``schedule_setter`` and
    ``schedule_reader`` may be ``None`` on a host with no wake, and the module docstring
    says what each skips. ``cost_client`` is ``None`` on a host with no cost export, and
    ``bucket_source`` on a shadow host or a path target.

    The order below is the design's, and two placements in it were decided rather than
    inherited. The ping comes before the report file, because ``pinged`` is part of what the
    file records and the ping is one bounded GET whose failures are already contained. The
    file still comes before the digest, which is the longer call and the one that reaches a
    third party.
    """
    root = Path(lake_root)
    now = clock.now()
    day = now.astimezone(MARKET_TZ).date()
    session = calendar.is_session(day)

    problems: list[str] = []
    report = ReportLines()
    pieces: list[tuple[str, PieceOutcome]] = []

    # **Marketlake #130: is the running schema version recorded in the lake at all.** Nothing
    # forces ``python -m lake.schema_versions`` to be run beside a deliberate bump, and a
    # version whose shape is recorded nowhere makes every read of its rows refuse. The daemon
    # asks the same question at startup and pages once. This is the recurring half, because a
    # resident daemon carries the tree it was started with, so a deploy with no restart lands
    # the new version in the lake from *this* process: ``backfill_bars`` below stamps
    # ``journal.SCHEMA_VERSION`` on every bar it writes.
    #
    # Report-tier rather than a problem, which is ``_counted``'s line. The work the
    # ``eod-sweep`` check watches did happen, so a summary must not withhold the ping. The
    # line then repeats every weekday until the tool is run, the cadence ``count_quarantined``
    # already sets.
    #
    # Outside the session branch, because a holiday skips the walks and this is not a walk.
    # The condition does not depend on the session and the report file is written on every
    # run, holiday no-op included.
    #
    # **One of the four verdicts cannot survive a session evening, and that is marketlake
    # #494 rather than this call's doing.** The fourth, a ledger this process was refused
    # permission to open, does survive: ``PermissionError`` is an ``OSError``, which
    # ``_LEDGER_REFUSALS`` names, so the walks refuse and this line still reaches the report
    # (marketlake #536). ``_LEDGER_REFUSALS`` below does not name
    # ``SchemaVersionsError``, so a ledger this code cannot read raises out of
    # ``extract_dividends`` and out of this function, taking the report file, the digest and
    # the ping with it. The line is computed and lost with them. A holiday survives, because
    # a holiday opens no reference file. The daemon's startup check still reports that
    # verdict, so the condition is not invisible while #494 is open.
    version_check = check_running_version(root)
    if not version_check.ok:
        report.add(version_check.summary, ACTION)

    # **Marketlake #438: the disk runway**, once the day's journal has been compacted. Before
    # then the growing journal is already missing from free space and the full journal
    # reserve comes off as well, so a catch-up run mid-session would read 9 to 13 sessions
    # short and could page falsely. The moment is the option close plus
    # ``COMPACTION_DELAY``, the one compaction waits for, rather than the equity close, since
    # a run between 16:00 and 16:30 would still read today's journal. A day with no session
    # has no journal to wait for, and the ``not session`` arm short-circuits first because
    # ``option_close`` refuses a non-session. Gating on ``today in usage.unsealed`` instead
    # would silence the night a compaction failed, which is a night this check is for.
    #
    # The same answer gates the hand-off to the evening upload at the end of the run, for the
    # same reason: compaction started from this job inherits none of the daemon's refusal to
    # compact inside capture. It is computed once so the two cannot disagree.
    compacted = not session or calendar.option_close(day) + COMPACTION_DELAY <= now
    if compacted:
        _check_disk_runway(
            root, day=day, now=now, calendar=calendar, publisher=publisher, report=report
        )

    # **Marketlake #996: captured data the bucket does not hold**, ahead of every walk and on
    # a holiday too, so the page goes out even when a later raise loses the report file, the
    # reason the module docstring gives the runway check. It reads the bucket and not the
    # upload's outcome, so it still speaks on the night the upload stopped speaking. It sits
    # after the runway check so a runway ``ACTION`` line still leads the digest.
    _check_bucket_copy(
        root,
        bucket_source=bucket_source,
        now=now,
        calendar=calendar,
        publisher=publisher,
        report=report,
    )

    if session:
        closed = calendar.session_close(day) <= now
        # **Each walk carries its own arguments, because the two no longer take the same ones.**
        # ``detect_splits`` takes the calendar under marketlake #431: it decides whether two
        # sealed sessions are adjacent, and the manifest cannot answer that for a session the
        # lake never captured. ``extract_dividends`` reads ``ex_date`` off the row rather than
        # deriving it from a pair, so an uncaptured session cannot move its key and it needs no
        # calendar. The loop stays, because what it holds is the refusal containment and the
        # piece naming, which are still one rule for both.
        #
        # **The split walk runs through ``split_checkpoint.walk_splits``**, marketlake #786, which
        # resumes a ticker whose chains days were trimmed from the checkpoint or refuses it. The
        # window edge goes in only when the window key is set, because the edge is what the
        # checkpoint written below is cut at, and nothing is written without the key. The edge
        # is the chains window's (marketlake #953).
        edge = _checkpoint_edge(
            {
                WINDOW_KEY: window_sessions,
                SURFACE_KEYS[CHAINS]: window_sessions_chains,
                SURFACE_KEYS[QUOTES]: window_sessions_quotes,
                SURFACE_KEYS[BARS]: window_sessions_bars,
            },
            guards,
            calendar=calendar,
            day=day,
            report=report,
        )
        split_walks: list[SplitWalk] = []

        def splits_walk() -> SplitReport:
            walked = walk_splits(lake_root=root, clock=clock, calendar=calendar, edge=edge)
            split_walks.append(walked)
            return walked.report

        walks: tuple[tuple[str, Callable[[], Any], Callable[[Any], PieceOutcome]], ...] = (
            (
                DIVIDENDS_PIECE,
                partial(extract_dividends, lake_root=root, clock=clock),
                _dividend_outcome,
            ),
            (SPLITS_PIECE, splits_walk, _ledger_outcome),
        )
        for name, walk, reduce in walks:
            try:
                pieces.append((name, reduce(walk())))
            except _LEDGER_REFUSALS as exc:
                pieces.append((name, _refused(exc)))
        for walked in split_walks:
            _file_split_refusals(walked.report, problems=problems, report=report)
            if edge is not None:
                _write_split_checkpoint(
                    root, walked, day=day, now=now, problems=problems, report=report
                )
        if closed:
            # **The walk is the backfill, not a single session, and marketlake #422 is why.**
            # When marketlake #422 made the swap, a daily bar was fetched only once the
            # calendar-next session had sealed, which at 18:30 on session S it has not. The
            # single-session fetch said that settled itself because the next run would land the
            # bar, and it did not: the next run fetched the *next* session and met the same
            # absence for it, and nothing scheduled ever came back. So the nightly job landed no
            # daily bar at all, and this walk is what makes that promise true.
            #
            # **Marketlake #962 removed that wait, and the walk stays.** Tonight's daily bar is
            # now fetched tonight, gated against its own session's 16:15 quote, which compaction
            # sealed at close+15. What still needs the walk is everything a single session
            # cannot reach: a bar the gate or the span check held on an earlier night, and an
            # evening this job did not run at all. Neither is manifested, so the next run walks
            # it again with nothing written down to clear.
            #
            # **A session whose own quotes have not sealed is skipped, which is marketlake
            # #434.** Such a ticker-day used to be fetched, gated against a close nobody had
            # captured, and held, which spent a vendor request and filed a withheld file on a
            # gate that could not pass. Whether the session has sealed is this lake's to answer
            # rather than the vendor's, so the walk asks it first and reports the ticker-day
            # under ``unsettled`` instead. A session skipped tonight is a session tomorrow's run
            # still walks.
            #
            # ``backfill_bars`` is the walk that already existed, marketlake #319, and it
            # subsumes the single-session fetch rather than running beside it: ``_span_sessions``
            # puts a session in range once its equity close has arrived, so at 18:30 today is in
            # range along with every earlier session still unlanded.
            #
            # **Its cost is bounded rather than reasoned about, which is marketlake #478.** This
            # comment used to argue the walk was safe because a run at the 1-minute lookback
            # deadline is 88 requests against a ceiling of 120 a minute. That argument holds only
            # for a lake whose manifest is intact. A rebuilt or restored one skips nothing and
            # asks for every session the spans cover, back to back, and nothing paces the loop.
            #
            # ``guards.bars_request_budget`` is what answers it now. One run spends at most that
            # many requests and this job fires once a day, so the budget is also the most that can
            # reach the vendor in any rolling minute, and a budget under the ceiling makes the
            # crossing arithmetically impossible however fast the run fires. What a run does not
            # reach is not manifested, so the next evening's plan still holds it. The constant
            # carries the five measurements that picked it.
            #
            # The manifested skip still avoids the vendor call as well as the write, so every
            # ticker-day that already landed costs nothing and an ordinary evening never comes
            # near the bound.
            #
            # A date flag is not the alternative. ``bars._build_parser`` records one written and
            # removed before merge, because it is a backfill selector with no capture-span floor
            # and one typo would land bars for a session the lake never captured. This walk takes
            # no date at all.
            try:
                walked = backfill_bars(
                    lake_root=root,
                    vendor=vendor_source(),
                    clock=clock,
                    calendar=calendar,
                    # **Enabled only, which is the nightly's own scope rather than the walk's.**
                    # ``_require_supported_plan`` checks every ticker-day the plan holds, retired
                    # ones included, because a by-hand recovery run fetches those on purpose. Its
                    # docstring says ``_require_supported``'s narrower rule "stops holding" for
                    # that reason. Pointing the nightly job at this walk makes it hold again: a
                    # stale ``bars:`` line on a retired ticker would raise ``UnsupportedBarFreq``,
                    # end the bars piece and withhold the ping every night, for a ticker nothing
                    # captures. That is the exact harm ``_require_supported`` exists to prevent.
                    #
                    # Filtering restores the scope the nightly had before marketlake #422, so a
                    # retired ticker's unlanded bars stay the by-hand backfill's to recover, which
                    # is where they already were.
                    roster=Roster(roster.enabled),
                    spans=read_capture_spans(root),
                    # Passed straight through, ``None`` included, because the callee resolves it
                    # to the design's pinned defaults. That is the shape ``judge`` below already
                    # takes.
                    guards=guards,
                )
                pieces.append((BARS_PIECE, _bars_outcome(walked)))
                # A ticker-day the plan could not resolve, which is the master and the spans
                # disagreeing. It is not a refusal, so it does not withhold the ping, and it is
                # not a held finding, so no withheld file carries it. Without a line here it
                # would reach nobody.
                #
                # **One line, counted, rather than one line each.** The list is the plan's, so it
                # repeats every night and grows by a ticker-day per trading day: ``retire
                # --remove`` drops the roster entry and leaves the closed span, so every session
                # that span covered is unresolvable for ever. Rendered in full it walks the
                # nightly report into ``digest_body``'s 1000-byte cap and truncates it, and what
                # falls off the end first is the battery's own census, which is appended after
                # these. A line that silences the check above it is worse than no line, so this
                # one is bounded and the full list stays in the by-hand ``--backfill`` run.
                if walked.unwalked:
                    report.add(
                        f"bars unwalked: {len(walked.unwalked)} ticker-day(s), "
                        f"first: {walked.unwalked[0]}",
                        ACTION,
                    )
                # A daily ticker-day whose gate has no close of record, and no 1-minute close to
                # stand in for it (marketlake #947). Its ``Minute`` reasons say a restore or a
                # sign-off of the 1-minute partition would land it. It is
                # not a refusal, so it does not withhold the ping, and marketlake #434 is what
                # stopped it being a held finding: filed nightly under ``reports/withheld/`` it
                # was a permanent condition wearing an incident's clothes, and a genuinely new
                # failure on night two hundred read as one more in the count.
                #
                # **Counted per reason, rather than naming the first entry.** The list repeats
                # every night, so rendered in full it walks this report into ``digest_body``'s
                # byte cap and truncates the battery's census off the end, and the full list
                # stays on the by-hand ``--backfill`` run's own output. Naming the first entry
                # was the obvious bound and it is the wrong one, twice over.
                #
                # ``report.redacted`` keeps two colon-separated fields, and an entry is itself
                # composed as a ticker-day and then a reason, so a line reading "first: SPY 1d
                # 2026-09-08: NoSpotClose" reaches both the digest and the nightly file as
                # "first" with nothing after it. The ``unwalked`` line above has the same shape
                # and loses its entry the same way. A line with one colon in it survives whole.
                #
                # The reason is read off ``GateSkip`` rather than parsed back out of its
                # rendered line. That record exists for this: the two spellings agreed only
                # because a class name carries no ``": "`` of its own, and nothing pinned that.
                #
                # ``sorted`` is what makes the line the same on two runs over one lake. A
                # ``Counter`` keeps insertion order, which here is the walk's session order, so
                # an outage and a quarantine would swap places in the census according to which
                # session came first and a reader diffing two nights would see a change that is
                # not one.
                #
                # And the walk takes ``plan.days`` newest session first under marketlake #478, so
                # the first entry is whichever ticker-day the newest session in range produced.
                # That changes every evening, so naming it would report a different subject each
                # night while saying nothing about what moved. The argument was the same before
                # #478 inverted the order and the reason was the mirror image of this one: the
                # slot belonged to the live lake's six permanent ticker-days from the 2026-09-08
                # outage for ever, and a quarantine appearing tonight would move a count from six
                # to seven and be named nowhere.
                # Counting the classes is bounded by how many reasons exist, which is four, and
                # a new class appearing in the line is the signal that something changed.
                #
                # A ``report`` line is the right carrier rather than a count on ``PieceOutcome``.
                # That record holds "plain values rather than the walk's own report" shared by
                # all three walks, and a bars-only number beside ``landed`` and ``held`` is what
                # its import-direction rule refuses. The line reaches the nightly file, the
                # digest and the dashboard's History panel. On the nights between the newest and
                # the oldest it reads, the panel folds an ``INFO`` line whose text matches the
                # report before's into one count, so a census that reads the same every night is
                # drawn in full on the newest night and a count that moves shows as a new line
                # (marketlake #617). Every one of those three reads it through
                # ``report.redacted``, which is the other half of why it counts classes rather
                # than naming an entry.
                #
                # **``unsettled`` is deliberately not reported here.** It is a ticker-day that
                # cannot be judged yet, because its own session's quotes have not sealed. Since
                # marketlake #962 a healthy 18:30 run leaves it empty, so a non-empty one means
                # the session's quotes did not seal, and an alarm already covers each way that
                # happens. A compaction that did not run or did not finish misses its ping, which
                # the ``compaction`` check alarms on. One that refused the ticker-day as schema
                # drift or damaged segments still pings, and pages on the refusal instead. A line
                # here would repeat those alarms in a second place. It still reaches the by-hand
                # run's own output, which is where a reader who wants it goes.
                if walked.abandoned:
                    reasons = Counter(entry.reason for entry in walked.abandoned)
                    census = ", ".join(
                        f"{count} {reason}" for reason, count in sorted(reasons.items())
                    )
                    # ``INFO`` only when every reason says the sealed partition holds no
                    # usable close and no 1-minute partition was ever recorded to stand in, which
                    # nothing can change. The others want a human: a restore, a sign-off, or a
                    # schema change (marketlake #530), of the quotes or of the 1-minute bars.
                    report.add(
                        f"bars abandoned: {len(walked.abandoned)} ticker-day(s), {census}",
                        INFO if set(reasons) <= PERMANENT_ABANDON_REASONS else ACTION,
                    )
                # A daily bar gated against its session's 1-minute bars because its 16:15 quote
                # was missed, which is marketlake #947. It reports no fault: the bar landed, and
                # the vendor's daily candle is the same official close whichever reference judged
                # it. The reference is looser, the last regular trade rather than the close, so
                # the line counts the bars it judged, night by night, and a second line counts
                # those whose close passed only by lying inside the last candle (#1038). Neither
                # names a bar, for the reason the abandoned census above gives, and the by-hand
                # ``--backfill`` block names each. Each carries one ``": "`` so
                # ``report.redacted`` keeps it whole.
                minute_gated = [
                    entry for entry in walked.landed if entry.gated_by == CHECK_BAR_MINUTE_CLOSE
                ]
                if minute_gated:
                    report.add(
                        f"bars gated against the 1m bars: {len(minute_gated)} ticker-day(s)",
                        INFO,
                    )
                by_range = [entry for entry in minute_gated if entry.by_range]
                if by_range:
                    report.add(
                        f"bars whose close passed inside the last 1m candle: {len(by_range)} "
                        "ticker-day(s)",
                        INFO,
                    )
                # A ticker-day the run's request budget stopped it from fetching, which is
                # marketlake #478. It is the only line here that reports no fault: the run spent
                # what it was allowed and the next evening's plan still holds the remainder,
                # because a ticker-day that was never fetched was never manifested. So it does not
                # withhold the ping and it files no withheld record, and without a line here a
                # bounded run would look exactly like a complete one.
                #
                # **Counted, and only when the bound actually bit.** An ordinary evening reaches
                # nothing like the budget, so the condition is on the list rather than on the
                # budget being reached, and a run whose last ticker-day was also its last request
                # reports nothing. The full list stays on the by-hand ``--backfill`` run's own
                # output, for the reason the two lines above give: rendered whole it would walk
                # this report into ``digest_body``'s byte cap and truncate the battery's census off
                # the end.
                #
                # **What was spent is read off the report rather than off the constant.**
                # ``attempted`` is the count of ticker-days that reached the vendor, so on a run
                # the budget bit it is the budget, and reading it here means the line cannot
                # disagree with the walk. Naming ``guards.bars_request_budget`` instead would be a
                # second source for one number, and this job may hold ``None`` for the guards
                # while the walk resolved its own default.
                #
                # The line carries one ``": "``, so ``report.redacted`` keeps it whole. Measured
                # in digest form it runs 58 to 63 bytes across the range of counts it can carry,
                # from a single deferred ticker-day to five figures of them, against a 1000-byte
                # cap the three bars lines together reach about a sixth of.
                if walked.deferred:
                    report.add(
                        f"bars deferred: {len(walked.deferred)} ticker-day(s), "
                        f"{walked.attempted} request(s) spent",
                        INFO,
                    )
            except _BARS_REFUSALS as exc:
                pieces.append((BARS_PIECE, _refused(exc)))
        else:
            # A catch-up run for an 18:30 the host missed: launchd fires it on the Mac's next
            # wake, and systemd's ``Persistent=true`` once a VM is back up. Fetching now would
            # ask for a session still in progress.
            #
            # The guard stays although the walk above now applies its own per-session ceiling and
            # would simply leave today out. What it costs is the earlier sessions that run could
            # still have recovered, and that costs nothing lasting: this day's own 18:30 fires
            # later and walks them. Dropping it would be a second behaviour change riding on
            # #422's, and the count of runs that have met this branch is zero.
            close = calendar.session_close(day)
            pieces.append(
                (
                    BARS_PIECE,
                    PieceOutcome(
                        refusal=(
                            f"the {day.isoformat()} equity close at "
                            f"{close.isoformat(timespec='minutes')} has not passed"
                        )
                    ),
                )
            )

    # Step 3, the design's own placement: after the bar fetch and before the Friday branch.
    # Contained in its own tuple for the reason ``_LEDGER_REFUSALS`` exists, and with a broad
    # catch under it. The partitions most likely to make this raise are the ones a battery would
    # quarantine, and it opens every one of them on purpose, so an uncontained raise here would
    # cost the Friday wake, the ping and the report file on exactly the night that mattered.
    battery: BatteryReport | None = None
    if session:
        try:
            battery = judge(
                root,
                now=now,
                calendar=calendar,
                day=day,
                guards=guards,
                publisher=publisher,
            )
        except Exception as exc:  # noqa: BLE001 - the battery must not cost the record
            report.add(f"battery did not run: {type(exc).__name__}: {exc}", ACTION)
        else:
            report.pour(battery.report, battery.report_kinds)

    # A host with no wake to set, which is Linux, passes no setter and skips the branch.
    if schedule_setter is not None and day.weekday() == _PY_FRIDAY:
        wake_problems, wake_report = _friday_wake(
            now=now,
            calendar=calendar,
            schedule_setter=schedule_setter,
            schedule_reader=schedule_reader,
        )
        problems.extend(wake_problems)
        report.pour(wake_report.lines, wake_report.kinds)

    for name, outcome in pieces:
        if outcome.refusal is not None:
            problems.append(f"{name} did not run: {outcome.refusal}")

    # Read before the ping, and each one contained. These are a summary of the run, and
    # an uncontained raise between the ping and the file would lose the record and the
    # digest on a night the check had already gone green.
    gaps = _counted("gap count", lambda: count_gaps(root, day), report) if session else None
    quarantined = _counted("quarantine count", lambda: count_quarantined(root), report)
    pages_lost = _counted("lost-page count", lambda: undelivered(root, day), report)

    pinged = False
    if not problems:
        try:
            pinger.ping(ping_url)
            pinged = True
        except PING_FAILURES as exc:
            problems.append(f"ping failed: {type(exc).__name__}")
            # A refused ping feeds no check, so no check can ever go silent to report it.
            # This job runs once per process, so it pages at most once per run by
            # construction and needs no ``SlugEscalation`` to hold that.
            escalate_ping_failure(exc, slug=EOD_SWEEP_SLUG, publisher=publisher, now=now)

    if battery is not None and battery.appended:
        # ``ACTION``, because this line is how a new quarantine reaches the nightly, and for
        # the two checks that report and never page it is the only sign of one. The count
        # includes releases until marketlake #439 splits it, and the kind cannot say which
        # half a line is.
        report.add(wrote_line(len(battery.appended)), ACTION)

    # Step 6, the cost read (marketlake #913): after the ping, so its S3 timeouts cannot delay
    # it, and before ``Nightly`` is built, so its line reaches the file. It reads the ``now``
    # this run already read, so a late run on a month's last day stays in its own period.
    _read_aws_cost(cost_client, root, now=now, report=report)

    nightly = Nightly(
        day=day,
        session=session,
        pinged=pinged,
        gaps=gaps,
        quarantined=quarantined,
        pages_lost=pages_lost,
        pieces=tuple(pieces),
        problems=tuple(problems),
        report=report.lines,
        report_kinds=report.kinds,
    )

    filed_at: Path | None = None
    filing_error: str | None = None
    try:
        filed_at = write_nightly(root, nightly, now=now)
    except OSError as exc:
        filing_error = type(exc).__name__

    body = digest_body(nightly)
    if filing_error is not None:
        body = f"{body}\nreport file NOT written: {filing_error}"
    digest = Message(
        event=NIGHTLY_EVENT,
        title=f"Nightly {day.isoformat()}",
        body=body,
        priority=NIGHTLY_PRIORITY,
    )
    delivered = False
    if publisher is not None:
        delivered = publisher.publish(digest, now=now).sent

    held_back = _held_back(pinged=pinged, compacted=compacted, day=day)
    return SweepOutcome(
        nightly=nightly,
        digest=digest,
        delivered=delivered,
        filed_at=filed_at,
        filing_error=filing_error,
        battery=battery,
        hand_off=held_back is None,
        held_back=held_back,
    )


def bucket_source_from_config(config: Config, role: str) -> BucketSource | None:
    """The thunk that connects to the backup bucket, or ``None`` where no copy is owed.

    A shadow host backs nothing up, and a path target has no bucket to read, so neither sends
    a page. ``role`` is the one ``outbox.senders`` resolved, never the raw key, because an
    absent key reads as primary. Compaction's ``main`` picks its backup by the same two tests.
    """
    if role != outbox.PRIMARY or not isinstance(config.backup_target, BucketTarget):
        return None

    def build() -> tuple[BucketTarget, Any]:
        from lake.bucket import connect  # lazy: only a bucket target needs it

        return connect(config)

    return build


def sweep_from_config(
    *,
    clock: Clock | None = None,
    config_path: str | Path | None = None,
    tickers_path: str | Path | None = None,
    vendor_source: VendorSource | None = None,
    schedule_setter: ScheduleSetter | None = None,
    schedule_reader: ScheduleReader | None = None,
    token_path: str | Path | None = None,
) -> SweepOutcome:
    """The sweep wired from the real config. This is the entry :func:`main` calls.

    The vendor arrives as a thunk rather than as a built object, which is what keeps a holiday
    run from reading the token at all. ``from_token`` imports ``schwab-py`` lazily, so the
    offline suite loads this module without the library installed.

    A ``None`` schedule setter or reader resolves to the live one on macOS and stays ``None``
    on Linux, each on its own, because a VM never sleeps and has no wake to set or read
    back. On Linux the sweep then never calls ``sudo``, so the VM needs no sudoers rule.
    """
    from lake.config import load_config

    config = load_config(config_path)

    def build_vendor() -> Vendor:
        return SchwabVendor.from_token(
            default_token_path() if token_path is None else token_path,
            api_key=config.schwab_api_key.reveal(),
            app_secret=config.schwab_app_secret.reveal(),
        )

    run_clock = SystemClock() if clock is None else clock
    sends = outbox.senders(config, process="sweep", clock=run_clock)
    on_macos = control_plane.is_macos()
    default_reader = read_pmset_schedule if on_macos else None
    default_setter = set_sunday_wake if on_macos else None
    return sweep(
        lake_root=config.lake_root,
        clock=run_clock,
        calendar=ExchangeCalendar(),
        roster=load_tickers(tickers_path),
        vendor_source=build_vendor if vendor_source is None else vendor_source,
        pinger=sends.pinger,
        ping_url=config.healthchecks_url(EOD_SWEEP_SLUG),
        publisher=Publisher(
            lake_root=config.lake_root,
            transport=sends.transport,
            # The values that must never reach a phone, checked against the message itself.
            secrets=config.page_secrets(),
        ),
        schedule_reader=schedule_reader if schedule_reader is not None else default_reader,
        schedule_setter=schedule_setter if schedule_setter is not None else default_setter,
        # ``None`` when ``cost_export`` is absent, so ``bucket.connect`` is never called.
        cost_client=aws_cost.client_source(config),
        bucket_source=bucket_source_from_config(config, sends.role),
        guards=config.guards,
        window_sessions=config.lake_window_sessions,
        window_sessions_chains=config.lake_window_sessions_chains,
        window_sessions_quotes=config.lake_window_sessions_quotes,
        window_sessions_bars=config.lake_window_sessions_bars,
    )


def bucket_check_from_config(
    *, clock: Clock | None = None, config_path: str | Path | None = None
) -> int:
    """Run the bucket check alone, by hand, and send what it finds. Returns an exit code.

    This is :func:`_check_bucket_copy` with the real config, client and publisher, so a page
    it sends took the road the evening's page takes. It walks nothing and pings nothing. An
    operator runs it to see a repair clear, and the drill points it at a scratch copy of the
    manifest to reach the phone. Zero means no captured file is owed, or no bucket copy is owed
    on this host. One means anything but that all-clear, which includes files not yet late.
    """
    from lake.config import load_config

    config = load_config(config_path)
    run_clock = SystemClock() if clock is None else clock
    sends = outbox.senders(config, process="sweep", clock=run_clock)
    source = bucket_source_from_config(config, sends.role)
    if source is None:
        print("sweep: no bucket copy is owed on this host, so there is nothing to check")
        return 0
    report = ReportLines()
    _check_bucket_copy(
        Path(config.lake_root),
        bucket_source=source,
        now=run_clock.now(),
        calendar=ExchangeCalendar(),
        publisher=Publisher(
            lake_root=config.lake_root,
            transport=sends.transport,
            secrets=config.page_secrets(),
        ),
        report=report,
    )
    for line in report.lines:
        print(f"sweep: {line}")
    return 0 if set(report.kinds) == {HEALTHY} else 1


def evening_upload_command(config_path: str | Path | None) -> list[str]:
    """The argv this job execs to upload the evening's output, modelled on the daemon's.

    ``daemon.compaction_command`` is the pattern. ``sys.executable`` runs the same interpreter
    this job runs, and ``--config`` is forwarded only when this run was given one, so
    compaction reads the config this run read. ``--after-vendor-sweep`` is what makes
    compaction ping ``evening-upload`` rather than ``compaction``. It is spelled here rather
    than read from ``lake.compact``, which would load the compaction engine into this job for
    one string. ``tests/unit/test_unattended_entries.py`` runs this argv through compaction's
    own parser, so a spelling that drifted fails there.
    """
    args = [sys.executable, "-m", "lake.compact", "--after-vendor-sweep"]
    if config_path is not None:
        args += ["--config", str(config_path)]
    return args


def _build_parser():
    import argparse

    parser = argparse.ArgumentParser(
        prog="python -m lake.sweep",
        description=(
            "The evening vendor sweep: poll corporate actions, fetch the session's bars, "
            "set the Sunday wake on a Friday on macOS, ping, read the AWS cost export when "
            "config.yaml names one, file the nightly report and send its digest. It "
            "fetches the session the clock is in. On a weekday whose "
            "ping landed it then replaces itself with python -m lake.compact "
            "--after-vendor-sweep, which uploads what it wrote."
        ),
    )
    parser.add_argument("--config", help="Path to config.yaml (defaults to the standard location).")
    parser.add_argument(
        "--tickers", help="Path to tickers.yaml (defaults to the standard location)."
    )
    parser.add_argument(
        "--bucket-check",
        action="store_true",
        help=(
            "Run only the check that pages while captured data stays off the bucket, and send "
            "what it finds. No walk, no ping, no report file and no hand-off."
        ),
    )
    # No flag names the session, for the reason ``bars._build_parser`` gives. A date flag
    # reads as a convenience and is a backfill selector, and marketlake #319 owns the span of
    # sessions a run covers. The session stays injectable one layer down, through the clock.
    return parser


def main(
    argv: Sequence[str] | None = None,
    *,
    clock: Clock | None = None,
    vendor_source: VendorSource | None = None,
    schedule_setter: ScheduleSetter | None = None,
    schedule_reader: ScheduleReader | None = None,
) -> int:
    """The ``python -m lake.sweep`` entry. Returns a process exit code.

    ``clock`` stays injectable for the reason ``actions.main`` gives: a wall clock never
    reaches past this process, and what "a second night" means has to be something a test
    decides. The three seams beside it are injectable for the reason
    ``bars.fetch_session_bars_from_config`` gives: two of this command's exit codes can only
    be driven through them.

    Three exit codes, matching the siblings, and they answer a different question from the
    ping. The ping asks whether the day's work happened. These ask whether a person needs to
    look. Zero when every piece finished, every held finding was filed, the ping landed and
    the report file was written. One otherwise, which is ``control_plane.main``'s own answer
    for the Sunday command, where it returns ``0 if pinged else 1``. Two for an operator
    mistake in one of the three files the config directory holds, which
    ``config.input_errors_exit`` already turns into one line.

    **A run that hands off returns no code of its own.** After the sign-off block it prints a
    line naming the hand-off, flushes both streams and calls ``os.execv`` on
    :func:`evening_upload_command`, so the process becomes compaction and the exit status is
    compaction's. That replaces this run's exit 1 on a night whose ping landed but whose
    report file or digest failed, and nothing reads that code today. An ``exec`` that raises
    ``OSError``, such as a ``FileNotFoundError`` after a deploy rebuilt the virtualenv, prints
    one line and returns 1. Only ``OSError`` is caught, so the suite's guard on ``os.execv``,
    which raises a ``BaseException``, still fails a test that reaches it unpatched.

    ``os.execv`` is looked up on the module when it is called, rather than imported by name,
    so a test that patches ``os.execv`` reaches this call. With a patch that returns, the run
    falls through to its own exit code, which a real ``exec`` never does.
    """
    args = _build_parser().parse_args(argv)

    from lake.config import input_errors_exit

    if args.bucket_check:
        with input_errors_exit("sweep"):
            return bucket_check_from_config(clock=clock, config_path=args.config)

    with input_errors_exit("sweep"):
        outcome = sweep_from_config(
            clock=clock,
            config_path=args.config,
            tickers_path=args.tickers,
            vendor_source=vendor_source,
            schedule_setter=schedule_setter,
            schedule_reader=schedule_reader,
        )
    print(outcome.render())
    if outcome.hand_off:
        argv_out = evening_upload_command(args.config)
        print(f"sweep: handing off to python {shlex.join(argv_out[1:])}")
        # An ``exec`` discards whatever Python still buffers, and a pipe is block-buffered, so
        # without this a piped hand run loses the block above.
        sys.stdout.flush()
        sys.stderr.flush()
        try:
            os.execv(sys.executable, argv_out)
        except OSError as exc:
            print(
                f"sweep: hand-off to compaction failed: {type(exc).__name__}: {exc}",
                file=sys.stderr,
            )
            return 1
    elif outcome.held_back is not None:
        print(f"sweep: no hand-off to compaction: {outcome.held_back}")
    return 0 if outcome.ok else 1


__all__ = [
    "BUCKET_BEHIND_EVENT",
    "BUCKET_BEHIND_TITLE",
    "BUCKET_REPAIR",
    "BUCKET_UNCHECKED_EVENT",
    "BUCKET_UNCHECKED_TITLE",
    "BucketSource",
    "DIGEST_BYTE_CAP",
    "DISK_RUNWAY_EVENT",
    "DISK_RUNWAY_REPAIR",
    "DISK_RUNWAY_TITLE",
    "HOLIDAY_BODY",
    "LIVE_COPY_DAYS",
    "NIGHTLY_EVENT",
    "NIGHTLY_PRIORITY",
    "ScheduleSetter",
    "SweepOutcome",
    "VendorSource",
    "bucket_check_from_config",
    "bucket_source_from_config",
    "count_gaps",
    "count_quarantined",
    "digest_body",
    "evening_upload_command",
    "main",
    "set_sunday_wake",
    "sweep",
    "sweep_from_config",
]


if __name__ == "__main__":
    raise SystemExit(main())
