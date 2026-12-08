"""The capture primitive: one cycle.

A capture cycle is the smallest unit of capture. It fetches every option chain and
one batched equity quote, journals what the vendor sent, and records each journal
segment it wrote in the manifest. A segment whose write failed gets no manifest entry.
The cycle prints a line for it to the daemon's log and tries to write a gap row at that
segment's path, and ``SegmentError`` says when that row lands (marketlake #769). This
module builds that one cycle. The daemon that calls it once a minute is ``lake.daemon``.
The market-hours, calendar, and session logic live there and in ``lake.session``. Here
the cycle runs once and returns.

The cycle's two halves are also exported on their own, so a caller outside the loop can
do either the loop's way. ``fetch_chain`` is the fetching half: it runs a chain's
date-window plan and reassembles one snapshot. ``journal_snapshot`` is the landing half:
it takes a response someone already fetched and writes it as a durable cycle. Two callers
outside the loop use both halves: ``fill_option_close``, the close+5 guard's refetch, and
onboarding's first chain snapshot. So all three fetch a chain by one code path rather than
three. Onboarding's equity-only branch is the one caller of the landing half alone, since
a single quote needs no windowed fetch.

Three terms recur, defined at first use.

- A *snap_ts* is the minute slot the cycle fired for, in UTC. The loop decides the slot
  and hands it to the cycle, and a caller outside the loop gets the cycle's start
  instant floored to the minute. It is neither the fetch time nor the vendor quote time.
  Every row carries all three.
- A *segment* is one Arrow IPC journal file, written by exactly one writer session and
  never re-opened. This cycle is one writer session. It opens one fresh segment per
  surface and ticker, writes one record batch, and closes it. Close writes the
  end-of-stream marker that makes the segment durable and final. The segment writer
  lives in ``lake.journal``.
- A *gap* is a row that records a missed sample and its reason. A failure never
  crashes the cycle and never discards data the vendor did send. A failure resolves
  into a gap row carrying an ``error_class``, journaled beside the data like anything
  else. Completeness is then counted from rows, never inferred from holes.

Two isolation rules from the design shape the failure handling.

1. *Skip-not-block, per ticker.* One chain ticker's failure never blocks another. Each
   options ticker is fetched, planned, and written on its own. A failure gaps that one
   ticker and the cycle moves on.
2. *The quote sampler is one shared failure unit.* The batched quote request covers
   every roster ticker at once. So a failed batch gaps every ticker's quote minute, one
   gap row each, never a single shared gap.

The whole cycle is dependency-injected. It takes a ``Clock``, a ``Vendor``, the roster,
and a ``lake_root``. It reads no wall clock and names no session time. The thin
production entry ``run_cycle_from_config`` wires the real config, roster, and
Schwab-backed vendor around the same core, and keeps the ``schwab-py`` construction
lazy so the offline test suite never touches the network.

The manifest step is the one place this cycle takes the lake-root lock. Each segment is
hashed as soon as it closes, outside the lock. When that hash raises, the segment is
hashed under the lock instead. After every segment is durable, the cycle appends one
manifest entry per planned segment that landed, keyed by the segment path, in a single
``manifest.append_entries`` call under ``lake_lock``. That call reads the manifest once
and writes the cycle's lines in one write, where the cycle used to read the manifest once
per segment and write each line on its own (marketlake #573). Capture writes segments
outside the lock, because blocking a perishable cycle behind a daily job would drop
minutes. Whether capture should take the lock at all is marketlake #535.
"""

from __future__ import annotations

import errno
import json
import os
import re
import sys
import threading
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from functools import partial
from pathlib import Path

from lake import journal
from lake.calendar import MARKET_TZ
from lake.capture_spans import CaptureSpans, CaptureSpansError, spans_path
from lake.chain_plan import ChainPlan, load_chain_plan
from lake.clock import Clock, SystemClock
from lake.config import GuardConstants, load_config
from lake.lock import lake_lock
from lake.manifest import append_entries, sha256_file
from lake.metadata import stamp_cycle
from lake.paths import default_token_path
from lake.reference_read import read_or_none
from lake.schwab import SchwabVendor, is_transient_failure
from lake.security_master import ID_TYPE_TICKER, SecurityMaster, SecurityMasterError, master_path
from lake.session import OPTION_CLOSE, OPTION_CLOSE_GUARD, TICK
from lake.tickers import Roster, load_tickers
from lake.timing import (
    CycleRecord,
    RequestRecord,
    append_cycle,
    append_requests,
    failures,
    read_load,
)
from lake.vendor import Vendor, VendorError, VendorResponse

# The manifest ``source`` for a capture-written segment entry.
CAPTURE_SOURCE = "capture"

# The two surfaces this cycle writes, named through the journal so the string lives in
# exactly one place.
CHAINS = journal.CHAINS_SURFACE
QUOTES = journal.QUOTES_SURFACE

# The writer-session stamp in a segment name. It is generated from the cycle's own
# instant, never a hardcoded time, so the clock-seam scanner stays satisfied. Microsecond
# precision keeps two fast back-to-back runs in the same process from colliding.
_SEGMENT_STAMP_FORMAT = "%Y%m%dT%H%M%S%f"

# Turns a CamelCase exception name into a snake_case error class, so a fetch failure
# reads like the design's other classes (``daemon_dead``, ``quote_sampler_dead``). A
# ``VendorError`` becomes ``vendor_error``.
_CAMEL_BOUNDARY = re.compile(r"(?<!^)(?=[A-Z])")

# The error class stamped on a too-big window that could not be split any further: a single
# day, the open tail, or the depth bound reached. Far-term sparsity makes it unreachable in
# practice. A window that failed for a non-size reason (auth, rate-limit, a transient status,
# a raised exception) carries its own class instead, so the failure model keeps those apart.
CHAIN_CHUNK_FAILED = "chain_chunk_failed"

# The error class on the gap row the cycle writes when a data batch's segment write raised
# (marketlake #769). The minute was fetched and the disk refused it, so neither
# ``daemon_dead`` nor a fetch class says what happened. It is written into the lake, so its
# spelling is fixed once it lands there (owner decision, 2026-10-07). A batch that was
# already a gap row keeps its own class instead, since that class says what lost the
# minute.
SEGMENT_WRITE_FAILED = "segment_write_failed"

# The error class stamped on a window whose body would not merge. The merge refuses two
# shapes, and both are a vendor payload shape change:
#
# 1. An expiration whose value is not a strike map, which has no ``items`` to walk.
# 2. A strike whose value is not a contract list, which the merge refuses by type.
#
# The second is checked by type rather than left to whatever ``list.extend`` happens to accept,
# and marketlake #305 is why. ``extend`` takes any iterable, so a strike holding a string or a
# Mapping merged that value's characters or its keys without complaint and handed the row
# builder things that were never contracts. Nothing refused them until the typed columns were
# built, which cost the whole chain where this class costs one window, and outside the loop
# cost the close of record and an onboarding's first segment. Both shapes are drift in the sense the
# design's schema policy uses, where a missing or retyped known field pages. Drift is kept
# apart from the size class above because a parse failure filed under a size class reads as a
# chain too big to fetch, which is a chunk-plan problem rather than a vendor problem. The name
# is recognisable as drift so a reader sweeping the gap classes finds it under one string, and
# it matches the reason the segment readers are to carry for the same signal (#104), which is
# not built here.
#
# A retyped known field is not one of those two shapes and never was. It merges cleanly, and
# what refuses it is the column build a layer on, which is why the gap it used to leave
# carried Arrow's own exception name rather than this class. Since marketlake #129 it leaves
# no gap at all, because the raw value is routed into ``extra`` and the cycle lands. So this
# class still means one thing, a window body that would not merge, and it means exactly what
# it meant before that change. So the parser's schema-drift page shipped in #197 reads the
# routing's own signature instead, a known field's name sitting in ``extra``, and subscribes to
# no gap class at all. Who hears about a given-up window depends on what else landed. A chain
# whose every window drifted is a whole-chain gap, and the watchdog is what speaks for a ticker
# that stopped producing data. A chain that lost one window lands as data carrying that
# window's absence marker, which resets the watchdog rather than tripping it, so for one lost
# window the marker rows are what a reader has. That was true before marketlake #305 and is
# unchanged by it. A chain that keeps losing windows pages through ``lake.partial_loss``
# instead (marketlake #553).
# It resets because it still holds contracts. A chain whose every successful window answered
# with no contract holds none, so it trips the watchdog as ``contracts_absent`` (#326).
CHAIN_SCHEMA_DRIFT = "chain_schema_drift"

# The error class stamped on a request the cycle's bound cut, marketlake #597, and on every
# window and quote batch it cost. It is written into the lake on gap rows and absence
# markers, so its spelling is fixed rather than open to a later rename (owner decision,
# 2026-09-27). It is also what ``_error_class`` makes of ``RequestAbandoned`` below.
REQUEST_ABANDONED = "request_abandoned"


class RequestAbandoned(Exception):
    """A request the cycle's bound cut. Its gap class is ``request_abandoned``.

    ``sent`` says whether the request had gone to the vendor. One that had not was refused
    by the check before the call, so there is no request to write a timing line for, and
    the gap rows or the absence marker are its whole record.
    """

    def __init__(self, message: str, *, sent: bool) -> None:
        super().__init__(message)
        self.sent = sent


# The two chain maps every window response nests contracts under.
_CHAIN_EXP_MAPS = ("callExpDateMap", "putExpDateMap")


def _is_too_big(body: Mapping[str, object]) -> bool:
    """Whether a chain response signals it was too big for one request.

    This is the only signal that warrants a midpoint split. Two shapes carry it. A 200 body
    flags itself ``isChainTruncated`` when Schwab clipped it to fit the gateway body limit. A
    502 gateway fault carries the ``TooBigBody`` errorcode, either at the top level under
    ``errorcode`` (the shape the offline fakes use) or nested under
    ``fault.detail.errorcode`` (the real gateway fault). Both mean split and refetch. Every
    other non-2xx status, and a raised exception, is *not* a size signal. Splitting one would
    be wrong, and for a 429 rate-limit it would fan out into a burst of more throttled
    requests, so the fetcher records those with their own class instead.
    """
    if body.get("isChainTruncated"):
        return True
    top = body.get("errorcode")
    if isinstance(top, str) and "TooBigBody" in top:
        return True
    fault = body.get("fault")
    if isinstance(fault, Mapping):
        detail = fault.get("detail")
        if isinstance(detail, Mapping):
            code = detail.get("errorcode")
            if isinstance(code, str) and "TooBigBody" in code:
                return True
    return False


def _collect_contracts(
    body: Mapping[str, object],
    call_map: dict[str, dict[str, list]],
    put_map: dict[str, dict[str, list]],
) -> None:
    """Merge one chunk body's contracts into the reassembly maps, verbatim.

    The maps nest ``expiration -> strike -> [contract]``. Chunks cover disjoint expiration
    ranges, so a merge never overwrites, only accretes. The contract dicts are copied by
    reference, untouched, so the calibrated row builder still sees the vendor's payload.

    A strike value is refused by type rather than by whether ``list.extend`` will take it. A
    JSON array decodes to a ``list`` on every path this runs on, the live ``reply.json()`` and
    a cassette's ``json.loads`` alike, so ``list`` is the exact test. Testing for an iterable
    instead passes both a string and a Mapping, which ``extend`` consumes one character or one
    key at a time, and the vendor's shape change then reaches the row builder disguised as
    contracts. That is marketlake #305. Testing for a ``Sequence`` and excluding ``Mapping``
    is the near miss worth naming, because it reads as careful and still passes the string.
    The refusal is what turns either into one given-up window.

    The walk reads the whole body into scratch maps of its own first and copies them into
    the reassembly maps only once both sides have read cleanly. So a body that raises
    partway leaves the reassembly maps exactly as it found them. Mutating them as the walk
    went left two kinds of wreckage behind, and both are the double-record the absence
    markers exist to prevent. The expirations read before the raise stayed in the maps and
    journaled as data rows, while the same window was recorded in ``failed`` and drew an
    absence marker saying it was never collected. And the expiration the walk raised on
    kept the empty bucket ``setdefault`` had just created, a key the vendor's body never
    carried contracts for.
    """
    staged: list[tuple[dict[str, dict[str, list]], dict[str, dict[str, list]]]] = []
    for map_key, target in ((_CHAIN_EXP_MAPS[0], call_map), (_CHAIN_EXP_MAPS[1], put_map)):
        exp_map = body.get(map_key) or {}
        if not isinstance(exp_map, Mapping):
            continue
        scratch: dict[str, dict[str, list]] = {}
        for exp_key, strikes in exp_map.items():
            bucket = scratch.setdefault(str(exp_key), {})
            for strike, contracts in strikes.items():
                if not isinstance(contracts, list):
                    raise TypeError(
                        f"strike {strike!r} of expiration {exp_key!r} carries "
                        f"{type(contracts).__name__} where a contract list belongs"
                    )
                bucket.setdefault(str(strike), []).extend(contracts)
        staged.append((scratch, target))
    for scratch, target in staged:
        for exp_key, bucket in scratch.items():
            merged = target.setdefault(exp_key, {})
            for strike, contracts in bucket.items():
                merged.setdefault(strike, []).extend(contracts)


def _has_contracts(body: Mapping[str, object]) -> bool:
    """Whether a reassembled chain body holds at least one contract.

    A window that answers 200 with empty expiration maps is a successful window that
    captured nothing. The cycle still journals that as a data segment, because what the
    vendor sent is what the cycle records. The close+5 fill cannot, because a fill is a
    claim that the close of record was rescued, and a segment with no contract row
    rescues nothing.
    """
    for map_key in _CHAIN_EXP_MAPS:
        exp_map = body.get(map_key) or {}
        if not isinstance(exp_map, Mapping):
            continue
        for strikes in exp_map.values():
            for contracts in strikes.values():
                if contracts:
                    return True
    return False


def _snake_case(name: str) -> str:
    """A CamelCase name as snake_case."""
    return _CAMEL_BOUNDARY.sub("_", name).lower()


def _error_class(exc: BaseException) -> str:
    """The gap ``error_class`` for a raised failure: the exception type, snake-cased."""
    return _snake_case(type(exc).__name__)


def _ok(status: int) -> bool:
    """Whether an HTTP status is a success. A non-2xx is a fetch failure."""
    return 200 <= status < 300


def _transient(response: VendorResponse | None, error: Exception | None) -> bool:
    """Whether one attempt failed the way that earns the one retry, marketlake #558.

    The design names a timeout, a 5xx and a reset. A raised failure qualifies by
    ``is_transient_failure``, and a reply by a status from 500 to 599 that is not the
    ``TooBigBody`` 502, which is a size signal and splits instead. Nothing else is sent
    again from inside the task. A 429 is a rate-limit rejection, and a retry inside the same
    volley only adds to it, so a chain window's 429 is sent again later, after the volley,
    by ``_fetch_concurrently``'s rule 6 (marketlake #533), and so is the quote batch's
    (marketlake #1067). A 401 or 403 is auth death, and a
    body that is the wrong shape or too big comes back the same way the second time.
    """
    if error is not None:
        return is_transient_failure(error)
    return response is not None and 500 <= response.status < 600 and not _is_too_big(response.body)


# A 429's sub-code, such as ``429-005`` for a burst or ``429-001`` for a sustained rate. The
# design calls the sub-codes community-documented rather than published. None of the 24
# requests Schwab answered 429 from 2026-10-01 to 2026-10-07 carried one. Every body was
# whitespace, and no header held a sub-code, a rate-limit field or a ``Retry-After``. The
# pattern is still looked for anywhere in the reply rather than at one assumed field, so a
# sub-code Schwab starts sending is recorded wherever it lands.
_SUBCODE = re.compile(r"429-\d{3}")

# How much of a rejected reply's body ``request_error_detail`` keeps, in UTF-8 bytes.
ERROR_DETAIL_MAX_BYTES = 4096

# The one response header the error copy never keeps. A cookie can carry a session.
_DROPPED_HEADER = "set-cookie"


def _rejection(response: VendorResponse) -> tuple[str | None, str | None, str | None]:
    """What a non-2xx reply says about itself: its sub-code, a bounded copy, and any failure.

    Nothing here decides anything. ``error_class`` stays ``http_<status>`` whatever this
    finds, because the watchdog pages on that exact string, and the design says the
    handler never *depends* on a sub-code. The three answers only ride the request's
    timing line.

    1. ``subcode`` is the first ``429-`` and three digits found in the body or a header
       value, looked for on a 429 alone, so a 400 echoing a parameter cannot yield one.
    2. ``detail`` is JSON holding the reply's headers, less ``Set-Cookie``, and its body
       cut to ``ERROR_DETAIL_MAX_BYTES``. It keeps each rejection's real shape, so a
       rejection can be diagnosed from what Schwab sent.
    3. ``failure`` names what went wrong building the other two, which are then ``None``.

    The body searched and copied is the vendor's own text when the reply carries one.
    A rejection whose body is not a JSON object, a gateway's HTML page or an empty body,
    arrives with an empty ``body`` and its text in ``body_text`` (marketlake #539), so
    re-serializing ``body`` would search and keep ``{}``. A JSON object body has no text
    kept beside it and is re-serialized instead.

    A 2xx reply answers three ``None``. This reads the ``VendorResponse`` the vendor
    already returned, the same way ``_is_too_big`` reads a 502's fault body, because the
    vendor seam promises never to read a field of a body itself.
    """
    try:
        if _ok(response.status):
            return None, None, None
        headers = {
            str(name): str(value)
            for name, value in response.headers.items()
            if str(name).lower() != _DROPPED_HEADER
        }
        if response.body_text is not None:
            body_text = response.body_text
        else:
            body_text = json.dumps(response.body, sort_keys=True, default=str)
        kept = body_text.encode("utf-8")[:ERROR_DETAIL_MAX_BYTES].decode("utf-8", "ignore")
        detail = json.dumps({"body": kept, "headers": headers}, sort_keys=True)
        subcode = None
        if response.status == 429:
            for text in (body_text, *headers.values()):
                found = _SUBCODE.search(text)
                if found is not None:
                    subcode = found.group(0)
                    break
        return subcode, detail, None
    except Exception as exc:  # noqa: BLE001 - a diagnostic must never cost a window
        return None, None, f"{type(exc).__name__}: {exc}"


def request_record(
    surface: str,
    *,
    ticker: str | None,
    symbols: Sequence[str] = (),
    window: tuple[date, date | None] | None = None,
    start: datetime,
    end: datetime,
    response: VendorResponse | None,
    error_class: str | None,
) -> RequestRecord:
    """One request's record from what the caller saw around it.

    ``response`` is ``None`` when the call raised. The timing is read with ``getattr``
    because a vendor fake may return a reply built before timing existed.
    """
    subcode = detail = failure = None
    timing = None
    status = None
    if response is not None:
        status = response.status
        timing = getattr(response, "timing", None)
        subcode, detail, failure = _rejection(response)
    return RequestRecord(
        surface=surface,
        ticker=ticker,
        symbols=tuple(symbols),
        window_start=window[0] if window is not None else None,
        window_end=window[1] if window is not None else None,
        start=start,
        end=end,
        status=status,
        error_class=error_class,
        timing=timing,
        subcode=subcode,
        error_detail=detail,
        failure=failure,
    )


def record_requests(
    lake_root: Path | str,
    *,
    snap_ts: datetime,
    day: date,
    records: Sequence[RequestRecord],
    where: str,
) -> None:
    """Append a batch of request lines to the timing file, and never raise.

    Every caller runs this after its segments are durable and its manifest entries are
    appended, so nothing here can sit in front of a captured minute. A write that fails
    costs its lines. A record that came out incomplete costs
    its fields. Neither is silent: each prints one stderr line per call, once rather than
    once per request, the way ``_write`` reports a failed drift scan. The print is guarded
    too, because a full disk that refuses the file may refuse stderr as well, and a raise
    from here would leave the loop and exit the daemon.
    """
    if not records:
        return
    # One append per record, so a record that cannot be written costs its own line and
    # never the lines after it. The first failure is the one reported.
    refused: BaseException | None = None
    for record in records:
        try:
            append_requests(lake_root, snap_ts=snap_ts, day=day, records=(record,))
        except Exception as exc:  # noqa: BLE001 - timing must never cost a minute
            refused = refused or exc
    # Each line is built inside the guard, because an exception whose message raises
    # would otherwise raise here, outside it.
    if refused is not None:
        _say_built(
            lambda: (
                f"capture: request timing not written for {where}: "
                f"{type(refused).__name__}: {refused}"
            )
        )
    try:
        found = failures(records)
    except Exception as exc:  # noqa: BLE001 - timing must never cost a minute
        found = [_one_line_or_class(exc)]
    if found:
        _say_built(lambda: f"capture: request timing incomplete for {where}: {'; '.join(found)}")


def record_cycle(lake_root: Path | str, *, day: date, record: CycleRecord, where: str) -> None:
    """Append one cycle's line to the timing file, and never raise.

    It runs after the cycle's request lines, so it sits behind everything the minute
    depends on, and it takes the same bargain ``record_requests`` does (marketlake #537). A
    write that fails costs the line, and a field that could not be read costs the field.
    Each prints one stderr line, through the guarded print, because a raise from here
    would leave the cycle and exit the daemon.
    """
    try:
        append_cycle(lake_root, day=day, record=record)
    except Exception as exc:  # noqa: BLE001 - timing must never cost a minute
        # Built inside the guard, as ``record_requests`` says.
        _say_built(
            lambda error=exc: (
                f"capture: cycle timing not written for {where}: {type(error).__name__}: {error}"
            )
        )
    if record.failures:
        _say_built(
            lambda: f"capture: cycle timing incomplete for {where}: {'; '.join(record.failures)}"
        )


def _say(line: str) -> None:
    """Print one diagnostic to stderr, and swallow a stderr that refuses it."""
    try:
        print(line, file=sys.stderr)
    except Exception:  # noqa: BLE001 - nowhere left to report it
        pass


def _prior_expirations(lake_root: Path | str, ticker: str, at: datetime) -> list[str] | None:
    """The prior durable batch's expirations, or ``None`` when that read raised. Never raises.

    Marketlake #548. This read runs only when a window has failed, which is when the vendor
    is already failing, and it runs before the cycle's manifest append. Since marketlake #563
    other units of the same cycle may already be durable when it runs, but the read finds
    segments through the manifest, so it never sees one from its own cycle. A raise from it
    used to leave the cycle, write nothing for any surface, and end the daemon, since
    ``run_loop`` calls the cycle with no guard. What it raises is not a short list: a manifest
    that refuses and a manifest line that is not an object both reach here. A damaged
    segment's ``ArrowNotImplementedError`` or ``SystemError`` used to as well, until the
    reader folded whatever a damaged stream raises into ``SegmentDamaged`` and walked past
    the segment (marketlake #552). So every ``Exception`` is answered the way no prior batch
    is answered, with one marker per failed window, which still carries that window's class
    and dates and names no series.

    The fallback is caught here rather than inside ``journal.latest_expirations``, because
    that reader's ``None`` means nothing in scope names an expiration. The close+5 guard reads
    it the same way, and a refusal returned as ``None`` would tell it a day had no cycle.

    **Every fallback prints its own line, and nothing is remembered between cycles.**
    ``lake.reference_read`` prints once per standing failure and once on recovery, because
    its reads repeat every minute against the same file. This one does not repeat that way.
    The cycle that takes the fallback still writes a chains data segment, since it only runs
    when some window answered, and the walk reads newest first, so the next failed window's
    read finds that segment and succeeds while the damaged one sits untouched behind it.
    Measured: a recovery line printed the very next minute with the damage still in place,
    retracting the only sign of it before close+15. That is when compaction checks each
    segment against the hash taken when it closed and pages the one that no longer matches
    (marketlake #556). So a second failure is a second event, and a read that works says
    nothing. That measurement predates marketlake #552, which made the walk skip a damaged
    segment without raising, so damage no longer reaches this fallback at all. It surfaces
    at compaction, which refuses the ticker-day. A refused manifest ends the cycle at its own
    manifest append anyway, so it prints one line per relaunch beside the traceback.

    ``at`` is the line's instant, from the caller's injected clock. The line cannot raise,
    because building it calls the exception's own ``__str__``, and a raise there would cost
    the minute this function exists to keep.
    """
    try:
        return journal.latest_expirations(lake_root, ticker)
    except Exception as exc:  # noqa: BLE001 - a raise here would cost every surface's minute
        error = exc
        _say_built(
            lambda: (
                f"capture: {ticker}: the prior chains batch could not be read at "
                f"{at.isoformat()}, so each failed window is marked once rather than per "
                f"expiration: {_one_line(error)}"
            )
        )
        return None


def _one_line(exc: BaseException) -> str:
    """The exception's class and message, whitespace collapsed, as ``reference_read`` prints it.

    pyarrow's messages carry embedded newlines, and a manifest refusal's runs to several
    sentences, so a raw message would split one event across several log lines.
    """
    return " ".join(f"{type(exc).__name__}: {exc}".split())


def _one_line_or_class(exc: BaseException) -> str:
    """``_one_line``, or the class name alone when the exception's message raises.

    The failed-write line is the only record of a minute whose gap row also failed, so a
    message that cannot be built costs the message and never the line (marketlake #769).
    """
    try:
        return _one_line(exc)
    except Exception:  # noqa: BLE001 - the line must print whatever the message does
        return type(exc).__name__


def _say_built(line: Callable[[], str]) -> None:
    """Build one diagnostic and print it, and drop it rather than raise on either step.

    ``_say`` takes a finished string, so a message that interpolates an exception has
    already called its ``__str__`` outside the guard. This builds the string inside it.
    """
    try:
        text = line()
    except Exception:  # noqa: BLE001 - the line never costs the cycle its minute
        return
    _say(text)


def _epoch_ms_to_datetime(value: object) -> datetime | None:
    """A vendor epoch-millisecond timestamp as a UTC datetime, or ``None``.

    Schwab stamps its quote times as epoch milliseconds. Converting a stored epoch to a
    datetime is deterministic and reads no wall clock, the same move ``lake.schwab``
    makes for the token mint time. A missing value returns ``None``.

    The conversion itself is ``journal.epoch_ms_to_utc``, shared with the chains surface
    rather than written twice, because the two surfaces read the same vendor stamp under
    two names. A value that transform refuses returns ``None`` here, which nulls this
    row's ``vendor_quote_ts``. The refused value is not lost: the quotes projection stops
    counting ``quoteTime`` as consumed for that envelope, so the vendor's own value
    overflows into ``extra`` under the ``quote`` block.
    """
    try:
        return journal.epoch_ms_to_utc(value)
    except journal.UnfitEpochError:
        return None


def _quote_envelope(body: Mapping[str, object], ticker: str) -> Mapping[str, object] | None:
    """One ticker's per-symbol quote envelope from a batched quotes body, or ``None``.

    The batched response maps each ticker to an envelope holding the ``quote``,
    ``fundamental``, ``regular``, and ``extended`` blocks, plus envelope-level fields like
    ``realtime`` and the CUSIP. This returns the whole envelope unchanged, so the journal
    row builder can project each block through its own map. The blocks are never merged
    here, because ``quote`` and ``extended`` share field names. A ticker absent from a 200
    batch, or one with no ``quote`` block, yields ``None``, the caller's gap signal. This
    is the one place the split lives, shared by the loop and by the onboarding snapshot.
    """
    envelope = body.get(ticker)
    if not isinstance(envelope, Mapping):
        return None
    if not isinstance(envelope.get("quote"), Mapping):
        return None
    return envelope


def _quote_vendor_quote_ts(envelope: Mapping[str, object]) -> datetime | None:
    """The vendor quote time from a quote envelope's ``quote`` block, or ``None``."""
    quote = envelope.get("quote")
    if isinstance(quote, Mapping):
        return _epoch_ms_to_datetime(quote.get("quoteTime"))
    return None


def _build_snapshot_batch(
    surface: str,
    ticker: str,
    body: Mapping[str, object],
    *,
    snap_ts: datetime,
    fetch_ts: datetime,
    fetch_end_ts: datetime,
    close_tag: str | None = None,
    session_phase: str | None = None,
    windows: Sequence[tuple[date | str, date | str | None]] = (),
    absent_markers: Sequence[journal.AbsentMarker] = (),
) -> object:
    """Build one surface's data batch from a vendor response, the loop's own way.

    This is the row-building step of a capture cycle, factored so another caller can
    build a batch from a response it already fetched. A chains body maps straight
    through the D4 chains builder, which stamps each contract's ``vendor_quote_ts`` from
    its own ``quoteTimeInLong``. A batched quotes body is split to the one ticker first.
    The result is byte-for-byte what the loop would build for the same response.
    ``close_tag`` and ``session_phase`` are the loop's two provenance tags, stamped on
    every row. Both default to null for a caller outside the loop.

    ``windows`` and ``absent_markers`` are the windowed chain fetch's own two outputs:
    the date ranges each row was fetched by, and what a failed range should have carried.
    They belong to a chains body alone, so a quotes caller that passes either is a
    programming error rather than a silently dropped argument.
    """
    if surface == CHAINS:
        return journal.chains_data_batch(
            body,
            ticker=ticker,
            snap_ts=snap_ts,
            fetch_ts=fetch_ts,
            fetch_end_ts=fetch_end_ts,
            close_tag=close_tag,
            session_phase=session_phase,
            windows=windows,
            absent_markers=absent_markers,
        )
    if windows or absent_markers:
        raise ValueError(f"windows and absent markers belong to a chains body, not {surface!r}")
    if surface == QUOTES:
        envelope = _quote_envelope(body, ticker)
        if envelope is None:
            raise VendorError(f"quotes response has no quote for {ticker!r}")
        return journal.quotes_data_batch(
            envelope,
            ticker=ticker,
            snap_ts=snap_ts,
            fetch_ts=fetch_ts,
            fetch_end_ts=fetch_end_ts,
            vendor_quote_ts=_quote_vendor_quote_ts(envelope),
            close_tag=close_tag,
            session_phase=session_phase,
        )
    raise ValueError(f"unknown surface {surface!r}")


@dataclass(frozen=True)
class SegmentOutcome:
    """One journal segment this cycle wrote, and how it turned out.

    ``partition`` is the segment's lake-relative path, the key its manifest entry uses.
    ``row_kind`` is ``data`` or ``gap``. ``error_class`` names the failure on a gap and
    is ``None`` on data. ``rows`` is the batch's row count, the same count recorded in
    the manifest.

    ``data_rows`` is how many of those rows are themselves data rather than gap rows, and
    it is what says whether the segment produced anything. ``rows`` cannot say it, because
    a chains data segment can carry absence-marker gap rows and no contract at all: one
    window answering 200 with empty expiration maps while another fails lands exactly
    that. Every reader asking whether a surface produced goes through :attr:`landed_data`
    (marketlake #326). It is ``None`` only when counting raised, and it takes no default,
    so a writer that forgets it fails loudly rather than claiming production.

    ``routed_columns`` names the columns whose vendor field arrived at a type the column
    refused, which is the schema-drift signature ``journal.routed_columns`` reads off the
    batch. It rides the outcome because the batch does not outlive the write, and every
    reader of the finding takes it from there. It is empty on every ordinary segment.

    Both writers fill it. The loop's own cycle computes it in ``_write``, and
    ``journal_snapshot`` computes it for the close+5 fill and for an onboarding snapshot,
    which write the same shape of segment from outside the loop. Where a finding goes
    then differs, because the two paths have different readers. A fill's rides its
    ``FillResult`` back to the daemon, which pages it as a partial observation. An
    onboarding snapshot's rides the sign-off report, because onboarding runs in its own
    process and reaches no observer at all.
    """

    surface: str
    ticker: str
    path: Path
    partition: str
    row_kind: str
    rows: int
    error_class: str | None
    fetched_at: str | None
    data_rows: int | None
    routed_columns: tuple[str, ...] = ()

    @property
    def landed_data(self) -> bool:
        """Whether this segment holds at least one data row.

        A segment whose count failed is read the way every reader read a segment before
        the count existed, a data segment counting as production. The other fallback,
        zero, would page a minute that may have landed every contract.
        """
        if self.data_rows is None:
            return self.row_kind == journal.ROW_KIND_DATA
        return self.data_rows > 0


@dataclass(frozen=True)
class SegmentError:
    """A ticker whose planned segment failed to write.

    A planned batch is always either data or a gap, so this is reserved for a genuine
    write failure, like the disk refusing the segment. It carries no manifest entry, and
    what the failure left decides what the lake holds for that minute (marketlake #769).

    1. Usually the writer removed a file that held nothing durable, and the cycle then
       wrote a gap row at the same path. A data batch's row carries
       ``segment_write_failed``, and a batch that was already a gap row is written again
       with its own class. That row is a captured gap with no manifest entry, and it stays
       out of the cycle result, so the watchdog still reads the minute as this error.
    2. When the batch was durable and only its end-of-stream marker failed, the file stays
       with its rows and no gap row is written beside it.
    3. When the gap row fails too, or the file could not be removed, the minute holds no
       row from this cycle.

    The daemon's log line says whether the gap row landed. A ``FileExistsError`` there
    means a file stayed at the path, and the line cannot tell the rows of case 2 from a
    file that could not be removed.
    """

    surface: str
    ticker: str
    error_class: str


@dataclass(frozen=True)
class CycleResult:
    """What one capture cycle produced.

    ``segments`` is every durable segment written from the cycle's plan, data and gap
    alike. ``errors`` is the normally-empty set of tickers whose planned segment failed to
    write. The gap rows the cycle writes for those failures are in neither, and
    ``SegmentError`` says where they go. ``snap_ts`` is the minute
    slot the whole cycle fired for. ``nothing_to_capture`` is true when the cycle ran over
    an empty enabled roster: every ticker retired, so there was nothing to fetch and no
    segment to write. That is a different shape from a non-empty roster where every fetch failed,
    which still writes gap segments. The dead-man feed tells the two apart, because a
    fully retired daemon is alive and idle, not broken.

    ``out_of_span`` names the enabled tickers the capture spans left out of this cycle, in
    roster order. It is what keeps the flag honest. A roster the spans emptied is also a
    cycle with nothing to fetch, but its tickers are still enabled, so it owes the minutes
    it did not capture and the flag stays false (marketlake #554). The daemon prints a line
    when the set changes and once a session while it stands, and the watchdog pages once a
    ticker has been left out for its threshold, unless every enabled ticker is, which is
    the dead-man's to page (marketlake #570).
    """

    snap_ts: datetime
    segments: tuple[SegmentOutcome, ...]
    errors: tuple[SegmentError, ...] = ()
    nothing_to_capture: bool = False
    out_of_span: tuple[str, ...] = ()

    @property
    def partitions(self) -> tuple[str, ...]:
        """Every segment's manifest key, in plan order: chains in roster order, then quotes."""
        return tuple(seg.partition for seg in self.segments)

    def segment(self, surface: str, ticker: str) -> SegmentOutcome:
        """The outcome for one surface and ticker. Raises ``KeyError`` if absent."""
        for seg in self.segments:
            if seg.surface == surface and seg.ticker == ticker:
                return seg
        raise KeyError((surface, ticker))


@dataclass(frozen=True)
class _Plan:
    """A batch ready to write, plus how to describe its segment.

    Planning is the fallible half of a segment: the fetch, the status check, and the
    row build. It always resolves to a batch, data or gap, and never raises. Writing is
    the durable half, kept separate so the fetch can fail open to a gap while a true
    write failure still surfaces.
    """

    batch: object
    row_kind: str
    error_class: str | None
    fetch_ts: datetime
    fetch_end_ts: datetime


@dataclass(frozen=True)
class _FailedWrite:
    """What the cycle keeps of a planned segment whose write raised (marketlake #769).

    Only what its gap row and its log line need. A data plan's batch is dropped, since
    its gap row is built fresh, so a chain's megabytes are not held to the end of the
    cycle. A gap plan's batch is its one row, written again as it stands. ``error`` has no
    traceback anywhere along its chain, because a traceback's frames would hold the plan,
    and a failure chained behind it, such as a cleanup that raised in ``__exit__``, keeps
    its own.
    """

    rank: int
    surface: str
    ticker: str
    row_kind: str
    fetch_ts: datetime
    fetch_end_ts: datetime
    gap_batch: object | None
    error: Exception


def _without_tracebacks(exc: Exception) -> Exception:
    """The exception, with the traceback cleared on it and on every exception chained to it.

    A traceback holds the frames it passed through, and those frames hold their locals,
    so a kept exception keeps them alive. ``with_traceback(None)`` clears only the
    outermost one, while ``__cause__``, ``__context__`` and an exception group's members
    keep their own.
    """
    seen: set[int] = set()
    pending: list[BaseException] = [exc]
    while pending:
        link = pending.pop()
        if id(link) in seen:
            continue
        seen.add(id(link))
        link.__traceback__ = None
        pending.extend(
            chained for chained in (link.__cause__, link.__context__) if chained is not None
        )
        if isinstance(link, BaseExceptionGroup):
            pending.extend(link.exceptions)
    return exc


@dataclass(frozen=True)
class ChainFetch:
    """One windowed chain fetch, reassembled and ready to journal.

    This is the fetching half of a chain capture, the part before any row is built. It
    is factored out of the cycle the way ``journal_snapshot`` factored the landing half
    out. Three callers share that one code path: the loop, the close+5 fill, and
    onboarding's first chain snapshot.

    ``body`` is the merged snapshot, in the vendor's own shape, or ``None`` when every
    window failed and nothing was captured. ``windows`` is the concrete plan the fetch
    ran, the ``(from_date, to_date | None)`` ranges. ``absent_markers`` names what a
    failed window should have carried, one marker per expiration the prior durable batch
    places inside the failed range, or one for the whole range when that batch has none
    there, does not exist, or could not be read. ``error_class`` is the first failed window's class,
    the representative signal, and ``None`` when every window succeeded. ``fetch_ts`` and
    ``fetch_end_ts`` span the whole windowed fetch, so even a timeout's duration is in
    them. ``requests`` is one record per request the fetch made, splits included, in the
    order they were made. They are what the timing file's lines are built from.
    """

    body: Mapping[str, object] | None
    windows: tuple[tuple[date, date | None], ...]
    absent_markers: tuple[journal.AbsentMarker, ...]
    fetch_ts: datetime
    fetch_end_ts: datetime
    error_class: str | None
    requests: tuple[RequestRecord, ...] = ()


@dataclass(frozen=True)
class FillResult:
    """What one close+5 fill captured, what it could not, and what its payload did.

    Four fields answering two readers. The guard needs the first three, and a bare
    expiration list carries only the first. ``routed_columns`` is not the guard's at all.

    ``expirations`` are the series the landed segment holds, empty when nothing landed.
    ``absent`` are the date windows the fetch gave up on, the same markers that rode the
    snapshot, so the guard can tell a series the fetch missed from one the vendor no
    longer offers. Those two populations look identical in a plain expiration
    difference, and marking them the same way would label a fetch failure a delisting.
    ``error_class`` is the first failed window's class, the representative signal, so a
    fill that captured nothing can say ``http_401`` rather than only that it came back
    empty.

    ``landed`` is whether a segment was written. A fill that captured nothing writes no
    row, because the day already holds the gap row from the cycle that failed at the
    close.

    ``routed_columns`` is the drift signature the landed segment carried, the same value
    ``SegmentOutcome.routed_columns`` holds. It rides here because the fill writes from
    outside the loop, so the daemon's drift observer never sees the outcome and this
    result is the only thing that reaches the daemon at all. It is empty on a fill that
    landed nothing, since there was no payload to read.
    """

    expirations: tuple[str, ...] = ()
    absent: tuple[journal.AbsentMarker, ...] = ()
    error_class: str | None = None
    routed_columns: tuple[str, ...] = ()

    @property
    def landed(self) -> bool:
        """Whether this fill journaled a segment."""
        return bool(self.expirations)

    @property
    def absent_expirations(self) -> frozenset[str]:
        """The series the fetch's own failed windows already marked absent.

        Named off the markers rather than recomputed, so the set the guard subtracts is
        exactly the set already on disk. A marker for a window with no prior batch to
        read, or whose prior batch could not be read, names no expiration and contributes
        nothing here.
        """
        return frozenset(m.expiration_date for m in self.absent if m.expiration_date)


def cycle_deadline(snap_ts: datetime, close_tag: str | None, guards: GuardConstants) -> datetime:
    """The instant a loop cycle's requests must be done by, marketlake #597.

    An ordinary minute's bound is its ``snap_ts`` plus ``guards.capture_request_bound_s``, 55s
    by default, which leaves the cycle the rest of its minute to write what landed.

    The option close's bound is the close+5 deadline less the same margin: ``snap_ts`` plus
    ``OPTION_CLOSE_GUARD``, less one ``TICK``, plus the field. At the default that is 16:19:55
    on a regular day. Option marks freeze at the close and a fetch before close+5 still reads
    them, which is the rule the close+5 fill rests on (marketlake #347). So the 16:15 cycle
    may wait as long as a fill could, and no mark it keeps was taken past close+5 at any value
    the config accepts.

    The price lasts until each minute's cycle runs on its own thread (marketlake #565). A
    16:15 request held that long holds the loop with it, and the dead-man can page before the
    16:15 cycle feeds it. That takes a request outliving its 30s transport timeout by minutes,
    and without the bound the same request holds the loop longer.
    """
    bound = timedelta(seconds=guards.capture_request_bound_s)
    if close_tag == OPTION_CLOSE:
        return snap_ts + OPTION_CLOSE_GUARD - TICK + bound
    return snap_ts + bound


@dataclass
class _Call:
    """One request sent under a ``_Deadline``: what it asked for, its start, and its record.

    ``record`` is ``None`` while the request is in flight, and the finished request's own
    timing record once it returned or raised.
    """

    surface: str
    ticker: str | None
    window: tuple[date, date | None] | None
    symbols: tuple[str, ...]
    start: datetime
    record: RequestRecord | None = None

    def at_the_bound(self, at: datetime) -> RequestRecord:
        """This request's line as the bound left it.

        A finished request keeps its own record. One still in flight gets its own start,
        the bound as its end, and the abandon class. It carries no transport stamps, since
        ``attach_timing`` keeps them on a record the vendor hands back only with the
        response. Carrying them out mid-flight would say whether Schwab ever saw the
        request, and it waits until an abandoned request is on record.
        """
        if self.record is not None:
            return self.record
        return request_record(
            self.surface,
            ticker=self.ticker,
            symbols=self.symbols,
            window=self.window,
            start=self.start,
            end=at,
            response=None,
            error_class=REQUEST_ABANDONED,
        )


class _Deadline:
    """The instant a fetch's requests must be done by, and the record of every one sent.

    Marketlake #597. Nothing used to bound how long a cycle waited on a request, so one
    that ran past the minute held the whole cycle past it. This is the bound as the fetch
    sees it. ``at`` is the instant, or ``None`` for a fetch nothing bounds, which is how the
    close+5 fill and onboarding fetch.

    It does two jobs, under one lock.

    1. **The check before every vendor call.** ``send`` refuses a request once ``at`` has
       passed or the coordinating thread has cut the fetch. So past the bound no further
       call is made, at a concurrency cap of 1 as much as above it. A call already in
       progress is not stopped. It runs to its transport timeout.
    2. **The shared record.** ``send`` registers the request's start before the call, and
       ``done`` files its record when the call returns. A pool task keeps its records in
       its own list and returns them only when it finishes, so a task cut at the bound
       returns nothing, and this record is where its lines come from. ``cut`` snapshots it.

    The check and the registration share the lock, so a request either registers before
    the snapshot or is never sent. Taken apart, a request could pass the check just before
    the bound, register just after the snapshot, and go to the vendor with no line at all.
    A record the cut thread files after the snapshot is not in it, so no request gets two
    lines.
    """

    def __init__(self, clock: Clock, at: datetime | None) -> None:
        self.clock = clock
        self.at = at
        self._lock = threading.Lock()
        self._cut = False
        self._calls: dict[object, list[_Call]] = {}

    def passed(self) -> bool:
        """Whether the clock has reached the bound. A fetch with no bound never passes it."""
        return self.at is not None and self.clock.now() >= self.at

    def send(
        self,
        unit: object,
        surface: str,
        *,
        ticker: str | None,
        window: tuple[date, date | None] | None = None,
        symbols: Sequence[str] = (),
    ) -> _Call | None:
        """Register a request about to go out under ``unit``, or refuse it past the bound."""
        with self._lock:
            now = self.clock.now()
            if self._cut or (self.at is not None and now >= self.at):
                return None
            call = _Call(surface, ticker, window, tuple(symbols), now)
            self._calls.setdefault(unit, []).append(call)
            return call

    def done(self, call: _Call, record: RequestRecord) -> None:
        """File a finished request's record."""
        with self._lock:
            call.record = record

    def cut(self) -> dict[object, tuple[_Call, ...]]:
        """Refuse every later request, and snapshot each unit's requests as they stand."""
        with self._lock:
            self._cut = True
            return {unit: tuple(replace(c) for c in calls) for unit, calls in self._calls.items()}


def fetch_chain(
    clock: Clock,
    vendor: Vendor,
    ticker: str,
    *,
    day: date,
    lake_root: Path | str,
    plan: ChainPlan,
    guards: GuardConstants,
    deadline: datetime | None,
) -> ChainFetch:
    """Fetch one chain by its date-window plan and reassemble it, never raising.

    A full SPY chain in one request exceeds Schwab's gateway body limit (a 502 with
    errorcode ``protocol.http.TooBigBody``), so the chain is fetched in date windows read
    straight off the plan, then reassembled into one snapshot. There is no discovery
    request on the hot path. The control flow:

    1. **Read the plan.** ``plan.windows_for(day)`` turns the day-offset windows into
       concrete ``(from_date, to_date)`` ranges against the session date. The last
       range's ``to_date`` is ``None``, the open tail.
    2. **Fetch each window.** ``_fetch_window`` fetches the range and merges its contracts.
       Only a genuine size signal, a ``TooBigBody`` 502 or a body flagged
       ``isChainTruncated``, is split at the window's date midpoint and refetched, bounded
       by ``chain_chunk_max_split_depth``. Any other failure, a non-2xx status, a raised
       exception, or a body that will not merge, is recorded with its own error class and
       never split. A transient one, a timeout, a 5xx or a reset, is sent once more first
       while the bound has not passed (marketlake #558), and ``_fetch_window`` carries how.
       Above a cap of 1, a range whose first request drew a 429 is sent once more after the
       volley (marketlake #533), and ``_fetch_concurrently``'s rule 6 carries how.
    3. **Nothing captured.** If no window succeeded, ``body`` is ``None`` and
       ``error_class`` carries the first failed window's class. So an all-401 chain reads
       as ``http_401`` and the failure model still sees auth death on the chain surface.
    4. **Reassemble.** Every collected contract is merged into one body, a single snapshot
       the caller journals under one ``snap_ts``. The chain-level header fields (rates,
       underlying price, entitlement flag) come from the first window, in plan order, that
       returned successfully. Every window response carries the same top-level fields, so
       the first success is an unambiguous source.
    5. **Name the absence.** A window whose range failed becomes an absent marker the
       caller rides inside that same snapshot, carrying that window's own error class.

    How the windows are fetched follows ``guards.capture_max_concurrency``, marketlake
    #532. At a cap of 1 they are fetched one at a time on the calling thread, exactly as
    before #532. Above it they are fired concurrently through ``_fetch_concurrently``, a
    few tens of milliseconds apart, so the chain costs about its slowest window rather than
    the sum. Either way the merge runs in plan order, so the header, the first failed
    window's class, and the order of the contracts do not depend on which response arrived
    first. A too-big window's midpoint split stays inside its own window's task and runs
    serially there, so one oversize window cannot turn into a burst of up to 31 requests.

    ``fetch_ts`` is stamped before the first window is fetched and ``fetch_end_ts`` once
    the last has finished, so the round trip spans the whole windowed fetch. Each request
    inside it is stamped too, and lands in ``requests`` for the timing file.

    ``lake_root`` is read only on the failure path, and only to name the absence markers.
    The daemon holds no expiration state, so the missing expirations come from the
    journal's latest prior durable batch, read once per ticker per fetch. That read never
    raises into the fetch: one that fails is treated as no prior batch, and
    ``_prior_expirations`` carries why and what it prints.

    ``deadline`` is the instant the fetch's requests must be done by, marketlake #597, and
    ``_Deadline`` carries the rules. A window not done by it fails under
    ``request_abandoned``, and one not yet sent is never sent. The loop's cycle passes
    ``cycle_deadline``. The close+5 fill and onboarding pass ``None`` and are not bounded.
    The fill in particular must not inherit the option close's bound: it fetches from the
    tick after the close+5 guard's deadline, past that bound, so every window would be
    refused before it was sent. The keyword is required rather than defaulted, so a new
    caller has to decide rather than forget.
    """
    windows = tuple(plan.windows_for(day))
    if guards.capture_max_concurrency == 1:
        bound = _Deadline(clock, deadline)
        fetch_ts = clock.now()
        outcomes = [
            _run_window(clock, vendor, guards, ticker, f, t, deadline=bound) for f, t in windows
        ]
        fetch_end_ts = clock.now()
    else:
        fetched = _fetch_concurrently(
            clock, vendor, guards, (ticker,), windows, (), deadline=deadline
        )
        outcomes, fetch_ts, fetch_end_ts = fetched.chains[ticker]
    return _assemble_chain(ticker, windows, outcomes, fetch_ts, fetch_end_ts, lake_root)


@dataclass(frozen=True)
class _WindowOutcome:
    """What one plan window's fetch brought back, before it is merged into the chain.

    Each window collects into maps of its own rather than into the chain's shared ones,
    so two windows fetched on two threads never write to the same dict. ``failed`` holds
    the ranges this window gave up, one entry for the window or one per split half.
    ``header`` is the first successful response body inside this window, or ``None``.
    ``requests`` is one record per request the window made, in call order, splits included.
    """

    call_map: dict[str, dict[str, list]]
    put_map: dict[str, dict[str, list]]
    failed: tuple[tuple[date, date | None, str], ...]
    header: Mapping[str, object] | None
    requests: tuple[RequestRecord, ...] = ()


def _run_window(
    clock: Clock,
    vendor: Vendor,
    guards: GuardConstants,
    ticker: str,
    from_date: date,
    to_date: date | None,
    *,
    deadline: _Deadline,
    unit: object | None = None,
    retry: bool = True,
) -> _WindowOutcome:
    """Fetch one plan window, splitting it if it comes back too big, into its own maps.

    This is the unit of work a pool thread runs. It makes the vendor calls and parses the
    responses, and it does nothing else: it writes nothing to the lake and touches no state
    another window can see. It reads the clock only to stamp each request's start and end
    for the timing file (marketlake #531), and ``now`` changes nothing, so that is safe from
    a pool thread. The one thing it shares is ``deadline``, which each request passes before
    it is sent and files its record with, under the window's own key, ``_window_key``.

    A re-send of a range Schwab refused with a 429 (marketlake #533) runs here too. It passes
    a ``unit`` of its own, so its requests are filed apart from its window's first round, and
    ``retry`` false, so it makes no transient retry, since a re-send is itself a retry.
    """
    call_map: dict[str, dict[str, list]] = {}
    put_map: dict[str, dict[str, list]] = {}
    failed: list[tuple[date, date | None, str]] = []
    header_holder: list[Mapping[str, object]] = []
    requests: list[RequestRecord] = []
    _fetch_window(
        clock,
        vendor,
        guards,
        ticker,
        from_date,
        to_date,
        0,
        call_map,
        put_map,
        failed,
        header_holder,
        requests,
        deadline=deadline,
        unit=_window_key(ticker, (from_date, to_date)) if unit is None else unit,
        retry=retry,
    )
    return _WindowOutcome(
        call_map,
        put_map,
        tuple(failed),
        header_holder[0] if header_holder else None,
        tuple(requests),
    )


def _window_key(ticker: str, window: tuple[date, date | None]) -> tuple[object, ...]:
    """The key one plan window's requests are filed under in a ``_Deadline``, splits included."""
    return (ticker, *window)


# The marker a re-send's key in a ``_Deadline`` carries after its plan window's key, so a cut
# at the bound tells the re-send's requests from its window's first round. A sentinel, so no
# date can collide with it.
_RESEND = object()


@dataclass(frozen=True)
class _Resend:
    """One range of a plan window that Schwab refused with a 429, to be sent once more.

    ``due`` is the earliest instant it may leave, its 429 answer plus the pause. ``index``
    is its plan window's place in the plan, and ``span`` the range itself, the whole window
    or one split half of it.
    """

    due: datetime
    ticker: str
    index: int
    span: tuple[date, date | None]

    def key(self, windows: Sequence[tuple[date, date | None]]) -> tuple[object, ...]:
        """The key this re-send's requests are filed under in a ``_Deadline``."""
        return (*_window_key(self.ticker, windows[self.index]), _RESEND, *self.span)


def _rate_limited_ranges(
    outcome: _WindowOutcome,
) -> list[tuple[tuple[date, date | None], datetime]]:
    """The ranges of one window's first round that earn a re-send, each with its 429's answer.

    A range qualifies when it failed under ``http_429`` and made exactly one request, so the
    429 answered its first attempt. A range whose transient retry drew the 429 has already
    sent twice, and #558's rule that a retry is never itself retried keeps it there.
    """
    ranges = []
    for from_date, to_date, error_class in outcome.failed:
        if error_class != "http_429":
            continue
        sent = [
            record
            for record in outcome.requests
            if (record.window_start, record.window_end) == (from_date, to_date)
        ]
        if len(sent) == 1:
            ranges.append(((from_date, to_date), sent[0].end))
    return ranges


def _merge_contracts(
    outcome: _WindowOutcome,
    call_map: dict[str, dict[str, list]],
    put_map: dict[str, dict[str, list]],
) -> None:
    """Add one outcome's contracts to the maps, after any already there for the same strike.

    Each strike gets a new list, so the maps never share a list with ``outcome``.
    """
    for source, target in ((outcome.call_map, call_map), (outcome.put_map, put_map)):
        for exp_key, bucket in source.items():
            into = target.setdefault(exp_key, {})
            for strike, contracts in bucket.items():
                into[strike] = [*into.get(strike, []), *contracts]


def _merge_resends(
    outcome: _WindowOutcome, resends: Sequence[tuple[_Resend, _WindowOutcome]]
) -> _WindowOutcome:
    """One window's first round with its re-sends folded in, as if fetched in that order.

    Each re-send's outcome takes the place of the failed range it re-sent: its contracts join
    the window's, and its own failures, none if it landed, replace the range's 429. A re-send
    that made no request, because the bound refused it or cut it before it was sent, leaves
    the range under the class that lost it. The re-send's requests follow the first round's,
    in the order they were made.
    """
    if not resends:
        return outcome
    call_map: dict[str, dict[str, list]] = {}
    put_map: dict[str, dict[str, list]] = {}
    _merge_contracts(outcome, call_map, put_map)
    failed = list(outcome.failed)
    header = outcome.header
    requests = list(outcome.requests)
    for resend, again in sorted(resends, key=lambda item: item[0].due):
        if not again.requests:
            continue
        place = [(f, t) for f, t, _ in failed].index(resend.span)
        failed[place : place + 1] = again.failed
        _merge_contracts(again, call_map, put_map)
        if header is None:
            header = again.header
        requests.extend(again.requests)
    return _WindowOutcome(call_map, put_map, tuple(failed), header, tuple(requests))


def _abandoned_window(
    window: tuple[date, date | None], calls: Sequence[_Call], at: datetime
) -> _WindowOutcome:
    """A plan window the bound cut: failed whole, with each of its requests as the bound left it.

    The window fails whole even when it split and a half had landed, because that half's
    contracts sit in maps local to the task that was cut. That is the price of cutting a
    task rather than waiting on it.
    """
    from_date, to_date = window
    return _WindowOutcome(
        {},
        {},
        ((from_date, to_date, REQUEST_ABANDONED),),
        None,
        tuple(call.at_the_bound(at) for call in calls),
    )


def _assemble_chain(
    ticker: str,
    windows: tuple[tuple[date, date | None], ...],
    outcomes: Sequence[_WindowOutcome],
    fetch_ts: datetime,
    fetch_end_ts: datetime,
    lake_root: Path | str,
) -> ChainFetch:
    """Merge a chain's window outcomes, in plan order, into one ``ChainFetch``.

    ``outcomes`` parallels ``windows``. Merging in plan order is what makes a concurrent
    fetch reassemble the same snapshot a sequential one would. The first success in plan
    order supplies the header, ``failed[0]`` is the first failed range in plan order, and
    the contracts are inserted in the order the windows were planned. One exception: a split
    half re-sent after a 429 (rule 6 of ``_fetch_concurrently``) has its contracts inserted
    after the rest of its window's. The request records
    follow the same plan order, and within one window the order its calls were made.
    """
    call_map: dict[str, dict[str, list]] = {}
    put_map: dict[str, dict[str, list]] = {}
    failed: list[tuple[date, date | None, str]] = []
    requests: list[RequestRecord] = []
    header_source: Mapping[str, object] | None = None
    for outcome in outcomes:
        requests.extend(outcome.requests)
        _merge_contracts(outcome, call_map, put_map)
        failed.extend(outcome.failed)
        if header_source is None and outcome.header is not None:
            header_source = outcome.header

    # No window returned successfully, so nothing was captured. The caller turns that into
    # a whole-chain gap, tagged with the first failed window's class so auth death, a
    # rate-limit, and a transient fault stay apart. A ChainPlan always has at least one
    # window, and every window path either seeds the header or records a failure, so a
    # failure exists here; the fallback only guards the impossible empty case. No absence
    # markers ride a whole-chain gap: the one gap row already stands for the whole chain.
    if header_source is None:
        return ChainFetch(
            None,
            windows,
            (),
            fetch_ts,
            fetch_end_ts,
            failed[0][2] if failed else CHAIN_CHUNK_FAILED,
            tuple(requests),
        )

    # Reassemble one snapshot. The chain-level header fields are taken from the first
    # window that succeeded. Every window response carries the same top-level
    # ``underlyingPrice``, rates, and entitlement flag, so the first success is a single
    # unambiguous source. The contracts come from every window. The contract count and
    # truncation flag are not read from the header. chains_data_batch recomputes them
    # from the reassembled rows, so they describe the captured chain.
    merged_body: dict[str, object] = {
        key: value for key, value in header_source.items() if key not in _CHAIN_EXP_MAPS
    }
    merged_body[_CHAIN_EXP_MAPS[0]] = call_map
    merged_body[_CHAIN_EXP_MAPS[1]] = put_map

    # Name the absence markers. The daemon holds no expiration state, so the missing
    # expirations come from the journal's latest prior durable batch, read once per
    # ticker per fetch and only on the failure path. For each failed range, keep the
    # prior expirations inside it and dated on or after the session date, one marker
    # each. With no prior batch, none inside, or a prior read that raised, emit one
    # per-window marker instead. So every failed range yields at least one marker and its
    # class is never lost.
    absent_markers: list[journal.AbsentMarker] = []
    if failed:
        prior = _prior_expirations(lake_root, ticker, fetch_end_ts)
        for from_date, to_date, error_class in failed:
            start = from_date.isoformat()
            end = None if to_date is None else to_date.isoformat()
            # The range bound alone excludes an expired series from yesterday's batch.
            # Every plan window starts at offset 0 or later, so start is never before
            # the session date.
            inside = [exp for exp in (prior or []) if exp >= start and (end is None or exp <= end)]
            if inside:
                absent_markers.extend(
                    journal.AbsentMarker(start, end, error_class, exp) for exp in inside
                )
            else:
                absent_markers.append(journal.AbsentMarker(start, end, error_class, None))
    return ChainFetch(
        merged_body,
        windows,
        tuple(absent_markers),
        fetch_ts,
        fetch_end_ts,
        failed[0][2] if failed else None,
        tuple(requests),
    )


# The key the quote request's completion is tracked under, beside the chain tickers. A
# sentinel rather than a string, so no roster ticker can collide with it.
_QUOTES_UNIT = object()


@dataclass(frozen=True)
class _QuoteFetch:
    """The one batched quote request's result: a response or the exception it raised.

    ``request_start`` is when the last attempt was sent, read by ``_Deadline.send`` just
    after ``fetch_ts`` at a cap of 1 and on the worker in the pool, and after a retry
    always later. ``None`` means no attempt was sent, or none is left in flight when the
    bound cut the batch, and then ``fetch_ts`` stands in.

    ``earlier`` is the record of each attempt before the one this result is from, so its
    timing line is written beside the last attempt's: one that failed transiently
    (marketlake #558), or one Schwab refused with a 429 before a re-send after the volley
    (marketlake #1067). ``fetch_ts`` and ``fetch_end_ts`` span every attempt, the way a chain's pair
    spans its whole windowed fetch.
    """

    response: VendorResponse | None
    error: Exception | None
    fetch_ts: datetime
    fetch_end_ts: datetime
    request_start: datetime | None = None
    earlier: tuple[RequestRecord, ...] = ()


# The key a quote batch's re-send after a 429 is filed under in a ``_Deadline``, so a cut at
# the bound tells the re-send's request from the first attempt's (marketlake #1067).
_QUOTES_RESEND_UNIT = object()


@dataclass(frozen=True)
class _QuoteResend:
    """A quote batch Schwab refused with a 429, to be sent once more (marketlake #1067).

    ``due`` is the earliest instant it may leave, its 429 answer plus the pause. ``first`` is
    the refused batch as it would be handed over without a re-send, which is what is handed
    over when the re-send sends nothing.
    """

    due: datetime
    first: _QuoteFetch


def _refused_quote_line(symbols: Sequence[str], first: _QuoteFetch) -> RequestRecord:
    """The timing line of a quote batch's first attempt that Schwab refused with a 429.

    It is the line ``_note_quotes`` writes for a batch's last attempt, so a re-sent batch's
    refusal reads the same as one that was not re-sent.
    """
    assert first.response is not None  # only a refused reply earns a re-send
    return request_record(
        QUOTES,
        ticker=None,
        symbols=symbols,
        start=first.request_start if first.request_start is not None else first.fetch_ts,
        end=first.fetch_end_ts,
        response=first.response,
        error_class=f"http_{first.response.status}",
    )


@dataclass(frozen=True)
class _Fetched:
    """What one concurrent fetch brought back, per chain ticker and for the quotes.

    ``chains`` maps each ticker to its window outcomes, in plan order, with the instant
    its first window was submitted and the instant its last one was seen to finish.
    ``quotes`` is ``None`` when no quote request was made.
    """

    chains: dict[str, tuple[list[_WindowOutcome], datetime, datetime]]
    quotes: _QuoteFetch | None


def _fetch_concurrently(
    clock: Clock,
    vendor: Vendor,
    guards: GuardConstants,
    tickers: Sequence[str],
    windows: tuple[tuple[date, date | None], ...],
    symbols: Sequence[str],
    *,
    deadline: datetime | None,
    on_chain: Callable[[str, list[_WindowOutcome], datetime, datetime], None] | None = None,
    on_quotes: Callable[[_QuoteFetch], None] | None = None,
    on_abandoned: Callable[[tuple[Future, ...]], None] | None = None,
) -> _Fetched:
    """Fire every chain window and the quote request through one bounded pool.

    Marketlake #532. A cycle's requests used to run one after another, so its wall time was
    their sum, and on 2026-09-24 three cycles ran past their minute and lost four. Here they
    run concurrently, at most ``guards.capture_max_concurrency`` at once. Six rules shape
    how.

    1. **One flat pool, bounded by the cap.** Every (ticker, window) pair is one task, and
       the quote request is one more. A pool per ticker with its windows nested inside
       would put ``tickers × windows`` requests in flight at once, a number that grows with
       the roster and with every plan rewrite. One pool holds the volley at the cap
       whatever the roster.
    2. **Submission order.** The quote request goes first, because it is one request for
       the whole roster and sampling it nearest the minute top is what the design asks of a
       poll. The chain windows follow in plan order, interleaved across tickers: every
       ticker's first window, then every ticker's second. Below the cap some tasks wait in
       the pool's queue, and submitting one ticker's windows ahead of the next ticker's
       would put the second ticker's whole chain behind the first's. Interleaving also
       starts every ticker's near-term windows, the densest, first.
    3. **Within one fetch, only this thread moves the clock.** Submissions are
       ``guards.capture_stagger_ms`` apart, slept on the injected clock here, so a volley leaves
       over about a second rather than in one instant. That does not keep it clear of Schwab's
       burst rejection, which rule 6 answers. This thread stamps each unit's ``fetch_ts`` just
       before its first submission. Pool threads make vendor calls and parse the responses, and
       read the clock once more to stamp when their own task finished. A unit's ``fetch_end_ts``
       is the latest of its tasks' finish stamps, so it is when the unit's last response landed,
       whatever else was still being submitted. Reading the clock from a pool thread is safe,
       since ``now`` changes nothing, and no pool thread ever sleeps on it or advances it. Other
       threads do: each minute's cycle runs on a thread of its own, and the daemon's loop thread
       waits on those cycles through the same clock (marketlake #565). The real clock's sleep
       and wait change no shared value, and the test clock takes a lock around every move.
    4. **A unit is handed over as soon as its own tasks are done** (marketlake #563). A unit
       is one ticker's chain, every window of it, or the one quote request. Once the whole
       volley is submitted, this thread waits for the first task to finish among those still
       pending, and when that task was a unit's last it calls ``on_chain`` or ``on_quotes``
       with the unit's result at once, while the rest are still in flight. So a caller that
       writes in those callbacks lands a fast unit without waiting on the slowest, and it
       writes on this thread, never on a pool thread. Collection starts only after the last
       submission, so a write can never stretch the stagger. The price is that a unit that
       finishes inside the volley is handed over at most one volley's staggers late.
    5. **Nothing is waited on past ``deadline``** (marketlake #597). The wait is the clock's,
       ``Clock.wait``, and it returns at the first completion or at the deadline, whichever
       comes first. Once the deadline has passed, submission stops, the fetch is cut, and
       every task still running is abandoned. Its window fails under ``request_abandoned``
       and its unit is handed over at once, with whatever its other tasks brought, so a
       chain with one hung window still lands as a partial chain carrying that window's
       absence marker, and a hung quote batch still gaps every quoted ticker. Each request a
       cut task made gets its line from the shared record ``_Deadline`` keeps. The pool is
       shut without waiting, and its queued tasks are cancelled. The tasks still running
       are handed to ``on_abandoned``, for a caller that must not close what they use
       until they finish, and so is every task still running when a raise leaves early. A
       ``deadline`` of ``None`` waits for every task, as before.
    6. **A range Schwab refused with a 429 is sent once more, after the volley** (marketlake
       #533). Refusals fall in the middle of the volley, and requests late in it are refused
       less often. On exploratory evidence from first-round requests, 2026-12-01 to 2026-12-04,
       Schwab refused 4.1% of a minute's 9th to 12th chain requests. Of its 13th onward it
       refused 1.5% where no 429 had yet answered in that minute, and 3.1% where one had.
       marketlake #1068 judges the re-send itself. When a window task comes back with a range
       failed under ``http_429`` on its first request, ``_rate_limited_ranges``, this thread
       queues the range. It leaves once three things hold: every first-round task has been
       submitted, ``guards.capture_rate_limit_retry_pause_ms`` has passed since its 429
       answered, and the stagger has passed since the previous submission. The wait for it is
       the clock's, until the earlier of the re-send's due instant and the bound, so a
       completion in the meantime is still collected at once. The re-send runs ``_run_window``
       over the range under a ``_Deadline`` key of its own, with no transient retry, so no range
       is sent more than twice. ``_merge_resends`` folds it into its window before the unit is
       handed over, so a chain with a refused window is handed over after its re-send. A re-send
       splits like any window, from depth 0, so a re-sent half gets a split budget of its own. A
       re-send the bound refuses, or one still queued or waiting in the pool at the cut, leaves
       its range under ``http_429``. One still running at the cut fails its range alone under
       ``request_abandoned``, and the window keeps what its first round landed. The re-send is
       this thread's to send because a pool thread never sleeps on the clock, by rule 3, and a
       re-send sent at once from the task would land inside the volley that refused it.

       The quote batch follows the same rule (marketlake #1067). It is one request for every
       quoted ticker, so its 429 loses every quoted ticker's minute. A batch whose first
       attempt drew the 429, ``_QuoteSend.rate_limited``, is queued beside the chain ranges
       by its 429's answer plus the pause, and sent once more through ``_send_quotes`` under
       a ``_Deadline`` key of its own, with no transient retry. It is handed over once the
       re-send is done, with the refused attempt's line ahead of the re-send's, and its rows
       span both attempts. It is handed over exactly once whatever the bound does. A
       re-send the bound refuses, or one still queued or waiting in the pool at the cut,
       leaves the batch under ``http_429``, and so does a first attempt whose 429 is only
       collected after the cut. One still running at the cut gaps the batch under
       ``request_abandoned``, beside the 429's line.

    Below the cap some tasks wait in the pool's queue, so a unit's ``fetch_ts`` is when its
    first request was submitted, which can precede when it was sent. At the default cap of 20
    a cycle of more than 20 tasks queues its last few, as the 21 of every session from
    2026-11-10 to 2026-12-04 did. A re-send joins the same pool and can queue the same way.

    A task never raises into the cycle. A window task that raised is recorded as that
    window failing, under its exception's class, the way ``_fetch_window`` records a raised
    vendor call. A quote request that raised is returned as its exception, which the caller
    turns into a gap for every quoted ticker.
    """
    tasks = len(tickers) * len(windows) + (1 if symbols else 0)
    if tasks == 0:
        return _Fetched({}, None)
    stagger = guards.capture_stagger_ms / 1000
    pause = timedelta(milliseconds=guards.capture_rate_limit_retry_pause_ms)
    bound = _Deadline(clock, deadline)
    started: dict[object, datetime] = {}
    chain_futures: dict[str, list[Future]] = {ticker: [] for ticker in tickers}
    submitted: list[Future] = []
    unit_of: dict[Future, object] = {}
    chains: dict[str, tuple[list[_WindowOutcome], datetime, datetime]] = {}
    quotes: _QuoteFetch | None = None
    left = {ticker: len(windows) for ticker in tickers}
    # The re-sends of rule 6. ``queued`` holds the ranges waiting to leave, earliest due
    # first. ``resend_of`` names what a submitted re-send's future is for, and ``resent``
    # collects each window's finished re-sends by its plan index.
    queued: list[_Resend | _QuoteResend] = []
    resend_of: dict[Future, _Resend] = {}
    # The quote batch's re-send, once submitted, and the refused batch it stands for.
    quote_resend: tuple[Future, _QuoteResend] | None = None
    resent: dict[tuple[str, int], list[tuple[_Resend, _WindowOutcome]]] = {}
    finished_at: dict[str, datetime] = {}
    last_submit: datetime | None = None

    def hand_over_quotes(fetched: _QuoteFetch) -> None:
        nonlocal quotes
        quotes = fetched
        if on_quotes is not None:
            on_quotes(quotes)

    def hand_over_chain(
        ticker: str, outcomes: list[_WindowOutcome], fetch_end_ts: datetime
    ) -> None:
        chains[ticker] = (outcomes, started[ticker], fetch_end_ts)
        if on_chain is not None:
            on_chain(ticker, *chains[ticker])

    def merged(ticker: str, index: int, outcome: _WindowOutcome) -> _WindowOutcome:
        return _merge_resends(outcome, resent.get((ticker, index), ()))

    def queue_resends(ticker: str, index: int, result: _TaskResult) -> None:
        outcome = _window_outcome(result, windows[index])
        for span, answered in _rate_limited_ranges(outcome):
            queued.append(_Resend(answered + pause, ticker, index, span))
            left[ticker] += 1
        queued.sort(key=lambda resend: resend.due)

    def collect(future: Future) -> None:
        unit = unit_of[future]
        if unit is _QUOTES_UNIT:
            result = _task_result(future)
            if result.error is not None:
                sent = _QuoteSend(None, result.error, result.started_at)
            else:
                sent = result.value
            fetched = _QuoteFetch(
                sent.response,
                sent.error,
                started[_QUOTES_UNIT],
                result.finished_at,
                sent.start,
                sent.earlier,
            )
            if quote_resend is not None and future is quote_resend[0]:
                first = quote_resend[1].first
                if sent.start is None:
                    # The bound refused the re-send, so nothing went out and the 429 stands.
                    hand_over_quotes(first)
                else:
                    hand_over_quotes(
                        replace(
                            fetched,
                            earlier=(_refused_quote_line(symbols, first), *sent.earlier),
                        )
                    )
            elif sent.rate_limited():
                queued.append(_QuoteResend(result.finished_at + pause, fetched))
                queued.sort(key=lambda resend: resend.due)
            else:
                hand_over_quotes(fetched)
            return
        resend = resend_of.get(future)
        result: _TaskResult | None = None
        if resend is not None:
            result = _task_result(future)
            resent.setdefault((unit, resend.index), []).append(
                (resend, _window_outcome(result, resend.span))
            )
        elif future.exception() is None:
            result = future.result()
            queue_resends(unit, chain_futures[unit].index(future), result)
        # A first-round task that raised past ``Exception`` has no reply to re-send. It is
        # left for the hand-over below to re-raise, once its unit's last task is done, as
        # ``_timed`` says.
        if result is not None:
            finished_at[unit] = max(finished_at.get(unit, result.finished_at), result.finished_at)
        left[unit] -= 1
        if left[unit]:
            return
        results = [_task_result(f) for f in chain_futures[unit]]
        hand_over_chain(
            unit,
            [
                merged(unit, index, _window_outcome(r, w))
                for index, (r, w) in enumerate(zip(results, windows, strict=True))
            ],
            finished_at[unit],
        )

    pool = ThreadPoolExecutor(
        max_workers=min(guards.capture_max_concurrency, tasks),
        thread_name_prefix="capture-fetch",
    )
    reported = False
    try:

        def submit(
            unit: object, fn: Callable[..., object], *args: object, paced: bool = True
        ) -> Future:
            nonlocal last_submit
            if paced and submitted and stagger and not bound.passed():
                clock.sleep(stagger)
            last_submit = clock.now()
            started.setdefault(unit, last_submit)
            if bound.passed():
                # Submission stops at the bound. The task runs here instead, where its check
                # before the vendor call refuses it at once, so it sends nothing and its
                # window or batch fails under the abandon class like any other.
                future: Future = Future()
                future.set_result(_timed(clock, fn, *args))
            else:
                future = pool.submit(_timed, clock, fn, *args)
            submitted.append(future)
            unit_of[future] = unit
            return future

        def submit_resend(resend: _Resend | _QuoteResend) -> Future:
            nonlocal quote_resend
            if isinstance(resend, _QuoteResend):
                future = submit(
                    _QUOTES_UNIT,
                    partial(
                        _send_quotes,
                        vendor,
                        tuple(symbols),
                        bound,
                        unit=_QUOTES_RESEND_UNIT,
                        retry=False,
                    ),
                    paced=False,
                )
                quote_resend = (future, resend)
                return future
            from_date, to_date = resend.span
            future = submit(
                resend.ticker,
                partial(
                    _run_window,
                    clock,
                    vendor,
                    guards,
                    resend.ticker,
                    from_date,
                    to_date,
                    deadline=bound,
                    unit=resend.key(windows),
                    retry=False,
                ),
                paced=False,
            )
            resend_of[future] = resend
            return future

        if symbols:
            submit(_QUOTES_UNIT, _send_quotes, vendor, tuple(symbols), bound)
        for from_date, to_date in windows:
            for ticker in tickers:
                chain_futures[ticker].append(
                    submit(
                        ticker,
                        partial(
                            _run_window,
                            clock,
                            vendor,
                            guards,
                            ticker,
                            from_date,
                            to_date,
                            deadline=bound,
                        ),
                    )
                )

        pending = set(submitted)
        while (pending or queued) and not bound.passed():
            until = bound.at
            if queued:
                assert last_submit is not None  # a re-send follows a submitted first round
                due = max(queued[0].due, last_submit + timedelta(seconds=stagger))
                if clock.now() >= due:
                    pending.add(submit_resend(queued.pop(0)))
                    continue
                until = due if until is None else min(due, until)
            if not pending:
                assert until is not None  # a queued re-send gives the wait an instant
                clock.sleep(max(0.0, (until - clock.now()).total_seconds()))
                continue
            for future in clock.wait(pending, until):
                pending.discard(future)
                collect(future)
        if not pending and not queued:
            return _Fetched({ticker: chains[ticker] for ticker in tickers}, quotes)

        # The bound has passed with tasks still pending. Cut first, so nothing further is
        # sent, then take stock. A task that finished between the last wait and the cut is
        # collected as it stands. Every other one is abandoned. A re-send still queued was
        # never sent, and its range keeps the class that lost it.
        calls = bound.cut()
        for future in [f for f in submitted if f in pending and f.done()]:
            pending.discard(future)
            collect(future)
        reported = True
        if on_abandoned is not None:
            on_abandoned(tuple(f for f in submitted if f in pending))
        at = bound.at
        assert at is not None  # only a bound that has passed cuts a fetch
        if symbols and submitted[0] in pending:
            # An attempt that finished keeps the line it finished with. Only a last attempt
            # still in flight is the request the bound cut. The task can also be cut between
            # a first attempt that failed and its retry, which the cut then refuses, so every
            # attempt sent may have finished and no request is in flight.
            sent = calls.get(_QUOTES_UNIT, ())
            running = sent[-1] if sent and sent[-1].record is None else None
            hand_over_quotes(
                _QuoteFetch(
                    None,
                    RequestAbandoned(
                        "the quote request was not done by the cycle's bound",
                        sent=running is not None,
                    ),
                    started[_QUOTES_UNIT],
                    at,
                    running.start if running is not None else None,
                    tuple(call.at_the_bound(at) for call in sent if call is not running),
                )
            )
        # A quote batch refused with a 429 is handed over once whatever the bound did to its
        # re-send. One never sent, still queued or still waiting in the pool, leaves the 429.
        # One still running gaps the batch under the abandon class, beside the 429's line.
        for resend in queued:
            if isinstance(resend, _QuoteResend):
                hand_over_quotes(resend.first)
        if quote_resend is not None and quote_resend[0] in pending:
            future, resend = quote_resend
            sent = calls.get(_QUOTES_RESEND_UNIT, ())
            if not sent:
                hand_over_quotes(resend.first)
            else:
                running = sent[-1] if sent[-1].record is None else None
                hand_over_quotes(
                    _QuoteFetch(
                        None,
                        RequestAbandoned(
                            "the quote request's re-send was not done by the cycle's bound",
                            sent=running is not None,
                        ),
                        started[_QUOTES_UNIT],
                        at,
                        running.start if running is not None else None,
                        (
                            _refused_quote_line(symbols, resend.first),
                            *(call.at_the_bound(at) for call in sent if call is not running),
                        ),
                    )
                )
        for future, resend in resend_of.items():
            if future in pending:
                # A re-send still running at the bound fails its range alone, under the
                # abandon class, with its request's line as the bound left it. What the
                # window's first round landed stays.
                abandoned = _abandoned_window(resend.span, calls.get(resend.key(windows), ()), at)
                resent.setdefault((resend.ticker, resend.index), []).append((resend, abandoned))
        for ticker in tickers:
            if ticker in chains:
                continue
            outcomes = []
            for index, (future, window) in enumerate(
                zip(chain_futures[ticker], windows, strict=True)
            ):
                if future in pending:
                    key = _window_key(ticker, window)
                    outcomes.append(_abandoned_window(window, calls.get(key, ()), at))
                else:
                    outcomes.append(
                        merged(ticker, index, _window_outcome(_task_result(future), window))
                    )
            # The unit ended at the bound, which is when its last task was given up on.
            hand_over_chain(ticker, outcomes, at)
        return _Fetched({ticker: chains[ticker] for ticker in tickers}, quotes)
    finally:
        # A raise that leaves before the cut, a write's own bug or an interrupt, still hands
        # over whatever is running. The pool below is not waited on, so without this a
        # caller would close the vendor under a request that may be refreshing the token.
        if not reported and on_abandoned is not None:
            running = tuple(f for f in submitted if not f.done())
            if running:
                on_abandoned(running)
        # A bounded fetch never waits on the pool. Leaving a ``with`` block waited 8.95s more
        # in a probe (marketlake #534), and a task the bound abandoned is still running. A
        # fetch with no bound, the close+5 fill and onboarding, shuts the pool as it always
        # did, waiting for every task. Its caller closes the vendor in a plain ``finally``
        # and has no ``on_abandoned`` to defer that close by, so a raise that left early
        # without waiting would close the client under a request still in flight.
        if bound.at is None:
            pool.shutdown(wait=True)
        else:
            pool.shutdown(wait=False, cancel_futures=True)


@dataclass(frozen=True)
class _QuoteSend:
    """What ``_send_quotes`` brought back: the last attempt's reply or failure, and more.

    ``start`` is when the last attempt was sent, or ``None`` when none was. ``earlier`` is
    the record of a first attempt that failed transiently and was sent again.
    """

    response: VendorResponse | None
    error: Exception | None
    start: datetime | None
    earlier: tuple[RequestRecord, ...] = ()

    def rate_limited(self) -> bool:
        """Whether Schwab refused the first attempt with a 429, which earns a re-send.

        A batch whose transient retry drew the 429 has already sent twice, and #558's rule
        that a retry is never itself retried keeps it there (marketlake #1067).
        """
        return (
            not self.earlier
            and self.error is None
            and self.response is not None
            and self.response.status == 429
        )


def _send_quotes(
    vendor: Vendor,
    symbols: tuple[str, ...],
    deadline: _Deadline,
    *,
    unit: object = _QUOTES_UNIT,
    retry: bool = True,
) -> _QuoteSend:
    """Send the batched quote request, unless the bound has already passed, and never raise.

    Refused, it answers ``RequestAbandoned`` with ``sent`` false, which the caller turns into
    a gap for every quoted ticker with no timing line.

    A transient failure, by ``_transient``, is sent once more here, inside the same task or
    on the same thread, while the bound has not passed (marketlake #558). The first
    attempt's record is filed in ``deadline``'s shared record before the retry registers, so
    a retry the bound cuts still leaves the first attempt its own line. A retry the bound
    refuses leaves the first attempt's reply or failure as the result. What the last
    attempt returned decides the batch, and a retry is never itself retried.

    ``unit`` is the key the attempts are filed under in ``deadline``. A re-send after a 429,
    rule 6 of ``_fetch_concurrently``, passes a key of its own and ``retry`` false, since
    it is itself a second attempt (marketlake #1067).
    """
    call = deadline.send(unit, QUOTES, ticker=None, symbols=symbols)
    if call is None:
        abandoned = RequestAbandoned(
            "the cycle's bound passed before the quote request", sent=False
        )
        return _QuoteSend(None, abandoned, None)
    earlier: tuple[RequestRecord, ...] = ()
    while True:
        response, error = None, None
        try:
            response = vendor.get_quotes(symbols)
        except Exception as exc:
            error = exc
        if earlier or not retry or not _transient(response, error):
            return _QuoteSend(response, error, call.start, earlier)
        first = request_record(
            QUOTES,
            ticker=None,
            symbols=symbols,
            start=call.start,
            end=deadline.clock.now(),
            response=response,
            error_class=_error_class(error) if response is None else f"http_{response.status}",
        )
        deadline.done(call, first)
        again = deadline.send(unit, QUOTES, ticker=None, symbols=symbols)
        if again is None:
            return _QuoteSend(response, error, call.start)
        call, earlier = again, (first,)


@dataclass(frozen=True)
class _TaskResult:
    """What one pool task returned or raised, and when it started and finished.

    Both instants are the injected clock's, read on the pool thread. ``started_at`` is when
    the task began to run rather than when it was submitted. ``_send_quotes`` reports its
    own attempts' starts, so the quote request's ``request_start_ts`` comes from there, and
    this one stands in only for a quote task that raised rather than returned.
    """

    value: object
    error: Exception | None
    finished_at: datetime
    started_at: datetime | None = None


def _timed(clock: Clock, fn: Callable[..., object], *args: object) -> _TaskResult:
    """Run one task on a pool thread and stamp when it finished, raise or return.

    An ``Exception`` is caught and returned, so its finish is stamped too. Anything else, an
    interrupt or a ``SystemExit``, is left to propagate, the way it would have left a
    sequential fetch. It surfaces when its unit's last task is done, so in the loop's own
    cycle the units that landed before it stay on disk with no manifest entry, as any raise
    that ends a cycle early leaves them.
    """
    started_at = clock.now()
    try:
        value, error = fn(*args), None
    except Exception as exc:
        value, error = None, exc
    return _TaskResult(value, error, clock.now(), started_at)


def _task_result(future: Future) -> _TaskResult:
    """A finished task's result, re-raising what ``_timed`` let propagate."""
    error = future.exception()
    if error is not None:
        raise error
    return future.result()


def _window_outcome(result: _TaskResult, window: tuple[date, date | None]) -> _WindowOutcome:
    """A window task's outcome, or that window failing under its exception's class."""
    if result.error is None:
        return result.value
    from_date, to_date = window
    return _WindowOutcome({}, {}, ((from_date, to_date, _error_class(result.error)),), None)


def _fetch_window(
    clock: Clock,
    vendor: Vendor,
    guards: GuardConstants,
    ticker: str,
    from_date: date,
    to_date: date | None,
    depth: int,
    call_map: dict[str, dict[str, list]],
    put_map: dict[str, dict[str, list]],
    failed: list[tuple[date, date | None, str]],
    header_holder: list[Mapping[str, object]],
    requests: list[RequestRecord],
    *,
    deadline: _Deadline,
    unit: object,
    retry: bool = True,
) -> None:
    """Fetch one date window, splitting only a genuine size failure at its midpoint.

    The window is fetched with ``from_date`` / ``to_date`` and no ``strike_count``. Four
    outcomes:

    1. A **raised exception** is a transport failure, not a size signal. The range is
       recorded in ``failed`` with the exception's own class and never split. Splitting a
       network error would only multiply it. A transient one is sent once more first, per
       the retry rule below.
    2. A **too-big** response, a ``TooBigBody`` 502 or a body flagged
       ``isChainTruncated`` (see ``_is_too_big``), is split at the window's date
       midpoint and each half refetched, when the window is splittable: a concrete
       ``to_date``, spanning more than one day, and the depth bound not yet reached. When
       it cannot be split, the range is given up with the size class
       ``chain_chunk_failed``.
    3. Any **other non-2xx** status, an auth 401, a rate-limit 429, a transient 500, is
       recorded in ``failed`` with ``http_<status>`` and never split. Splitting a 429 in
       particular would fan out into more throttled requests. A 5xx is sent once more
       first, per the retry rule below, and every other status is recorded on its first
       reply.
    4. A **successful** 2xx, untruncated response has its contracts merged into the
       reassembly maps and, on the first success, seeds the header source. A body the
       merge cannot read is recorded once under ``chain_schema_drift`` and never split, so
       the other windows still land and the loss is this one window.

    **Considered and rejected: splitting a window the merge could not read**, which is what
    this code did until marketlake #305. A date-keyed split does narrow the damage, because a
    drifted expiration sits on one date, and the depth bound is where the narrowing stops. Run
    against the default plan at a bound of 4, the narrowest sub-range a split reaches is 1 day
    inside the ten-day window, 1 inside the twenty-one-day, 3 inside the sixty-day, and 17
    inside the two-hundred-and-seventy-five-day one. So the far term gave up a fortnight, not
    a day.

    What the split spent to buy that is the measurement that retired it. A payload change
    reaching every expiration costs 113 requests for one ticker-minute against the 5 a healthy
    one makes, measured over the same plan and bound: 19 for the ten-day window, which bottoms
    out on single days before the bound and so never walks a full tree, 31 for each of the
    other three, and 1 for the open tail. The minute goes first and one ticker is enough,
    since a healthy SPY chain fetch already takes about nine seconds for its five windows and
    113 requests do not fit in sixty. The 120 req/min ceiling goes next, at two option
    tickers. When this was decided, a cycle that overran fired no cycle in the next minute and
    charged every watched surface, quotes included. Since marketlake #597 the cycle stops
    sending at its bound, and above a concurrency cap of 1 it abandons what is still running
    there. So the cycle outruns its bound by at most the one call in progress at a cap of 1,
    and not at all above it. A tree of 113 requests still does not finish inside the bound,
    so its window is lost either way. So the split traded a narrower loss inside one window for
    whole minutes on both surfaces, and under the bound it would trade it for nothing, on the
    one failure no narrower chunk plan fixes anyway.

    The register entry this replaces rejected two proposals, stopping the split once both
    halves have failed and bounding drift lower than size, on the grounds that either buys a
    smaller number in a case the vendor has never produced. What answers that is the ceiling
    rather than the size: past it, and past the minute, the number stops being smaller or
    larger and becomes a different failure, one that reaches the quote surface a chain fetch
    cannot otherwise touch. Giving up the window is neither proposal, because it leaves no
    split for a second rule to govern. Putting the split back costs nothing later: it is added
    on top of the refusal rather than woven through it.

    The depth bound still caps a too-big window's split, and it is deliberately the only cap
    there. One number an operator can read and lower is worth more than a rule beside it.

    Every request lands one record in ``requests``, stamped from ``clock`` just before the
    call and just after it returned or raised, with the class this function gave it. A
    too-big request that is split records no class, because nothing failed yet, and its
    halves record their own.

    Before every call, a split's later halves included, the request passes ``deadline``'s
    check and registers under ``unit`` in its shared record (marketlake #597). Past the
    bound the check refuses it: the range fails under ``request_abandoned``, nothing is
    sent, and no line is written for a request that never went out. The range's absence
    marker is its record. Each finished request's record is filed in the shared record too,
    which is where a window the bound cut gets its lines from.

    **One retry for a transient failure** (marketlake #558). The design promises one
    immediate retry for a timeout, a 5xx or a reset, and ``_transient`` says which failures
    those are. The retry is sent from here, inside the task that made the first attempt,
    never as a new pool task, so the vendor stays open until it ends like any other request
    in the task. It passes the same check before the call, so it goes out only while the
    bound has not passed, and it registers under the same ``unit``. Nothing else decides
    whether time is left: no full transport timeout has to fit, since one never does after
    a timeout at an ordinary minute. Four outcomes follow.

    1. **The retry succeeds.** The window lands as if the first attempt had not failed, and
       only the first attempt's timing line shows it did.
    2. **Both attempts fail.** The retry's class is recorded, and the first attempt's class
       stays on its own line.
    3. **The bound refuses the retry.** The first attempt's class is recorded, not
       ``request_abandoned``, since the request that lost the window did go out.
    4. **The retry is still running at the bound**, above a cap of 1. The task is cut and
       the window fails under ``request_abandoned`` like any window the bound cut. The first
       attempt keeps its own line from the shared record. The same holds when the bound
       cuts the task after a first attempt failed and before its retry registered, so the
       cut refuses the retry. The window reads ``request_abandoned`` while its only line
       carries the first attempt's class. That is the shape marketlake #597 accepted for
       any task whose request finished a moment before the cut.

    The retry's reply takes every branch a first reply takes: a too-big retry splits, one
    that will not merge records ``chain_schema_drift``, and a 2xx lands. A retry is never
    itself retried, and a split's halves each get their own. Retrying a window that
    already failed fast can put two requests inside one stagger while the volley is still
    going out. If that draws a 429, the window records ``http_429`` and is not sent a third
    time. A pool thread never sleeps on the clock to spread them, per
    ``_fetch_concurrently``'s rule 3. ``retry`` false turns this retry off, for a re-send of
    a range refused with a 429, which is a retry already.

    **A 429 on a first request is not this function's to answer.** It records ``http_429``
    and returns, and above a cap of 1 ``_fetch_concurrently`` sends the range once more after
    the volley, by its rule 6 (marketlake #533). At a cap of 1 nothing sends it again.
    """
    window = (from_date, to_date)
    call = deadline.send(unit, CHAINS, ticker=ticker, window=window)
    if call is None:
        failed.append((from_date, to_date, REQUEST_ABANDONED))
        return
    response: VendorResponse | None = None

    def note(error_class: str | None) -> None:
        # The record is the current attempt's, so a retry files its own beside the first's.
        record = request_record(
            CHAINS,
            ticker=ticker,
            window=window,
            start=call.start,
            end=end,
            response=response,
            error_class=error_class,
        )
        requests.append(record)
        deadline.done(call, record)

    for attempt in (1, 2):
        response, error = None, None
        try:
            response = vendor.get_chain(ticker, from_date=from_date, to_date=to_date)
        except Exception as exc:
            error = exc
        end = clock.now()
        if response is not None and (_ok(response.status) or not _transient(response, None)):
            break
        # A raised fetch or a transient status, each recorded under its own class and never
        # split, since splitting a network error would only multiply it. The first attempt
        # of a transient one is sent once more while the bound has not passed. A retry the
        # bound refuses leaves the first attempt's class standing, since that is what lost
        # the window.
        error_class = _error_class(error) if response is None else f"http_{response.status}"
        note(error_class)
        if attempt == 1 and retry and _transient(response, error):
            again = deadline.send(unit, CHAINS, ticker=ticker, window=window)
            if again is not None:
                call = again
                continue
        failed.append((from_date, to_date, error_class))
        return
    assert response is not None  # an attempt with no reply returned above

    too_big = _is_too_big(response.body)
    if _ok(response.status) and not too_big:
        try:
            _collect_contracts(response.body, call_map, put_map)
            if not header_holder:
                header_holder.append(response.body)
        except Exception:
            # A body that would not merge is recorded once and never split, the same way a
            # non-2xx status below is. The other windows still land, so the loss is this
            # window rather than the chain. What it is recorded under differs from the size
            # class: the vendor's payload changed shape, which is not a chain too big to
            # fetch, and filing one under the other would send a reader to the chunk plan
            # for a problem the chunk plan cannot fix. The docstring above carries why the
            # split this used to fall through to was given up.
            failed.append((from_date, to_date, CHAIN_SCHEMA_DRIFT))
            note(CHAIN_SCHEMA_DRIFT)
            return
        # Recorded outside the ``try``, so a record that failed to build could never be
        # read as a body that failed to merge.
        note(None)
        return
    elif not too_big:
        # A non-2xx status that is not the TooBigBody fault is not a size problem. Record
        # it once with its http class and do not split.
        failed.append((from_date, to_date, f"http_{response.status}"))
        note(f"http_{response.status}")
        return

    splittable = (
        to_date is not None and to_date > from_date and depth < guards.chain_chunk_max_split_depth
    )
    if not splittable:
        # An open-ended tail window (``to_date is None``) that comes back too big cannot be
        # midpoint-split, so it is given up as it stands. Far-term sparsity makes that case
        # unreachable in practice: the open tail holds the fewest expirations of any window.
        # Size is the only failure that reaches here, since drift is recorded where it is
        # seen and a non-2xx status returns above, so the class is the size class.
        failed.append((from_date, to_date, CHAIN_CHUNK_FAILED))
        note(CHAIN_CHUNK_FAILED)
        return
    note(None)
    mid = from_date + timedelta(days=(to_date - from_date).days // 2)
    _fetch_window(
        clock,
        vendor,
        guards,
        ticker,
        from_date,
        mid,
        depth + 1,
        call_map,
        put_map,
        failed,
        header_holder,
        requests,
        deadline=deadline,
        unit=unit,
        retry=retry,
    )
    _fetch_window(
        clock,
        vendor,
        guards,
        ticker,
        mid + timedelta(days=1),
        to_date,
        depth + 1,
        call_map,
        put_map,
        failed,
        header_holder,
        requests,
        deadline=deadline,
        unit=unit,
        retry=retry,
    )


@dataclass
class _CaptureCycle:
    """One run of the primitive. Holds the cycle-wide coordinates the steps share.

    ``close_tag`` and ``session_phase`` are the loop's two provenance tags. They are
    cycle-wide: every batch this cycle builds, data and gap alike, carries both.

    ``requests`` collects one record per vendor request the cycle made, chains and quotes,
    for the timing file the cycle appends to last of all.

    ``out_of_span`` is the enabled tickers the caller left out of ``roster`` because no
    capture span covers them. The cycle fetches nothing for them and only reports them.

    ``slot`` is the minute the loop decided this cycle is for, or ``None`` for a caller
    outside the loop.

    ``deadline`` is when the cycle's requests must be done by, ``cycle_deadline`` of the
    loop's slot and close tag. A caller outside the loop has no minute to protect, and its
    ``snap_ts`` is its own start floored, so a bound taken from it could already have passed
    when the cycle began. It gets ``None`` and waits on its requests as it always did.
    ``on_abandoned`` is handed the requests still running when the bound cut the fetch.

    ``started_at``, ``fetch_end``, ``load_start`` and ``timing_failures`` are what the
    cycle line needs from before its end (marketlake #537): when the cycle started, the
    latest unit's ``fetch_end_ts`` so far, the opening load reading, and any field that
    could not be read.
    """

    clock: Clock
    vendor: Vendor
    roster: Roster
    lake_root: Path
    pid: int
    guards: GuardConstants
    plan: ChainPlan
    close_tag: str | None = None
    session_phase: str | None = None
    out_of_span: tuple[str, ...] = ()
    slot: datetime | None = None
    on_abandoned: Callable[[tuple[Future, ...]], None] | None = None
    snap_ts: datetime = field(init=False)
    day: date = field(init=False)
    start_ts: str = field(init=False)
    deadline: datetime | None = field(init=False)
    requests: list[RequestRecord] = field(init=False, default_factory=list)
    started_at: datetime = field(init=False)
    fetch_end: datetime | None = field(init=False, default=None)
    load_start: tuple[float, float, float] | None = field(init=False, default=None)
    timing_failures: list[str] = field(init=False, default_factory=list)

    def __post_init__(self) -> None:
        # The snap slot is the loop's, when the loop handed one over. A second read of the
        # clock here can land past a minute top the loop read short of, and the rows then
        # file under a minute whose close tag and phase were decided for another
        # (marketlake #572). The loop's slot is Eastern, and ``snap_ts`` is stored as text,
        # so it is converted to UTC, the spelling every loop cycle's rows already carry.
        #
        # One instant still anchors the writer session. The segment stamp derives from the
        # cycle's own start, so two cycles never share a segment name. A caller outside the
        # loop gets that instant floored to the minute. Zeroing seconds and microseconds
        # is flooring, which the clock-seam scanner allows.
        cycle_start = self.clock.now()
        if self.slot is not None:
            self.snap_ts = self.slot.astimezone(UTC)
        else:
            self.snap_ts = cycle_start.replace(second=0, microsecond=0)
        self.day = self.snap_ts.date()
        self.start_ts = cycle_start.strftime(_SEGMENT_STAMP_FORMAT)
        self.deadline = (
            cycle_deadline(self.snap_ts, self.close_tag, self.guards)
            if self.slot is not None
            else None
        )
        # The cycle line's start (marketlake #537). The load is read here, before the first
        # request, so ``read_load`` never raises: a failed reading costs its field.
        self.started_at = cycle_start
        self.load_start, failure = read_load()
        if failure is not None:
            self.timing_failures.append(failure)

    # -- planning: the fallible, fail-open half ------------------------------

    def _gap_plan(
        self,
        surface: str,
        ticker: str,
        error_class: str,
        fetch_ts: datetime,
        fetch_end_ts: datetime,
    ) -> _Plan:
        batch = journal.gap_batch(
            surface,
            ticker=ticker,
            snap_ts=self.snap_ts,
            error_class=error_class,
            fetch_ts=fetch_ts,
            fetch_end_ts=fetch_end_ts,
            close_tag=self.close_tag,
            session_phase=self.session_phase,
        )
        return _Plan(batch, journal.ROW_KIND_GAP, error_class, fetch_ts, fetch_end_ts)

    def _plan_chain(self, ticker: str) -> _Plan:
        """Fetch one chain by its date-window plan and plan its segment, never raising.

        ``fetch_chain`` does the fetching. It reads the plan, fetches each window,
        reassembles one snapshot, and names the absence markers for the windows that
        failed. Its docstring carries that half's rules. What is left here is the cycle's
        half: stamp the cycle's own coordinates on the reassembled body and resolve it
        into a plan.

        1. **Nothing captured.** A fetch that returned no body is a whole-chain gap for
           this ticker, tagged with the fetch's representative error class.
        2. **A body the row builder could not read.** It fails open to a whole-chain gap,
           the same fail-open the single-fetch path used. Raw stays vendor-verbatim. This is
           narrower than it was. A known field whose value its column refuses is routed into
           ``extra`` and the cycle lands, so what reaches here is a value the overflow has no
           key for, or a payload shaped so the builder cannot read a contract at all.
        3. **A partial snapshot.** It still journals as a data segment. Its absence
           markers ride inside it, each carrying its own window's class. The segment flag
           takes the first failed window's class, the representative signal, mirroring the
           whole-chain gap.
        """
        fetched = fetch_chain(
            self.clock,
            self.vendor,
            ticker,
            day=self.day,
            lake_root=self.lake_root,
            plan=self.plan,
            guards=self.guards,
            deadline=self.deadline,
        )
        return self._plan_fetched_chain(ticker, fetched)

    def _plan_fetched_chain(self, ticker: str, fetched: ChainFetch) -> _Plan:
        """Resolve one already-fetched chain into its segment's plan, never raising.

        ``_plan_chain`` carries the three outcomes. This is its second half, split out so
        the concurrent cycle, which fetches every chain at once, plans each one the same
        way the sequential cycle does. It is also where either path's requests join the
        cycle's records for the timing file.
        """
        self.requests.extend(fetched.requests)
        if fetched.body is None:
            return self._gap_plan(
                CHAINS, ticker, fetched.error_class, fetched.fetch_ts, fetched.fetch_end_ts
            )
        try:
            batch = journal.chains_data_batch(
                fetched.body,
                ticker=ticker,
                snap_ts=self.snap_ts,
                fetch_ts=fetched.fetch_ts,
                fetch_end_ts=fetched.fetch_end_ts,
                close_tag=self.close_tag,
                session_phase=self.session_phase,
                windows=fetched.windows,
                absent_markers=fetched.absent_markers,
            )
        except Exception as exc:
            return self._gap_plan(
                CHAINS, ticker, _error_class(exc), fetched.fetch_ts, fetched.fetch_end_ts
            )
        return _Plan(
            batch,
            journal.ROW_KIND_DATA,
            fetched.error_class,
            fetched.fetch_ts,
            fetched.fetch_end_ts,
        )

    def _plan_quotes(self) -> list[tuple[str, _Plan]]:
        """Fetch the one batched quote request and plan a segment per roster ticker.

        The sampler is one shared failure unit. A failed batch plans a gap for every
        ticker. A success is split per ticker, each ticker planned on its own.

        An empty roster skips the request outright, so no cycle wastes a batched call on
        zero symbols. The roster here is the one the spans already clamped, so it is empty
        when every ticker retired and also when the spans left out every enabled ticker.
        Neither has a symbol to ask for. The second still owes its minutes, and the result's
        ``out_of_span`` is what says so.
        """
        symbols = self.roster.symbols
        if not symbols:
            return []
        # The request goes through the same check before the call as the pool's does. When
        # the chains ran the cycle to its bound it is never sent, and every quoted ticker
        # gets a gap row under the abandon class (marketlake #597). The same check decides
        # whether a transient failure is sent again (marketlake #558).
        fetch_ts = self.clock.now()
        sent = _send_quotes(self.vendor, symbols, _Deadline(self.clock, self.deadline))
        return self._plan_quote_fetch(
            _QuoteFetch(
                sent.response, sent.error, fetch_ts, self.clock.now(), sent.start, sent.earlier
            )
        )

    def _plan_quote_fetch(self, fetched: _QuoteFetch) -> list[tuple[str, _Plan]]:
        """Plan a segment per roster ticker from the batched quote request's result.

        A request that raised, or one that answered with a non-2xx status, gaps every
        ticker under the same class. The round-trip stamps are the batch's own, since one
        request served every ticker. A request the bound cut before it was sent writes the
        gap rows and no timing line, because no request went out.
        """
        symbols = self.roster.symbols
        fetch_ts, fetch_end_ts = fetched.fetch_ts, fetched.fetch_end_ts
        start = fetched.request_start if fetched.request_start is not None else fetch_ts
        # A first attempt that failed transiently and was sent again has its own line, ahead
        # of the last attempt's.
        self.requests.extend(fetched.earlier)
        if fetched.error is not None:
            error_class = _error_class(fetched.error)
            if not (isinstance(fetched.error, RequestAbandoned) and not fetched.error.sent):
                self._note_quotes(symbols, start, fetch_end_ts, None, error_class)
            return [
                (sym, self._gap_plan(QUOTES, sym, error_class, fetch_ts, fetch_end_ts))
                for sym in symbols
            ]
        response = fetched.response
        if not _ok(response.status):
            error_class = f"http_{response.status}"
            self._note_quotes(symbols, start, fetch_end_ts, response, error_class)
            return [
                (sym, self._gap_plan(QUOTES, sym, error_class, fetch_ts, fetch_end_ts))
                for sym in symbols
            ]
        self._note_quotes(symbols, start, fetch_end_ts, response, None)
        return [
            (sym, self._plan_one_quote(response.body, sym, fetch_ts, fetch_end_ts))
            for sym in symbols
        ]

    def _note_quotes(
        self,
        symbols: Sequence[str],
        start: datetime,
        end: datetime,
        response: VendorResponse | None,
        error_class: str | None,
    ) -> None:
        """Record the batched quote request's last attempt. Its stamps are the batch's own.

        An earlier attempt that failed transiently arrives with its own record in
        ``_QuoteFetch.earlier`` and is written beside this one.
        """
        self.requests.append(
            request_record(
                QUOTES,
                ticker=None,
                symbols=symbols,
                start=start,
                end=end,
                response=response,
                error_class=error_class,
            )
        )

    def _plan_one_quote(
        self,
        body: Mapping[str, object],
        ticker: str,
        fetch_ts: datetime,
        fetch_end_ts: datetime,
    ) -> _Plan:
        """Split one ticker out of a batched quote body and plan its segment.

        The batched response maps each ticker to an envelope. The row builder projects the
        envelope's blocks into typed columns. A ticker missing from a 200 batch, or one
        with no quote block, is its own gap. The round-trip stamps are the shared batch's,
        since one request served every ticker.
        """
        try:
            if _quote_envelope(body, ticker) is None:
                return self._gap_plan(QUOTES, ticker, "quote_absent", fetch_ts, fetch_end_ts)
            batch = _build_snapshot_batch(
                QUOTES,
                ticker,
                body,
                snap_ts=self.snap_ts,
                fetch_ts=fetch_ts,
                fetch_end_ts=fetch_end_ts,
                close_tag=self.close_tag,
                session_phase=self.session_phase,
            )
            return _Plan(batch, journal.ROW_KIND_DATA, None, fetch_ts, fetch_end_ts)
        except Exception as exc:
            return self._gap_plan(QUOTES, ticker, _error_class(exc), fetch_ts, fetch_end_ts)

    # -- writing: the durable half -------------------------------------------

    def _write(self, surface: str, ticker: str, plan: _Plan) -> tuple[SegmentOutcome, str | None]:
        """Write one planned batch to a fresh segment, make it durable, and hash it.

        The writer creates the segment exclusively, appends the one batch, and closes it
        with the end-of-stream marker. Every write is a full flush, so a returned outcome
        means the segment is on disk.

        The segment is hashed right after it closes, before the cycle waits for the
        lake-root lock, and the digest is returned beside the outcome for its manifest
        entry. So the entry records the bytes as they closed. A change to the file while the
        cycle waited shows at compaction as damage, where a hash taken under the lock would
        have recorded the changed bytes as the segment (marketlake #573). When the hash
        raises an ``Exception``, the digest returned is ``None`` and
        ``manifest.append_entries`` hashes the file under the lock, as every cycle did
        before. Letting the raise out would report a durable segment as a ``SegmentError``
        and leave it with no manifest entry.

        The drift scan runs first, and it cannot cost the segment. Both halves of that are
        deliberate.

        It runs before the writer opens because a raise after the write would sit between a
        durable segment and its manifest entry, and the caller records that as a write
        failure and skips the entry, which leaves a segment on disk nothing points at.

        It is guarded because the segment is a minute and the scan is a page's input. A
        minute cannot be bought back and a page can be sent again, so a scan that raised
        costs the finding rather than the capture. The failure is not silent: it reaches
        the daemon's log the restart script already sends the operator to, and the segment
        lands with no column named, which reads as the ordinary cycle it otherwise is.

        The data-row count is an alarm's input in the same way, so it runs beside the scan
        on the same terms. ``_count_data_rows`` says what a count that raised falls back to.
        """
        try:
            routed = journal.routed_columns(surface, plan.batch)
        except Exception as exc:  # noqa: BLE001 - a diagnostic must never cost a minute
            # The lambda takes the exception as a default, never from a local, because a
            # local holds it in this frame and its traceback holds the frame, a cycle that
            # keeps the batch alive until the collector runs. The same holds below.
            _say_built(
                lambda error=exc: (
                    f"capture: schema-drift scan failed on {surface} {ticker}: "
                    f"{type(error).__name__}: {error}"
                )
            )
            routed = ()
        data_rows = _count_data_rows(surface, ticker, plan.batch)
        writer = journal.SegmentWriter.open(
            self.lake_root, surface, ticker, self.day, self.start_ts, self.pid
        )
        with writer:
            writer.write_cycle(plan.batch)
        try:
            sha256: str | None = sha256_file(writer.path)
        except Exception as exc:  # noqa: BLE001 - the segment is durable, so it must land
            _say_built(
                lambda error=exc: (
                    f"capture: hash at close failed on {surface} {ticker}, "
                    f"hashing under the lock instead: {type(error).__name__}: {error}"
                )
            )
            sha256 = None
        partition = writer.path.relative_to(self.lake_root).as_posix()
        outcome = SegmentOutcome(
            surface=surface,
            ticker=ticker,
            path=writer.path,
            partition=partition,
            row_kind=plan.row_kind,
            rows=plan.batch.num_rows,
            error_class=plan.error_class,
            fetched_at=plan.fetch_ts.isoformat() if plan.fetch_ts is not None else None,
            data_rows=data_rows,
            routed_columns=routed,
        )
        return outcome, sha256

    def _mark_failed_write(self, failure: _FailedWrite) -> None:
        """Write one gap row at a failed segment's own path, then log the failure. Never raises.

        A minute that was fetched and refused by the disk would otherwise leave no row, no
        manifest entry and no line anywhere (marketlake #769). The row goes through the
        writer directly, the way startup gap marking and the close guard write theirs,
        rather than back through ``_write``, which would rerun the drift scan, the count and
        the hash for an outcome nothing reads. It gets no manifest entry, like their rows,
        and compaction reads segments the manifest does not name.

        The exclusive create decides whether the row can land. The path is free when the
        writer removed a file that held nothing durable. It is taken when the batch was
        durable and only its end-of-stream marker failed, when the file could not be
        removed, or by another writer's file, and in each of those the create refuses, so
        the row never sits beside a second one.

        A data batch's row carries ``SEGMENT_WRITE_FAILED``. A batch that was already a gap
        row is written again with its own class, because the fetch failed first and that
        class says what lost the minute. Either way the row carries the plan's fetch stamps
        and the cycle's close tag.

        Everything here is caught, because a raise out of ``run`` ends the daemon. The line
        prints after the attempt, so it can say whether the row landed.
        """
        refused: Exception | None = None
        try:
            if failure.row_kind == journal.ROW_KIND_GAP:
                batch = failure.gap_batch
            else:
                batch = self._gap_plan(
                    failure.surface,
                    failure.ticker,
                    SEGMENT_WRITE_FAILED,
                    failure.fetch_ts,
                    failure.fetch_end_ts,
                ).batch
            with journal.SegmentWriter.open(
                self.lake_root, failure.surface, failure.ticker, self.day, self.start_ts, self.pid
            ) as writer:
                writer.write_cycle(batch)
        except Exception as exc:  # noqa: BLE001 - a raise out of run ends the daemon
            refused = _without_tracebacks(exc)
        _say_built(lambda: self._failed_write_line(failure, refused))

    def _failed_write_line(self, failure: _FailedWrite, refused: Exception | None) -> str:
        """The daemon's log line for one failed segment write.

        ``segment write failed`` is a fixed phrase, so the runbook can find the line in the
        log. The errno's name, such as ``ENOSPC``, is there when the failure carried one. An
        exception whose message raises prints as its class name, so the line always prints.
        """
        error = failure.error
        code = getattr(error, "errno", None)
        name = errno.errorcode.get(code) if isinstance(code, int) else None
        cause = f" ({name})" if name is not None else ""
        if refused is None:
            outcome = "the gap row landed"
        else:
            outcome = f"the gap row did not land: {_one_line_or_class(refused)}"
        return (
            f"capture: {self.snap_ts.isoformat()}: segment write failed: "
            f"{failure.surface} {failure.ticker}{cause}: {_one_line_or_class(error)}; {outcome}"
        )

    # -- the cycle -----------------------------------------------------------

    def run(self) -> CycleResult:
        # Chains: one per options ticker, each planned on its own for skip-not-block.
        # Quotes: one shared batched request, then a segment per roster ticker. How they
        # are fetched follows the concurrency cap (marketlake #532). At a cap of 1 the
        # chains are fetched one at a time in roster order and the quotes after them,
        # exactly the cycle that ran before #532, and every segment is written once all
        # of them are planned. Above it every request goes through one bounded pool at
        # once, and each unit, a chain or the quote batch, is planned and written as soon
        # as its own requests are done (marketlake #563), so the slowest chain holds back
        # nothing but itself. ``_fetch_concurrently`` carries the rules. Either way only
        # this thread plans and writes.
        #
        # Every written segment is durable before the manifest is touched. A write failure
        # after planning is recorded and the cycle keeps going, never crashing. Each landed
        # segment is filed under its place in plan order, chains in roster order and then
        # quotes, so the manifest, the result, and the timing file keep that order whatever
        # order the units finished in. A diagnostic line printed while a unit lands, the
        # prior-batch fallback or a failed drift scan, prints in landing order and names
        # its own ticker. A failed write's line prints after the landing loop, beside its
        # gap row, so those lines print in plan order (marketlake #769).
        option_tickers = [entry.ticker for entry in self.roster if entry.options]
        # Each landed unit, with the hash its segment got at close. The hash is ``None``
        # beside a write failure and beside a hash that failed.
        landed: list[tuple[int, SegmentOutcome | SegmentError, str | None]] = []
        # Each write failure, kept for its gap row and its log line after the loop.
        failed: list[_FailedWrite] = []

        def land(rank: int, surface: str, ticker: str, plan: _Plan) -> None:
            # The cycle line's ``fetch_end_ts`` is the latest unit's, written or not.
            if self.fetch_end is None or plan.fetch_end_ts > self.fetch_end:
                self.fetch_end = plan.fetch_end_ts
            try:
                outcome, sha256 = self._write(surface, ticker, plan)
                landed.append((rank, outcome, sha256))
            except Exception as exc:
                landed.append((rank, SegmentError(surface, ticker, _error_class(exc)), None))
                failed.append(
                    _FailedWrite(
                        rank=rank,
                        surface=surface,
                        ticker=ticker,
                        row_kind=plan.row_kind,
                        fetch_ts=plan.fetch_ts,
                        fetch_end_ts=plan.fetch_end_ts,
                        gap_batch=plan.batch if plan.row_kind == journal.ROW_KIND_GAP else None,
                        error=_without_tracebacks(exc),
                    )
                )

        if self.guards.capture_max_concurrency == 1:
            plans = [(CHAINS, ticker, self._plan_chain(ticker)) for ticker in option_tickers]
            plans.extend((QUOTES, ticker, plan) for ticker, plan in self._plan_quotes())
            for rank, (surface, ticker, plan) in enumerate(plans):
                land(rank, surface, ticker, plan)
        else:
            windows = tuple(self.plan.windows_for(self.day))
            rank_of = {ticker: rank for rank, ticker in enumerate(option_tickers)}

            def land_chain(
                ticker: str,
                outcomes: list[_WindowOutcome],
                fetch_ts: datetime,
                fetch_end_ts: datetime,
            ) -> None:
                chain = _assemble_chain(
                    ticker, windows, outcomes, fetch_ts, fetch_end_ts, self.lake_root
                )
                land(rank_of[ticker], CHAINS, ticker, self._plan_fetched_chain(ticker, chain))

            def land_quotes(fetched: _QuoteFetch) -> None:
                for offset, (ticker, plan) in enumerate(self._plan_quote_fetch(fetched)):
                    land(len(option_tickers) + offset, QUOTES, ticker, plan)

            _fetch_concurrently(
                self.clock,
                self.vendor,
                self.guards,
                option_tickers,
                windows,
                self.roster.symbols,
                deadline=self.deadline,
                on_chain=land_chain,
                on_quotes=land_quotes,
                on_abandoned=self.on_abandoned,
            )
            # The request records were collected as each unit was planned. A stable sort
            # puts them back in plan order and keeps each unit's own calls in call order.
            self.requests.sort(
                key=lambda record: (record.surface != CHAINS, rank_of.get(record.ticker, 0))
            )
        landed.sort(key=lambda item: item[0])
        # A gap row for each failed write, in plan order, before ``segments_durable`` is
        # read so their flushes do not show in the cycle line as the wait for the lock.
        # They come after the loop so every data segment takes the last free blocks first.
        for failure in sorted(failed, key=lambda item: item.rank):
            self._mark_failed_write(failure)
        segments_durable = self.clock.now()
        outcomes = [item for _, item, _ in landed if isinstance(item, SegmentOutcome)]
        errors = [item for _, item, _ in landed if isinstance(item, SegmentError)]
        entries = [
            {
                "partition": item.partition,
                "source": CAPTURE_SOURCE,
                "sha256": sha256,
                "rows": item.rows,
                "fetched_at": item.fetched_at,
            }
            for _, item, sha256 in landed
            if isinstance(item, SegmentOutcome)
        ]

        # Now the segments are durable, append one manifest entry per segment the plan
        # wrote, keyed by the segment path, under the lake-root lock. A failed write's gap
        # row gets none. One call reads the manifest once and writes every line in one
        # write (marketlake #573). The lock serializes lake-mutating jobs, so the manifest
        # append never races a daily job. Capture stayed outside the lock for the
        # perishable part, and each segment was hashed as it closed. The cycle line
        # brackets the append, so a reader can tell the wait for the lock from the time
        # spent holding it.
        with lake_lock(self.lake_root):
            lock_acquired = self.clock.now()
            append_entries(self.lake_root, entries)
        lock_released = self.clock.now()

        # Last, stamp what the rows cannot carry: the token's mint time and the roster.
        self._stamp()
        # Then the timing file, after everything the minute depends on is durable, so a
        # write that is slow or fails can never sit in front of a captured segment.
        record_requests(
            self.lake_root,
            snap_ts=self.snap_ts,
            day=self.day,
            records=self.requests,
            where=f"the {self.snap_ts.isoformat()} cycle",
        )
        # And last of all the cycle's own line, which says where the time after the fetch
        # went (marketlake #537). The loop's hooks run later on the loop thread, not here.
        self._record_cycle(segments_durable, lock_acquired, lock_released)
        return CycleResult(
            snap_ts=self.snap_ts,
            segments=tuple(outcomes),
            errors=tuple(errors),
            nothing_to_capture=not self.roster and not self.out_of_span,
            out_of_span=self.out_of_span,
        )

    def _record_cycle(
        self, segments_durable: datetime, lock_acquired: datetime, lock_released: datetime
    ) -> None:
        """Append the cycle line, reading its closing load and then its end here.

        The load read and the append each cost only themselves when they fail, and
        neither raises. The clock is read unguarded, as everywhere else in the cycle.
        """
        load_end, failure = read_load()
        failures_seen = [*self.timing_failures, *([failure] if failure is not None else [])]
        record_cycle(
            self.lake_root,
            day=self.day,
            record=CycleRecord(
                snap_ts=self.snap_ts,
                cycle_start=self.started_at,
                fetch_end=self.fetch_end,
                segments_durable=segments_durable,
                lock_acquired=lock_acquired,
                lock_released=lock_released,
                cycle_end=self.clock.now(),
                load_start=self.load_start,
                load_end=load_end,
                failures=tuple(failures_seen),
            ),
            where=f"the {self.snap_ts.isoformat()} cycle",
        )

    def _stamp(self) -> None:
        """Stamp the cycle's token mint time and roster into the journal metadata.

        The mint time comes off the vendor this cycle actually fetched with, never from
        a separate read of the token file. So the panel shows the token capture actually
        runs on. The stamp is a timestamp. No token material reaches the lake.

        A stamp is a report about the cycle, not part of it. So a vendor that cannot say
        when its token was minted, and a write that fails, each cost the stamp and never
        the captured rows. The next cycle stamps again a minute later.
        """
        try:
            minted = self.vendor.token_mint_time()
        except Exception:  # noqa: BLE001 - any vendor failure here costs a stamp, not a cycle
            return
        try:
            stamp_cycle(self.lake_root, at=self.snap_ts, token_minted_at=minted, roster=self.roster)
        except OSError:
            return


def run_cycle(
    clock: Clock,
    vendor: Vendor,
    roster: Roster,
    lake_root: Path | str,
    *,
    pid: int | None = None,
    guards: GuardConstants | None = None,
    plan: ChainPlan | None = None,
    close_tag: str | None = None,
    session_phase: str | None = None,
    out_of_span: tuple[str, ...] = (),
    slot: datetime | None = None,
    on_abandoned: Callable[[tuple[Future, ...]], None] | None = None,
) -> CycleResult:
    """Run one capture cycle. The primitive the daemon calls once a minute.

    It performs one cycle over the injected clock, vendor, and roster, writing into
    ``lake_root``. It reads no wall clock and names no session time. ``pid`` defaults to
    this process, and a test fixes it so segment names are deterministic. ``guards`` carries
    the tunable thresholds the cycle reads, chiefly the chunker's date-based split-depth
    bound. It defaults to the design's pinned values. ``plan`` is the chain chunk plan, the
    set of date windows the chain is fetched by. It defaults to ``load_chain_plan()``,
    which reads the machine-owned plan file and falls back to the built-in default. A test
    injects a small plan to drive the windows exactly.

    ``close_tag`` and ``session_phase`` are the loop's two provenance tags. The loop decides
    them per minute from the session clock and its close-tag hook. The cycle stamps both on
    every row it writes, on both surfaces, gap rows and absence markers included, so a
    tagged cycle tags consistently. A caller outside the loop leaves both null.

    ``out_of_span`` is the enabled tickers the caller dropped from ``roster`` because no
    capture span covers them. The cycle fetches nothing for them. It carries them onto the
    result, and while any are named the result does not report ``nothing_to_capture``,
    because those tickers still owe their minutes (marketlake #554). A caller whose roster
    is already exactly what it owes, as every test's is, leaves it empty.

    ``slot`` is the minute the loop decided, and every row files under it, converted to
    UTC. The loop passes it so the rows and the tags name one minute (marketlake #572). A
    caller outside the loop leaves it unset and gets the cycle's start floored instead.

    A slot also bounds the cycle (marketlake #597). A request not done by
    ``cycle_deadline`` is abandoned under ``request_abandoned``, and the cycle lands what
    it has and returns rather than waiting on it. A caller outside the loop is not bounded.
    ``on_abandoned`` is handed the requests still running when the fetch ended, whether the
    bound cut it or a raise left it early, so the caller can release what they use once
    they finish. ``run_cycle_from_config`` uses it to close the vendor then rather than at
    the bound.

    The steps, in order:

    1. Assign ``snap_ts``: the loop's slot in UTC, or the clock floored to the minute.
    2. Fetch every options ticker's chain by its date-window plan, and the batched quotes
       for every roster ticker. Above a ``guards.capture_max_concurrency`` of 1 these
       requests run concurrently through one bounded pool, marketlake #532. At a cap of 1
       they run one at a time, chains in roster order and then the quotes. Either way no
       request is sent past the cycle's bound, and above a cap of 1 none is waited on
       past it.
    3. Write a chains segment per options ticker and a quotes segment per roster ticker. A
       chain where every window failed writes a chains gap row. A window that fails past
       every split becomes an absence marker inside the snapshot. One ticker's failure
       never blocks another. A failed batch gaps every ticker's quotes. At a cap of 1 the
       segments are written once every fetch is done. Above it each chain, and the quote
       batch, is written as soon as its own requests are done, marketlake #563, so step 2
       and this step overlap and the quotes usually land first.
    4. For each segment whose write failed, in plan order, try to write one gap row at
       that segment's own path and print one line to the daemon's log, marketlake #769. The
       result reports the failure as a ``SegmentError``, and the gap row is in neither the
       result nor the manifest.
    5. Append one manifest entry per segment written in step 3, keyed by the segment path,
       under the lake-root lock.
    6. Stamp the token's mint time and the roster into the journal metadata, so the
       dashboard reads both from the lake rather than from ``~/.config``.
    7. Append one timing line per request the cycle made, marketlake #531, and then one
       line for the cycle itself, marketlake #537. Neither can raise.
    """
    cycle = _CaptureCycle(
        clock=clock,
        vendor=vendor,
        roster=roster,
        lake_root=Path(lake_root),
        pid=os.getpid() if pid is None else pid,
        guards=guards if guards is not None else GuardConstants(),
        plan=plan if plan is not None else load_chain_plan(),
        close_tag=close_tag,
        session_phase=session_phase,
        out_of_span=out_of_span,
        slot=slot,
        on_abandoned=on_abandoned,
    )
    return cycle.run()


class TokenFileUnreadable(Exception):
    """The token file could not be built into a client, so this cycle fetched nothing.

    It subclasses ``Exception`` directly, so ``is_transient_failure`` never matches it and
    no window or quote batch is sent again. Its message names the build's exception class
    and nothing else, because the class is what decides the repair.
    """


# The gap class every surface records on a cycle whose token file could not be read. It is
# ``_error_class`` of the exception above, spelled once so the watchdog maps the same string.
TOKEN_FILE_UNREADABLE = _snake_case(TokenFileUnreadable.__name__)


class _UnreadableTokenVendor:
    """The vendor a cycle runs on when the token file could not be built into one.

    Every ``Vendor`` method is defined and raises ``TokenFileUnreadable``, so every
    surface writes a gap row carrying ``token_file_unreadable``, as any raised fetch does.
    The cycle then neither lands data nor reports ``nothing_to_capture``, so the capture
    dead-man goes unfed and pages as it would for a dead token. ``_stamp`` already swallows
    a raising ``token_mint_time``, so the cycle skips its metadata stamp.

    Each method is written out rather than answered by ``__getattr__``. ``_close_vendor``
    reads ``close`` with ``getattr`` in the cycle's ``finally``, and an attribute lookup
    that raised there would bring the crash back from the ``finally``. ``close`` is
    defined too, and does nothing, since there is no client to close.
    """

    def __init__(self, build_error: str) -> None:
        self._build_error = build_error

    def _refused(self) -> TokenFileUnreadable:
        return TokenFileUnreadable(f"token file not read: {self._build_error}")

    def get_chain(
        self,
        symbol: str,
        *,
        from_date: date | None = None,
        to_date: date | None = None,
        strike_count: int | None = None,
    ) -> VendorResponse:
        raise self._refused()

    def get_quotes(self, symbols: Sequence[str]) -> VendorResponse:
        raise self._refused()

    def get_minute_bars(
        self,
        symbol: str,
        *,
        start: datetime,
        end: datetime,
        extended_hours: bool | None = None,
        previous_close: bool | None = None,
    ) -> VendorResponse:
        raise self._refused()

    def get_daily_bars(
        self,
        symbol: str,
        *,
        start: datetime,
        end: datetime,
        extended_hours: bool | None = None,
        previous_close: bool | None = None,
    ) -> VendorResponse:
        raise self._refused()

    def token_mint_time(self) -> datetime:
        raise self._refused()

    def close(self) -> None:
        """Nothing to close: no client was built."""


def _token_file_unreadable(exc: BaseException) -> _UnreadableTokenVendor:
    """The stand-in vendor for a failed build, after one line naming the build's class.

    The gap class alone cannot tell a missing file from one owned by root, which a pull
    run as root leaves, or from a corrupt one, and each needs a different repair. So the
    daemon's log gets the class, and only the class, the way the Sunday canary prints its
    own failure. A message could carry the token's path or a fragment of its contents.
    The price is up to one line a minute while it lasts.
    """
    build_error = type(exc).__name__
    _say_built(
        lambda: (
            f"capture: the token file could not be read ({build_error}), so this cycle "
            f"gaps every surface as {TOKEN_FILE_UNREADABLE}"
        )
    )
    return _UnreadableTokenVendor(build_error)


def _names_token_file(exc: OSError, token_path: str | Path) -> bool:
    """Whether ``exc`` was raised reading the token file itself.

    ``SchwabVendor.from_token`` reads the file at ``Path(token_path)``, and an ``OSError``
    from that read names it in ``filename``. Any other file the build opens, such as the CA
    bundle httpx loads, names that file instead, or none at all.
    """
    filename = exc.filename
    if not isinstance(filename, str | bytes | os.PathLike):
        return False
    return Path(os.fsdecode(filename)) == Path(token_path)


def run_cycle_from_config(
    *,
    clock: Clock | None = None,
    config_path: str | Path | None = None,
    tickers_path: str | Path | None = None,
    token_path: str | Path | None = None,
    pid: int | None = None,
    close_tag: str | None = None,
    session_phase: str | None = None,
    slot: datetime | None = None,
) -> CycleResult:
    """Run one cycle wired from the real config, roster, and Schwab-backed vendor.

    This is the thin production entry the slice-1 runner (D8) and the daemon loop (D9)
    call. It loads the machine-local config and the portable roster, builds the
    authenticated vendor from the token file, and runs the same core cycle. Every call
    reloads all four inputs: the config, the roster, the token, and the chain plan. That is
    the per-cycle re-read the design wants, so a nightly plan rewrite takes effect the next
    minute. One thing does outlive a call: a refreshed token whose write to ``token.json``
    failed, as on a full disk, which ``lake.schwab`` keeps for the process and uses while it
    is newer than the file (marketlake #860). The file is still read every call, and a
    re-auth's later mint time wins over the held token. A re-auth is picked up the next
    cycle on the host whose file the re-auth rewrote. A host that receives the token through the
    token parameter picks it up the cycle after its next pull writes the file.
    The ``schwab-py`` client is built only here, lazily inside ``SchwabVendor.from_token``,
    so importing this module and running the offline suite need neither the library nor a
    real token. A test drives ``run_cycle`` directly with fakes instead. ``close_tag``,
    ``session_phase`` and ``slot`` pass straight through to ``run_cycle``. The daemon's
    runner always passes ``slot``. The slice-1 runner passes none and gets the floor.

    This is the one place that holds both the enabled roster and the live one, so it is
    where the enabled tickers the spans left out are named. They ride to the result as
    ``out_of_span``, and that is what stops a roster the spans emptied from reading as one
    whose every ticker retired (marketlake #554).

    The vendor is closed once the cycle's last request is done, not when the cycle returns
    (marketlake #597). The cycle returns at its bound with abandoned requests still running,
    and one of them may be refreshing the token, since the refresh runs inside a request.
    Closing the client under it discards the response, which for a refresh is the new token.
    marketlake #633 measured that a refresh leaves the refresh token unchanged, so today
    that costs one more refresh. If Schwab ever rotated the refresh token on each refresh,
    the file would keep one Schwab has superseded, since a discarded response never reaches
    the token writer and so is neither written nor held. Closing sooner would stop
    nothing sooner either: a probe with httpx 0.28.1 closed a client one second into a
    request, and the request still ran to its 30s read timeout. So the close waits, and an
    abandoned request's sockets close at most that long after the bound.

    A token file the build cannot use costs the minute and never the daemon (marketlake
    #702). A missing file raises ``FileNotFoundError``, one the account cannot read
    ``PermissionError``, and one that is not ``schwab-py``'s token ``ValueError``,
    ``KeyError`` or ``TypeError``. Raised here, any of them ended the daemon's loop, and the
    service manager restarted it into the same raise every capture minute. So the cycle
    runs against ``_UnreadableTokenVendor`` instead, and every surface gaps as
    ``token_file_unreadable``. The watchdog folds that into "Capture down: token dead".
    Under ``token_store: store`` or an unknown value, the daemon pulls the token parameter
    on it. Only the build is caught, and an ``OSError`` only when it names the token file,
    since the build reads other files too, such as the CA bundle httpx loads. Any other
    ``OSError``, and a raise from the config, the roster or the cycle itself, still ends
    the call as before.
    """
    config = load_config(config_path)
    roster = load_tickers(tickers_path)
    resolved_clock = clock if clock is not None else SystemClock()
    live_roster = _live_roster(roster, config.lake_root, resolved_clock.now())
    live = set(live_roster.symbols)
    out_of_span = tuple(entry.ticker for entry in roster.enabled if entry.ticker not in live)
    resolved_token = token_path if token_path is not None else default_token_path()
    api_key = config.schwab_api_key.reveal()
    app_secret = config.schwab_app_secret.reveal()
    vendor: Vendor
    try:
        vendor = SchwabVendor.from_token(
            resolved_token, api_key=api_key, app_secret=app_secret, clock=resolved_clock
        )
    except OSError as exc:
        # Only the token file's own read. httpx loads its CA bundle while the client is
        # built, so a missing ``SSL_CERT_FILE`` raises ``FileNotFoundError`` here too, and
        # a pull cannot repair that. It ends the call as it did before marketlake #702.
        if not _names_token_file(exc, resolved_token):
            raise
        vendor = _token_file_unreadable(exc)
    except (ValueError, KeyError, TypeError) as exc:
        vendor = _token_file_unreadable(exc)
    abandoned: list[Future] = []
    try:
        return run_cycle(
            resolved_clock,
            vendor,
            live_roster,
            config.lake_root,
            pid=pid,
            guards=config.guards,
            plan=load_chain_plan(),
            close_tag=close_tag,
            session_phase=session_phase,
            out_of_span=out_of_span,
            slot=slot,
            on_abandoned=abandoned.extend,
        )
    finally:
        _close_vendor_when_done(vendor, abandoned)


def _close_vendor_when_done(vendor: object, futures: Sequence[Future]) -> None:
    """Close the vendor now, or once the last of ``futures`` finishes if any is still running.

    The close runs from a done-callback, on the thread that finished the last task, or on
    the thread that cancelled it. A future already done runs its callback at once.
    """
    if not futures:
        _close_vendor(vendor)
        return
    lock = threading.Lock()
    left = [len(futures)]

    def finished(_future: Future) -> None:
        with lock:
            left[0] -= 1
            last = left[0] == 0
        if last:
            _close_vendor(vendor)

    for future in futures:
        future.add_done_callback(finished)


def _close_vendor(vendor: object) -> None:
    """Close a vendor built for one call, where the vendor has a ``close``.

    ``SchwabVendor.close`` frees the client's connections and never raises. A vendor a test
    swapped in through ``SchwabVendor.from_token`` may have no ``close`` at all, since the
    ``Vendor`` seam does not ask for one.
    """
    close = getattr(vendor, "close", None)
    if close is not None:
        close()


def _live_roster(roster: Roster, lake_root: Path | str, now: datetime) -> Roster:
    """The entries this cycle actually captures: enabled, and inside an open span.

    Retiring closes a ticker's capture span before it turns off the roster entry, so a
    crash between the two writes leaves a stale enabled entry with a closed span. Filtering
    on the span too, not only on ``enabled``, means that stale entry is never captured, so
    no row is ever recorded outside a span. The caller names every entry this drops as
    ``out_of_span`` on the cycle's result, because the same state is left by an onboard that
    stopped after writing its roster entry, and that one owes every minute (marketlake #554).

    A missing master or spans file widens rather than narrows: every enabled entry is
    captured, the same as before capture spans existed. A missing reference file must
    never stop capture, the same rule every reader of these two files on the capture path
    follows. A ticker the master cannot resolve is kept for the same reason: losing the
    clamp only ever widens what gets captured.

    Absent and unreadable widen alike, and only the absent one is quiet. A reference file
    that is there and cannot be read prints one line through ``reference_read``, stamped
    with ``now``, when it first fails and when it next reads (marketlake #536). This runs
    every cycle, so a line per call would be about 400 a session for one standing denial.

    ``lake.roster.check_lake`` is the deliberate exception to the missing-file rule. It
    runs when a roster is applied, outside the capture loop, and refuses a missing file
    unless the host's role is exactly shadow. docs/design.md gives the reason under "The
    roster is config as code" in its Deployment section.
    """
    enabled = roster.enabled
    master = read_or_none(
        master_path(lake_root),
        SecurityMaster.read,
        (OSError, SecurityMasterError, ValueError),
        now=lambda: now,
    )
    if master is None:
        return Roster(enabled)
    spans = read_or_none(
        spans_path(lake_root),
        CaptureSpans.read,
        (OSError, CaptureSpansError, ValueError),
        now=lambda: now,
    )
    if spans is None:
        return Roster(enabled)
    on = now.astimezone(MARKET_TZ).date()
    kept = []
    for entry in enabled:
        try:
            instrument_id = master.resolve(entry.ticker, on, id_type=ID_TYPE_TICKER)
            in_scope = instrument_id is None or spans.in_scope(instrument_id, now)
        except Exception:  # noqa: BLE001 - a per-ticker scope check must never crash a cycle
            # Deliberately broad. The read refuses a pinned column at the wrong type
            # (marketlake #551), but it checks types and not values, and every pinned
            # field is nullable. So a master or a spans file that loaded can still carry
            # a null that raises from a comparison inside resolution or the span check,
            # not from the read that opened the file. This is the live capture path, so
            # the price of missing an
            # unenumerated error here is a crashed cycle, worse than the dashboard's
            # unclamped panel. Widen instead: keep the ticker, the same answer a
            # missing master or spans file already gives.
            kept.append(entry)
            continue
        if in_scope:
            kept.append(entry)
    return Roster(tuple(kept))


def journal_snapshot(
    lake_root: Path | str,
    surface: str,
    ticker: str,
    *,
    body: Mapping[str, object],
    cycle_start: datetime,
    fetch_ts: datetime,
    fetch_end_ts: datetime,
    pid: int | None = None,
    source: str = CAPTURE_SOURCE,
    slot: datetime | None = None,
    close_tag: str | None = None,
    session_phase: str | None = None,
    windows: Sequence[tuple[date | str, date | str | None]] = (),
    absent_markers: Sequence[journal.AbsentMarker] = (),
) -> SegmentOutcome:
    """Journal one already-fetched response as a single durable capture cycle.

    This is the durable half of the capture primitive, factored so a caller that already
    holds a response can land it exactly the way the loop lands a cycle. Onboarding uses
    it to journal its first snapshot rather than discard a perishable sample. It reuses
    the same primitives end to end, so the result is indistinguishable in shape from a
    segment ``run_cycle`` writes:

    1. Derive the coordinates from ``cycle_start``: ``snap_ts`` is that instant floored to
       the minute unless ``slot`` names it, ``day`` is that slot's Eastern date, and
       ``start_ts`` is the writer-session stamp. The date is Eastern because a caller here
       may run outside session hours, where a UTC instant's own date is already the next
       day's (marketlake #930). A cycle outside the loop still takes the UTC date, which
       agrees inside session hours, and marketlake #937 is the issue that aligns it. The caller
       stamps ``cycle_start``, ``fetch_ts``, and ``fetch_end_ts`` from the injected clock
       around its own fetch.
    2. Build the surface's data batch with the D4 journal row builders.
    3. Read the schema-drift signature off that batch with ``journal.routed_columns`` and
       put it on the returned outcome's ``routed_columns``. The cycle's own writer does
       the same thing on the same terms, before the write and guarded, and the comment at
       the call below says what each of those two buys here.
    4. Open a fresh ``SegmentWriter``, write the one cycle, and close it, which lays down
       the end-of-stream marker.
    5. Hash the segment as soon as it closes, then append one segment-keyed manifest
       entry carrying that hash under the lake-root lock, keyed by the segment path,
       ``source`` defaulting to ``capture``, and ``fetched_at`` the dispatch time, exactly
       as the loop records a segment. A hash that raises here reaches the caller before
       the lock is taken. Only the loop's own cycle falls back to hashing under the lock.

    Each call is its own writer session. A re-run stamps a different ``start_ts`` and
    ``pid``, so the segment name differs and the ``O_CREAT | O_EXCL`` create never
    collides. Journaling another snapshot on a re-onboard is therefore fine: each is a
    real cycle taken at its own moment, never a discarded sample.

    ``windows`` and ``absent_markers`` are what a windowed chain fetch produces beside its
    body: the date ranges the rows were fetched by, and what a failed range should have
    carried. A caller holding a ``ChainFetch`` passes both, so the segment it lands is the
    same shape a loop cycle writes for the same fetch. Onboarding's chain branch holds one
    and passes both. A quotes caller leaves both empty, and a quotes row has no window
    columns to fill in any case, because those two belong to the chains surface alone.
    """
    lake_root = Path(lake_root)
    # The slot a row stands for is not always the minute it was fetched in. The close+5
    # fill observes the option close from several minutes after it, and the row must
    # carry the close, so the caller may name the slot outright.
    snap_ts = slot if slot is not None else cycle_start.replace(second=0, microsecond=0)
    day = snap_ts.astimezone(MARKET_TZ).date()
    start_ts = cycle_start.strftime(_SEGMENT_STAMP_FORMAT)
    writer_pid = os.getpid() if pid is None else pid

    batch = _build_snapshot_batch(
        surface,
        ticker,
        body,
        snap_ts=snap_ts,
        fetch_ts=fetch_ts,
        fetch_end_ts=fetch_end_ts,
        close_tag=close_tag,
        session_phase=session_phase,
        windows=windows,
        absent_markers=absent_markers,
    )
    # The drift scan, on the same terms the cycle's own writer states. It runs before the
    # writer opens, so a raise cannot sit between a durable segment and its manifest
    # entry, and it is guarded because a diagnostic must never cost a capture. The guard
    # buys more here than it does in the cycle: onboarding calls this last of all, after
    # the master, the spans and their manifest entries have committed, so an unguarded
    # raise would leave a registered capturing ticker with no sign-off report at all.
    try:
        routed = journal.routed_columns(surface, batch)
    except Exception as exc:  # noqa: BLE001 - a diagnostic must never cost a minute
        # A default rather than a local, for the reason ``_CaptureCycle._write`` gives.
        _say_built(
            lambda error=exc: (
                f"capture: schema-drift scan failed on {surface} {ticker}: "
                f"{type(error).__name__}: {error}"
            )
        )
        routed = ()
    data_rows = _count_data_rows(surface, ticker, batch)
    writer = journal.SegmentWriter.open(lake_root, surface, ticker, day, start_ts, writer_pid)
    with writer:
        writer.write_cycle(batch)
    sha256 = sha256_file(writer.path)
    partition = writer.path.relative_to(lake_root).as_posix()
    fetched_at = fetch_ts.isoformat()
    with lake_lock(lake_root):
        append_entries(
            lake_root,
            [
                {
                    "partition": partition,
                    "source": source,
                    "sha256": sha256,
                    "rows": batch.num_rows,
                    "fetched_at": fetched_at,
                }
            ],
        )
    return SegmentOutcome(
        surface=surface,
        ticker=ticker,
        path=writer.path,
        partition=partition,
        row_kind=journal.ROW_KIND_DATA,
        rows=batch.num_rows,
        # A partial snapshot journals as a data segment carrying absence markers inside
        # it. Its segment flag takes the first failed window's class, the representative
        # signal, which is what the loop's own partial snapshot reports. Reporting null
        # for a segment that does hold a failure would hide it from every caller.
        error_class=absent_markers[0].error_class if absent_markers else None,
        fetched_at=fetched_at,
        data_rows=data_rows,
        routed_columns=routed,
    )


def _count_data_rows(surface: str, ticker: str, batch: object) -> int | None:
    """How many of a built batch's rows are data rows, or ``None`` when counting raised.

    Both writers call this before the writer opens and on the drift scan's terms, for the
    scan's reasons. A raise after the write would sit between a durable segment and its
    manifest entry, and an unguarded raise before it would lose the minute, while the
    count is only an alarm's input.

    A count that raised returns ``None``, which ``SegmentOutcome.landed_data`` reads the
    way a segment was read before the count existed, so the failure never pages a minute
    that may have landed every contract. It prints one line to the daemon's log, as the
    scan does.
    """
    try:
        return journal.data_rows(batch)
    except Exception as exc:  # noqa: BLE001 - a diagnostic must never cost a minute
        # A default rather than a local, for the reason ``_CaptureCycle._write`` gives.
        _say_built(
            lambda error=exc: (
                f"capture: data-row count failed on {surface} {ticker}: "
                f"{type(error).__name__}: {error}"
            )
        )
        return None


def _landed_expirations(path: Path) -> list[str]:
    """The distinct expiration dates the data rows of one chains segment carry.

    Read back off the segment the fill just wrote, rather than counted off the body it
    sent, because this answer is compared against ``journal.latest_expirations``. That
    reader takes the ``expiration_date`` column of a durable batch, so taking the same
    column here means the two sides of the membership comparison are built the same way.
    An absence-marker gap row is excluded, so a series the fill failed to fetch is never
    counted as one it captured.
    """
    table = journal.read_segment(path)
    kinds = table.column("row_kind").to_pylist()
    expirations = table.column("expiration_date").to_pylist()
    return sorted(
        {
            str(exp).split("T")[0]
            for kind, exp in zip(kinds, expirations, strict=True)
            if kind == journal.ROW_KIND_DATA and exp
        }
    )


def fill_option_close(
    clock: Clock,
    vendor: Vendor,
    ticker: str,
    *,
    slot: datetime,
    lake_root: Path | str,
    guards: GuardConstants | None = None,
    plan: ChainPlan | None = None,
    pid: int | None = None,
    session_phase: str | None = None,
) -> FillResult:
    """Refetch one ticker's option close inside the close+5 window and journal it.

    This is the close+5 guard's fill. Option quotes freeze at the option close, so a fetch
    inside the five minutes after it still observes the closing marks. That is what makes
    the refetch legitimate, and it is the only refetch this lake sanctions.

    The fetch is the loop's own. It goes through ``fetch_chain``, so the chain is fetched
    by its date-window plan and reassembled exactly as a capture cycle fetches it. One
    unchunked request would fail on the biggest chains, which trip the gateway body limit,
    and those are the same chains most worth rescuing. The landing is the loop's own too,
    through ``journal_snapshot``, so the segment is the shape a cycle writes.

    ``slot`` is the option close, and it is the whole point of the two timestamps being
    separate. The rows carry the close in ``snap_ts``, so a reader asking for the option
    close gets the close, and the fetch minute in ``fetch_ts``, so the round trip stays
    measurable. ``close_tag`` is ``option_close`` on every row, so a second guard run
    counts the fill as the close already observed rather than fetching it again.

    Returns a ``FillResult``, never a bare list. The guard needs what the fill captured,
    what its failed windows gave up, and why, and only the first of those three fits in a
    list of expirations. A result whose ``expirations`` are empty is a fill that captured
    nothing, and it wrote no row. The day already carries the gap row from the cycle that
    triggered the fill, and a second row for that one minute would double-count it in
    every per-slot completeness read. The guard records the refusal in its own outcome
    instead, naming the error class this result carries.

    The snapshot's schema-drift signature rides the result too. The fill writes the last
    segment of the session, so a retype that begins inside the close+5 window would
    otherwise reach nobody until the next session's first cycle. That is about seventeen
    hours midweek and the whole weekend across a Friday close. Those are also the rows
    ``load_chain(snap=None)`` resolves to, since the fill tags every one of them
    ``option_close``. What this returns is the finding alone. It names one ticker, so what
    may be done with it is settled by the daemon, at ``daemon._close_fill``.

    ``guards`` and ``plan`` default the way ``run_cycle`` defaults them, so a caller with
    no config still fetches by the machine's own plan.
    """
    lake_root = Path(lake_root)
    cycle_start = clock.now()
    fetched = fetch_chain(
        clock,
        vendor,
        ticker,
        day=slot.date(),
        lake_root=lake_root,
        plan=plan if plan is not None else load_chain_plan(),
        guards=guards if guards is not None else GuardConstants(),
        # Not the option close's bound. The guard fills from the tick after close+5, past
        # that bound, so every window would be refused before it was sent (marketlake #597).
        deadline=None,
    )
    if fetched.body is None or not _has_contracts(fetched.body):
        # Nothing to land. ``body is None`` is every window having failed. An empty body
        # is the subtler case: a window that answers 200 with empty expiration maps is a
        # successful fetch that carries no contract, and Schwab serves exactly that shape
        # for a fault it reports in the body rather than the status. Writing either one
        # would leave a zero-row segment and a ``rows=0`` manifest entry standing for a
        # close nobody captured, and would report the close as filled. The check runs
        # before the write, so no segment is created to clean up. The class still rides
        # the result, so the guard can say which failure it was. The requests still reach
        # the timing file, because a fill that captured nothing is the one most worth
        # taking apart.
        _record_fill_requests(lake_root, slot, fetched, ticker)
        return FillResult(error_class=fetched.error_class)
    outcome = journal_snapshot(
        lake_root,
        CHAINS,
        ticker,
        body=fetched.body,
        cycle_start=cycle_start,
        fetch_ts=fetched.fetch_ts,
        fetch_end_ts=fetched.fetch_end_ts,
        pid=pid,
        slot=slot,
        close_tag=OPTION_CLOSE,
        session_phase=session_phase,
        windows=fetched.windows,
        absent_markers=fetched.absent_markers,
    )
    _record_fill_requests(lake_root, slot, fetched, ticker)
    return FillResult(
        tuple(_landed_expirations(outcome.path)),
        fetched.absent_markers,
        fetched.error_class,
        outcome.routed_columns,
    )


def _record_fill_requests(
    lake_root: Path, slot: datetime, fetched: ChainFetch, ticker: str
) -> None:
    """Append a close+5 fill's request lines under the slot the fill lands its rows at.

    The day is the one ``journal_snapshot`` files the fill's segment under, the slot's own
    date, so the lines and the segment agree on which day the close belongs to.
    """
    record_requests(
        lake_root,
        snap_ts=slot,
        day=slot.date(),
        records=fetched.requests,
        where=f"the close+5 fill of {ticker}",
    )


def fill_option_close_from_config(
    ticker: str,
    *,
    slot: datetime,
    clock: Clock | None = None,
    config_path: str | Path | None = None,
    token_path: str | Path | None = None,
    session_phase: str | None = None,
    pid: int | None = None,
) -> FillResult:
    """Run one close+5 fill wired from the real config and a Schwab-backed vendor.

    This is the production entry the daemon's close+5 guard reaches through. It mirrors
    ``run_cycle_from_config``: it loads the machine-local config, builds the authenticated
    vendor from the token file, reloads the chain plan, and runs the same core fill. Every
    call reloads all three, so a re-auth or a nightly plan rewrite takes effect on the next
    fill rather than the next restart. The ``schwab-py`` client is built only here, lazily
    inside ``SchwabVendor.from_token``, so importing this module and running the offline
    suite need neither the library nor a real token.

    A fill is owed only when the option close is missing, which is rare, so the vendor is
    built per call rather than held. That costs one client construction on a path that
    normally never runs, and it buys a token read as fresh as the minute the fill fires.
    """
    config = load_config(config_path)
    resolved_clock = clock if clock is not None else SystemClock()
    vendor = SchwabVendor.from_token(
        token_path if token_path is not None else default_token_path(),
        api_key=config.schwab_api_key.reveal(),
        app_secret=config.schwab_app_secret.reveal(),
        clock=resolved_clock,
    )
    try:
        return fill_option_close(
            resolved_clock,
            vendor,
            ticker,
            slot=slot,
            lake_root=config.lake_root,
            guards=config.guards,
            plan=load_chain_plan(),
            pid=pid,
            session_phase=session_phase,
        )
    finally:
        _close_vendor(vendor)


__all__ = [
    "REQUEST_ABANDONED",
    "TOKEN_FILE_UNREADABLE",
    "ChainFetch",
    "FillResult",
    "CycleResult",
    "SegmentError",
    "RequestAbandoned",
    "SegmentOutcome",
    "TokenFileUnreadable",
    "cycle_deadline",
    "fetch_chain",
    "fill_option_close",
    "fill_option_close_from_config",
    "journal_snapshot",
    "record_requests",
    "request_record",
    "run_cycle",
    "run_cycle_from_config",
]
