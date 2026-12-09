"""The journal segment writer.

The capture loop cannot write one Parquet file per fetch. That would leave a lake
full of tiny files. Instead each cycle appends to a *journal segment*: an on-disk
file that a whole day of one ticker's cycles is written into, one record batch at a
time. A record batch is Apache Arrow's self-contained unit of rows. The segment
format is Arrow IPC, Arrow's append-friendly on-disk stream. A file torn mid-write
therefore stays readable up to its last complete batch. Parquet, by contrast, is
invalid until its footer lands at close.

Three terms recur, defined here at first use.

- A *surface* is one kind of measurement with its own pinned schema. This module
  writes two: ``chains`` (full option chains) and ``quotes`` (batched equity
  quotes). Arrow IPC fixes one schema per file, so the surface axis is load-bearing.
  One segment can never hold both. It pins a third, ``bars``, and builds its rows
  without ever writing a segment of them. The evening sweep lands bars straight in a
  Parquet partition, so no segment here ever holds one.
- A *segment* is one Arrow IPC file, created by exactly one writer session and never
  re-opened for append. An Arrow IPC stream cannot be resumed by a later writer. A
  clean close writes an *end-of-stream* marker, the EOS, that readers stop at. Rows
  appended past an EOS are silently invisible to standard readers, so this module
  refuses to create such a shadow-append and fails loudly when it reads one.
- A *snap_ts* is the minute slot a cycle fired for, assigned by the loop at the top
  of the minute. It is neither the fetch time nor the vendor quote time. Every row
  carries all three.

This module owns three jobs: the pinned capture schema for each surface, the row
builders that turn a vendor payload into a record batch, and the writer that lands
batches durably. It never reads the wall clock. Every timestamp arrives as an
argument, stamped by the caller from the injected clock.

The first of those three jobs reaches further than the other two. ``schema_version``,
``schema_fingerprint`` and ``extra_paths`` are all read off this module, so a surface
pinned anywhere else would sit inside one of them and outside the others. That is why
``bars`` is pinned here despite never being journaled here.
"""

from __future__ import annotations

import fcntl
import json
import os
from collections import Counter
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from datetime import UTC, date, datetime
from functools import partial
from pathlib import Path
from typing import NamedTuple

import pyarrow as pa

from lake.manifest import read_manifest
from lake.paths import LakePaths, parse_segment_rel

# The schema version stamped on every row. The vendor columns' full list is fixed by
# the first day's payload and recorded as version 1. A later payload change mints a
# new version rather than mutating this one.
#
# This constant stays hand-set rather than derived from the column set. A version has to
# be orderable, because a reader asks whether a row sits below the version that promoted
# a field out of ``extra`` into its own column, and a derived digest answers no such
# question. A change that leaves the shape alone also needs a version, as when the vendor
# keeps ``open_interest`` an int64 and changes what it counts. Only a human knows that.
# What is derived instead is the shape, via ``schema_fingerprint`` below, and
# ``tests/unit/test_schema_fingerprint.py`` compares the two. So a column added, dropped,
# or retyped without a bump fails the suite.
#
# Version 2 is the version that pins ``bars``. The two capture surfaces carry the same
# columns at 2 as they did at 1, so a chains or quotes row reads identically either side of
# the bump. What moved is the set of surfaces a version describes, and that is a shape
# change like any other: version 1 knew two surfaces and version 2 knows three. Recording
# bars under version 1 instead would claim version 1 captured a surface that did not exist
# yet, which is the one edit ``RECORDED_FINGERPRINTS`` refuses.
SCHEMA_VERSION = 2

# The two surfaces this module writes. Both journal, so a cycle appends a record batch to
# an Arrow IPC segment here and compaction seals the day from those segments.
CHAINS_SURFACE = "chains"
QUOTES_SURFACE = "quotes"

# The surface this module pins and never writes. The evening sweep fetches price history
# and lands it straight in a Parquet partition, so nothing here journals a bar. The schema
# is pinned here anyway, for the reason the module docstring gives: the version, the
# fingerprint and the vendor maps are all read off this module. The name matches
# ``paths.BARS`` and ``vendor.BARS_ENDPOINT``, which spell the same surface for the storage
# tree and for a cassette.
BARS_SURFACE = "bars"

# The two kinds of row. A ``data`` row carries a vendor observation. A ``gap`` row is
# the surface schema with all vendor columns null. It records a minute that was
# missed and why, so completeness is counted from rows and never inferred from holes.
ROW_KIND_COLUMN = "row_kind"
ROW_KIND_DATA = "data"
ROW_KIND_GAP = "gap"

# The durability primitive. A cycle is durable only once its bytes reach stable
# storage, past the drive's own write cache. On macOS that needs
# ``fcntl(fd, F_FULLFSYNC)``. Plain ``fsync`` stops at the drive cache there, per
# Apple's ``fsync(2)`` man page. On Linux ``fsync`` already flushes the device cache
# on mainstream filesystems, so ``os.fsync`` is the equivalent, not a weaker
# stand-in. ``F_FULLFSYNC`` is macOS-specific only because Apple made ``fsync``
# weaker than POSIX. The daemon runs on the macOS laptop today. A future Linux host
# keeps real durability through the fallback.
F_FULLFSYNC = getattr(fcntl, "F_FULLFSYNC", None)


# -- pinned capture schemas --------------------------------------------------

# The provenance columns every row of a journaled surface carries. Bars carry two of the
# seven, for the reasons ``_BARS_PROVENANCE_FIELDS`` gives below. ``row_kind`` is
# ``data`` or ``gap``. ``error_class`` is null on data rows and names the reason on a
# gap. ``suspect`` flags a response the validation battery should judge. ``close_tag``
# is ``option_close``, ``spot_close``, or null, stamped on every row of a tagged cycle.
# ``session_phase`` tags rows observed after the equity close. ``extra`` is a
# normally-empty JSON overflow column. Any vendor field the schema does not name lands
# there, so vendor-verbatim stays structurally true even when a payload drifts. A known
# field whose value its column refuses lands there too, through ``_routed_column``, and
# because the overflow otherwise holds only fields the maps do not name, a known field's
# name appearing in ``extra`` says exactly that. The name is a constant because the row
# builders, the routing, and ``lake.extra_projection`` all reach for that column by name,
# and one spelling is what keeps them reaching for the same one.
EXTRA_COLUMN = "extra"

_PROVENANCE_FIELDS = [
    ("row_kind", pa.string()),
    ("error_class", pa.string()),
    ("suspect", pa.bool_()),
    ("close_tag", pa.string()),
    ("session_phase", pa.string()),
    ("schema_version", pa.int64()),
    (EXTRA_COLUMN, pa.string()),
]

# Two more provenance columns the chains surface alone carries: the date window that
# fetched the row. ``window_start`` and ``window_end`` are the plan window's ISO dates, the
# end null on the open tail. They are fetch provenance, not vendor fields, so they never
# count as a vendor column and never leak into ``extra``. A data row carries the plan window
# whose range holds its expiration. An absence marker carries the failed range. The nightly
# re-tune groups the day's rows by these two columns to re-size the plan.
_CHAINS_WINDOW_FIELDS = [
    ("window_start", pa.string()),
    ("window_end", pa.string()),
]

# The timestamps plus the ticker every row of a journaled surface carries. Bars share none of
# this list: they carry ``bar_ts`` in place of ``snap_ts`` and ``vendor_quote_ts``, and
# ``BARS_SCHEMA`` spells its own stamps rather than reusing these. ``snap_ts`` is the minute
# slot.
# ``fetch_ts`` and ``fetch_end_ts`` are a pair around the vendor call. ``fetch_ts`` is
# the dispatch time, the loop's clock just before the request starts. ``fetch_end_ts``
# is when the response or the failure landed, the request end. So the request
# round-trip is ``fetch_end_ts`` minus ``fetch_ts``, measurable per row, and even a
# timeout's duration is captured. ``vendor_quote_ts`` is Schwab's own quote time, and
# staleness is ``fetch_ts`` minus it. ``fetch_end_ts`` is nullable, so a row without it
# is still valid.
_STAMP_FIELDS = [
    ("snap_ts", pa.string()),
    ("fetch_ts", pa.string()),
    ("fetch_end_ts", pa.string()),
    ("vendor_quote_ts", pa.string()),
    ("ticker", pa.string()),
]

# The chains capture schema. Besides the stamps and provenance, each row is one
# contract. Every per-contract field Schwab returns lands in a typed column, the same
# way the quotes surface fully types its blocks, so ``extra`` stays empty in steady
# state and only a genuinely new vendor field drifts into it. ``volume`` is Schwab's
# ``totalVolume``. It is a typed column, not overflow, because the OI view's comparable
# set ranks contracts on volume, so it must be queryable. Two contract fields are not
# stored verbatim in a column of their own. ``quoteTimeInLong`` is the per-contract
# quote time, consumed into ``vendor_quote_ts`` below and not repeated as a column.
# ``optionDeliverablesList`` is a nested list, JSON-encoded into the string column
# ``option_deliverables_list`` so the non-standard-contract detection can read it back.
# The ``*_in_long`` and ``last_trading_day`` and ``trade_time`` columns hold Schwab's
# epoch-millisecond stamps verbatim, as int64. ``expiration_date`` is the vendor's ISO
# string, kept as a string, not an epoch. The chain-level fields are repeated on every
# contract row, per the raw-verbatim rule: ``interest_rate``, ``underlying_price``,
# ``dividend_yield``, ``is_delayed``, ``is_chain_truncated``, and
# ``number_of_contracts``. ``is_delayed`` is the vendor's real-time entitlement flag. It
# must be false on a real-time chain response. The validation battery checks it, so it
# is captured, not dropped. Raw stores what the vendor said. Nothing here is reshaped or
# validated. The names and types are calibrated against a real Schwab chain payload
# (live check 1 follow-up).
CHAINS_SCHEMA = pa.schema(
    _STAMP_FIELDS
    + [
        # identity and the call/put flag
        ("occ_symbol", pa.string()),
        ("put_call", pa.string()),
        # top of book and its sizes
        ("bid", pa.float64()),
        ("ask", pa.float64()),
        ("last", pa.float64()),
        ("bid_size", pa.int64()),
        ("ask_size", pa.int64()),
        ("last_size", pa.int64()),
        ("bid_ask_size", pa.string()),
        # open interest and the day's traded volume
        ("open_interest", pa.int64()),
        ("volume", pa.int64()),
        # the session prices and the mark
        ("open_price", pa.float64()),
        ("high_price", pa.float64()),
        ("low_price", pa.float64()),
        ("close_price", pa.float64()),
        ("mark", pa.float64()),
        ("mark_change", pa.float64()),
        ("mark_percent_change", pa.float64()),
        ("net_change", pa.float64()),
        ("percent_change", pa.float64()),
        # implied volatility and the five greeks
        ("volatility", pa.float64()),
        ("delta", pa.float64()),
        ("gamma", pa.float64()),
        ("theta", pa.float64()),
        ("vega", pa.float64()),
        ("rho", pa.float64()),
        # theoreticals and the value decomposition
        ("theoretical_option_value", pa.float64()),
        ("theoretical_volatility", pa.float64()),
        ("intrinsic_value", pa.float64()),
        ("extrinsic_value", pa.float64()),
        ("time_value", pa.float64()),
        ("break_even", pa.float64()),
        # the contract's 52-week range
        ("high_52_week", pa.float64()),
        ("low_52_week", pa.float64()),
        # contract terms
        ("strike_price", pa.float64()),
        ("multiplier", pa.float64()),
        ("days_to_expiration", pa.int64()),
        ("expiration_date", pa.string()),
        ("expiration_type", pa.string()),
        ("exercise_type", pa.string()),
        ("settlement_type", pa.string()),
        ("option_root", pa.string()),
        ("deliverable_note", pa.string()),
        ("description", pa.string()),
        ("exchange_name", pa.string()),
        ("option_deliverables_list", pa.string()),
        # the contract's classification flags
        ("in_the_money", pa.bool_()),
        ("non_standard", pa.bool_()),
        ("mini", pa.bool_()),
        ("penny_pilot", pa.bool_()),
        # vendor identifiers and the epoch-millisecond stamps
        ("ssid", pa.int64()),
        ("last_trading_day", pa.int64()),
        ("trade_time", pa.int64()),
        # the chain-level fields, repeated on every contract row
        ("interest_rate", pa.float64()),
        ("underlying_price", pa.float64()),
        ("dividend_yield", pa.float64()),
        ("is_delayed", pa.bool_()),
        ("is_chain_truncated", pa.bool_()),
        ("number_of_contracts", pa.int64()),
    ]
    + _PROVENANCE_FIELDS
    + _CHAINS_WINDOW_FIELDS
)

# The quotes capture schema. Each row is one equity quote for one ticker. It captures the
# full ``quote`` block, the vendor's ``realtime`` entitlement flag, the ``cusip``, and the
# full ``fundamental``, ``regular``, and ``extended`` blocks as distinctly-named typed
# columns, all vendor-verbatim. With every documented field of every block typed, ``extra``
# is empty in steady state and only a genuinely new vendor field drifts into it.
# ``realtime`` must be true on a real-time quote; the battery checks it. ``cusip`` is
# Schwab's CUSIP, kept raw so a
# later enrichment can resolve the instrument's FIGI from it; it is never a join key.
# The ``fundamental`` block carries the dividend fields plus valuation and volume stats.
# ``div_pay_amount`` is the per-event amount, never ``div_amount``, the annualized
# trailing figure; the ``next_div_*`` fields are the vendor's undocumented projections.
# The ``regular`` block is the regular-session close, prefixed ``regular_market_*`` by
# Schwab. The ``extended`` block is the extended-hours session; its columns are prefixed
# ``extended_*`` because that block reuses ``lastPrice``/``bidPrice``/``askPrice``/
# ``quoteTime``, which would otherwise collide with the ``quote`` block. The vendor quote
# time is carried in ``vendor_quote_ts``, not repeated as a column.
#
# The field names and types are calibrated against the live cassette recording (live
# check 1). The per-block maps below are the single source of truth; an unrecognized
# field in a captured block fails open into ``extra`` under that block's key.
QUOTES_SCHEMA = pa.schema(
    _STAMP_FIELDS
    + [
        # quote block — the full documented field set, vendor-verbatim. ``quoteTime`` is
        # consumed into ``vendor_quote_ts`` and is not repeated here. The 52-week fields
        # are named ``week_52_*`` so they stay distinct from fundamental's ``high_52`` /
        # ``low_52``.
        ("bid", pa.float64()),
        ("ask", pa.float64()),
        ("last", pa.float64()),
        ("bid_size", pa.int64()),
        ("ask_size", pa.int64()),
        ("last_size", pa.int64()),
        ("bid_mic_id", pa.string()),
        ("ask_mic_id", pa.string()),
        ("last_mic_id", pa.string()),
        ("bid_time", pa.int64()),
        ("ask_time", pa.int64()),
        ("trade_time", pa.int64()),
        ("high_price", pa.float64()),
        ("low_price", pa.float64()),
        ("open_price", pa.float64()),
        ("close_price", pa.float64()),
        ("mark", pa.float64()),
        ("mark_change", pa.float64()),
        ("mark_percent_change", pa.float64()),
        ("net_change", pa.float64()),
        ("net_percent_change", pa.float64()),
        ("post_market_change", pa.float64()),
        ("post_market_percent_change", pa.float64()),
        ("total_volume", pa.int64()),
        ("volatility", pa.float64()),
        ("week_52_high", pa.float64()),
        ("week_52_low", pa.float64()),
        ("security_status", pa.string()),
        # envelope-level
        ("realtime", pa.bool_()),
        ("cusip", pa.string()),
        # fundamental block — dividends
        ("div_pay_amount", pa.float64()),
        ("div_ex_date", pa.string()),
        ("div_amount", pa.float64()),
        ("div_freq", pa.int64()),
        ("declaration_date", pa.string()),
        ("next_div_ex_date", pa.string()),
        ("next_div_pay_date", pa.string()),
        ("div_pay_date", pa.string()),
        ("div_yield", pa.float64()),
        # fundamental block — valuation and volume stats
        ("pe_ratio", pa.float64()),
        ("eps", pa.float64()),
        ("high_52", pa.float64()),
        ("low_52", pa.float64()),
        ("avg_10_days_volume", pa.float64()),
        ("avg_1_year_volume", pa.float64()),
        ("last_earnings_date", pa.string()),
        ("fund_leverage_factor", pa.float64()),
        ("shares_outstanding", pa.int64()),
        # regular block — the regular-session close
        ("regular_market_last_price", pa.float64()),
        ("regular_market_last_size", pa.int64()),
        ("regular_market_net_change", pa.float64()),
        ("regular_market_percent_change", pa.float64()),
        ("regular_market_trade_time", pa.int64()),
        # extended block — extended-hours session, prefixed to avoid the quote collision
        ("extended_last_price", pa.float64()),
        ("extended_bid_price", pa.float64()),
        ("extended_ask_price", pa.float64()),
        ("extended_bid_size", pa.int64()),
        ("extended_ask_size", pa.int64()),
        ("extended_last_size", pa.int64()),
        ("extended_mark", pa.float64()),
        ("extended_quote_time", pa.int64()),
        ("extended_trade_time", pa.int64()),
        ("extended_total_volume", pa.int64()),
    ]
    + _PROVENANCE_FIELDS
)

# -- the bars surface --------------------------------------------------------

# The evening sweep's price-history surface. A candle carries exactly ``open``, ``high``,
# ``low``, ``close``, ``volume`` and a ``datetime`` that is Schwab's epoch-millisecond
# stamp, which ``tests/cassettes/spy_minimal.json`` records and ``python -m
# lake.inspect_cassette <path> --surface bars`` dumps.
#
# The row builder is ``bars_rows`` below, which marketlake #280 added beside the two capture
# builders because the stamp transform it consumes is private to this module. What is pinned
# here is what a bars row *is*, because two deliverables wait on that answer rather than one,
# and because the version ledger, the fingerprint and the vendor maps all read this module.
# What the sweep does with the rows, which ones the partition holds and what gates them, is
# #280's and lives in ``lake.bars``.

# The fetch provenance a bars row carries, which is what makes the fetch window reversible.
# ``window_start`` and ``window_end`` are the bounds the request asked for, ISO-8601 like
# every other stamp on every surface. ``extended_hours`` is the flag that decides whether a
# ``freq=1m`` partition holds the regular session or the whole extended one, and it is
# nullable because the seam omits the flag when it is left unset and lets Schwab pick, which
# is a third state rather than a false.
#
# None of the three is a vendor field, so none counts as a vendor column and none leaks into
# ``extra``. That is the rule ``_CHAINS_WINDOW_FIELDS`` already states for the chains pair,
# and the names are reused rather than re-coined because they name the same thing: the range
# a fetch asked for. The chains pair holds dates and this one holds instants, which is the
# grain each surface's request carries.
#
# Without them a later change to the window or the flag leaves two meanings of ``freq=1m``
# across history with nothing on the rows saying which. ``schema_version`` cannot catch
# that, because it reads columns and types off the pinned schema and a fetch parameter is
# neither. Recording them turns #280's window choice from a decision that has to be right
# forever into one that can change.
#
# The request's other flag, ``previous_close``, is deliberately absent. It adds a field
# outside ``candles`` and changes no candle, so it cannot make a partition mean something
# different, which is the whole job of the three above.
_BARS_FETCH_FIELDS = [
    ("window_start", pa.string()),
    ("window_end", pa.string()),
    ("extended_hours", pa.bool_()),
]

# The two provenance columns a bars row carries, selected from ``_PROVENANCE_FIELDS`` by
# name rather than restated, so a type change there moves every surface at once.
#
# ``schema_version`` is the integer a read-time projection asks the version ledger about.
# ``extra`` is what keeps vendor-verbatim structurally true here: a candle field the map
# below does not name lands there, and a later version promotes it into a column of its own.
# Without it an unmapped field is simply not captured, and a sealed bars partition is
# immutable, so the value would be lost rather than recoverable. Its emptiness on the
# capture surfaces is not an argument against carrying it, because what the column buys is
# the recovery, and the recovery is only available to a surface that has one.
#
# Four reasons cover the other five columns.
#
# 1. ``row_kind`` and ``error_class`` mark an absence. Gap rows exist because a missed chain
#    or quote sample is gone forever. A missed bar is not. Schwab serves a ~30-day
#    one-minute lookback and daily bars indefinitely, so an absent bars partition is a
#    re-fetch rather than a hole to mark. ``gap.surfaces_for`` says the same from the other
#    end: it returns quotes, and chains beside them when the ticker carries options, and
#    never bars.
# 2. ``suspect`` flags a response for the validation battery to judge after it lands. Bars are
#    judged before they land instead, under the design's gate-before-land rule for the
#    vendor-sweep surfaces, so there is no later judge for the flag to reach.
# 3. ``close_tag`` names the cycle a row was captured in. A daily bar is the close and a
#    minute bar belongs to its own minute, so neither has a cycle to tag.
# 4. ``session_phase`` tags a row observed after the equity close. A bar's session is decided
#    by ``bar_ts`` and ``extended_hours``, not by when the sweep fetched it.
#
# A later deliverable that wants one of the five mints a version for it. Rows below that
# version then read back through the ledger's ``has_column``, which answers that the column
# was never captured rather than that it was captured null. That is the ledger working as
# built, and it is why the five are declinable where a vendor column would not be.
_BARS_PROVENANCE_COLUMNS = ("schema_version", EXTRA_COLUMN)
_BARS_PROVENANCE_FIELDS = [
    field for field in _PROVENANCE_FIELDS if field[0] in _BARS_PROVENANCE_COLUMNS
]

# The vendor's per-candle field map, each name to its column. Schwab spells these five in
# lower case already, so the snake_case column is the vendor's own name unchanged, the same
# rule that turns ``openPrice`` into ``open_price`` on chains.
#
# These five are the whole of what a bars row copies verbatim from a named vendor field, so
# they are also the whole of the surface's ``extra_paths``. Everything else on the row comes
# from somewhere other than a candle: ``ticker`` and ``freq`` from the request,
# ``instrument_id`` resolved from the security master, ``fetch_ts`` and ``fetch_end_ts`` from
# the clock, the fetch trio from the request, and ``bar_ts`` consumed from the candle's own
# stamp.
_BARS_CANDLE_MAP = {
    "open": "open",
    "high": "high",
    "low": "low",
    "close": "close",
    "volume": "volume",
}

# The candle's own stamp, consumed into ``bar_ts`` rather than copied into a column. The
# raw epoch is not repeated beside it, which is the rule ``quoteTimeInLong`` already follows
# into ``vendor_quote_ts``.
#
# Where bars depart from chains is what a refused stamp costs. On chains the transform's
# refusal costs the stamp and keeps the row: ``vendor_quote_ts`` goes null and the raw value
# overflows under its own vendor name. A bars row cannot take that trade, because ``bar_ts``
# is non-null and ``pq.write_table`` refuses a table rather than a row, so one candle written
# with a null stamp would cost the whole partition's write. So the refused candle does not
# become a row at all, and what #280 does with it, drop it or fail the fetch, is the rule
# that issue takes. The rule it took is to drop the candle, which ``bars_rows`` below
# implements. Naming it here is what the constraint below is for.
_BARS_CANDLE_TS_FIELD = "datetime"
_BARS_CANDLE_CONSUMED = frozenset({_BARS_CANDLE_TS_FIELD})

# Every per-candle field the row builder recognizes. A field outside this set overflows into
# ``extra``, which is the fail-open rule ``_CHAINS_CONTRACT_KNOWN`` already states one surface
# over. The consumed stamp is known, so a fully-populated candle leaves ``extra`` empty.
#
# A refused stamp does not widen this set the way chains' does. There the refusal keeps the
# row and lets the raw value overflow under its own name, and here the row is dropped
# altogether, so there is no row left for the value to overflow onto.
_BARS_CANDLE_KNOWN = set(_BARS_CANDLE_MAP) | _BARS_CANDLE_CONSUMED

# The response-level fields the row builder recognizes. ``candles`` is the list the rows are
# built from, so it is recognized here and consumed rather than dropped. The other four are
# dropped: ``symbol`` repeats the ticker the request named, ``empty`` restates that list's own
# length, and ``previousClose`` with ``previousCloseDate`` are the pair ``need_previous_close``
# adds. None of the four is a property of a candle, so none takes a column.
#
# They are named here rather than simply ignored, because ignoring the whole response level
# would mean a field Schwab adds there is captured nowhere at all. An unrecognized one
# overflows onto every row instead, which is loud: ``extra`` non-null on a whole partition is
# the schema-drift signature, where a silent drop is nothing anyone would ever see. The four
# below are the ones known to arrive, so in steady state ``extra`` stays null.
_BARS_BODY_KNOWN = frozenset({"candles", "symbol", "empty", "previousClose", "previousCloseDate"})

# The two known-sets stay separate rather than being unioned into one. Unioning them reads
# as the same rule and is not: a candle carrying a field named ``symbol``, ``empty``,
# ``candles`` or either previous-close key would be measured against the response's set and
# dropped silently, and that is exactly the drift the overflow exists to make loud. So each
# level's fields are measured against its own set and the two overflows are merged.

# The bars capture schema. Each row is one candle.
#
# ``bar_ts`` is the candle's own instant, consumed from the vendor's epoch-millisecond
# ``datetime`` through the shared transform and stored as an ISO-8601 string, because every
# stamp on every surface here is a string rather than an Arrow timestamp. It is the one
# non-null column in this module. A bars row with no ``bar_ts`` has no identity at all,
# where a chains row missing ``vendor_quote_ts`` still has its ``snap_ts`` slot, so the
# refusal is worth a constraint rather than a convention. ``pa.Table`` construction does not
# check nullability, but ``pq.write_table`` does, and a bars row's write to parquet is the
# moment it lands, so the constraint bites exactly where a bars row becomes durable. What it
# cannot do is survive into the fingerprint: ``schema_fingerprint`` records a column's name
# and type, and nullability is neither, so
# ``test_bar_ts_is_the_one_non_null_column_and_a_null_refuses_at_the_write`` in
# ``tests/unit/test_journal_schema.py`` is what keeps it from being relaxed silently.
#
# ``ticker`` and ``freq`` repeat the two path levels a bars partition is keyed by, the same
# way ``ticker`` is a column on both capture surfaces despite sitting in the path. A table
# read out of two frequencies and concatenated keeps them apart only if the row carries the
# frequency.
#
# ``instrument_id`` is the one column no capture surface has. Bars are the surface the
# corporate-actions adjustment joins against, and ``actions`` is keyed on
# ``(instrument_id, ex_date, type)``, so the join key belongs on the row rather than being
# resolved through the date-ranged security master on every read. It is nullable, so a row
# whose ticker the master cannot resolve still lands.
#
# ``fetch_ts`` and ``fetch_end_ts`` are the pair around the vendor call, carrying the same
# meaning they carry on the capture surfaces: the request round-trip is the difference, and
# ``fetch_end_ts`` is nullable so a row without it is still valid. They are the sweep's only
# per-row record of how long the vendor took, and a provenance column added after a partition
# seals cannot be filled, because it names no vendor field for ``project_extra`` to lift.
#
# Four body fields sit outside ``candles`` and none takes a column.
#
# 1. ``symbol`` repeats the ticker the request named.
# 2. ``empty`` restates the candle list's own length.
# 3. ``previousClose`` describes the prior session rather than this row.
# 4. ``previousCloseDate`` dates that prior session, and ``lake.inspect_cassette`` names the
#    pair as what ``need_previous_close`` adds.
#
# None is a property of a candle, so none is captured, which is the rule the chains header
# already follows for ``strategy``, ``interval`` and the rest of its body. ``bars_rows``
# implements it through ``_BARS_BODY_KNOWN``, which names these four beside ``candles`` so they
# are recognized and dropped rather than overflowed onto every row.
BARS_SCHEMA = pa.schema(
    [
        pa.field("bar_ts", pa.string(), nullable=False),
        ("fetch_ts", pa.string()),
        ("fetch_end_ts", pa.string()),
        ("ticker", pa.string()),
        ("instrument_id", pa.int64()),
        ("freq", pa.string()),
        # the candle, vendor-verbatim
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("volume", pa.int64()),
    ]
    + _BARS_FETCH_FIELDS
    + _BARS_PROVENANCE_FIELDS
)

_SCHEMAS = {
    CHAINS_SURFACE: CHAINS_SCHEMA,
    QUOTES_SURFACE: QUOTES_SCHEMA,
    BARS_SURFACE: BARS_SCHEMA,
}

# The surfaces this module actually journals. Narrower than ``PINNED_SURFACES``, and the
# difference is load-bearing rather than descriptive.
#
# ``SegmentWriter.open`` took its schema from ``schema_for``, so before bars were pinned the
# unknown-surface refusal was the only thing stopping a bars segment being created. Pinning
# removed that refusal by making ``schema_for("bars")`` succeed, and a segment under
# ``journal/date=D/surface=bars/`` is a path compaction walks into and then refuses at
# ``LakePaths.partition_path``, which has no slot for the ``freq=`` level. So the guard is
# restated here rather than left to a side effect of what happens to be pinned.
JOURNALED_SURFACES = (CHAINS_SURFACE, QUOTES_SURFACE)


# The surfaces this module pins a capture schema for. ``paths.SURFACES`` is wider by one,
# ``actions``, which is a single append-only ledger rather than a measurement and so has no
# capture schema to pin. Deriving this tuple from the schema map keeps a surface from being
# pinned in one place and forgotten in the other.
#
# Pinned is not the same as journaled. Chains and quotes are both, and bars are pinned only.
# Every reader of this tuple wants the pinned set: the fingerprint, the version ledger, and
# the vendor maps all describe a shape rather than a segment.
PINNED_SURFACES = tuple(_SCHEMAS)


def schema_for(surface: str) -> pa.Schema:
    """The pinned capture schema for a surface. Unknown surfaces raise loudly."""
    try:
        return _SCHEMAS[surface]
    except KeyError:
        raise ValueError(f"unknown surface {surface!r}") from None


def schema_fingerprint(surface: str) -> dict[str, str]:
    """The surface's pinned schema reduced to a column-name-to-type mapping.

    This is what makes ``SCHEMA_VERSION`` mean something. The version is the only
    provenance that survives a seal: compaction unlinks a ticker-day's segments once the
    partition is manifested, so after that moment the per-segment schemas are gone and the
    integer stamped on every row is the sole record of which code shape wrote it. That
    matters most for a dropped column, which has no repair, because the values were never
    written. Reading the shape off the schema rather than restating it by hand is what
    keeps the record from going stale.

    Types render through pyarrow, so ``pa.float64()`` reads as ``double``. A retyped
    column therefore moves the fingerprint the same way a dropped one does.

    The result is a mapping rather than a sequence, which leaves column order out on
    purpose. What the fingerprint records is which values a version captured, and a
    reorder captures the same values. A null on a reordered row means exactly what it
    meant before, so a reorder mints no version and moving one column past another should
    not fail the suite. Whether a reorder is safe to *ship* is a separate question with a
    separate answer. The seal, ``lake.unsealed`` and ``measure.read_surface_cycles`` join
    segments by name through ``lake.segment_join``, the dashboard's multi-day read uses
    DuckDB's ``union_by_name``, and the dashboard's per-segment read projects each segment
    into a fixed schema before it concatenates, so all of them absorb one.

    The two reference tables that carry a version of their own, the security master and
    the capture spans, are deliberately out of scope. Neither file is ever unlinked, so
    each still carries the schema it was written with, and both refuse at read time a file
    whose version they do not recognise. The journal differs only because compaction
    unlinks its segments.

    Unknown surfaces raise loudly, through ``schema_for``.
    """
    return {field.name: str(field.type) for field in schema_for(surface)}


class FingerprintDiff(NamedTuple):
    """What moved between a recorded fingerprint and the one the code derives now.

    ``dropped`` names the columns the record has and the code no longer does, ``added``
    the ones the code has and the record does not, and ``retyped`` the columns both hold
    under different types, each as ``(name, recorded_type, derived_type)``. Every tuple is
    sorted, so a message built from one reads the same on every run.
    """

    dropped: tuple[str, ...]
    added: tuple[str, ...]
    retyped: tuple[tuple[str, str, str], ...]

    @property
    def moved(self) -> bool:
        """Whether anything moved at all."""
        return bool(self.dropped or self.added or self.retyped)


def fingerprint_diff(derived: Mapping[str, str], recorded: Mapping[str, str]) -> FingerprintDiff:
    """Compare a derived fingerprint against a recorded one and name what moved.

    Two callers ask this same question of the same pair, and what counts as a change is
    defined here once rather than in each of them. The suite compares every surface's
    derived shape against the shape recorded for the current ``SCHEMA_VERSION``. The
    schema-version ledger compares the same derived shape against what the lake already
    holds for that version. Each writes its own message, because the fix each names is
    its own, and both read the difference off this.

    Order is not compared, for the reason ``schema_fingerprint`` returns a mapping: a
    reorder captures the same values, so it moves nothing.
    """
    dropped = tuple(sorted(set(recorded) - set(derived)))
    added = tuple(sorted(set(derived) - set(recorded)))
    retyped = tuple(
        sorted(
            (name, recorded[name], derived[name])
            for name in set(recorded) & set(derived)
            if recorded[name] != derived[name]
        )
    )
    return FingerprintDiff(dropped, added, retyped)


# -- vendor field maps -------------------------------------------------------

# The per-contract vendor fields that land in typed chains columns, each stored
# verbatim under a snake_case name. The vendor speaks camelCase. Only the names change,
# never the values. Two per-contract fields are handled outside this map because their
# value is transformed, not copied: ``quoteTimeInLong`` is consumed into
# ``vendor_quote_ts`` (see ``_CHAINS_CONTRACT_CONSUMED``), and ``optionDeliverablesList``
# is JSON-encoded into a string column (see ``_CHAINS_DELIVERABLES_FIELD``). Both are
# still counted as known below, so on an ordinary row neither overflows into ``extra``. A
# quote time the epoch transform refuses is the one exception, and it overflows because a
# refused transform consumed nothing.
_CHAINS_CONTRACT_MAP = {
    "symbol": "occ_symbol",
    "putCall": "put_call",
    "bid": "bid",
    "ask": "ask",
    "last": "last",
    "bidSize": "bid_size",
    "askSize": "ask_size",
    "lastSize": "last_size",
    "bidAskSize": "bid_ask_size",
    "openInterest": "open_interest",
    "totalVolume": "volume",
    "openPrice": "open_price",
    "highPrice": "high_price",
    "lowPrice": "low_price",
    "closePrice": "close_price",
    "mark": "mark",
    "markChange": "mark_change",
    "markPercentChange": "mark_percent_change",
    "netChange": "net_change",
    "percentChange": "percent_change",
    "volatility": "volatility",
    "delta": "delta",
    "gamma": "gamma",
    "theta": "theta",
    "vega": "vega",
    "rho": "rho",
    "theoreticalOptionValue": "theoretical_option_value",
    "theoreticalVolatility": "theoretical_volatility",
    "intrinsicValue": "intrinsic_value",
    "extrinsicValue": "extrinsic_value",
    "timeValue": "time_value",
    "breakEven": "break_even",
    "high52Week": "high_52_week",
    "low52Week": "low_52_week",
    "strikePrice": "strike_price",
    "multiplier": "multiplier",
    "daysToExpiration": "days_to_expiration",
    "expirationDate": "expiration_date",
    "expirationType": "expiration_type",
    "exerciseType": "exercise_type",
    "settlementType": "settlement_type",
    "optionRoot": "option_root",
    "deliverableNote": "deliverable_note",
    "description": "description",
    "exchangeName": "exchange_name",
    "inTheMoney": "in_the_money",
    "nonStandard": "non_standard",
    "mini": "mini",
    "pennyPilot": "penny_pilot",
    "ssid": "ssid",
    "lastTradingDay": "last_trading_day",
    "tradeTimeInLong": "trade_time",
}

# The per-contract quote time. It is an epoch-millisecond int on each contract. It is
# consumed into that contract's ``vendor_quote_ts`` stamp, not stored as a column, so on
# an ordinary row it does not land in ``extra`` either. Consumed means successfully
# transformed, so a row whose stamp the transform refused overflows it like any other
# unrecognized field. This mirrors how the quotes surface consumes ``quote.quoteTime``.
_CHAINS_QUOTE_TS_FIELD = "quoteTimeInLong"
_CHAINS_CONTRACT_CONSUMED = frozenset({_CHAINS_QUOTE_TS_FIELD})

# The nested deliverables list. Schwab returns it as a list of dicts. It is JSON-encoded
# into a single string column, because the design's non-standard-contract detection reads
# it back and Arrow columns hold no free-form nested list here.
_CHAINS_DELIVERABLES_FIELD = "optionDeliverablesList"
_CHAINS_DELIVERABLES_COLUMN = "option_deliverables_list"

# Every per-contract field the parser recognizes. A field outside this set overflows
# into ``extra``. The mapped fields, the consumed quote time, and the JSON-encoded
# deliverables list are all known, so a fully-populated contract leaves ``extra`` empty.
_CHAINS_CONTRACT_KNOWN = (
    set(_CHAINS_CONTRACT_MAP) | _CHAINS_CONTRACT_CONSUMED | {_CHAINS_DELIVERABLES_FIELD}
)

# The chain-level fields promoted to columns on every contract row. The entitlement flag
# and the two truncation-and-count fields are recognized here so they are captured, not
# dropped, and never mistaken for an unknown field. Every other top-level body field
# (strategy, interval, isIndex, and the rest) is neither per-contract nor captured.
_CHAINS_HEADER_MAP = {
    "interestRate": "interest_rate",
    "underlyingPrice": "underlying_price",
    "dividendYield": "dividend_yield",
    "isDelayed": "is_delayed",
    "isChainTruncated": "is_chain_truncated",
    "numberOfContracts": "number_of_contracts",
}

# The two chain-level fields the row builder recomputes rather than copies. The contract
# count is the captured rows' own length, and the truncation flag also takes account of a
# window given up, so neither column ever holds the vendor's value verbatim. A value one of
# them refuses is therefore this code's bug rather than the vendor's, so they are kept out
# of the overflow below and keep failing the row. Every other field in the header map is a
# verbatim copy.
_CHAINS_HEADER_RECOMPUTED = frozenset({"isChainTruncated", "numberOfContracts"})

# The key the chain-level fields' overflow nests under. They are read off the top of the
# chain body and repeated on every contract row, so a key written flat beside the contract
# fields would be ambiguous with a contract field of the same name, and a vendor that later
# added one would silently merge the two. Nesting keeps ``chain.underlyingPrice`` distinct
# from anything a contract sends, which is the same reason the quotes overflow nests.
#
# The one name that could collide is a contract field called ``chain``, which the fail-open
# writes flat under exactly this key. A row that routes a chain-level value into it refuses
# by name in ``_extra_with_routed``, whatever the vendor's value is, rather than merging one
# measurement into another. What that refusal cannot reach is the row that routes nothing,
# where such a field's own nested keys read back as chain-level values. That residual is
# marketlake #156, which is authoritative for it.
_CHAINS_HEADER_BLOCK = "chain"

# The per-block quote field maps, each vendor-field to snake_case column. Each map is
# applied against its OWN block, never a merged dict, because the ``quote`` and
# ``extended`` blocks reuse field names (``lastPrice``, ``bidPrice``, ``askPrice``,
# ``quoteTime``). Applying each block's map to that block alone keeps the colliding names
# in separate columns. These maps are the single source of truth for what lands typed;
# an unrecognized field in any block fails open into ``extra`` under that block's key.
# The names and types are calibrated against the live cassette recording (live check 1).

# The ``quote`` block, fully typed. ``quoteTime`` is consumed into ``vendor_quote_ts``
# below, not made a column. The 52-week fields use ``week_52_*`` column names so they do
# not collide with fundamental's ``high_52`` / ``low_52``. The time fields
# (``bid_time``, ``ask_time``, ``trade_time``) are int64: the live cassette recording
# (live check 1) confirmed Schwab returns them as epoch milliseconds, stored verbatim.
_QUOTE_MAP = {
    "bidPrice": "bid",
    "askPrice": "ask",
    "lastPrice": "last",
    "bidSize": "bid_size",
    "askSize": "ask_size",
    "lastSize": "last_size",
    "bidMICId": "bid_mic_id",
    "askMICId": "ask_mic_id",
    "lastMICId": "last_mic_id",
    "bidTime": "bid_time",
    "askTime": "ask_time",
    "tradeTime": "trade_time",
    "highPrice": "high_price",
    "lowPrice": "low_price",
    "openPrice": "open_price",
    "closePrice": "close_price",
    "mark": "mark",
    "markChange": "mark_change",
    "markPercentChange": "mark_percent_change",
    "netChange": "net_change",
    "netPercentChange": "net_percent_change",
    "postMarketChange": "post_market_change",
    "postMarketPercentChange": "post_market_percent_change",
    "totalVolume": "total_volume",
    "volatility": "volatility",
    "52WeekHigh": "week_52_high",
    "52WeekLow": "week_52_low",
    "securityStatus": "security_status",
}

# The ``fundamental`` block: the dividend fields plus valuation and volume stats.
_FUNDAMENTAL_MAP = {
    "divPayAmount": "div_pay_amount",
    "divExDate": "div_ex_date",
    "divAmount": "div_amount",
    "divFreq": "div_freq",
    "declarationDate": "declaration_date",
    "nextDivExDate": "next_div_ex_date",
    "nextDivPayDate": "next_div_pay_date",
    "divPayDate": "div_pay_date",
    "divYield": "div_yield",
    "peRatio": "pe_ratio",
    "eps": "eps",
    "high52": "high_52",
    "low52": "low_52",
    "avg10DaysVolume": "avg_10_days_volume",
    "avg1YearVolume": "avg_1_year_volume",
    "lastEarningsDate": "last_earnings_date",
    "fundLeverageFactor": "fund_leverage_factor",
    "sharesOutstanding": "shares_outstanding",
}

# The ``regular`` block: the regular-session close. Schwab already prefixes these
# ``regularMarket*``, so they do not collide with the ``quote`` block.
_REGULAR_MAP = {
    "regularMarketLastPrice": "regular_market_last_price",
    "regularMarketLastSize": "regular_market_last_size",
    "regularMarketNetChange": "regular_market_net_change",
    "regularMarketPercentChange": "regular_market_percent_change",
    "regularMarketTradeTime": "regular_market_trade_time",
}

# The ``extended`` block: the extended-hours session. Its field names collide with the
# ``quote`` block, so every column is prefixed ``extended_``.
_EXTENDED_MAP = {
    "lastPrice": "extended_last_price",
    "bidPrice": "extended_bid_price",
    "askPrice": "extended_ask_price",
    "bidSize": "extended_bid_size",
    "askSize": "extended_ask_size",
    "lastSize": "extended_last_size",
    "mark": "extended_mark",
    "quoteTime": "extended_quote_time",
    "tradeTime": "extended_trade_time",
    "totalVolume": "extended_total_volume",
}

# The quote-block fields the parser recognizes but does not overflow into ``extra``. The
# vendor quote time is carried in ``vendor_quote_ts`` instead, so keeping it out of the
# overflow keeps that column normally empty. A stamp the epoch transform refuses was not
# consumed, so it overflows instead, which is what ``_project_quote_envelope`` checks.
_QUOTE_TS_FIELD = "quoteTime"
_QUOTE_CONSUMED = frozenset({_QUOTE_TS_FIELD})

# The captured blocks, each paired with its map and its consumed set. A block is
# projected against its own sub-dict; unrecognized fields overflow into ``extra`` under
# the block's key. Blocks not listed here (like ``reference`` beyond the CUSIP, or the
# envelope's own ``assetMainType``) are neither captured nor overflowed.
_QUOTE_BLOCK_SPECS = (
    ("quote", _QUOTE_MAP, _QUOTE_CONSUMED),
    ("fundamental", _FUNDAMENTAL_MAP, frozenset()),
    ("regular", _REGULAR_MAP, frozenset()),
    ("extended", _EXTENDED_MAP, frozenset()),
)

# The two fields read off the per-symbol envelope rather than a captured block, each stored
# verbatim. ``realtime`` is the entitlement flag the validation battery checks. The CUSIP
# arrives either as a top-level ``cusip`` or inside the ``reference`` block, and
# ``quote_cusip`` takes it from wherever it sits, so the key here is the vendor's name for
# the value rather than a path through the payload.
_QUOTES_ENVELOPE_MAP = {
    "realtime": "realtime",
    "cusip": "cusip",
}

# The key the envelope fields' overflow nests under. They sit outside every captured block,
# so they need a block of their own, and the vendor's own block names are the four above.
# Only a captured block's leftovers reach the top level of a quotes overflow, so no vendor
# field can land under this key.
_QUOTES_ENVELOPE_BLOCK = "envelope"


class ExtraPath(NamedTuple):
    """Where one column's value sits inside a row's ``extra`` JSON.

    ``field`` is the vendor's own name for the value, which is the key the overflow is
    written under. ``block`` is the key that field's own level nests under, or ``None``
    when the value sits flat at the top of the overflow.

    A level nests whenever its field names could collide with another level's. A chains
    row is built from one contract dict, so the contract's own fields sit flat, and the
    chain-level fields repeated onto that row nest under ``chain`` because a vendor could
    send a contract field of the same name. A quotes row is built from several blocks that
    reuse field names, so every block nests and ``quote.lastPrice`` stays distinct from
    ``extended.lastPrice``. The two fields read off the quotes envelope nest under
    ``envelope``, since they belong to no block.
    """

    block: str | None
    field: str


def _chains_extra_paths() -> dict[str, ExtraPath]:
    """The chains overflow read backwards: the contract map flat, the header map nested.

    The two recomputed header fields are left out. The row builder derives both from the
    captured rows rather than copying the vendor's, so neither column holds a vendor value
    to park.
    """
    paths = {column: ExtraPath(None, vendor) for vendor, column in _CHAINS_CONTRACT_MAP.items()}
    paths.update(
        {
            column: ExtraPath(_CHAINS_HEADER_BLOCK, vendor)
            for vendor, column in _CHAINS_HEADER_MAP.items()
            if vendor not in _CHAINS_HEADER_RECOMPUTED
        }
    )
    return paths


def _quotes_extra_paths() -> dict[str, ExtraPath]:
    """The quotes overflow read backwards, block-keyed, off the block specs and the envelope."""
    paths = {
        column: ExtraPath(block_key, vendor)
        for block_key, field_map, _consumed in _QUOTE_BLOCK_SPECS
        for vendor, column in field_map.items()
    }
    paths.update(
        {
            column: ExtraPath(_QUOTES_ENVELOPE_BLOCK, vendor)
            for vendor, column in _QUOTES_ENVELOPE_MAP.items()
        }
    )
    return paths


def _bars_extra_paths() -> dict[str, ExtraPath]:
    """The bars overflow read backwards: the candle map, flat.

    A bars row is built from one candle dict, so its fields have nothing to collide with
    and sit flat, the same way a chains row's contract fields do.

    Two groups are absent, and each has a rule above it rather than a special case here.
    The candle's ``datetime`` is consumed into ``bar_ts``, so it holds no vendor value to
    park. The three body fields outside ``candles`` take no column, so a path to one would
    point at nothing.
    """
    return {column: ExtraPath(None, vendor) for vendor, column in _BARS_CANDLE_MAP.items()}


# How each surface's overflow is read backwards. The builders run per call rather than
# once at import, so a vendor map edited at runtime is reflected rather than snapshotted,
# and the derivation claim holds for a test that patches a map as well as for source.
#
# Every pinned surface needs an entry, whether or not its schema carries an ``extra``
# column, because ``extra_paths`` looks the surface up here after ``schema_for`` has
# already said yes. That refusal is what a third pinned surface added in one place and
# forgotten in the other would hit.
_EXTRA_PATH_BUILDERS = {
    CHAINS_SURFACE: _chains_extra_paths,
    QUOTES_SURFACE: _quotes_extra_paths,
    BARS_SURFACE: _bars_extra_paths,
}


def extra_paths(surface: str) -> dict[str, ExtraPath]:
    """The surface's columns that a value in ``extra`` could be projected into.

    A field the schema does not name lands in ``extra``. A later version that promotes it
    into its own column leaves the older rows holding it there, and reading those rows as
    the newer shape needs to know which key in the overflow feeds which column. That is
    what this returns: the parser's vendor maps read backwards, column name to overflow
    key.

    It is derived from those maps rather than restated, so promoting a field stays the one
    edit it always was. Add the vendor field to its block's map and the column becomes
    projectable in the same motion.

    Every column whose value the parser copies verbatim from one named vendor field is
    here, wherever on the payload that field arrives. The contract fields sit flat, the
    chain-level ones under ``chain``, each quote block's under its own key, the envelope's
    ``realtime`` and ``cusip`` under ``envelope``, and a candle's five fields flat.

    A column is reachable only if the parser would overflow its vendor field, which is a
    narrower set than the schema. Four groups are deliberately absent.

    1. ``is_chain_truncated`` and ``number_of_contracts``. The row builder recomputes both
       from the captured rows rather than copying the vendor's header, so neither column
       ever holds a value the vendor sent.
    2. ``option_deliverables_list``. The writer JSON-encodes the vendor's nested list into
       that string column, so a raw overflow value would not fit it, and the field has been
       known since version 1 and so can never be in ``extra`` to begin with. Projecting a
       value the writer transforms needs the transform, which is a promotion this surface
       has never made.
    3. ``vendor_quote_ts`` on the two capture surfaces, and ``bar_ts`` on bars. Each is
       consumed from a vendor stamp rather than storing one. The only value that reaches
       ``extra`` is one the epoch transform refused, and projecting that back would need
       the transform that already said no, so there is nothing for a path here to recover.
    4. The stamps, the provenance columns, the chains window pair, and the bars fetch trio.
       None is a vendor field, so none was ever a candidate for the overflow. Bars'
       ``ticker`` and ``freq`` come from the request and ``instrument_id`` is resolved, so
       none of those three is one either.

    A bars row's three body fields are absent for a different reason again. ``symbol``,
    ``empty`` and the previous close are response-level rather than per-candle, so the
    parser captures none of them and none can reach an overflow to be projected out of.

    A surface with no capture schema raises through ``schema_for``. A surface that has one
    and no vendor maps raises here, naming itself, which is what a third pinned surface
    added in one place and forgotten in the other would hit.
    """
    schema_for(surface)
    try:
        build = _EXTRA_PATH_BUILDERS[surface]
    except KeyError:
        raise ValueError(f"surface {surface!r} pins a schema but no vendor maps") from None
    return build()


# -- row building ------------------------------------------------------------


def _iso(value: str | datetime | date | None) -> str | None:
    """Normalize a timestamp argument to an ISO-8601 string, or ``None``.

    A string passes through. A ``datetime`` or ``date`` is formatted. The caller
    stamps these from the injected clock, so this module never reads the wall clock.
    """
    if value is None or isinstance(value, str):
        return value
    return value.isoformat()


class UnfitEpochError(Exception):
    """A vendor epoch-millisecond stamp that does not name a usable instant.

    Raised by ``epoch_ms_to_utc``. Its callers null the stamp column and let the vendor's
    own value overflow into ``extra``, so the row records what arrived instead of either
    inventing a timestamp or costing the whole minute.

    This is deliberately not a member of ``UNFIT_ERRORS``. That tuple is read only by
    ``_fits`` and ``_routed_column``, both inside the column build, and the epoch transform
    runs in the row builder before any column of that batch exists. Nothing on this path
    would ever consult it.
    """


def epoch_ms_to_utc(value: object) -> datetime | None:
    """A vendor epoch-millisecond stamp as a UTC datetime, or ``None`` when absent.

    Schwab stamps a contract's quote time as ``quoteTimeInLong`` and an equity quote's as
    ``quote.quoteTime``, both epochs in milliseconds. Converting a stored epoch to a
    datetime is deterministic and reads no wall clock. A missing value returns ``None``,
    which is the vendor sending nothing and stays distinct from a refusal.

    The rule is refuse what converts wrongly or not at all, never refuse what is not a
    number type. A numeric string converts correctly today, padding and all, and the lake
    captures those values right now, so a type check would drop data rather than save it.

    Two shapes are refused.

    1. A bool. ``float(True)`` is ``1.0``, so a vendor ``true`` would land as a plausible
       1970 timestamp with nothing raised and nothing to read it by. A bool is an ``int``
       in Python, so it is excluded by name here, the way ``_float_column`` and
       ``_int_column`` exclude it.
    2. Anything the conversion itself rejects. That covers a non-numeric string, a dict, a
       list, a NaN, and an epoch too far out for the platform's clock.
    """
    if value is None:
        return None
    if isinstance(value, bool):
        raise UnfitEpochError(f"boolean value in an epoch-millisecond stamp: {value!r}")
    try:
        return datetime.fromtimestamp(float(value) / 1000.0, tz=UTC)
    except (TypeError, ValueError, OverflowError, OSError) as exc:
        raise UnfitEpochError(f"{type(exc).__name__}: {exc}") from exc


def _epoch_ms_to_iso(value: object) -> str | None:
    """A vendor epoch-millisecond stamp as a UTC ISO-8601 string, or ``None``.

    The string form of ``epoch_ms_to_utc``, which the chains surface stores. A value that
    transform refuses raises ``UnfitEpochError`` through here unchanged.
    """
    stamp = epoch_ms_to_utc(value)
    return None if stamp is None else stamp.isoformat()


def _epoch_refused(value: object) -> bool:
    """Whether the epoch transform refuses this vendor stamp.

    Consumed means successfully transformed. A stamp the transform refused consumed
    nothing, so the field that carried it stops counting as consumed for that row and
    overflows into ``extra`` under its own vendor name.
    """
    try:
        epoch_ms_to_utc(value)
    except UnfitEpochError:
        return True
    return False


def _extra_json(fields: Mapping[str, object], known: set[str]) -> str | None:
    """JSON for the vendor fields the schema does not name, or ``None`` when empty.

    Keys are sorted so the same overflow always serializes identically.

    The comprehension below is what makes the routing's signature readable. It keeps only
    the keys outside ``known``, so a known vendor field's name can never reach ``extra``
    this way. When ``_routed_column`` later writes one there, its presence needs no marker
    to be recognized. The quotes surface builds its overflow the same way, per block, in
    ``_project_quote_envelope``.

    On the chains surface ``known`` is the contract's own fields, so a contract carrying a
    chain-level name like ``underlyingPrice`` overflows under it, flat. That is not the
    signature and must not read as one, because the value came off a contract rather than
    the chain. Nesting the chain-level values under ``chain`` is what keeps the two apart.
    """
    overflow = {key: value for key, value in fields.items() if key not in known}
    if not overflow:
        return None
    return json.dumps(overflow, sort_keys=True)


def _int_column(values: Sequence[object]) -> pa.Array:
    """One ``int64`` column, built so a fractional float raises instead of truncating.

    Building an integer column straight from Python objects coerces a fractional float to
    its truncated value and hands it back with no error, so a vendor ``3.7`` lands as
    ``3``. Among the three pinned surfaces' 32 integer columns that is the conversion which
    changes a value without raising, so only they take this route and the other 132 keep the
    direct build. The counts cover every surface this module builds rows for, which is all
    three now that ``bars_rows`` ships. Bars add three of the 32: ``volume`` from the candle,
    ``instrument_id`` resolved per ticker-day, and ``schema_version``.

    Inferring the column's type first and then casting to ``int64`` moves the check into
    Arrow, which refuses a float it cannot represent exactly and still passes a lossless
    one like ``1500.0``. Everything else falls back to the direct build, so the caller
    sees the same exception it saw before this route existed. That covers an inferred bool
    or string, where Arrow's own cast would turn ``True`` into ``1`` and ``"7"`` into
    ``7``, and inference that raises outright. It also covers the empty and all-null
    column, which the direct build already lands as a typed column of nulls.

    A column holding both a float and a bool needs the explicit scan below. Arrow reads a
    column's type from its first non-null value and widens the later ones into it, so a
    bool that follows a float is already ``1.0`` by the time inference returns and the
    inferred type alone can no longer tell it from a real 1. Ordering is what hides it:
    ``[True, 1500.0]`` raises during inference while ``[1500.0, True]`` does not. The scan
    runs only once a float is present, never on the ordinary all-integer column, which
    returns on the line above without touching it.
    """
    try:
        inferred = pa.array(values)
    except Exception:
        return pa.array(values, type=pa.int64())
    if inferred.type == pa.int64():
        return inferred
    if pa.types.is_floating(inferred.type) and not any(isinstance(value, bool) for value in values):
        return inferred.cast(pa.int64())
    return pa.array(values, type=pa.int64())


def _float_column(values: Sequence[object]) -> pa.Array:
    """One ``double`` column, built so a bool raises instead of landing as 1.0.

    Building a floating column straight from Python objects accepts a bool and hands back
    ``1.0`` or ``0.0`` with no error, so a vendor ``"bidPrice": true`` lands as a
    one-dollar bid that nothing downstream can tell from a real one. Among the 65 double
    columns that is the only conversion which changes a value without raising. A string
    and an out-of-range integer already raise, so this is one shape rather than a family.

    The same ``true`` is already refused in an ``int64`` column. Raising here is what makes
    the two column types give one answer to one shape, and ``pa.ArrowTypeError`` is the
    class Arrow itself raises for a bool where a number belongs, so a cycle that gaps on
    this records the gap under the name it already used.

    Inference cannot replace the scan, for the reason ``_int_column`` gives. Arrow reads a
    column's type from its first non-null value and widens the later ones into it, so
    ``[True]`` infers ``bool`` and is catchable while ``[1500.0, True]`` infers ``double``
    and is not. Ordering is what hides it, so every value is scanned rather than the first.

    Unlike the integer route, this scan runs on the ordinary all-float column too, because
    a double column holds floats on the path it takes every cycle and there is no earlier
    check to return on. The price is measured rather than assumed. A 20,000 contract chain
    across all 65 double columns costs roughly 35 ms of scan on top of a 9 ms build, which
    is under a tenth of a percent of the one minute a capture cycle has.
    """
    if any(isinstance(value, bool) for value in values):
        raise pa.ArrowTypeError("Expected double, got bool")
    return pa.array(values, type=pa.float64())


def typed_column(field_type: pa.DataType, values: Sequence[object]) -> pa.Array:
    """One column of ``values`` at ``field_type``, built the way every write site builds it.

    An all-null column still lands with the right type instead of guessing. An ``int64``
    column goes through ``_int_column``, which refuses a fractional float rather than
    recording it truncated. A ``double`` column goes through ``_float_column``, which
    refuses a bool rather than recording it as 1.0.

    Three callers share this. The row builders below type every column they write, the
    read-time projection in ``extra_projection`` types a value it lifts back out of
    ``extra``, and ``_fits`` asks it whether one value belongs in its column at all. None
    of them should be able to accept a value another refuses, so the rule lives here once.
    """
    if field_type == pa.int64():
        return _int_column(values)
    if field_type == pa.float64():
        return _float_column(values)
    return pa.array(values, type=field_type)


# The ways a column build refuses one value. Every JSON value, offered to every type the
# two pinned schemas use, raises one of these four and nothing else, which
# ``tests/unit/test_journal_schema.py`` checks by enumeration so a pyarrow upgrade that
# adds a fifth fails the suite rather than quietly costing a cycle.
#
# The name is public because the reader consumes it too. ``extra_projection._convert``
# offers a value to ``typed_column`` and asks the same question the writer asks, so what a
# refusal looks like has to be one list. A second copy is how the two drifted apart once
# already, and the copy was the one that went a family short.
#
# 1. ``ArrowInvalid`` is the value Arrow understands and cannot represent, like a
#    fractional float in an integer column.
# 2. ``ArrowTypeError`` is the value whose Python type the column will not take at all,
#    like a bool where an integer belongs.
# 3. ``OverflowError`` comes from the conversion rather than from Arrow, and is the integer
#    too wide for int64.
# 4. ``UnicodeEncodeError`` is the string Arrow cannot encode, which a lone surrogate is.
#
# Any other exception is not the value's doing, so it propagates and costs the cycle the
# way it always did.
UNFIT_ERRORS = (pa.ArrowInvalid, pa.ArrowTypeError, OverflowError, UnicodeEncodeError)


def _fits(field_type: pa.DataType, value: object) -> bool:
    """Whether one value builds at a column's type on its own.

    The check runs the value through ``typed_column``, the same builder the column build
    uses, so a value this calls unfit is exactly a value that build refused. ``None``
    always fits, because an all-null column lands typed.
    """
    try:
        typed_column(field_type, [value])
    except UNFIT_ERRORS:
        return False
    return True


def _routed_column(
    field: pa.Field,
    values: Sequence[object],
    path: ExtraPath | None,
    observed: frozenset[int],
) -> tuple[pa.Array, tuple[int, ...]]:
    """One column at its schema type, with the values it refuses nulled and named.

    The fast path is the whole column built at once, which is what every cycle takes. The
    scan below runs only after that build has already refused, so the ordinary cycle pays
    nothing for it.

    A vendor that retypes a known field is the case this exists for. The old behaviour cost
    the whole chain for that cycle and threw the offending value away, and a minute is the
    one thing this lake cannot buy back. So the value is nulled in its column and handed
    back for the caller to park in ``extra``, and the cycle lands.

    Three conditions have to hold before any value is routed. Each one is what keeps a
    failure that is not the vendor's doing failing the way it did before.

    1. **The column has somewhere to put the value.** ``path`` is the column's entry in
       ``extra_paths``, which is the parser's vendor maps read backwards. A column outside
       that set holds a value this module computed, transformed, or recomputed rather than
       copied, like a stamp or the chain's contract count. The value that refused is then
       this code's own rather than the vendor's, so there is nothing honest to park and no
       reader that would find it, and the refusal propagates and the cycle gaps.
    2. **Every refused value sits on a row that carries a vendor observation.**
       ``observed`` is the data rows. A gap row holds no vendor value at all, so anything
       on one came from this code. Two builders put a value on a gap row, the chunker's
       absence marker and the close guard's absent-series marker, and both write the one
       ``expiration_date`` those rows exist to name. Routing that would delete the marker's
       only fact and stamp a data row's drift signature on a gap, so a refusal there
       propagates instead.
    3. **Nulling the values the scan named is enough.** The rebuild at the end is the
       diagnosis being checked, not a formality, so it is deliberately not caught. A
       refusal there propagates and the cycle gaps. That covers a scan that names no value
       at all, because then the rebuild is the same call that just failed and it fails
       again. So a column refused for a reason no row carries never yields a partial column
       written off a wrong diagnosis.

    The cost is named rather than hidden. A vendor map that sends a field to the wrong
    column is indistinguishable at run time from a vendor that retyped that field, and both
    route. What surfaces either one is the signature the routing writes, a known field's
    name sitting in ``extra``, which is the thing to page on.
    """
    try:
        return typed_column(field.type, values), ()
    except UNFIT_ERRORS:
        if path is None:
            raise
        unfit = tuple(index for index, value in enumerate(values) if not _fits(field.type, value))
        if not set(unfit) <= observed:
            raise
        kept = list(values)
        for index in unfit:
            kept[index] = None
        # An empty scan leaves ``kept`` equal to ``values``, so this is the call that just
        # refused and it refuses again. That is the intended outcome, and it is why the
        # empty case needs no guard of its own.
        return typed_column(field.type, kept), unfit


def _fail_open_blocks(surface: str) -> frozenset[str]:
    """The overflow keys the surface's own fail-open nests an unrecognized field under.

    A quotes row's unrecognized fields nest under the block they arrived in, so a routed
    value bound for one of those blocks joins what is already there rather than colliding
    with it. A chains row's nest under nothing, so every key at the top of a chains overflow
    is a vendor field's own name and none of them is a block this module writes.

    This is what tells a block to merge into from a key to refuse. It is derived from the
    block specs rather than restated, so a fifth captured quotes block would be mergeable in
    the same edit that captures it.
    """
    if surface == QUOTES_SURFACE:
        return frozenset(block_key for block_key, _map, _consumed in _QUOTE_BLOCK_SPECS)
    return frozenset()


def _extra_with_routed(
    raw: object, routed: Sequence[tuple[ExtraPath, object]], mergeable: frozenset[str]
) -> str:
    """One row's ``extra`` with the values its columns refused added, verbatim.

    Each value is written under the key ``extra_paths`` says feeds its column, which is the
    vendor's own name for it, nested under its block wherever the field's level nests. That
    is the same key an unrecognized field of that name would have landed under, so the
    reader in ``extra_projection`` needs no second rule to find it.

    The value is the vendor's, unchanged. Nothing is cast, rounded, or stringified on the
    way in. A cast would manufacture a value the vendor never sent and hand it to a
    downstream computation with no marker, which is the one outcome nobody can detect
    afterwards, and the design's vendor-verbatim rule is what forbids it.

    A collision on the field itself is not possible. ``_extra_json`` and the quotes
    projection both build the overflow from the fields their maps do *not* name, so a key a
    routed field writes under is a key the overflow could not already hold.

    One key above it can collide, and only on the chains surface. The chains fail-open
    writes an unrecognized contract field flat, so a contract field named ``chain`` lands on
    the key the chain-level values nest under. Merging into it would put a routed value
    inside a value the vendor sent, and no reader could then tell which level either key
    came from. So the row refuses, naming the key, and the cycle gaps the way it did before
    any of this routed. That is the loud failure, and the alternative is a silent misreading
    of two different measurements as one.

    ``mergeable`` is what separates that collision from an ordinary quotes merge, where the
    fail-open wrote the block key itself and the routed value belongs inside it. Any value
    at all under a key outside that set is the vendor's, whatever its type, so the refusal
    reads the key's presence rather than its shape. A dict is the shape that would otherwise
    merge cleanly and silently, which makes it the one the check must not let through.

    The keys are checked before any is written, so the refusal never leaves a half-merged
    overflow behind, and a second value routing into a block this call just created is not
    mistaken for a collision with the vendor.
    """
    overflow = dict(json.loads(raw)) if raw else {}
    for path, _value in routed:
        if path.block is None or path.block not in overflow:
            continue
        if path.block not in mergeable or not isinstance(overflow[path.block], Mapping):
            raise ValueError(
                f"a vendor field named {path.block!r} collides with the overflow block "
                f"{path.field!r} routes under"
            )
    for path, value in routed:
        if path.block is None:
            overflow[path.field] = value
        else:
            held = overflow.get(path.block)
            block = dict(held) if isinstance(held, Mapping) else {}
            block[path.field] = value
            overflow[path.block] = block
    return json.dumps(overflow, sort_keys=True)


def _batch(surface: str, rows: Sequence[Mapping[str, object]]) -> pa.RecordBatch:
    """Build one record batch from row mappings, typed by the surface's pinned schema.

    A missing key becomes null. Each column is built with its schema type through
    ``typed_column``. A known vendor field whose value the column refuses is routed into
    that row's ``extra`` and left null in its column, per ``_routed_column``, so a vendor
    retype costs the field rather than the cycle. Only a data row can route, since a gap
    row carries no vendor observation and anything on one came from this code.

    ``extra`` is built last, because the routing decides what goes in it.
    """
    schema = schema_for(surface)
    paths = extra_paths(surface)
    observed = frozenset(
        index for index, row in enumerate(rows) if row.get(ROW_KIND_COLUMN) == ROW_KIND_DATA
    )
    routed: dict[int, list[tuple[ExtraPath, object]]] = {}
    columns: dict[str, pa.Array] = {}
    for field in schema:
        if field.name == EXTRA_COLUMN:
            continue
        values = [row.get(field.name) for row in rows]
        columns[field.name], unfit = _routed_column(field, values, paths.get(field.name), observed)
        for index in unfit:
            routed.setdefault(index, []).append((paths[field.name], values[index]))
    extras = [row.get(EXTRA_COLUMN) for row in rows]
    mergeable = _fail_open_blocks(surface)
    for index, entries in routed.items():
        extras[index] = _extra_with_routed(extras[index], entries, mergeable)
    columns[EXTRA_COLUMN] = typed_column(schema.field(EXTRA_COLUMN).type, extras)
    return pa.RecordBatch.from_arrays([columns[field.name] for field in schema], schema=schema)


def _columns_named(
    held: Mapping[str, object],
    by_key: Mapping[tuple[str | None, str], str],
    blocks: Collection[str],
) -> Iterator[str]:
    """Every column of the surface that one row's overflow names, flat or under a block.

    Walking the row's keys rather than the surface's paths is what keeps a populated
    overflow affordable. An unrecognized vendor field is one key, so it costs one lookup
    rather than one per column, and the ordinary reason an overflow is populated at all is
    exactly that field.
    """
    for key, value in held.items():
        column = by_key.get((None, key))
        if column is not None:
            yield column
        if key in blocks and isinstance(value, Mapping):
            for sub in value:
                column = by_key.get((key, sub))
                if column is not None:
                    yield column


def data_rows(batch: pa.RecordBatch) -> int:
    """How many rows of a built batch are data rows rather than gap rows.

    A batch's row count cannot say whether it holds any market data, because a chains
    data batch can carry absence-marker gap rows and no contract at all. Counting each
    row's own ``row_kind`` can (marketlake #326).
    """
    return sum(1 for kind in batch.column("row_kind").to_pylist() if kind == ROW_KIND_DATA)


def routed_columns(surface: str, batch: pa.RecordBatch) -> tuple[str, ...]:
    """The surface's own columns whose vendor name sits in a built batch's ``extra``.

    This is the drift signature ``_routed_column`` names, read back off a batch. A known
    vendor field's name can only reach the overflow by being routed there, for the reason
    that docstring gives. So a name from ``extra_paths`` found in ``extra`` means that
    column refused the value the vendor sent, and the column is null on that row.

    It answers the one question a page needs, which column drifted, and deliberately not
    how many rows carried it or what the value was. Both of those are already on disk in
    the rows themselves, and ``reports/`` and the nightly report are where a reader goes
    for them.

    A key the surface's paths do not name is an unrecognized vendor field, which is the
    fail-open working as designed and belongs to the nightly report rather than to a
    phone. Matching against ``extra_paths`` is the whole distinction between the two.

    The key alone is not quite enough, and the row's own column is what settles it. A
    routed value is nulled in its column on the same row it was parked from, per
    ``_routed_column``, so a key that names a column still holding a value cannot be the
    routing's signature. One shape reaches here that way. The chains fail-open writes an
    unrecognized contract field flat, so a vendor contract field named ``chain`` lands on
    the key the chain-level values nest under, and its own subkeys then read as chain-level
    field names. ``_extra_with_routed`` refuses that collision by name, but only on a row
    where something actually routed, so a row that routed nothing never reaches it. The
    null check covers that row, and it can never cost a true finding, because a column that
    routed is null on that row by construction.

    The cost is named rather than hidden. This re-derives a fact ``_batch`` already knew
    and discarded, so a routing change that wrote under some other key would leave the two
    out of step. The guard against that is derivation: both sides read ``extra_paths``
    rather than a list of their own, and
    ``tests/unit/test_journal_schema.py::test_routed_columns_names_every_column_the_routing_writes``
    walks every path on both surfaces so a new one is covered the day it is added.

    This runs between the row build and the segment write, on every segment of every
    cycle, so what it costs when it finds nothing is the number that matters. Two gates
    answer the ordinary cycle before any JSON is parsed.

    The first is the overflow's null count. An all-null overflow is every cycle the lake
    has recorded, and it returns immediately with no path map built and no column
    materialized. The saving is real rather than a dict lookup, because ``extra_paths``
    rebuilds both vendor maps on every call. A gap batch is this case by construction,
    since a gap row carries no vendor observation and ``_routed_column`` refuses to route
    onto one, so nothing here needs to read ``row_kind``.

    The second gate is what makes a *populated* overflow cheap, and the design is why it
    has to be. An unrecognized vendor field lands in ``extra`` on every row of the payload
    and is explicitly not a page, so a populated overflow is an ordinary event rather than
    a rare one. A routed value is nulled in its own column, so a column carrying no null at
    all cannot have routed, and one cached null count per column rules out every column the
    vendor is still filling. A chain whose only overflow is a new greek clears this gate
    with nothing left to look for.

    That second gate is also what keeps one collision from fabricating a finding. The
    chains fail-open writes an unrecognized contract field flat, so a field named ``chain``
    lands on the key the chain-level values nest under and its subkeys then read as
    chain-level names. ``_extra_with_routed`` refuses that collision by name, but only on a
    row where something actually routed, so a row that routed nothing never reaches it. The
    columns such a key can name are block-level, and a block-level column holds one value
    for the whole batch, so the null count answers it: while the vendor is still sending
    that header field, the column is not a candidate and the key is never looked up. What
    is left over is a header field the vendor stopped sending on the same payload that
    invented a field named ``chain``, which is the residual marketlake #156 already names.

    Past both gates the walk is over the row's own keys rather than over every path, so a
    row costs the handful of fields it actually carries instead of the whole surface's
    column list.
    """
    overflow = batch.column(EXTRA_COLUMN)
    if overflow.null_count == len(overflow):
        return ()
    # A routed column is null on the row it routed from, so a column with no null anywhere
    # in the batch is not a candidate and never needs a key looked up for it.
    candidates = {
        column: path
        for column, path in extra_paths(surface).items()
        if batch.column(column).null_count
    }
    if not candidates:
        # Performance only, and deliberately so. The loop below breaks on its first
        # iteration when there is nothing to find, so removing this line changes no
        # answer and no test can see it. What it buys is skipping ``to_pylist`` on the
        # whole overflow column, which is 0.39 ms against 0.06 ms on a 13,500-row chain
        # and grows with the row count where this does not. It is stated as unheld by a
        # test rather than left to look like a guard that one forgot to cover.
        return ()
    by_key = {(path.block, path.field): column for column, path in candidates.items()}
    blocks = {path.block for path in candidates.values() if path.block is not None}
    found: set[str] = set()
    for raw in overflow.to_pylist():
        # A vendor retype reaches every row of the payload, so the first row usually names
        # every column that moved and the rest of the chain is walked for nothing.
        if len(found) == len(candidates):
            break
        if not raw:
            continue
        held = json.loads(raw)
        if not isinstance(held, Mapping):
            continue
        found.update(_columns_named(held, by_key, blocks))
    return tuple(sorted(found))


def _iter_contracts(body: Mapping[str, object]) -> list[Mapping[str, object]]:
    """Every contract dict in a chain body, calls first then puts, in payload order.

    The chain body nests contracts as ``expDateMap[expiration][strike] -> [contract]``.
    This walks both the call and put maps and flattens them.
    """
    contracts: list[Mapping[str, object]] = []
    for map_key in ("callExpDateMap", "putExpDateMap"):
        exp_map = body.get(map_key) or {}
        for strikes in exp_map.values():
            for contract_list in strikes.values():
                contracts.extend(contract_list)
    return contracts


class AbsentMarker(NamedTuple):
    """One absence-marker gap row for a chunk the chunker gave up on.

    ``window_start`` and ``window_end`` are the failed range's ISO dates, the end ``None``
    on the open tail. ``error_class`` is that window's own failure class. ``expiration_date``
    names one missing expiration when the chunker could read it off the journal's latest
    prior durable batch. It is ``None`` on the per-window marker, the fallback when no prior
    batch exists, none of its expirations fall inside the failed range, or reading it raised
    (marketlake #548). Either way every vendor column stays null, so the marker is the
    design's single exception to the all-columns-null gap row only in ``expiration_date``.
    """

    window_start: str
    window_end: str | None
    error_class: str
    expiration_date: str | None


def _window_bounds(
    windows: Sequence[tuple[date | str, date | str | None]],
) -> list[tuple[str, str | None]]:
    """The plan windows as ISO date bounds, the open tail's end left ``None``."""
    return [(_day_str(start), None if end is None else _day_str(end)) for start, end in windows]


def _window_holding(
    exp_iso: str, bounds: Sequence[tuple[str, str | None]]
) -> tuple[str | None, str | None]:
    """The plan window whose inclusive date range holds an expiration, or nulls.

    The windows tile the date line from the session date, so at most one matches, and the
    open tail matches anything on or after its start. ISO dates compare as text, so no date
    parsing is needed. An expiration no window holds, one dated before the session date,
    leaves both bounds null.
    """
    for start, end in bounds:
        if exp_iso >= start and (end is None or exp_iso <= end):
            return start, end
    return None, None


def chains_data_batch(
    body: Mapping[str, object],
    *,
    ticker: str,
    snap_ts: str | datetime,
    fetch_ts: str | datetime,
    fetch_end_ts: str | datetime | None = None,
    suspect: bool = False,
    close_tag: str | None = None,
    session_phase: str | None = None,
    windows: Sequence[tuple[date | str, date | str | None]] = (),
    absent_markers: Sequence[AbsentMarker] = (),
) -> pa.RecordBatch:
    """Build a chains data batch from one chain response body.

    One row per contract. Known contract fields land in typed columns. Any unrecognized
    contract field lands in ``extra`` as JSON. The parser fails open, so a new vendor
    field never drops a cycle.

    ``vendor_quote_ts`` is per contract, derived from that contract's ``quoteTimeInLong``
    epoch-millisecond stamp. The top-level ``underlying`` block is null on a real Schwab
    chain even when the underlying quote is requested, so there is no single chain-level
    quote time to stamp. The underlying price for IV inversion still arrives, in the
    top-level ``underlyingPrice`` scalar, captured through the header map. The
    ``optionDeliverablesList`` is JSON-encoded into ``option_deliverables_list``.

    The chain-level header fields repeat on every row: the rates, the underlying price,
    the entitlement flag, and the truncation-and-count fields. The truncation flag and the
    contract count are recomputed from the reassembled rows, never read from ``body``. So a
    windowed chain reports its own captured contract count and whether any window was given
    up, not one window response's header figures. The other four are the vendor's own
    values, so a value one of their columns refuses routes into ``extra`` under ``chain``
    rather than costing the cycle, while a refusal in either recomputed column is this
    code's bug and still fails the row. The other timestamps are the caller's,
    stamped from the injected clock. ``fetch_end_ts`` is when the response landed, the
    request end, so the round-trip is ``fetch_end_ts`` minus ``fetch_ts``.

    ``windows`` is the session's concrete plan, the ``(from_date, to_date | None)`` list
    from ``ChainPlan.windows_for``. Each data row carries ``window_start`` and
    ``window_end``, the plan window whose range holds the contract's expiration date. That
    is the plan window, never a split sub-range, because the nightly re-tune groups rows by
    it. The empty default leaves both null, the one-shot whole-chain case.

    ``absent_markers`` supports the capture chunker's partial snapshot. When a chain is
    fetched by date windows and one window fails, that window's contracts are absent from
    ``body``. Rather than lose the whole chain to a gap, the chunker hands one
    ``AbsentMarker`` per gap row here. The chunker names the missing expirations by reading
    the ticker's latest prior durable chains batch off the journal, keeping those inside the
    failed range and dated on or after the session date, one marker each. With no prior
    batch, none of its expirations inside the range, or a read of it that raised, it hands
    one per-window marker instead, its ``expiration_date`` null. Every marker becomes one
    gap row in this same batch: ``row_kind`` gap, ``error_class`` the window's own class,
    ``window_start`` and ``window_end`` the failed range, ``expiration_date`` as the marker
    says, and every other vendor column null. So one segment carries the captured contracts
    and the absence markers together, and no failed window loses its class. The default
    empty sequence is the ordinary whole-chain case.
    """
    header = {column: body.get(vendor) for vendor, column in _CHAINS_HEADER_MAP.items()}
    bounds = _window_bounds(windows)
    stamps = {
        "snap_ts": _iso(snap_ts),
        "fetch_ts": _iso(fetch_ts),
        "fetch_end_ts": _iso(fetch_end_ts),
        "ticker": ticker,
        "row_kind": ROW_KIND_DATA,
        "error_class": None,
        "suspect": suspect,
        "close_tag": close_tag,
        "session_phase": session_phase,
        "schema_version": SCHEMA_VERSION,
    }
    rows: list[dict[str, object]] = []
    for contract in _iter_contracts(body):
        row: dict[str, object] = dict(stamps)
        row.update(header)
        # The quote time is consumed into the stamp, so it is normally held out of the
        # overflow. A value the transform refuses consumed nothing, so the exclusion stops
        # applying for this row: the stamp lands null and the vendor's own value overflows
        # under its own name, the signature a reader already knows means the column refused.
        quote_time = contract.get(_CHAINS_QUOTE_TS_FIELD)
        known = _CHAINS_CONTRACT_KNOWN
        try:
            row["vendor_quote_ts"] = _epoch_ms_to_iso(quote_time)
        except UnfitEpochError:
            row["vendor_quote_ts"] = None
            known = _CHAINS_CONTRACT_KNOWN - _CHAINS_CONTRACT_CONSUMED
        for vendor, column in _CHAINS_CONTRACT_MAP.items():
            if vendor in contract:
                row[column] = contract[vendor]
        deliverables = contract.get(_CHAINS_DELIVERABLES_FIELD)
        if deliverables is not None:
            row[_CHAINS_DELIVERABLES_COLUMN] = json.dumps(deliverables, sort_keys=True)
        row[EXTRA_COLUMN] = _extra_json(contract, known)
        # The fetch provenance: the plan window holding this contract's expiration date.
        # The vendor's expiration is an ISO datetime, so its date part is the key.
        expiration = contract.get("expirationDate")
        if expiration is not None and bounds:
            row["window_start"], row["window_end"] = _window_holding(
                str(expiration).split("T")[0], bounds
            )
        rows.append(row)
    # number_of_contracts and is_chain_truncated describe the whole stored chain, not any
    # single response, so recompute them from the reassembled rows. The count is the
    # contract rows actually captured. Truncation is the vendor's own flag on a one-shot
    # chain, or, on a windowed chain, whether any window was given up and marked absent
    # below. Both override the header value, which on a windowed chain came from one
    # window's response and describes only that window.
    contract_count = len(rows)
    truncated = bool(header["is_chain_truncated"]) or bool(absent_markers)
    for row in rows:
        row["number_of_contracts"] = contract_count
        row["is_chain_truncated"] = truncated
    for window_start, window_end, error_class, expiration_date in absent_markers:
        # One absence-marker gap row. Every vendor column stays null except expiration_date,
        # set only when the chunker could name the missing expiration off the journal. The
        # failed range rides window_start and window_end. suspect and close_tag ride the same
        # values as the data rows so the whole snapshot tags consistently.
        rows.append(
            {
                "snap_ts": _iso(snap_ts),
                "fetch_ts": _iso(fetch_ts),
                "fetch_end_ts": _iso(fetch_end_ts),
                "vendor_quote_ts": None,
                "ticker": ticker,
                "row_kind": ROW_KIND_GAP,
                "error_class": error_class,
                "suspect": suspect,
                "close_tag": close_tag,
                "session_phase": session_phase,
                "schema_version": SCHEMA_VERSION,
                "expiration_date": expiration_date,
                "window_start": window_start,
                "window_end": window_end,
                EXTRA_COLUMN: None,
            }
        )
    return _batch(CHAINS_SURFACE, rows)


def quote_cusip(envelope: Mapping[str, object]) -> object | None:
    """Schwab's CUSIP for one quote envelope, or ``None`` if absent.

    The CUSIP is a sibling of the ``quote`` block on the per-symbol envelope, not inside
    it. Schwab places it either as a top-level ``cusip`` field or inside a ``reference``
    block, so this checks both. It is captured raw under the vendor-verbatim rule so a
    later enrichment can resolve the instrument's FIGI from it. It is never a join key.
    """
    if "cusip" in envelope:
        return envelope["cusip"]
    reference = envelope.get("reference")
    if isinstance(reference, Mapping):
        return reference.get("cusip")
    return None


def _project_quote_envelope(envelope: Mapping[str, object]) -> tuple[dict[str, object], str | None]:
    """Project one per-symbol quote envelope into typed columns plus namespaced overflow.

    Each captured block is projected against its own sub-dict through its own map, so the
    colliding names in the ``quote`` and ``extended`` blocks (``lastPrice`` and friends)
    land in separate columns. A field a block's map does not name, and that the block does
    not consume, overflows into ``extra`` under that block's key, so drift in any block
    surfaces without key collision and ``extra`` stays empty in steady state. The
    envelope-level ``realtime`` flag and the ``cusip`` are captured too. Both belong to no
    block, so a value either column refuses routes under ``envelope`` rather than a block
    key, per ``extra_paths``. Anything else on the envelope, like ``assetMainType`` or the
    ``reference`` block beyond the CUSIP, is neither captured nor overflowed.
    """
    columns: dict[str, object] = {}
    overflow: dict[str, dict[str, object]] = {}
    for block_key, field_map, consumed in _QUOTE_BLOCK_SPECS:
        block = envelope.get(block_key)
        if not isinstance(block, Mapping):
            continue
        for vendor, column in field_map.items():
            if vendor in block:
                columns[column] = block[vendor]
        known = set(field_map) | consumed
        if _QUOTE_TS_FIELD in consumed and _epoch_refused(block.get(_QUOTE_TS_FIELD)):
            known -= {_QUOTE_TS_FIELD}
        rest = {key: value for key, value in block.items() if key not in known}
        if rest:
            overflow[block_key] = rest
    if "realtime" in envelope:
        columns["realtime"] = envelope["realtime"]
    cusip = quote_cusip(envelope)
    if cusip is not None:
        columns["cusip"] = cusip
    extra = json.dumps(overflow, sort_keys=True) if overflow else None
    return columns, extra


def quotes_data_batch(
    envelope: Mapping[str, object],
    *,
    ticker: str,
    snap_ts: str | datetime,
    fetch_ts: str | datetime,
    fetch_end_ts: str | datetime | None = None,
    vendor_quote_ts: str | datetime | None,
    suspect: bool = False,
    close_tag: str | None = None,
    session_phase: str | None = None,
) -> pa.RecordBatch:
    """Build a one-row quotes batch from one ticker's per-symbol quote envelope.

    The batched quote sampler splits the vendor's response per ticker and hands this
    builder that ticker's whole envelope: the ``quote``, ``fundamental``, ``regular``,
    and ``extended`` blocks, the ``realtime`` flag, and the CUSIP. Each block is projected
    through its own map into distinctly-named columns, so a name shared by the ``quote``
    and ``extended`` blocks lands in both its columns, never overwriting the other. The
    quote time is carried in ``vendor_quote_ts``. A field a captured block's map does not
    name overflows into ``extra`` under that block's key, so ``extra`` stays empty in
    steady state and drift in any block still surfaces. The two envelope fields belong to
    no block, so a value either column refuses routes under ``envelope``. ``fetch_end_ts``
    is the request-end stamp, the pair to ``fetch_ts`` for round-trip.
    """
    row: dict[str, object] = {
        "snap_ts": _iso(snap_ts),
        "fetch_ts": _iso(fetch_ts),
        "fetch_end_ts": _iso(fetch_end_ts),
        "vendor_quote_ts": _iso(vendor_quote_ts),
        "ticker": ticker,
        "row_kind": ROW_KIND_DATA,
        "error_class": None,
        "suspect": suspect,
        "close_tag": close_tag,
        "session_phase": session_phase,
        "schema_version": SCHEMA_VERSION,
    }
    columns, extra = _project_quote_envelope(envelope)
    row.update(columns)
    row[EXTRA_COLUMN] = extra
    return _batch(QUOTES_SURFACE, [row])


def bars_rows(
    body: Mapping[str, object],
    *,
    ticker: str,
    freq: str,
    instrument_id: int | None,
    fetch_ts: str | datetime,
    fetch_end_ts: str | datetime | None,
    window_start: str | datetime,
    window_end: str | datetime,
    extended_hours: bool | None,
) -> list[dict[str, object]]:
    """One row mapping per candle the response carries, with the refused stamps dropped.

    This is the row builder the bars schema above was pinned for. It stops one step short of
    a record batch, because what the partition holds is decided between the two: the sweep
    drops the candles that belong to another session, measures the span the survivors cover,
    and only then asks :func:`bars_data_batch` for the batch. A builder that went straight to
    a batch would put the gate after the table it is meant to keep from being written.

    **A candle whose stamp the epoch transform refuses does not become a row.** ``bar_ts`` is
    the one non-null column in this module, and ``pq.write_table`` refuses a table rather than
    a row, so a single null stamp would cost the whole partition's write. The chains trade of
    nulling the stamp and overflowing the raw value under its vendor name is unavailable here
    for that reason, which the comment above ``_BARS_CANDLE_TS_FIELD`` states. The candle is
    dropped instead.

    The price is named rather than hidden. A candle at an edge of the window takes that
    minute's coverage with it, and the span check that runs next reads short coverage without
    being able to say the cause was an unreadable stamp. Failing the whole fetch on one
    refused stamp was the alternative, and it costs a session's bars to save a minute of them.

    **The response's own fields take no column and none overflows.** ``symbol``, ``empty``,
    ``previousClose`` and ``previousCloseDate`` are response-level rather than per-candle, so
    ``_BARS_BODY_KNOWN`` names them and they are dropped. A response-level field outside that
    set overflows onto every row, which is the fail-open rule the other two surfaces follow,
    and it is the loud outcome: ``extra`` non-null across a whole partition is the drift
    signature, where a silent drop is nothing a reader could ever notice.

    A name used at both levels overflows under the candle's value, because the row is a
    candle's row. Each level is still measured against its own known-set, so a response-level
    ``volume`` and a candle-level ``symbol`` both overflow rather than one of them being read
    against the wrong set and dropped.

    Every other value is the caller's. ``instrument_id`` is resolved per ticker-day and stays
    nullable, so a row whose ticker the master cannot place still lands. The window pair and
    the flag are the request's, recorded so the fetch is reversible.
    """
    candles = body.get("candles")
    listed = (
        list(candles)
        if isinstance(candles, Sequence) and not isinstance(candles, (str, bytes))
        else []
    )
    response = {key: value for key, value in body.items() if key != "candles"}
    stamps: dict[str, object] = {
        "fetch_ts": _iso(fetch_ts),
        "fetch_end_ts": _iso(fetch_end_ts),
        "ticker": ticker,
        "instrument_id": instrument_id,
        "freq": freq,
        "window_start": _iso(window_start),
        "window_end": _iso(window_end),
        "extended_hours": extended_hours,
        "schema_version": SCHEMA_VERSION,
    }
    rows: list[dict[str, object]] = []
    for candle in listed:
        if not isinstance(candle, Mapping):
            continue
        try:
            bar_ts = _epoch_ms_to_iso(candle.get(_BARS_CANDLE_TS_FIELD))
        except UnfitEpochError:
            continue
        if bar_ts is None:
            # An absent stamp is the vendor sending nothing rather than sending something
            # unusable, and it costs the row for the same reason a refused one does.
            continue
        row: dict[str, object] = dict(stamps)
        row["bar_ts"] = bar_ts
        for vendor, column in _BARS_CANDLE_MAP.items():
            if vendor in candle:
                row[column] = candle[vendor]
        # Each level is measured against its own known-set. The response's unrecognized
        # fields land first and the candle's overwrite them on a name collision, because the
        # row is a candle's row and the collision would otherwise report the response's value
        # under a name the candle also used.
        overflow = {key: value for key, value in response.items() if key not in _BARS_BODY_KNOWN}
        overflow.update(
            {key: value for key, value in candle.items() if key not in _BARS_CANDLE_KNOWN}
        )
        row[EXTRA_COLUMN] = json.dumps(overflow, sort_keys=True) if overflow else None
        rows.append(row)
    return rows


def bars_data_batch(rows: Sequence[Mapping[str, object]]) -> pa.RecordBatch:
    """One bars record batch from the rows the sweep decided to land.

    Separate from :func:`bars_rows` so the gate sits between the two. Bars carry no
    ``row_kind``, so no row here is a data row by ``_batch``'s reckoning and nothing routes
    into ``extra``: a candle field whose value its column refuses fails the batch rather than
    landing nulled. That is the right refusal on this surface. Routing exists to keep a
    perishable capture minute when a vendor retypes a field, and a bars partition is
    re-fetchable from a ~30-day lookback, so the loud failure costs a re-run rather than the
    measurement.
    """
    return _batch(BARS_SURFACE, list(rows))


def gap_batch(
    surface: str,
    *,
    ticker: str,
    snap_ts: str | datetime,
    error_class: str,
    fetch_ts: str | datetime | None = None,
    fetch_end_ts: str | datetime | None = None,
    suspect: bool = False,
    close_tag: str | None = None,
    session_phase: str | None = None,
) -> pa.RecordBatch:
    """Build a one-row gap batch for a missed minute.

    A gap row is the surface schema with every vendor column null. It carries its
    missed minute in ``snap_ts`` and the reason in ``error_class``. It holds no market
    data. The missed sample is gone forever. The row records the absence so a hole is
    never inferred. ``fetch_ts`` is optional, since a gap for a dead daemon has no
    fetch at all. ``fetch_end_ts`` is optional too, and set for a failed fetch so the
    round-trip to the failure is measurable. There is no vendor quote, so
    ``vendor_quote_ts`` is always null. Every vendor column is null on a gap by
    construction: the row sets only the stamps and provenance below, and the batch
    builder fills each schema column the row omits with null. So the prices, greeks,
    ``open_interest``, ``volume``, ``realtime``, ``cusip``, and the whole fundamental,
    regular, and extended blocks are all null, per surface, without being enumerated here.
    """
    row: dict[str, object] = {
        "snap_ts": _iso(snap_ts),
        "fetch_ts": _iso(fetch_ts),
        "fetch_end_ts": _iso(fetch_end_ts),
        "vendor_quote_ts": None,
        "ticker": ticker,
        "row_kind": ROW_KIND_GAP,
        "error_class": error_class,
        "suspect": suspect,
        "close_tag": close_tag,
        "session_phase": session_phase,
        "schema_version": SCHEMA_VERSION,
        EXTRA_COLUMN: None,
    }
    return _batch(surface, [row])


def gap_rows(
    surface: str,
    *,
    ticker: str,
    slots: Sequence[datetime],
    error_class: str,
    session_phase_at: Callable[[datetime], str | None] | None = None,
) -> pa.RecordBatch:
    """Build one gap batch covering many missed minutes, one row per slot.

    ``gap_batch`` is the single-minute form. A dead daemon leaves whole sessions
    missing, and a regular session is 406 capture slots, so building one batch per
    minute would put 406 record batches and 406 message headers in a segment that holds
    one fact per row. This builds one batch instead, with the same all-columns-null rule
    by construction.

    ``session_phase_at`` names the phase of a past slot, because a marker for a minute
    after the equity close carries the same ``session_phase`` a captured row would have
    carried. Passing nothing leaves every phase null.
    """
    rows = [
        {
            "snap_ts": _iso(slot),
            "fetch_ts": None,
            "fetch_end_ts": None,
            "vendor_quote_ts": None,
            "ticker": ticker,
            "row_kind": ROW_KIND_GAP,
            "error_class": error_class,
            "suspect": False,
            "close_tag": None,
            "session_phase": None if session_phase_at is None else session_phase_at(slot),
            "schema_version": SCHEMA_VERSION,
            EXTRA_COLUMN: None,
        }
        for slot in slots
    ]
    return _batch(surface, rows)


def absent_series_rows(
    surface: str,
    *,
    ticker: str,
    slot: datetime,
    expirations: Sequence[str],
    error_class: str,
    close_tag: str | None = None,
    session_phase: str | None = None,
) -> pa.RecordBatch:
    """Build one gap batch naming several absent expirations, one row per series.

    ``gap_rows`` is the many-minutes form, one row per missed slot. This is the
    many-series form: one slot, one row per expiration that slot should have carried and
    did not. The close+5 guard writes it when the fill came back short of the day's
    intraday chain, so a series the vendor stopped offering is a row rather than a hole.

    Every vendor column stays null except ``expiration_date``, which is the same single
    exception the capture chunker's own absence markers make. ``window_start`` and
    ``window_end`` stay null on purpose. Those name the date range a *fetch* gave up on,
    and these rows exist for series whose window was fetched successfully. A reader can
    tell the two apart by that alone, and by the error class each carries.

    Chains only. An expiration is a chains-schema column, so naming one on another
    surface is a programming error rather than a field to drop quietly.
    """
    if surface != CHAINS_SURFACE:
        raise ValueError(f"an absent-series marker names an expiration, so not {surface!r}")
    rows = [
        {
            "snap_ts": _iso(slot),
            "fetch_ts": None,
            "fetch_end_ts": None,
            "vendor_quote_ts": None,
            "ticker": ticker,
            "row_kind": ROW_KIND_GAP,
            "error_class": error_class,
            "suspect": False,
            "close_tag": close_tag,
            "session_phase": session_phase,
            "schema_version": SCHEMA_VERSION,
            "expiration_date": expiration,
            "window_start": None,
            "window_end": None,
            EXTRA_COLUMN: None,
        }
        for expiration in expirations
    ]
    return _batch(surface, rows)


# -- segment paths -----------------------------------------------------------


def _day_str(day: date | str) -> str:
    return day.isoformat() if isinstance(day, date) else str(day)


def segment_path(
    lake_root: Path | str,
    surface: str,
    ticker: str,
    day: date | str,
    start_ts: str,
    pid: int,
) -> Path:
    """The on-disk path for a segment. It mirrors the fixture-lake convention exactly.

    The path is ``journal/date=D/surface=S/ticker=T/seg-<start_ts>-<pid>.arrows``.
    The ``start_ts`` is a second-or-finer stamp the writer chooses. A capture cycle
    stamps the clock reading it started at, and a marker writer stamps a minute it marks
    or, for the close+5 guard, the day's close+5 deadline. The ``pid`` is the writer
    process id. Writers in one process stay apart by what they stamp, which the design
    doc's "Minutely mechanics" section explains, and the pid keeps a manual re-run or a
    crash-loop restart from colliding with a live segment by accident.

    This is the ``lake_root``-argument spelling of ``LakePaths.segment_path``. It
    delegates there, so the two can never drift apart.
    """
    return LakePaths(lake_root).segment_path(surface, ticker, day, start_ts, pid)


def segment_dir(lake_root: Path | str, surface: str, ticker: str, day: date | str) -> Path:
    """The directory holding one surface, ticker, and day's segments.

    ``segment_path`` names one file inside it. A reader that wants every segment for a
    ticker-day asks for the directory instead. Both defer to ``LakePaths``, so the
    layout is spelled in one place.
    """
    return LakePaths(lake_root).segment_dir(surface, ticker, day)


# -- the writer --------------------------------------------------------------


class _WriteAll:
    """The file handle pyarrow writes a segment through, which writes every byte or raises.

    pyarrow ignores the count a handle's ``write`` returns, so a short write, which the
    kernel makes when a file reaches its size limit or a disk fills, left a batch torn
    while ``write_cycle`` returned and counted it durable (marketlake #769). This loops
    until the whole buffer is written and raises when a write takes nothing. pyarrow only
    calls ``write`` and reads ``closed`` on the handle, and the end-of-stream marker goes
    through it too.

    Opening the file buffered is not the same repair. ``PythonFile.flush`` does not flush
    the handle under it, so the durability flush would run with bytes still in memory.
    """

    def __init__(self, raw) -> None:
        self._raw = raw

    def write(self, data) -> int:
        view = memoryview(data).cast("B")
        total = len(view)
        done = 0
        while done < total:
            written = self._raw.write(view[done:])
            if not written:
                raise OSError(f"a segment write took 0 of the {total - done} bytes left")
            done += written
        return total

    @property
    def closed(self) -> bool:
        return self._raw.closed


def _fsync_directory(directory: Path) -> None:
    """Make a directory's entries durable, with plain ``os.fsync`` on every platform.

    macOS's ``F_FULLFSYNC`` does not apply to a directory. This matches how SQLite and
    Postgres persist directory entries.
    """
    dir_fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)


def _discard(path: Path, close: Callable[[], None]) -> None:
    """Close a segment that holds nothing durable, remove it, and make the removal durable.

    It never raises, so the failure that called it is the one the caller sees. A close that
    fails is ignored, and the removal still runs. A removal that fails leaves the file
    where it is, the way it was before this cleanup existed.
    """
    try:
        close()
    except Exception:  # noqa: BLE001 - the original failure is the one to report
        pass
    try:
        path.unlink()
    except Exception:  # noqa: BLE001 - a file that will not go stays, as it always did
        return
    try:
        _fsync_directory(path.parent)
    except Exception:  # noqa: BLE001 - the file is gone either way, so nothing to undo
        pass


class SegmentWriter:
    """A one-session writer for a single Arrow IPC segment.

    It creates the file exclusively, appends one record batch per cycle, and makes
    each cycle durable before returning. A clean close writes the end-of-stream
    marker. The segment is never re-opened for append. Use it as a context manager so
    the marker lands after every write that finished.

    A write that raises an ``Exception`` before any batch was durable removes the file
    (marketlake #769). What it left could be empty, a torn header that makes every reader
    refuse the surface and ticker for the day, or a torn batch that reads as no rows, and
    none of those holds a row. Removing it leaves the path free for the capture cycle's
    gap row, and for startup gap marking after a restart. A failure while the writer is
    being built does the same, whatever was raised, because that file is empty. A
    ``BaseException`` such as ``KeyboardInterrupt`` raised by a write keeps the file. Python
    raises a pending interrupt just after the durability flush returns and before the count
    of durable flushes moves, so the file it interrupts almost always holds a complete
    batch. For the same reason a write that raises after an earlier write raised keeps the
    file, since the interrupted batch may be whole on disk while the count still reads 0. A
    failure of the exclusive create itself never removes anything, because the path may be
    another writer's durable segment. After a removal the writer counts as closed, and a
    later ``write_cycle`` raises ``ValueError``.

    Where an earlier batch was durable, the file stays, and the marker never lands after
    a write that raised. A write can fail partway through a batch and leave the caller
    running, as a full disk that frees up does. A marker written behind those half-written
    bytes would make the file look finished, and the reader calls a stop inside a finished
    file damage rather than a torn tail (marketlake #552). So ``write_cycle`` records that
    it raised, and ``close`` then closes the file without the marker. The file reads as a
    torn tail, and its complete batches are kept. This is keyed on the write rather than on
    the exception ``__exit__`` receives, because a caller that catches the failure inside
    the ``with`` block leaves ``__exit__`` nothing to see. Every production caller writes
    one batch, so none of them reaches this case. A production caller keeps a file after a
    failure in three cases:

    1. Its batch was durable and its end-of-stream marker then failed, which ``close``
       raises.
    2. The removal itself failed, as on a volume that turned read-only.
    3. An interrupt stopped the write, which keeps the file whatever it holds.
    """

    def __init__(self, path: Path | str, schema: pa.Schema, *, surface: str | None = None) -> None:
        self.path = Path(path)
        self.schema = schema
        self.surface = surface
        # Count the durability flushes. Each cycle adds one, and a clean close adds
        # one more for the end-of-stream marker. Tests read this to prove the
        # per-cycle durability contract holds.
        self.durable_syncs = 0
        self._closed = False
        # Set when a write raised, which keeps ``close`` from writing the marker.
        self._write_failed = False
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # ``O_CREAT | O_EXCL`` makes the create fail loudly if the path already exists.
        # A collision must never truncate durable rows or shadow-append past an EOS. A
        # failure here removes nothing, because the path may be another writer's file.
        fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        self._fd = fd
        file = None
        try:
            # Make the new segment's directory entry durable, so the file itself survives
            # a crash right after creation.
            _fsync_directory(self.path.parent)
            # Unbuffered, so every write reaches the OS before the durability flush.
            file = open(fd, "wb", buffering=0, closefd=True)
            self._file = file
            self._sink = pa.PythonFile(_WriteAll(file), mode="w")
            self._writer = pa.ipc.new_stream(self._sink, schema)
        except BaseException:
            # The file is empty, so nothing is lost by removing it. Closing the file
            # object closes the descriptor once it owns it, and before that the
            # descriptor is closed on its own, so neither leaks.
            _discard(self.path, file.close if file is not None else partial(os.close, fd))
            raise

    @classmethod
    def open(
        cls,
        lake_root: Path | str,
        surface: str,
        ticker: str,
        day: date | str,
        start_ts: str,
        pid: int,
    ) -> SegmentWriter:
        """Open a fresh segment from a lake root and the segment's coordinates.

        The path comes from ``segment_path`` and the schema from the surface. The
        ``pid`` is the caller's, typically ``os.getpid()``.

        A surface outside ``JOURNALED_SURFACES`` is refused. Pinning a schema says what a
        row of that surface is, and it does not say the surface reaches a segment. Bars are
        the case: a bars segment would land under ``journal/date=D/surface=bars/``, which
        compaction walks and then refuses at ``LakePaths.partition_path``, so the failure
        would surface in the nightly sweep rather than at the call that caused it.
        """
        if surface not in JOURNALED_SURFACES:
            raise ValueError(
                f"surface {surface!r} is not journaled. This module journals "
                f"{list(JOURNALED_SURFACES)}."
            )
        return cls(
            segment_path(lake_root, surface, ticker, day, start_ts, pid),
            schema_for(surface),
            surface=surface,
        )

    def write_cycle(self, batch: pa.RecordBatch | pa.Table) -> None:
        """Append one cycle's batch and make it durable.

        The batch's schema must match the segment's, which Arrow enforces. So a quotes
        batch can never land in a chains segment. Durability is the design's success
        point. A cycle counts as captured only after this returns.

        A write that raises an ``Exception`` before any batch was durable, and after no
        earlier write raised, removes the file, and the writer then counts as closed. The
        class docstring says why, and why an interrupt keeps the file.
        """
        if self._closed:
            raise ValueError("cannot write to a closed segment")
        # An earlier write that raised may have left a whole batch the count never reached,
        # as an interrupt just after the flush does, so only the first failure removes.
        failed_before = self._write_failed
        try:
            if isinstance(batch, pa.Table):
                self._writer.write_table(batch)
            else:
                self._writer.write_batch(batch)
            self._flush_durable()
        except BaseException as exc:
            # How many of the batch's bytes reached the file is unknown, so the marker
            # must not follow them. The class docstring says why.
            self._write_failed = True
            if isinstance(exc, Exception) and self.durable_syncs == 0 and not failed_before:
                self._closed = True
                _discard(self.path, self._file.close)
            raise

    def _flush_durable(self) -> None:
        self._sink.flush()
        if F_FULLFSYNC is not None:
            fcntl.fcntl(self._fd, F_FULLFSYNC)
        else:  # pragma: no cover - non-macOS path, exercised on Linux CI, not the dev Mac
            os.fsync(self._fd)
        self.durable_syncs += 1

    def close(self) -> None:
        """Write the end-of-stream marker, make it durable, and close the file.

        After a write that raised over an earlier durable batch, the file is closed
        without the marker, as the class docstring explains. The Arrow writer is left
        unclosed, because closing it is what writes the marker, and it writes nothing once
        the file under it is closed. After a write that removed the file there is nothing
        left to close.

        The marker is tried once. When writing it or making it durable raises, the file is
        still closed and the writer counts as closed, so a second ``close`` does nothing.
        A second try would write the marker again behind the first one's bytes, and the
        reader refuses that as a shadow-append. The file keeps its durable batches.
        """
        if self._closed:
            return
        self._closed = True
        try:
            if not self._write_failed:
                self._writer.close()  # writes the EOS marker
                self._flush_durable()
        finally:
            self._file.close()

    @property
    def closed(self) -> bool:
        return self._closed

    def __enter__(self) -> SegmentWriter:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


# -- the reader --------------------------------------------------------------


class ShadowAppendError(Exception):
    """Raised when bytes follow a segment's end-of-stream marker.

    That is the shadow-append signature. A later writer opened a closed segment and
    appended past the EOS. Standard readers stop at the EOS and never see those rows,
    so the write silently loses data. The reader refuses to bless such a file.
    """

    def __init__(self, path: Path, consumed: int, size: int) -> None:
        self.path = path
        self.consumed = consumed
        self.size = size
        super().__init__(
            f"{path}: {size - consumed} bytes follow the end-of-stream marker (shadow-append)"
        )


class SegmentDamaged(pa.ArrowInvalid):
    """Raised when a segment's bytes were damaged after it was written.

    Two things prove it. A batch that fails Arrow's full validation holds bytes no writer
    produced. A stream that stops early in a file that still ends in its end-of-stream
    marker was finished and then changed, because a power loss cuts a file before its
    marker and a failed write leaves the marker off (see ``SegmentWriter``).

    It is an ``ArrowInvalid``, so every reader that already tells a bad file from an
    absent one catches it unchanged. ``UNUSABLE_SEGMENT`` holds it through ``ValueError``,
    ``_open_failure_kind`` files it ``corrupt``, and the dashboard counts it. Compaction is
    the one reader that must tell it from a torn file, because it reads a stream that fails
    to open as a segment with no durable batch and would drop the rows. It refuses the
    ticker-day instead (marketlake #552).

    What pyarrow raised is kept as ``__cause__``. That class is not a short list: a damaged
    stream has raised ``OSError``, ``ArrowInvalid``, ``ArrowNotImplementedError`` and
    ``SystemError``, and a batch read without validation has crashed the process outright.
    """

    def __init__(self, path: Path, detail: str) -> None:
        self.path = path
        # What failed, without the path, for a record that already names the segment.
        self.detail = detail
        super().__init__(f"{path}: {detail}")


# The eight bytes a clean close writes last: a continuation token and a zero length.
_EOS_MARKER = b"\xff\xff\xff\xff\x00\x00\x00\x00"


def _ends_in_eos(source: pa.NativeFile) -> bool:
    """Whether the source's last eight bytes are the end-of-stream marker.

    ``read_at`` leaves the stream's position alone, so the read after this starts at the
    first byte.
    """
    size = source.size()
    marker = len(_EOS_MARKER)
    return size >= marker and source.read_at(marker, size - marker) == _EOS_MARKER


# What pyarrow raises about a stream's bytes. On a file with no end-of-stream marker, only
# these read as a tear. ``ArrowNotImplementedError`` is an ``ArrowException``.
_BYTE_FAILURES = (pa.ArrowException, OSError)


def _complete_batches(
    path: Path, source: pa.NativeFile
) -> tuple[pa.Schema, list[pa.RecordBatch], bool]:
    """A stream's schema, every complete batch, and whether it ended at a clean EOS.

    A torn tail, from a power loss mid-append, stops the read at the last complete batch.
    The incomplete trailing bytes are dropped, never an error. Every durable cycle ends in a
    full flush, so the last complete batch is exactly what the writer believed it had. The
    flag is ``True`` only when the stream reached its end-of-stream marker.

    A stop is a torn tail only when the file does not end in that marker. A power loss cuts
    the file before the marker lands, and the writer leaves it off after a write that
    raised, so a file that ends in it was finished whole. A stream that fails inside such a
    file was damaged in place, and the read raises ``SegmentDamaged`` rather than returning
    the batches before the failure. Returning them would read a captured minute as an
    empty segment, which startup gap-marking then marks as missing and nothing notices.

    Every batch is validated in full before it is kept, and a failure raises
    ``SegmentDamaged`` whatever the file ends in. A damaged batch can decode without error
    and then raise ``SystemError`` or crash the process when a column is read, and only the
    full validation catches it. The cheap one left 49 of 51 crashing flips in place.

    On a file that ends in the marker, whatever the stream raises is caught, not a list of
    classes, because each list tried so far has missed a member, and it becomes
    ``SegmentDamaged``. Misfiling a failure there is loud, since every reader refuses the
    segment. On a file that does not end in it, only what pyarrow raises about the bytes is
    caught: an ``ArrowException`` or an ``OSError``. A failure at the open becomes
    ``ArrowInvalid``, which compaction reads as a segment torn before its first batch, and a
    failure after it is the torn tail. Both of those drop rows without a word, so anything
    else, a programming error for one, propagates rather than reading a durable batch as
    torn. ``MemoryError`` propagates from either kind of file, because running out of memory
    says nothing about the bytes. The source is opened by the caller, outside this, so a
    missing file still raises ``FileNotFoundError`` and a refused one ``PermissionError``.
    ``read_segment`` opens a memory map, and ``lake.unsealed`` a buffer over bytes it has
    already read.
    """
    finished = _ends_in_eos(source)
    try:
        reader = pa.ipc.open_stream(source)
    except MemoryError:
        raise
    except Exception as exc:
        if finished:
            raise SegmentDamaged(path, f"the stream will not open: {exc!r}") from exc
        if not isinstance(exc, _BYTE_FAILURES):
            raise
        raise pa.ArrowInvalid(f"{path}: the stream will not open: {exc!r}") from exc
    batches: list[pa.RecordBatch] = []
    while True:
        try:
            batch = reader.read_next_batch()
        except StopIteration:
            return reader.schema, batches, True
        except MemoryError:
            raise
        except Exception as exc:
            if finished:
                raise SegmentDamaged(
                    path, f"the stream stopped inside a finished file: {exc!r}"
                ) from exc
            if not isinstance(exc, _BYTE_FAILURES):
                raise
            return reader.schema, batches, False
        try:
            batch.validate(full=True)
        except MemoryError:
            raise
        except Exception as exc:
            raise SegmentDamaged(path, f"a batch failed validation: {exc!r}") from exc
        batches.append(batch)


def read_segment(path: Path | str) -> pa.Table:
    """Read a segment to its last complete record batch.

    Three cases, matching the design's durability model.

    1. A cleanly closed segment reads fully, up to its end-of-stream marker.
    2. A torn tail, from a power loss mid-append, reads up to the last complete batch.
       The incomplete trailing bytes are dropped, not an error. Every durable cycle
       ends in a full flush, so the last complete batch is exactly what the writer
       believed it had. A file that still ends in its end-of-stream marker is not torn,
       so a stream that stops inside one raises ``SegmentDamaged`` instead.
    3. Bytes after the end-of-stream marker are a shadow-append and raise loudly.

    Every batch is fully validated before it is returned, and one that fails raises
    ``SegmentDamaged``. ``_complete_batches`` carries both rules.
    """
    path = Path(path)
    with pa.memory_map(str(path), "rb") as source:
        schema, batches, clean_eos = _complete_batches(path, source)
        if clean_eos and source.tell() < source.size():
            raise ShadowAppendError(path, source.tell(), source.size())
    return pa.Table.from_batches(batches, schema=schema)


# What makes a segment unusable rather than absent, for a reader asking what it holds.
# Four things go wrong and they all mean one thing to the caller. The file will not open,
# which is an ``OSError``. The stream is malformed, which pyarrow raises as
# ``ArrowInvalid``, itself a ``ValueError``. That covers damage too: whatever a damaged
# stream raises, ``ArrowNotImplementedError`` included, reaches here as ``SegmentDamaged``,
# an ``ArrowInvalid``, and a stream that stops inside a finished file is damage rather than
# the torn tail it used to read as. Bytes sit past the end-of-stream marker, which
# is a ``ShadowAppendError``. Or the segment opens cleanly and its schema has drifted, so
# the column asked of it is gone, a ``KeyError``, or holds a value the parse refuses, a
# ``TypeError`` or a ``ValueError``.
#
# Drift is the case worth spelling out, because it does not look like a read failure. A
# segment written before a schema change reads back perfectly and then answers the wrong
# question. A reader that let that raise would take the daemon down from inside a hook
# nothing guards, which is what #100 was.
#
# Every case here means the same thing to a reader deciding whether to act: the file exists
# and cannot be trusted to say what it holds. That is never the same as the file not being
# there, which is why these land in ``unreadable`` rather than reading as an absent minute.
# They do not all mean the same thing to an operator, so each one is carried with its own
# kind below.
UNUSABLE_SEGMENT = (OSError, ShadowAppendError, KeyError, TypeError, ValueError)

# Why a segment could not be used. The first four names are ``dashboard.SegmentHealth``'s,
# reused rather than renamed so the panel and the readers under it name one failure one way.
SEGMENT_VANISHED = "vanished"  # listed and then gone, a seal landing mid-read
# the bytes will not open or are damaged: a torn header, no Arrow stream, or SegmentDamaged
SEGMENT_CORRUPT = "corrupt"
SEGMENT_SHADOW_APPEND = "shadow_append"  # bytes follow the end-of-stream marker
SEGMENT_DRIFTED = "drifted"  # it opened, and the column asked of it is gone or retyped
SEGMENT_UNPARSEABLE = "unparseable"  # the column is the right type and a value is not usable

# ``unparseable`` is the fifth because the panel already draws this line and drawing it
# differently here would be the conflation this reader exists to end, one layer down. A
# ``snap_ts`` column that is still ``string`` and holds ``the third minute`` is neither a
# missing field nor a retyped one, which is what the design's schema policy pages on, so the
# panel counts exactly that input under ``unparseable_stamp_rows`` and asserts it is not a
# drifted row. Folding it into ``drifted`` here would have a garbage value fire a severity-5
# ``Schema drift: retyped`` page while the panel beside it reported no drift on the same file.
# The panel counts rows and this counts segments, so the granularity differs and the line
# between the two meanings does not.

# The order a breakout prints in. Drift leads because it is the kind the design pages on,
# then the two other ways a payload can be wrong, then the two about the file itself. A
# fixed order makes the line independent of which segment happened to fail first, so two
# lakes with the same damage read alike.
_SEGMENT_KIND_ORDER = (
    SEGMENT_DRIFTED,
    SEGMENT_UNPARSEABLE,
    SEGMENT_SHADOW_APPEND,
    SEGMENT_CORRUPT,
    SEGMENT_VANISHED,
)


class UnusableSegment(NamedTuple):
    """One segment that could not be used, and why.

    The reason used to stop here. Both readers below knew it at the moment they caught it
    and returned a bare path, so every caller could report was a count. Schema drift then
    read the same as a disk error, and the design asks for a page on the one and not on the
    other. Carrying the kind with the path is what lets a producer tell them apart.
    """

    path: Path
    kind: str


def _open_failure_kind(exc: BaseException) -> str:
    """Which kind an open-stage failure is.

    Only the open stage calls this. The stage a failure came from decides the kind rather
    than the exception's type, because the types overlap and would misfile both directions.
    ``pa.ArrowInvalid`` is a ``ValueError``, so a torn header and an unparseable stamp
    arrive as one type. A ``snap_ts`` retyped to a real timestamp raises a plain
    ``TypeError`` from ``datetime.fromisoformat``, not ``pa.ArrowTypeError``, so keying
    drift on the pyarrow type would file the very case the schema policy pages on as a
    corrupt file. Where it raised carries no such ambiguity: a failure to open the file is
    about its bytes, and a failure after it opened is about its schema.
    """
    if isinstance(exc, FileNotFoundError):
        return SEGMENT_VANISHED
    if isinstance(exc, ShadowAppendError):
        return SEGMENT_SHADOW_APPEND
    return SEGMENT_CORRUPT


def _parse_failure_kind(exc: BaseException) -> str:
    """Which kind a failure after the open is.

    The file read back, so what is wrong is what it holds. Two of those are the schema and
    one is a single value, and the type separates them cleanly at this stage in a way it
    could not at the open:

    1. ``KeyError`` means the column asked for is gone, a missing known field.
    2. ``TypeError`` means its values came back as the wrong Python type, which is what a
       retyped column does. An ``int64`` or ``timestamp`` ``snap_ts`` reaches
       ``datetime.fromisoformat`` as an ``int`` or a ``datetime`` and is refused on type.
    3. Anything else, in practice a ``ValueError``, means the column is the right type and
       one of its values is not usable. That is not drift, and calling it drift would page
       on a vendor typo as though a field had changed shape.
    """
    if isinstance(exc, KeyError | TypeError):
        return SEGMENT_DRIFTED
    return SEGMENT_UNPARSEABLE


def describe_unusable(entries: Sequence[UnusableSegment]) -> str:
    """A one-line breakout of what could not be read, by kind.

    Reads ``2 unreadable (1 drifted, 1 corrupt)``. The total keeps the wording every caller
    printed before, so a reader who knows the old line reads this one, and the breakout
    after it is the part a drift page subscribes to. An empty set returns an empty string,
    which no caller asks for, since each tests the set first.
    """
    if not entries:
        return ""
    counts = Counter(entry.kind for entry in entries)
    parts = [f"{counts[kind]} {kind}" for kind in _SEGMENT_KIND_ORDER if counts[kind]]
    # A kind outside the five is not possible from the classifiers above. Printing any
    # stray one rather than dropping it keeps the breakout's total equal to the count.
    parts.extend(
        f"{count} {kind}" for kind, count in counts.items() if kind not in _SEGMENT_KIND_ORDER
    )
    return f"{len(entries)} unreadable ({', '.join(parts)})"


class RecordedSet(NamedTuple):
    """The distinct recorded minutes for a ticker-day, and what could not be read."""

    slots: frozenset[datetime]
    unreadable: tuple[UnusableSegment, ...]


def recorded_slots(
    lake_root: Path | str, surface: str, ticker: str, day: date | str
) -> RecordedSet:
    """The distinct set of minutes already recorded for one surface, ticker, and day.

    The hole-aware startup walk asks not "where does the record stop" but "which owed
    minutes are missing", so it needs the whole set of present minutes rather than the
    newest one. Counting every row kind, data and gap alike, makes a lone row, such as the
    close guard's 16:00 marker on an otherwise dark day, one present minute among the
    day's owed set rather than a false frontier that hides the rest.

    It reads the day's journal directory rather than the manifest, because marker
    segments carry no manifest entry.

    A torn tail is safe: each segment reads to its last complete batch. A segment that
    cannot be read at all is a different thing, so its path is returned in
    ``unreadable`` rather than silently dropped. Treating one as absent would let a day
    that really was captured read as dark, and a full session of markers would then be
    written over a record that exists. An empty set with nothing unreadable is the fully
    dark case.
    """
    directory = segment_dir(lake_root, surface, ticker, day)
    if not directory.is_dir():
        return RecordedSet(frozenset(), ())
    snaps: list[datetime] = []
    unreadable: list[UnusableSegment] = []
    for path in sorted(directory.glob("*.arrows")):
        try:
            if path.stat().st_size == 0:
                # Created and never written to, which is absent rather than unreadable.
                # ``SegmentWriter`` opens with ``O_CREAT|O_EXCL`` and fsyncs the directory
                # entry before the first schema bytes, so a process killed in between
                # leaves one of these durably behind, and a ``KeepAlive`` crash loop makes
                # them in quantity. It holds no batches at all, so there is nothing in it
                # to be wrong about and nothing a later writer would duplicate.
                continue
            table = read_segment(path)
        except UNUSABLE_SEGMENT as exc:
            # The file's bytes are the problem. Which of the three it is comes from the
            # exception, since the open stage is where those three are distinguishable.
            unreadable.append(UnusableSegment(path, _open_failure_kind(exc)))
            continue
        try:
            # Parsed inside a try of its own, and into a list before anything is kept, so a
            # segment that fails partway contributes none of its minutes rather than the
            # prefix that happened to parse. What raised here is about what the file holds
            # rather than its bytes, and ``_parse_failure_kind`` says which.
            parsed = [
                datetime.fromisoformat(value)
                for value in table.column("snap_ts").to_pylist()
                if value is not None
            ]
        except UNUSABLE_SEGMENT as exc:
            unreadable.append(UnusableSegment(path, _parse_failure_kind(exc)))
            continue
        snaps.extend(parsed)
    return RecordedSet(frozenset(snaps), tuple(unreadable))


def _is_chains_segment_for(rel: str, ticker: str, on: date | str | None = None) -> bool:
    """Whether a manifest partition path is one of ``ticker``'s chains journal segments.

    A capture-written segment is manifested under its own path,
    ``journal/date=D/surface=chains/ticker=T/seg-<start_ts>-<pid>.arrows``. This matches
    that shape exactly, so a compacted Parquet partition or another surface's segment never
    qualifies.

    Recognizing that shape is ``parse_segment_rel``'s job. It lives beside the builder that
    made the path. What is left here is the question only this reader asks, whether the
    parsed segment names the chains surface and the ticker in hand, and, when ``on`` is
    given, the session date too.
    """
    ref = parse_segment_rel(rel)
    if ref is None or ref.surface != CHAINS_SURFACE or ref.ticker != ticker:
        return False
    return on is None or ref.day == _day_str(on)


class CloseTagRows(NamedTuple):
    """Rows found under one close tag, and the segments that could not be read.

    ``unreadable`` exists for the same reason ``RecordedSet``'s does. A segment that
    cannot be read is not an absent one, and the close+5 guard's output is a claim that
    nothing observed a close. Counting a drifted file as zero rows would let the guard
    make that claim about a close sitting in the file it could not read.
    """

    data: int
    gaps: int
    unreadable: tuple[UnusableSegment, ...]


def close_tag_rows(
    lake_root: Path | str, surface: str, ticker: str, day: date | str, close_tag: str
) -> CloseTagRows:
    """How many data rows and gap rows a ticker-day holds under one ``close_tag``.

    The close+5 guard asks this to decide whether the day's close of record was ever
    observed. Data rows are what it wants: a cycle that ran at the option close and
    failed leaves a tagged gap row, which records the attempt but holds no marks. The
    two counts are returned apart so the caller can tell "never ran" from "ran and
    failed", which read the same to a caller that only asked whether any row exists.

    Every complete batch in every segment counts, so a torn tail is safe. Order does not
    matter here, because the answer is a sum over the whole ticker-day rather than a
    newest-wins lookup. A segment that cannot be read is counted in ``unreadable`` rather
    than as zero
    rows, so the caller can tell "this close was never recorded" from "one of these files
    will not say". The guard treats the second as a reason to stay quiet, because its
    output is a claim about what did not happen.
    """
    directory = LakePaths(lake_root).segment_dir(surface, ticker, day)
    if not directory.is_dir():
        return CloseTagRows(0, 0, ())
    unreadable: list[UnusableSegment] = []
    data = gaps = 0
    for path in sorted(directory.glob("*.arrows"), reverse=True):
        try:
            if path.stat().st_size == 0:
                # Created and never written to, which is absent rather than unreadable.
                # ``SegmentWriter`` opens with ``O_CREAT|O_EXCL`` and fsyncs the directory
                # entry before the first schema bytes, so a process killed in between
                # leaves one of these durably behind, and a ``KeepAlive`` crash loop makes
                # them in quantity. It holds no batches at all, so there is nothing in it
                # to be wrong about and nothing a later writer would duplicate.
                continue
            table = read_segment(path)
        except UNUSABLE_SEGMENT as exc:
            unreadable.append(UnusableSegment(path, _open_failure_kind(exc)))
            continue
        try:
            # The same two stages ``recorded_slots`` keeps apart, for the same reason. The
            # file opened and then answered the wrong question, which is the shape that
            # reads back perfectly and still cannot be trusted.
            tags = table.column("close_tag").to_pylist()
            kinds = table.column("row_kind").to_pylist()
        except UNUSABLE_SEGMENT as exc:
            unreadable.append(UnusableSegment(path, _parse_failure_kind(exc)))
            continue
        for tag, kind in zip(tags, kinds, strict=True):
            if tag != close_tag:
                continue
            if kind == ROW_KIND_DATA:
                data += 1
            else:
                gaps += 1
    return CloseTagRows(data, gaps, tuple(unreadable))


def _expirations_of(batches: list) -> list[str] | None:
    """The expirations of the newest batch that names any, or ``None`` for none.

    Split out so the column reads sit inside the caller's ``UNUSABLE_SEGMENT`` handler. A
    segment whose schema drifted opens cleanly and raises here, on the column, which is
    the shape that took the daemon down in #100.

    A data batch whose ``expiration_date`` is null on every row is walked past rather than
    answered with an empty list. Two shapes reach that. The vendor can send contracts that
    carry no expiration at all, and a vendor that retypes ``expirationDate`` across the
    chain has every contract's value routed into ``extra`` with the column left null.
    Either way the batch names no series. Stopping on it would hand the caller an empty
    answer that reads as this ticker having no expirations, when an older batch knows
    better. That is the same blinding the walk past a gap-only segment exists to prevent.
    """
    for batch in reversed(batches):
        kinds = batch.column(ROW_KIND_COLUMN).to_pylist()
        if ROW_KIND_DATA not in kinds:
            continue
        expirations = batch.column("expiration_date").to_pylist()
        dates = {
            str(exp).split("T")[0]
            for kind, exp in zip(kinds, expirations, strict=True)
            if kind == ROW_KIND_DATA and exp
        }
        if dates:
            return sorted(dates)
    return None


def latest_expirations(
    lake_root: Path | str, ticker: str, *, on: date | str | None = None
) -> list[str] | None:
    """The distinct expiration dates in a ticker's latest prior durable chains batch.

    This is the last-durable-batch read. The capture chunker makes it on its failure path
    to name absence markers without a live lookup, since every successful fetch already
    returned the full expiration set. It is general on purpose: it reads from disk only when
    called, and never reads the wall clock.

    Gap marking does not use this. The hole-aware startup walk needs the whole set of
    minutes already recorded for a ticker-day, counting marker rows as well as data rows,
    so it can subtract them from the minutes the day owed. ``recorded_slots`` is that read.

    The segment is located through the manifest. Capture appends one entry per segment in
    cycle order, keyed by the segment path, so the ticker's chains-segment entries in file
    order are its segments oldest to newest. The read walks them newest first, opens each
    with the Arrow IPC stream reader, and takes every complete batch, so a torn tail is
    safe. The first segment holding a batch that names an expiration wins. That batch's
    ``expiration_date`` values, reduced to their date part and de-duplicated, are the
    result, sorted. Walking back past a newer gap-only segment is what makes this the
    latest *durable data* batch rather than merely the latest segment, so a whole-chain gap
    last minute does not blind the marker. A data batch that names no expiration is walked
    past for the same reason, since it answers the question no better than a gap does.

    ``on`` narrows the walk to one session date. The capture chunker leaves it unset,
    because the expirations it names absent come from whatever batch is latest and a
    chain listed yesterday is still listed today. The close+5 guard sets it, because the
    baseline it compares a fill against is the day's own last loop-captured cycle. A
    cross-day baseline would call a series that expired yesterday missing from today's
    fill, which is a shortfall that cannot be true.

    ``None`` means nothing in scope names an expiration. That covers no manifest, no chains
    segment for the ticker, none on the named date, none of its segments holding a data
    batch, and every data batch leaving the column null. A manifested segment whose file is
    gone is skipped, never an error, and so is one that cannot be read, a damaged one
    included, so the walk reaches the next older batch.
    """
    root = Path(lake_root)
    ordered: dict[str, dict] = {}
    for entry in read_manifest(root):
        rel = entry.get("partition")
        if isinstance(rel, str) and _is_chains_segment_for(rel, ticker, on):
            # Keep insertion at the last occurrence, so a re-recorded segment sorts by its
            # most recent entry while every segment still appears once.
            ordered.pop(rel, None)
            ordered[rel] = entry
    for rel in reversed(list(ordered)):
        path = root / rel
        if not path.exists():
            continue
        try:
            with pa.memory_map(str(path), "rb") as source:
                _schema, batches, _clean_eos = _complete_batches(path, source)
            found = _expirations_of(batches)
        except UNUSABLE_SEGMENT:
            continue
        if found is not None:
            return found
    return None
