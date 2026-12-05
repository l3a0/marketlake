"""Replay partial chain minutes from the request timing files, to judge a paging rule offline.

A chain is fetched in date windows, and a window the vendor refuses costs part of a captured
minute. The partial-loss detector in ``lake.partial_loss`` pages when one chain keeps losing
windows. Its thresholds were chosen by replaying the timing files of 49 sessions (marketlake
#553), and that replay has to run again whenever the thing it measured changes: a new capture
concurrency (marketlake #533), a larger roster, or a proposed threshold. This tool is that
replay, so each run reads the same rules rather than code written again for the occasion.

It reads the timing files ``lake.timing`` writes, ``journal/timing/date=YYYY-MM-DD.jsonl``,
which the nightly backup copies to the bucket under ``lake/journal/timing/``. It reads local
files only. Copy the files down first, and pass the files or a directory holding them. It
writes nothing.

**What a partial minute is.** Every chain request line names its ticker, its minute
(``snap_ts``) and the window it asked for. A ticker-minute is replayed in five steps.

1. Lines are grouped by window, the pair ``window_start`` and ``window_end``.
2. A window that another window of the same minute lies inside is a too-big window that was
   split. Its own line records no class, and its halves decide what it cost, so it is set
   aside.
3. Each remaining window's last attempt decides it, the line with the latest
   ``request_start_ts``. A transient failure is sent once more, so a window can carry two
   lines, and only the second says what landed.
4. A window failed when its last attempt carries an ``error_class``, and succeeded otherwise.
5. The minute is partial when at least one window failed and at least one succeeded. A minute
   whose every window failed is a whole-chain gap, which the watchdog pages, so it is counted
   apart and never as partial.

**How the paging rule is replayed.** Each minute is handed to ``PartialLossDetector`` itself,
as a cycle result holding one chains segment per ticker. The segment's data rows are its
succeeded windows and its gap rows its failed windows, so the detector's own rule decides what
pages: trip at K partial minutes on one chain inside the last W minutes, one page per episode,
and re-arm once the window holds no partial minute or the session date changes. Replaying the
detector rather than a copy of its rule means a change to the detector changes the replay too.
The gap rows a page counts are failed windows, which undercounts the real page, since a
refused window holding several expirations writes one gap row for each.

**Where the timing file and the lake can disagree.** The replay reads requests, and the lake
records windows, so three shapes differ.

1. A window the cycle's bound cut before it was sent has no line, so the replay cannot see it
   fail. A partial minute of that kind reads as complete here.
2. A window the bound cut after one half of a split had landed fails whole in the lake, while
   the replay counts the half that landed.
3. A window that answered with no contract reads as a success here, while the lake counts no
   data row for it.

On the 49 sessions from 2026-09-28 through 2026-12-04, 2026-12-04's replay matched its sealed
partitions: 101 SPY and 99 QQQ partial minutes.

**What it prints.** One row per session and chain, with the partial minutes, the most of them
in any W consecutive minutes, the minutes that failed whole, and the error classes of the
failed windows in its partial minutes. Then one block per rule, naming each session the rule
pages, how many pages, and when the first one fires. Minutes are snap times, so the busiest W
minutes count a stall's skipped slots as minutes without a loss, as the detector does.

Run it by hand::

    python -m lake.partial_replay path/to/timing/ --window 30 --rule 6/30 --rule 5/30

``--window`` sets W for the busiest-minutes column, 30 by default. ``--rule K/W`` is repeated
once per rule to replay, ``6/30`` by default, the detector's defaults. A rule outside the
bounds ``partial_loss.checked_thresholds`` enforces on the daemon is still replayed, so a
shorter window can be judged before anyone proposes it, but a threshold above its window is
refused, since no chain could reach it.
"""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

from lake.calendar import MARKET_TZ
from lake.capture import CycleResult, SegmentOutcome
from lake.journal import CHAINS_SURFACE, ROW_KIND_DATA
from lake.partial_loss import (
    DEFAULT_PAGE_MINUTES,
    DEFAULT_WINDOW_MINUTES,
    PartialLossDetector,
)
from lake.timing import REQUEST_KIND, TIMING_FORMAT_VERSION

# The file name a timing file carries, which a directory argument is searched for.
TIMING_GLOB = "date=*.jsonl"


@dataclass(frozen=True)
class ChainMinute:
    """What one chain's requests in one minute came to.

    ``succeeded`` and ``failed`` count windows after a split's parent is set aside and each
    window's last attempt has decided it. ``classes`` are the failed windows' classes in plan
    order, which is ``window_start`` order, so ``classes[0]`` is the class the lake's segment
    records.
    """

    snap_ts: datetime
    ticker: str
    succeeded: int
    failed: int
    classes: tuple[str, ...]

    @property
    def partial(self) -> bool:
        """At least one window failed and at least one succeeded."""
        return self.failed > 0 and self.succeeded > 0

    @property
    def whole(self) -> bool:
        """Every window failed, which is the watchdog's to page rather than this rule's."""
        return self.failed > 0 and self.succeeded == 0


@dataclass
class ReadStats:
    """Lines the reader set aside, so a short count can be told from a quiet session."""

    unreadable: int = 0
    unknown_version: int = 0


def timing_files(paths: Iterable[Path | str]) -> list[Path]:
    """Every timing file named, a directory standing for the timing files inside it, sorted.

    A path that is neither a file nor a directory raises ``FileNotFoundError``, so a typo
    reads as an error rather than as a lake with no losses.
    """
    found: set[Path] = set()
    for raw in paths:
        path = Path(raw)
        if path.is_dir():
            found.update(path.glob(TIMING_GLOB))
        elif path.is_file():
            found.add(path)
        else:
            raise FileNotFoundError(f"no timing file or directory at {path}")
    return sorted(found)


def chain_requests(files: Iterable[Path], stats: ReadStats | None = None) -> Iterator[dict]:
    """Every chain request line in ``files``, in file order.

    A line that does not parse is counted and skipped, which is how ``lake.timing`` tells a
    reader to treat a torn trailing line. A line of a format version this tool does not know is
    counted and skipped too, since its fields may mean something else.
    """
    stats = stats if stats is not None else ReadStats()
    for path in files:
        with path.open(encoding="utf-8") as handle:
            for raw in handle:
                try:
                    line = json.loads(raw)
                except json.JSONDecodeError:
                    stats.unreadable += 1
                    continue
                if not isinstance(line, dict):
                    stats.unreadable += 1
                    continue
                if line.get("v") != TIMING_FORMAT_VERSION:
                    stats.unknown_version += 1
                    continue
                if line.get("kind") == REQUEST_KIND and line.get("surface") == CHAINS_SURFACE:
                    yield line


# A window as a request names it: its first date and its last, the last ``None`` on the open
# tail. ISO dates compare in date order as strings.
_Window = tuple[str, str | None]


def _inside(inner: _Window, outer: _Window) -> bool:
    """Whether ``inner`` lies within ``outer`` and is not the same window."""
    if inner == outer or inner[0] < outer[0]:
        return False
    if outer[1] is None:
        return True
    return inner[1] is not None and inner[1] <= outer[1]


def chain_minutes(lines: Iterable[dict]) -> list[ChainMinute]:
    """Each ticker-minute the lines name, decided by the rules in the module docstring."""
    grouped: dict[tuple[str, str], dict[_Window, list[tuple[int, dict]]]] = defaultdict(
        lambda: defaultdict(list)
    )
    for order, line in enumerate(lines):
        window = (line["window_start"], line["window_end"])
        grouped[(line["snap_ts"], line["ticker"])][window].append((order, line))
    minutes = []
    for (snap_ts, ticker), windows in grouped.items():
        leaves = [w for w in windows if not any(_inside(other, w) for other in windows)]
        succeeded = 0
        failed: list[tuple[str, str]] = []
        for window in leaves:
            _, last = max(windows[window], key=lambda pair: (pair[1]["request_start_ts"], pair[0]))
            if last["error_class"] is None:
                succeeded += 1
            else:
                failed.append((window[0], last["error_class"]))
        minutes.append(
            ChainMinute(
                snap_ts=datetime.fromisoformat(snap_ts),
                ticker=ticker,
                succeeded=succeeded,
                failed=len(failed),
                classes=tuple(cls for _, cls in sorted(failed)),
            )
        )
    minutes.sort(key=lambda m: (m.snap_ts, m.ticker))
    return minutes


def session_of(snap_ts: datetime) -> date:
    """The session date of a minute, its date in ET, which is when the detector rolls."""
    return snap_ts.astimezone(MARKET_TZ).date()


def busiest(partial_snaps: Sequence[datetime], window_minutes: int) -> int:
    """The most partial minutes inside any ``window_minutes`` consecutive minutes.

    The window is the detector's: from ``end - W`` exclusive to ``end`` inclusive. The busiest
    such window can always be taken to end on a partial minute, so only those ends are tried.
    """
    ordered = sorted(partial_snaps)
    most = 0
    start = 0
    width = timedelta(minutes=window_minutes)
    for end, snap in enumerate(ordered):
        while ordered[start] <= snap - width:
            start += 1
        most = max(most, end - start + 1)
    return most


@dataclass(frozen=True)
class ChainSession:
    """One chain's partial minutes in one session."""

    session: date
    ticker: str
    partial: int
    busiest: int
    whole: int
    classes: tuple[str, ...]


def chain_sessions(minutes: Iterable[ChainMinute], window_minutes: int) -> list[ChainSession]:
    """One row per session and chain, sorted by session then ticker."""
    by_key: dict[tuple[date, str], list[ChainMinute]] = defaultdict(list)
    for minute in minutes:
        by_key[(session_of(minute.snap_ts), minute.ticker)].append(minute)
    rows = []
    for (session, ticker), group in sorted(by_key.items()):
        partial = [m for m in group if m.partial]
        rows.append(
            ChainSession(
                session=session,
                ticker=ticker,
                partial=len(partial),
                busiest=busiest([m.snap_ts for m in partial], window_minutes),
                whole=sum(1 for m in group if m.whole),
                classes=tuple(sorted({c for m in partial for c in m.classes})),
            )
        )
    return rows


@dataclass(frozen=True)
class Page:
    """One page the rule would have sent."""

    snap_ts: datetime
    tickers: tuple[str, ...]


@dataclass
class SessionPages:
    """The pages one rule sends in one session, and the minute the session's capture began."""

    session: date
    first_snap: datetime
    pages: list[Page] = field(default_factory=list)


def _cycle(snap_ts: datetime, minutes: Iterable[ChainMinute]) -> CycleResult:
    """One minute as the cycle result the detector reads.

    Each window stands for one row: a succeeded window for a data row and a failed one for a
    gap row. Only the counts and the class reach the detector, so the path fields are empty.
    """
    segments = tuple(
        SegmentOutcome(
            surface=CHAINS_SURFACE,
            ticker=m.ticker,
            path=Path(),
            partition="",
            row_kind=ROW_KIND_DATA,
            rows=m.succeeded + m.failed,
            error_class=m.classes[0] if m.classes else None,
            fetched_at=None,
            data_rows=m.succeeded,
        )
        for m in minutes
    )
    return CycleResult(snap_ts=snap_ts, segments=segments)


def replay_rule(
    minutes: Iterable[ChainMinute], page_minutes: int, window_minutes: int
) -> list[SessionPages]:
    """The pages a rule of ``page_minutes`` in ``window_minutes`` sends, session by session.

    One detector watches every session in order, as the daemon's does across days, so its
    session roll is what separates them.
    """
    by_snap: dict[datetime, list[ChainMinute]] = defaultdict(list)
    for minute in minutes:
        by_snap[minute.snap_ts].append(minute)
    detector = PartialLossDetector(thresholds=(page_minutes, window_minutes))
    sessions: dict[date, SessionPages] = {}
    for snap_ts in sorted(by_snap):
        session = session_of(snap_ts)
        record = sessions.setdefault(session, SessionPages(session, snap_ts))
        page = detector.observe(_cycle(snap_ts, by_snap[snap_ts]))
        if page is not None:
            record.pages.append(Page(snap_ts, page.tickers))
    return [sessions[s] for s in sorted(sessions)]


def parse_rule(text: str) -> tuple[int, int]:
    """``K/W`` as the pair ``(K, W)``, refusing a pair no chain could ever trip."""
    try:
        k_text, w_text = text.split("/")
        page_minutes, window_minutes = int(k_text), int(w_text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"a rule is K/W, such as 6/30, got {text!r}") from None
    if page_minutes < 1 or window_minutes < 1:
        raise argparse.ArgumentTypeError(f"K and W must be at least 1, got {text!r}")
    if page_minutes > window_minutes:
        raise argparse.ArgumentTypeError(
            f"K exceeds W in {text!r}, and a chain gains at most one partial minute a minute"
        )
    return page_minutes, window_minutes


def _clock(snap_ts: datetime) -> str:
    return snap_ts.astimezone(MARKET_TZ).strftime("%H:%M")


def report(
    minutes: Sequence[ChainMinute],
    *,
    window_minutes: int,
    rules: Sequence[tuple[int, int]],
    stats: ReadStats,
) -> str:
    """The printed replay: the per-chain table, then each rule's pages."""
    out = [
        f"Partial chain minutes, and the busiest {window_minutes} minutes on one chain",
        "",
        f"{'session':<10}  {'chain':<6}  {'partial':>7}  {'busiest':>7}  {'whole':>5}  classes",
    ]
    for row in chain_sessions(minutes, window_minutes):
        out.append(
            f"{row.session.isoformat():<10}  {row.ticker:<6}  {row.partial:>7}  "
            f"{row.busiest:>7}  {row.whole:>5}  {', '.join(row.classes) or '-'}"
        )
    for page_minutes, rule_window in rules:
        sessions = replay_rule(minutes, page_minutes, rule_window)
        paged = [s for s in sessions if s.pages]
        out += [
            "",
            f"Rule {page_minutes} of {rule_window} pages {len(paged)} of {len(sessions)} sessions",
        ]
        for record in paged:
            first = record.pages[0]
            into = int((first.snap_ts - record.first_snap).total_seconds() // 60)
            out.append(
                f"  {record.session.isoformat()}  {len(record.pages)} page(s), first at "
                f"{_clock(first.snap_ts)} ET, {into} minutes in, naming {', '.join(first.tickers)}"
            )
    if stats.unreadable or stats.unknown_version:
        out += [
            "",
            f"Set aside: {stats.unreadable} unreadable lines, "
            f"{stats.unknown_version} lines of an unknown format version",
        ]
    return "\n".join(out)


def build_parser() -> argparse.ArgumentParser:
    """The command-line contract for the replay."""
    parser = argparse.ArgumentParser(
        prog="python -m lake.partial_replay",
        description="Replay partial chain minutes and a paging rule from request timing files.",
    )
    parser.add_argument(
        "paths",
        nargs="+",
        help="Timing files, date=YYYY-MM-DD.jsonl, or directories holding them.",
    )
    parser.add_argument(
        "--window",
        type=int,
        default=DEFAULT_WINDOW_MINUTES,
        help="W for the busiest-minutes column. Defaults to the detector's window, 30.",
    )
    parser.add_argument(
        "--rule",
        type=parse_rule,
        action="append",
        help=(
            "A paging rule K/W to replay, repeated once per rule. Defaults to the detector's "
            f"defaults, {DEFAULT_PAGE_MINUTES}/{DEFAULT_WINDOW_MINUTES}."
        ),
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Read the timing files and print the replay. Reads local files only."""
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.window < 1:
        parser.error(f"--window must be at least 1, got {args.window}")
    rules = args.rule or [(DEFAULT_PAGE_MINUTES, DEFAULT_WINDOW_MINUTES)]
    stats = ReadStats()
    try:
        files = timing_files(args.paths)
    except FileNotFoundError as exc:
        parser.error(str(exc))
    minutes = chain_minutes(chain_requests(files, stats))
    print(report(minutes, window_minutes=args.window, rules=rules, stats=stats))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
