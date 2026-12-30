"""The two footer rules ``lake.parquet_footer`` checks.

The first runs against footer metadata built in memory. A real footer whose counts disagree
has to be damaged byte by byte, which the component tests for compaction and the loader do.
These build the metadata as plain objects instead, so a case can place a list column and a
damaged flat column in one row group without writing a file. ``fake_footer`` builds them, and
compaction's footer tests use it too.

The second, ``read_whole``, runs against small files written here, because what it guards is
how the installed pyarrow reads a damaged count. The last two tests read the source. One
keeps every whole-file read in ``src/lake`` going through it, and the other pins which files
open Parquet by another route.
"""

from __future__ import annotations

import ast
from datetime import UTC, date, datetime
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import lake
from lake import parquet_footer
from lake.parquet_footer import CountDisagreement, count_disagreement, read_whole
from lake.security_master import MasterUnreadable, SecurityMaster
from tests.support.parquet_damage import column_values, file_rows, row_group_rows


def fake_footer(
    groups: list[tuple[int, list[tuple[str, int]]]], leaves: list[tuple[str, int]]
) -> SimpleNamespace:
    """Footer metadata holding ``groups`` over the schema leaves ``leaves``.

    Each group is its ``num_rows`` and one ``(physical_type, num_values)`` per column
    chunk. Each leaf is its ``(physical_type, max_repetition_level)``. Column ``j`` is
    named ``c{j}``. Only the attributes ``count_disagreement`` and compaction's
    ``_footer_disagreement`` read are present.
    """
    schema = SimpleNamespace(
        column=lambda j: SimpleNamespace(
            physical_type=leaves[j][0], max_repetition_level=leaves[j][1]
        )
    )
    row_groups = [
        SimpleNamespace(
            num_rows=rows,
            num_columns=len(chunks),
            column=lambda j, chunks=chunks: SimpleNamespace(
                physical_type=chunks[j][0], num_values=chunks[j][1], path_in_schema=f"c{j}"
            ),
        )
        for rows, chunks in groups
    ]
    return SimpleNamespace(
        num_row_groups=len(groups),
        num_columns=len(leaves),
        schema=schema,
        row_group=lambda i: row_groups[i],
    )


def test_a_list_column_does_not_end_the_check_of_its_row_group():
    """A list column is skipped, and the flat column after it is still compared.

    The list's leaf holds 7 values for 3 rows, which is healthy for a list. The flat
    column after it declares 2 values for the same 3 rows. A check that stopped at the
    first list column would never reach it and would call the footer healthy.
    """
    metadata = fake_footer([(3, [("INT64", 7), ("INT64", 2)])], [("INT64", 1), ("INT64", 0)])

    found = count_disagreement(metadata, [0], [0, 1])

    assert found == CountDisagreement(group=0, leaf=1, rows=3, values=2)


START = datetime(2026, 9, 1, 13, 30, tzinfo=UTC)
TABLE = pa.table({"n": list(range(20)), "s": [str(n) for n in range(20)]})


def _two_groups(path: Path) -> Path:
    pq.write_table(TABLE, path, row_group_size=10)
    return path


def test_a_healthy_file_reads_as_pyarrow_reads_it(tmp_path: Path):
    path = _two_groups(tmp_path / "t.parquet")

    assert read_whole(path).equals(pq.read_table(path), check_metadata=True)
    assert read_whole(str(path), columns=["s"]).equals(TABLE.select(["s"]))


@pytest.mark.parametrize("group", [0, 1])
@pytest.mark.parametrize("columns", [None, ["s"]], ids=["every-column", "one-column"])
def test_a_group_that_counts_one_row_short_is_refused(tmp_path: Path, group: int, columns):
    """pyarrow 26 answers this file with 19 rows and no error, where 25 answered all 20.

    The first assertion is that answer. When a later pyarrow refuses the file or reads every
    row, it fails, and this module's docstring is due a change.
    """
    path = _two_groups(tmp_path / "t.parquet")
    path.write_bytes(row_group_rows(path.read_bytes(), group, 9))
    assert pq.read_table(path, columns=columns).num_rows == 19

    with pytest.raises(pa.ArrowInvalid) as caught:
        read_whole(path, columns=columns)

    assert str(caught.value) == f"{path}: the file's metadata counts 20 rows, and 19 decoded"


@pytest.mark.parametrize("total", [19, 21], ids=["low", "high"])
def test_a_file_whose_own_total_is_wrong_is_refused(tmp_path: Path, total: int):
    """Every row decodes, and the read refuses all the same, because the footer is damaged."""
    path = _two_groups(tmp_path / "t.parquet")
    path.write_bytes(file_rows(path.read_bytes(), total))
    assert pq.read_table(path).equals(TABLE)

    with pytest.raises(pa.ArrowInvalid, match=f"counts {total} rows, and 20 decoded"):
        read_whole(path)


@pytest.mark.parametrize("columns", [["n"], ["n", "s"]], ids=["one-column", "two-columns"])
def test_a_column_whose_count_drops_whole_pages_is_refused(tmp_path: Path, columns):
    """A chunk's value count lowered past its last page is refused, alone or beside another.

    Read alone, the column comes back short with no error, so ``read_whole`` is what refuses
    it. Read beside a whole column, pyarrow raises on the two lengths itself.
    """
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"n": [n % 7 for n in range(50_000)], "s": ["x"] * 50_000}), path)
    path.write_bytes(column_values(path.read_bytes(), "n", 30_000))
    if columns == ["n"]:
        assert pq.read_table(path, columns=columns).num_rows == 40_000

    with pytest.raises(pa.ArrowInvalid, match="40000"):
        read_whole(path, columns=columns)


@pytest.mark.parametrize("step", ["read_table", "read_metadata"])
@pytest.mark.parametrize("gone", [False, True], ids=["replaced", "removed"])
def test_a_file_replaced_or_removed_during_the_read_answers_from_the_one_opened(
    tmp_path: Path, monkeypatch, step: str, gone: bool
):
    """The rows and the total come from one open, so a writer's rename cannot split them."""
    path = _two_groups(tmp_path / "t.parquet")
    pq.write_table(pa.concat_tables([TABLE, TABLE]), tmp_path / "new.parquet")
    real = getattr(pq, step)

    def after_the_writer(*args, **kwargs):
        if gone:
            path.unlink()
        else:
            (tmp_path / "new.parquet").replace(path)
        return real(*args, **kwargs)

    monkeypatch.setattr(parquet_footer.pq, step, after_the_writer)

    assert read_whole(path).equals(TABLE)


def _not_parquet(path: Path) -> type[Exception]:
    path.write_bytes(b"not a parquet file")
    return pa.ArrowInvalid


def _garbage_footer(path: Path) -> type[Exception]:
    raw = _two_groups(path).read_bytes()
    path.write_bytes(raw[:-28] + b"\xff" * 20 + raw[-8:])
    return OSError


@pytest.mark.parametrize("damage", [_not_parquet, _garbage_footer])
def test_an_error_names_the_file_as_pyarrow_names_it(tmp_path: Path, damage):
    """An error over an open handle says ``<Buffer>``, and the report prints only the message.

    The class is kept, because a reference table's reader raises an ``OSError`` as it is and
    calls any other error an unreadable file.
    """
    path = tmp_path / "t.parquet"
    kind = damage(path)
    with pytest.raises(kind) as given_the_path:
        pq.read_table(path)

    with pytest.raises(kind) as caught:
        read_whole(path)

    assert type(caught.value) is type(given_the_path.value) is kind
    assert str(path) in str(caught.value)
    assert str(caught.value) == str(given_the_path.value)


def test_a_missing_file_is_a_missing_file(tmp_path: Path):
    with pytest.raises(FileNotFoundError, match="gone.parquet"):
        read_whole(tmp_path / "gone.parquet")


def test_a_reference_table_short_a_row_is_unreadable_rather_than_short(tmp_path: Path):
    """The master is read whole, changed and rewritten, so a row missed here would be lost."""
    path = tmp_path / "security_master.parquet"
    master = SecurityMaster()
    for ticker in ("SPY", "QQQ"):
        master.register(
            kind="equity", ticker=ticker, valid_from=date(2026, 9, 1), capture_start=START
        )
    master.write(path)
    assert len(SecurityMaster.read(path).to_table()) == 2
    path.write_bytes(row_group_rows(path.read_bytes(), 0, 1))

    with pytest.raises(MasterUnreadable, match="counts 2 rows, and 1 decoded"):
        SecurityMaster.read(path)


def _names_used_in_src() -> dict[str, set[str]]:
    """Every attribute, imported name and imported module in ``src/lake``, by file."""
    used = {}
    for path in sorted(Path(lake.__file__).parent.rglob("*.py")):
        names = used.setdefault(path.name, set())
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Attribute):
                names.add(node.attr)
            elif isinstance(node, ast.alias):
                names.add(node.name)
            elif isinstance(node, ast.ImportFrom) and node.module:
                names.add(node.module)
    return used


def test_every_whole_file_read_goes_through_the_checked_one():
    """``pq.read_table`` anywhere else would answer a damaged file short with no error.

    A row-group read sizes a column the same way, so it is looked for too.
    """
    unchecked = {"read_table", "read_row_group", "read_row_groups", "read_pandas"}
    found = [name for name, used in _names_used_in_src().items() if used & unchecked]
    assert found == ["parquet_footer.py"]


def test_the_files_that_open_parquet_another_way_are_the_ones_checked_here():
    """A new file that opens Parquet with one of these has to be read before it joins the list.

    ``ParquetFile.read``, ``ParquetDataset.read`` and a dataset's ``to_table`` come back short
    on a lowered group count as ``pq.read_table`` does, and no search can tell a ``read`` from
    any other. So this pins the files that open one. None of them calls those three. Each
    streams batches with ``iter_batches`` and counts them itself, except
    ``compact.window_profile``, which counts nothing and feeds only the chain plan, which can
    be rebuilt.
    """
    openers = {"ParquetFile", "ParquetDataset", "pyarrow.dataset", "dataset"}
    found = {name: used & openers for name, used in _names_used_in_src().items() if used & openers}
    assert found == {
        "battery.py": {"ParquetFile"},
        "battery_drift.py": {"ParquetFile"},
        "compact.py": {"ParquetFile"},
        "loader.py": {"ParquetFile", "pyarrow.dataset"},
    }
