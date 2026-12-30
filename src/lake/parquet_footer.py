"""Two rules a Parquet footer must keep for a read of its file to be trusted.

The footer records a count twice for each row group: the group's ``num_rows``, and each
column chunk's ``num_values``. For a column that is not a list, every row holds one value,
null or not, so the two are equal on a healthy file. A list column holds as many values as
its lists have elements, so it is skipped.

A batched read, ``ParquetFile.iter_batches``, trusts both counts. With a chunk's
``num_values`` lowered it stops at the shortest column, and with a group's ``num_rows``
lowered it stops the group short, and it raises nothing either way. So the first rule,
``count_disagreement``, compares the two.

Two callers check that rule, and neither imports the other, which is why it lives here.

1. Compaction's seal refuses a partition whose footer breaks it, over every row group and
   every column, before the segments it was built from are deleted.
2. The loader's filtered read refuses a read whose kept row groups break it, over the
   columns the read decodes, so damage after the seal cannot return a short table.

The file also records its own ``num_rows``, the total over every group. The second rule is
that a whole read decodes that many rows. ``read_whole`` makes the read and checks it, and
every read of a whole file that ``src/lake`` makes with pyarrow goes through it. The
dashboard's DuckDB queries do not. ``pq.read_table`` alone answers short, with no error, on
two kinds of damage.

1. A lowered group ``num_rows``. pyarrow 26 sizes the read by it, where pyarrow 25 sized it
   by the values each chunk held and returned every row
   (https://github.com/apache/arrow/issues/51361).
2. A chunk's ``num_values`` lowered past its last page, when that column is read alone. Read
   beside other columns, it raises. A count lowered within the last page costs nothing under
   pyarrow 26, which returns the whole page.

A reference table is read whole, changed and rewritten, so a row missed there would be gone
from the next file.

Neither rule reads a chunk's statistics, because reading them from a chunk whose physical
type disagrees with the schema aborts the process.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import NamedTuple

import pyarrow as pa
import pyarrow.parquet as pq


class CountDisagreement(NamedTuple):
    """A row group and a column whose two counts differ in the footer."""

    group: int
    leaf: int
    rows: int
    values: int


def count_disagreement(
    metadata: pq.FileMetaData, groups: Iterable[int], leaves: Sequence[int]
) -> CountDisagreement | None:
    """The first ``(group, leaf)`` whose value count differs from its group's row count.

    ``groups`` are row-group indexes and ``leaves`` column indexes into
    ``metadata.schema``, both checked in the order given. A leaf with repetition is a list
    column and is skipped. The caller names the column in its own message, because the two
    callers name it from different places.
    """
    for group in groups:
        held = metadata.row_group(group)
        for leaf in leaves:
            if metadata.schema.column(leaf).max_repetition_level:
                continue
            values = held.column(leaf).num_values
            if values != held.num_rows:
                return CountDisagreement(group, leaf, held.num_rows, values)
    return None


def read_whole(path: Path | str, *, columns: Sequence[str] | None = None) -> pa.Table:
    """Every row of the file at ``path``, or ``ArrowInvalid`` where its footer disagrees.

    The read is ``pq.read_table``. The price is that a file whose own total alone is damaged,
    whose rows all decode, is refused. That is the check failing closed on a footer that
    disagrees with its data, as ``battery.read_entitlement`` does.

    The file is opened once, so the rows and the total come from the same file even when a
    writer replaces or removes it during the read. An error over an open handle says
    ``<Buffer>`` where the path belongs, so that error is raised again with the path, worded
    as ``pq.read_table`` words it when given the path. Any other error passes through untouched.
    """
    wanted = None if columns is None else list(columns)
    with pa.OSFile(str(path)) as handle:
        try:
            table = pq.read_table(handle, columns=wanted)
            rows = pq.read_metadata(handle).num_rows
        except (pa.ArrowInvalid, OSError) as exc:
            if "<Buffer>" not in str(exc):
                raise
            raise type(exc)(str(exc).replace("<Buffer>", str(path))) from exc
    if table.num_rows != rows:
        raise pa.ArrowInvalid(
            f"{path}: the file's metadata counts {rows} rows, and {table.num_rows} decoded"
        )
    return table
