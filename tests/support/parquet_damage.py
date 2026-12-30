"""Damage to one count in a Parquet footer, for the tests of the reads that must refuse it."""

from __future__ import annotations

import pyarrow as pa
import pyarrow.parquet as pq


def compact_i64(value: int) -> bytes:
    """``value`` as Thrift's compact protocol writes a 64-bit integer: zigzag, then varint."""
    value = (value << 1) ^ (value >> 63)
    out = bytearray()
    while value >= 0x80:
        out.append(value & 0x7F | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def row_group_rows(raw: bytes, group: int, rows: int) -> bytes:
    """The footer with row group ``group``'s ``num_rows`` written as ``rows``.

    A row group's footer entry writes ``total_byte_size`` and then ``num_rows``, each
    behind the field header ``0x16``. Matching both values finds the one group. The file's
    own total and every column chunk's ``num_values`` keep the true count.
    """
    held = pq.ParquetFile(pa.BufferReader(raw)).metadata.row_group(group)
    lead = b"\x16" + compact_i64(held.total_byte_size) + b"\x16"
    old, new = compact_i64(held.num_rows), compact_i64(rows)
    assert len(old) == len(new)
    footer = len(raw) - 8 - int.from_bytes(raw[-8:-4], "little")
    assert raw.count(lead + old, footer) == 1
    at = raw.index(lead + old, footer) + len(lead)
    return raw[:at] + new + raw[at + len(old) :]


def column_values(raw: bytes, column: str, values: int) -> bytes:
    """The footer with ``column``'s ``num_values`` written as ``values``.

    A column chunk's entry writes its path, then its codec behind the field header ``0x15``,
    then ``num_values`` behind ``0x16``. The file must hold one row group written with Snappy,
    which is codec 1. The row group and the file keep the true count.
    """
    metadata = pq.ParquetFile(pa.BufferReader(raw)).metadata
    index = metadata.schema.names.index(column)
    lead = column.encode() + b"\x15\x02\x16"
    old, new = compact_i64(metadata.row_group(0).column(index).num_values), compact_i64(values)
    assert len(old) == len(new)
    footer = len(raw) - 8 - int.from_bytes(raw[-8:-4], "little")
    assert raw.count(lead + old, footer) == 1
    at = raw.index(lead + old, footer) + len(lead)
    return raw[:at] + new + raw[at + len(old) :]


def file_rows(raw: bytes, rows: int) -> bytes:
    """The footer with the file's own ``num_rows`` written as ``rows``.

    The total sits between the field headers ``0x16`` and ``0x19``, which opens the list of
    row groups. The same bytes can occur again inside a row group, and the total comes before
    them all, so the first match is the one. Every row group and column chunk keeps its count.
    """
    held = pq.ParquetFile(pa.BufferReader(raw)).metadata.num_rows
    old, new = compact_i64(held), compact_i64(rows)
    assert len(old) == len(new)
    footer = len(raw) - 8 - int.from_bytes(raw[-8:-4], "little")
    at = raw.index(b"\x16" + old + b"\x19", footer) + 1
    damaged = raw[:at] + new + raw[at + len(old) :]
    assert pq.read_metadata(pa.BufferReader(damaged)).num_rows == rows
    return damaged
