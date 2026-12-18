"""Nodes whose result depends on row order must stay right when the data is streamed in many chunks."""

import polars as pl
import pytest

from tabular_manner.engine.application.nodes.builtin.merge import Join
from tabular_manner.engine.application.nodes.builtin.transform import (
    AddRowIndex,
    CumulativeSum,
    DropDuplicates,
    FillForward,
    GroupBy,
    Shift,
)

ROWS = 300_000


@pytest.fixture
def source(tmp_path):
    frame = pl.select(
        id=pl.int_range(0, ROWS),
        k=(pl.int_range(0, ROWS) * 7919) % 5_000,
        a=pl.int_range(0, ROWS) % 97,
        n=pl.when(pl.int_range(0, ROWS) % 5 == 0).then(None).otherwise(pl.int_range(0, ROWS)),
    )
    path = tmp_path / "in.parquet"
    frame.write_parquet(path, row_group_size=20_000)
    return frame, path


def _stream(node, path, tmp_path):
    out = tmp_path / "out.parquet"
    node._apply(pl.scan_parquet(path)).sink_parquet(out)
    return pl.read_parquet(out)


@pytest.mark.test_id("UT-457")
def test_cumulative_sum_follows_input_order(source, tmp_path):
    frame, path = source

    got = _stream(CumulativeSum(name="n", columns=["a"]), path, tmp_path)

    assert got["a"].to_list() == frame["a"].cum_sum().to_list()


@pytest.mark.test_id("UT-458")
def test_shift_follows_input_order(source, tmp_path):
    frame, path = source

    got = _stream(Shift(name="n", columns=["id"], n=1), path, tmp_path)

    assert got["id"].to_list() == frame["id"].shift(1).to_list()


@pytest.mark.test_id("UT-459")
def test_fill_forward_follows_input_order(source, tmp_path):
    frame, path = source

    got = _stream(FillForward(name="n", columns=["n"]), path, tmp_path)

    assert got["n"].to_list() == frame["n"].fill_null(strategy="forward").to_list()


@pytest.mark.test_id("UT-460")
def test_row_index_follows_input_order(source, tmp_path):
    _, path = source

    got = _stream(AddRowIndex(name="n"), path, tmp_path)

    assert got["index"].to_list() == list(range(ROWS)) and got["id"].to_list() == list(range(ROWS))


@pytest.mark.test_id("UT-461")
def test_drop_duplicates_keeps_the_first_row_in_input_order(source, tmp_path):
    frame, path = source

    got = _stream(DropDuplicates(name="n", subset=["k"], keep="first"), path, tmp_path)

    assert got.equals(frame.unique(subset=["k"], keep="first", maintain_order=True))


@pytest.mark.test_id("UT-462")
def test_group_by_has_the_right_content_whatever_the_order(source, tmp_path):
    frame, path = source

    got = _stream(GroupBy(name="n", by=["k"], aggregations={"a": "sum"}), path, tmp_path)

    expected = frame.group_by("k").agg(pl.col("a").sum())
    assert got.sort("k").equals(expected.sort("k"))


@pytest.mark.test_id("UT-463")
def test_join_has_the_right_content_whatever_the_order(source, tmp_path):
    frame, path = source
    right = pl.DataFrame({"k": pl.int_range(0, 5_000, eager=True), "w": pl.int_range(0, 5_000, eager=True) * 2})
    out = tmp_path / "joined.parquet"

    Join(name="j", on=["k"], how="left")._combine([pl.scan_parquet(path), right.lazy()]).sink_parquet(out)

    got = pl.read_parquet(out).sort("id")
    assert got.equals(frame.join(right, on="k", how="left").sort("id"))


@pytest.mark.test_id("UT-464")
@pytest.mark.parametrize("keep", ["first", "last", "any", "none"])
@pytest.mark.parametrize("subset", [["k"], ["k", "n"], None])
def test_low_memory_drop_duplicates_gives_the_same_rows_in_the_same_order(source, tmp_path, keep, subset):
    frame, path = source
    if subset is None:
        frame = frame.drop("id")
        path = tmp_path / "noid.parquet"
        frame.write_parquet(path, row_group_size=20_000)

    got = _stream(DropDuplicates(name="n", subset=subset, keep=keep, low_memory=True), path, tmp_path)

    expected = frame.unique(subset=subset, keep=keep, maintain_order=True)
    if keep == "any":  # which duplicate "any" keeps is not defined, so compare the judged columns only
        columns = subset or frame.columns
        assert got.select(columns).equals(expected.select(columns))
    else:
        assert got.equals(expected)


@pytest.mark.test_id("UT-465")
def test_low_memory_drop_duplicates_treats_nulls_as_equal_and_handles_tiny_input(tmp_path):
    frame = pl.DataFrame({"a": [None, 1, None, 1, 2], "b": ["x", "y", "x", "y", None]})
    path = tmp_path / "in.parquet"
    frame.write_parquet(path)

    got = _stream(DropDuplicates(name="n", low_memory=True), path, tmp_path)

    assert got.equals(frame.unique(maintain_order=True))
    empty = tmp_path / "empty.parquet"
    frame.clear().write_parquet(empty)
    assert _stream(DropDuplicates(name="n", low_memory=True), empty, tmp_path).height == 0


@pytest.mark.test_id("UT-466")
def test_low_memory_drop_duplicates_falls_back_for_nested_columns(tmp_path):
    frame = pl.DataFrame({"a": [[1], [1], [2]], "b": [1, 1, 2]})
    path = tmp_path / "in.parquet"
    frame.write_parquet(path)

    got = _stream(DropDuplicates(name="n", subset=["a"], low_memory=True), path, tmp_path)

    assert got.equals(frame.unique(subset=["a"], maintain_order=True))
