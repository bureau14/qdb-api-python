# pylint: disable=C0103,C0111,C0302,W0212
import pytest
import numpy as np
import conftest
import test_pandas as pandaslib
import quasardb
import quasardb.pandas as qdbpd
import utils

row_count = 10000


@pytest.mark.skip(reason="Skip unless you're benching the pinned writer")
def test_bench_double_series(qdbd_connection, table, many_intervals, benchmark):
    utils._test_with_table(qdbd_connection, table, many_intervals)

    benchmark(qdbpd.read_series, table, "the_double")


@pytest.mark.skip(reason="Skip unless you're benching the pinned writer")
def test_bench_blob_series(qdbd_connection, table, many_intervals, benchmark):
    utils._test_with_table(qdbd_connection, table, many_intervals)

    benchmark(qdbpd.read_series, table, "the_blob")


@pytest.mark.skip(reason="Skip unless you're benching the pinned writer")
def test_bench_string_series(qdbd_connection, table, many_intervals, benchmark):
    utils._test_with_table(qdbd_connection, table, many_intervals)

    benchmark(qdbpd.read_series, table, "the_string")


@pytest.mark.skip(reason="Skip unless you're benching the pinned writer")
def test_bench_int64_series(qdbd_connection, table, many_intervals, benchmark):
    utils._test_with_table(qdbd_connection, table, many_intervals)

    benchmark(qdbpd.read_series, table, "the_int64")


@pytest.mark.skip(reason="Skip unless you're benching the pinned writer")
def test_bench_timestamp_series(qdbd_connection, table, many_intervals, benchmark):
    utils._test_with_table(qdbd_connection, table, many_intervals)

    benchmark(qdbpd.read_series, table, "the_ts")


@pytest.mark.skip(reason="Skip unless you're benching the pinned writer")
def test_bench_symbol_series(qdbd_connection, table, many_intervals, benchmark):
    utils._test_with_table(qdbd_connection, table, many_intervals)

    benchmark(qdbpd.read_series, table, "the_symbol")


@pytest.mark.skip(reason="Skip unless you're benching the pinned writer")
def test_benchmark_dataframe_read(qdbd_connection, table, benchmark):
    df = pandaslib.gen_df(np.datetime64("2017-01-01"), row_count)
    qdbpd.write_dataframe(df, qdbd_connection, table)
    benchmark(qdbpd.read_dataframe, table)


@pytest.mark.skip(reason="Skip unless you're benching the pinned writer")
@conftest.override_cluster_endpoints(
    transports=("native", "rest-http"), security=("insecure",)
)
def test_benchmark_dataframe_write(qdbd_connection, table, benchmark):
    df = pandaslib.gen_df(np.datetime64("2017-01-01"), row_count)
    benchmark(qdbpd.write_dataframe, df, qdbd_connection, table.get_name())


@pytest.mark.skip(reason="Skip unless you're benching the pinned writer")
@conftest.override_cluster_endpoints(
    transports=("native", "rest-http"), security=("insecure",)
)
@pytest.mark.parametrize(
    "row_count",
    [
        (256),
        (256 * 8),
        (256 * 8 * 8),
        (256 * 8 * 8 * 8),
        (256 * 8 * 8 * 8 * 8),
    ],
)
@pytest.mark.parametrize(
    "column_name", ["the_double", "the_int64", "the_blob", "the_string", "the_ts"]
)
def test_benchmark_dataframe_query(
    row_count, column_name, qdbd_connection, native_connection, table, benchmark
):
    # Ensures that we can do a full-circle write and read of a dataframe
    df = pandaslib.gen_df(np.datetime64("2017-01-01"), row_count, unit="s")
    qdbpd.write_dataframe(
        df[[column_name]],
        native_connection,
        table,
        push_mode=quasardb.WriterPushMode.Fast,
    )

    q = 'SELECT "{}" FROM "{}"'.format(column_name, table.get_name())

    result = benchmark(qdbpd.query, qdbd_connection, q)
    assert len(result) == row_count
    assert list(result.columns) == [column_name]
