# pylint: disable=C0103,C0111,C0302,W0212
from builtins import range as xrange, int as long  # pylint: disable=W0622
from functools import reduce  # pylint: disable=W0622
import asyncio
import datetime
import conftest
import test_table as tslib
from time import sleep

import pytest
import quasardb
import numpy as np
import quasardb.numpy as qdbnp


def _generate_data(count, start=np.datetime64("2017-01-01", "ns")):
    integers = np.random.randint(-100, 100, count)
    timestamps = tslib._generate_dates(start + np.timedelta64("1", "D"), count)

    return (integers, timestamps)


def test_incorrect_type_double(qdbd_connection, table):
    writer = qdbd_connection.writer()
    writer.start_row(table, np.datetime64("2020-01-01T00:00:00", "ns"))
    for idx in range(6):
        if idx == 0:
            continue
        with pytest.raises(quasardb.IncompatibleTypeError):
            writer.set_double(idx, 1.1)


def test_successful_type_double(qdbd_connection, table):
    timestamp = np.datetime64("2020-01-01T00:00:00", "ns")
    value = 1.1

    writer = qdbd_connection.writer()
    writer.start_row(table, timestamp)
    writer.set_double(0, value)
    writer.push()

    res = qdbd_connection.query(
        'SELECT "$timestamp","the_double" FROM "{}"'.format(table.get_name())
    )
    assert len(res) == 1
    assert res[0]["$timestamp"] == timestamp
    assert res[0]["the_double"] == value


def test_incorrect_type_blob(qdbd_connection, table):
    writer = qdbd_connection.writer()
    writer.start_row(table, np.datetime64("2020-01-01T00:00:00", "ns"))
    with pytest.raises(quasardb.IncompatibleTypeError):
        writer.set_int64(1, 1234)


def test_successful_type_blob(qdbd_connection, table):
    timestamp = np.datetime64("2020-01-01T00:00:00", "ns")
    value = b"aaa"

    writer = qdbd_connection.writer()
    writer.start_row(table, timestamp)
    writer.set_blob(1, value)
    writer.push()

    res = qdbd_connection.query(
        'SELECT "$timestamp","the_blob" FROM "{}"'.format(table.get_name())
    )
    assert len(res) == 1
    assert res[0]["$timestamp"] == timestamp
    assert res[0]["the_blob"] == value


def test_incorrect_type_string(qdbd_connection, table):
    writer = qdbd_connection.writer()
    writer.start_row(table, np.datetime64("2020-01-01T00:00:00", "ns"))
    with pytest.raises(quasardb.IncompatibleTypeError):
        writer.set_int64(2, 1234)


def test_successful_type_string(qdbd_connection, table):
    timestamp = np.datetime64("2020-01-01T00:00:00", "ns")
    value = "aaa"

    writer = qdbd_connection.writer()
    writer.start_row(table, timestamp)
    writer.set_string(2, value)
    writer.push()

    res = qdbd_connection.query(
        'SELECT "$timestamp","the_string" FROM "{}"'.format(table.get_name())
    )
    assert len(res) == 1
    assert res[0]["$timestamp"] == timestamp
    assert res[0]["the_string"] == value


def test_incorrect_type_int64(qdbd_connection, table):
    writer = qdbd_connection.writer()
    writer.start_row(table, np.datetime64("2020-01-01T00:00:00", "ns"))
    for idx in range(6):
        if idx == 3:
            continue
        with pytest.raises(quasardb.IncompatibleTypeError):
            writer.set_int64(idx, 1)


def test_successful_type_int64(qdbd_connection, table):
    timestamp = np.datetime64("2020-01-01T00:00:00", "ns")
    value = 1

    writer = qdbd_connection.writer()
    writer.start_row(table, timestamp)
    writer.set_int64(3, value)
    writer.push()

    res = qdbd_connection.query(
        'SELECT "$timestamp","the_int64" FROM "{}"'.format(table.get_name())
    )
    assert len(res) == 1
    assert res[0]["$timestamp"] == timestamp
    assert res[0]["the_int64"] == value


def test_incorrect_type_timestamp(qdbd_connection, table):
    writer = qdbd_connection.writer()
    writer.start_row(table, np.datetime64("2020-01-01T00:00:00", "ns"))
    for idx in range(6):
        if idx == 4:
            continue
        with pytest.raises(quasardb.IncompatibleTypeError):
            writer.set_timestamp(idx, np.datetime64("2020-01-01T00:00:00", "ns"))


def test_successful_type_timestamp(qdbd_connection, table):
    timestamp = np.datetime64("2020-01-01T00:00:00", "ns")
    value = np.datetime64("2020-01-01T00:00:00", "ns")

    writer = qdbd_connection.writer()
    writer.start_row(table, timestamp)
    writer.set_timestamp(4, value)
    writer.push()

    res = qdbd_connection.query(
        'SELECT "$timestamp","the_ts" FROM "{}"'.format(table.get_name())
    )
    assert len(res) == 1
    assert res[0]["$timestamp"] == timestamp
    assert res[0]["the_ts"] == value


def test_incorrect_type_symbol(qdbd_connection, table):
    writer = qdbd_connection.writer()
    writer.start_row(table, np.datetime64("2020-01-01T00:00:00", "ns"))
    with pytest.raises(quasardb.IncompatibleTypeError):
        writer.set_int64(5, 1234)


def test_successful_type_symbol(qdbd_connection, table):
    timestamp = np.datetime64("2020-01-01T00:00:00", "ns")
    value = "aaa"

    writer = qdbd_connection.writer()
    writer.start_row(table, timestamp)
    writer.set_string(5, value)
    writer.push()

    res = qdbd_connection.query(
        'SELECT "$timestamp","the_symbol" FROM "{}"'.format(table.get_name())
    )
    assert len(res) == 1
    assert res[0]["$timestamp"] == timestamp
    assert res[0]["the_symbol"] == value


def test_insert_data_ordered_single_shard(qdbd_connection, table):
    writer = qdbd_connection.writer()

    timestamps = [
        np.datetime64("2020-01-01T00:00:00", "ns"),
        np.datetime64("2020-01-01T00:00:01", "ns"),
    ]
    values = [0, 1]

    writer.start_row(table, timestamps[0])
    writer.set_int64(3, values[0])
    writer.start_row(table, timestamps[1])
    writer.set_int64(3, values[1])

    writer.push()

    res = qdbd_connection.query(
        'SELECT "$timestamp","the_int64" FROM "{}"'.format(table.get_name())
    )
    assert len(res) == 2
    for idx, row in enumerate(res):
        assert row["$timestamp"] == timestamps[idx]
        assert row["the_int64"] == values[idx]


def test_insert_data_ordered_multiple_shards(qdbd_connection, table):
    writer = qdbd_connection.writer()

    timestamps = [np.datetime64("2020-01-01", "ns"), np.datetime64("2020-01-02", "ns")]
    values = [1, 2]

    writer.start_row(table, timestamps[0])
    writer.set_int64(3, values[0])
    writer.start_row(table, timestamps[1])
    writer.set_int64(3, values[1])

    writer.push()

    res = qdbd_connection.query(
        'SELECT "$timestamp","the_int64" FROM "{}"'.format(table.get_name())
    )
    assert len(res) == 2
    for idx, row in enumerate(res):
        assert row["$timestamp"] == timestamps[idx]
        assert row["the_int64"] == values[idx]


def test_insert_data_unordered_single_shard(qdbd_connection, table):
    writer = qdbd_connection.writer()

    timestamps = [
        np.datetime64("2020-01-01T00:00:01", "ns"),
        np.datetime64("2020-01-01T00:00:00", "ns"),
    ]
    values = [1, 0]

    writer.start_row(table, timestamps[0])
    writer.set_int64(3, values[0])
    writer.start_row(table, timestamps[1])
    writer.set_int64(3, values[1])

    writer.push()

    res = qdbd_connection.query(
        'SELECT "$timestamp","the_int64" FROM "{}"'.format(table.get_name())
    )

    assert res[0]["$timestamp"] == timestamps[1]
    assert res[0]["the_int64"] == values[1]
    assert res[1]["$timestamp"] == timestamps[0]
    assert res[1]["the_int64"] == values[0]


def test_insert_data_unordered_multiple_shards(qdbd_connection, table):
    writer = qdbd_connection.writer()

    timestamps = [np.datetime64("2020-01-02", "ns"), np.datetime64("2020-01-01", "ns")]
    values = [2, 1]

    writer.start_row(table, timestamps[0])
    writer.set_int64(3, values[0])
    writer.start_row(table, timestamps[1])
    writer.set_int64(3, values[1])

    writer.push()

    res = qdbd_connection.query(
        'SELECT "$timestamp","the_int64" FROM "{}"'.format(table.get_name())
    )

    assert res[0]["$timestamp"] == timestamps[1]
    assert res[0]["the_int64"] == values[1]
    assert res[1]["$timestamp"] == timestamps[0]
    assert res[1]["the_int64"] == values[0]


def test_insert_data_ordered_single_shard_two_push(qdbd_connection, table):
    writer = qdbd_connection.writer()

    timestamps = [
        np.datetime64("2020-01-01T00:00:00", "ns"),
        np.datetime64("2020-01-01T00:00:01", "ns"),
    ]
    values = [0, 1]

    writer.start_row(table, timestamps[0])
    writer.set_int64(3, values[0])
    writer.push()

    writer.start_row(table, timestamps[1])
    writer.set_int64(3, values[1])
    writer.push()

    res = qdbd_connection.query(
        'SELECT "$timestamp","the_int64" FROM "{}"'.format(table.get_name())
    )
    assert len(res) == 2
    for idx, row in enumerate(res):
        assert row["$timestamp"] == timestamps[idx]
        assert row["the_int64"] == values[idx]


def test_insert_data_ordered_multiple_shards_two_push(qdbd_connection, table):
    writer = qdbd_connection.writer()

    timestamps = [np.datetime64("2020-01-01", "ns"), np.datetime64("2020-01-02", "ns")]
    values = [1, 2]

    writer.start_row(table, timestamps[0])
    writer.set_int64(3, values[0])
    writer.push()

    writer.start_row(table, timestamps[1])
    writer.set_int64(3, values[1])
    writer.push()

    res = qdbd_connection.query(
        'SELECT "$timestamp","the_int64" FROM "{}"'.format(table.get_name())
    )
    assert len(res) == 2
    for idx, row in enumerate(res):
        assert row["$timestamp"] == timestamps[idx]
        assert row["the_int64"] == values[idx]


def test_write_through_flag(qdbd_connection, table):
    timestamp = np.datetime64("2020-01-01T00:00:00", "ns")
    value = "aaa"

    writer = qdbd_connection.writer()
    writer.start_row(table, timestamp)
    writer.set_string(2, value)
    writer.push(write_through=True)

    res = qdbd_connection.query(
        'SELECT "$timestamp","the_string" FROM "{}"'.format(table.get_name())
    )
    assert len(res) == 1
    assert res[0]["$timestamp"] == timestamp
    assert res[0]["the_string"] == value


def test_write_through_flag_throws_when_incorrect(qdbd_connection, table):
    writer = qdbd_connection.writer()
    writer.start_row(table, np.datetime64("2020-01-01T00:00:00", "ns"))
    with pytest.raises(quasardb.InvalidArgumentError):
        writer.push(write_through="wrong!")


@pytest.fixture
def int64_table(qdbd_connection, table_name):
    table = qdbd_connection.table(table_name)
    table.create([quasardb.ColumnInfo(quasardb.ColumnType.Int64, "n")])
    return table


def _writer_data(table):
    if isinstance(table, quasardb.Table):
        return quasardb.WriterData()
    from quasardb.rest import RestWriterData

    return RestWriterData()


@conftest.override_cluster_endpoints(
    transports=("native", "rest-http"), security=("insecure",)
)
@pytest.mark.parametrize(
    "empty_index", [True, False], ids=["missing-time", "missing-value"]
)
def test_append_rejects_mismatched_lengths(int64_table, empty_index):
    index = np.array(["2026-01-01"], dtype="datetime64[ns]")
    values = np.ma.array([42], dtype=np.int64)
    if empty_index:
        index = index[:0]
    else:
        values = values[:0]
    with pytest.raises(quasardb.InvalidArgumentError, match="same length"):
        _writer_data(int64_table).append(int64_table, index, [values])


async def _push_duplicate_async(cluster_settings, table_name, index, columns, options):
    async with quasardb.AsyncRestCluster(**cluster_settings) as conn:
        table = conn.table(table_name)
        data = _writer_data(table)
        data.append(table, index, columns)
        await conn.writer().push_async(data, **options)


@conftest.override_cluster_endpoints(
    transports=("native", "rest-http"),
    security=("insecure",),
    client_modes=("sync", "async"),
)
@pytest.mark.parametrize(
    "options, expected_rows",
    [
        ({"deduplicate": True}, 3),
        ({"deduplication_mode": "drop"}, 3),
        ({"deduplication_mode": "invalid"}, 3),
        ({"deduplicate": True, "deduplication_mode": "drop"}, 1),
    ],
)
def test_direct_writer_deduplication(
    qdbd_connection,
    client_mode,
    cluster_settings,
    native_connection,
    int64_table,
    options,
    expected_rows,
):
    index = np.array(["2026-01-01"], dtype="datetime64[ns]")
    columns = [np.ma.array([42], dtype=np.int64)]
    data = _writer_data(int64_table)
    assert data.empty()
    data.append(int64_table, index, columns)
    assert not data.empty()
    writer = qdbd_connection.writer()
    # Seed a row before either writer attempts to insert a duplicate.
    writer.push(data)
    writer.push(data, **options)

    name = int64_table.get_name()
    if client_mode == "async":
        asyncio.run(
            _push_duplicate_async(cluster_settings, name, index, columns, options)
        )
    else:
        writer.push(data, **options)

    _, stored = qdbnp.read_arrays(native_connection, [native_connection.table(name)])
    assert stored["n"].tolist() == [42] * expected_rows


# generative tests


def _row_insertion_method(
    writer, table, dates, doubles, blobs, strings, integers, timestamps, symbols
):
    for i in range(len(dates)):
        writer.start_row(table, dates[i])
        writer.set_double(0, doubles[i])
        writer.set_blob(1, blobs[i])
        writer.set_string(2, strings[i])
        writer.set_int64(3, integers[i])
        writer.set_timestamp(4, timestamps[i])
        writer.set_string(5, symbols[i])


def _regular_push(writer):
    writer.push()


def _async_push(writer):
    writer.push_async()
    # Wait for push_async to complete
    # Ideally we could be able to get the proper flush interval
    sleep(15)


def _fast_push(writer):
    writer.push_fast()


def _generate_data(count, start=np.datetime64("2017-01-01", "ns")):
    doubles = np.random.uniform(-100.0, 100.0, count)
    integers = np.random.randint(-100, 100, count)
    blobs = np.array(
        list(np.random.bytes(np.random.randint(8, 16)) for i in range(count)), "O"
    )
    strings = np.array([("content_" + str(item)) for item in range(count)])
    timestamps = tslib._generate_dates(start + np.timedelta64("1", "D"), count)
    symbols = np.array([("sym_" + str(item)) for item in range(count)])

    return (doubles, integers, blobs, strings, timestamps, symbols)


def _set_batch_writer_data(writer, table, intervals, data, start=0):
    (doubles, integers, blobs, strings, timestamps, symbols) = data

    for i in range(start, len(intervals)):
        writer.start_row(table, intervals[i])
        writer.set_double(0, doubles[i])
        writer.set_blob(1, blobs[i])
        writer.set_string(2, strings[i])
        writer.set_int64(3, integers[i])
        writer.set_timestamp(4, timestamps[i])
        writer.set_string(5, symbols[i])


def _read_column(conn, table, column, *, ranges=None):
    idx, xs = qdbnp.read_arrays(
        conn,
        [table],
        column_names=[column],
        ranges=ranges,
    )
    return idx, xs[column]


def _read_all_columns(conn, table, *, ranges=None):
    column_names = [
        tslib._double_col_name(table),
        tslib._blob_col_name(table),
        tslib._string_col_name(table),
        tslib._int64_col_name(table),
        tslib._ts_col_name(table),
        tslib._symbol_col_name(table),
    ]
    return qdbnp.read_arrays(conn, [table], column_names=column_names, ranges=ranges)


def _assert_results(conn, table, intervals, data):
    (doubles, integers, blobs, strings, timestamps, symbols) = data

    whole_range = (intervals[0], intervals[-1:][0] + np.timedelta64(2, "s"))
    idx, xs = _read_all_columns(conn, table, ranges=[whole_range])

    np.testing.assert_array_equal(idx, intervals)
    np.testing.assert_array_equal(xs[tslib._double_col_name(table)], doubles)
    np.testing.assert_array_equal(xs[tslib._blob_col_name(table)], blobs)
    np.testing.assert_array_equal(xs[tslib._string_col_name(table)], strings)
    np.testing.assert_array_equal(xs[tslib._int64_col_name(table)], integers)
    np.testing.assert_array_equal(xs[tslib._ts_col_name(table)], timestamps)
    np.testing.assert_array_equal(xs[tslib._symbol_col_name(table)], symbols)
