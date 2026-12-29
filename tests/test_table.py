# pylint: disable=C0103,C0111,C0302,W0212
import datetime
import pytest
import conftest
import numpy as np
import quasardb


def _generate_dates(start_time, count):
    return np.array(
        [(start_time + np.timedelta64(i, "s")) for i in range(count)]
    ).astype("datetime64[ns]")


def _generate_double_ts(start_time, count):
    return (_generate_dates(start_time, count), np.random.uniform(-100.0, 100.0, count))


def _generate_int64_ts(start_time, count):
    return (_generate_dates(start_time, count), np.random.randint(-100, 100, count))


def _generate_timestamp_ts(start_time, start_val, count):
    return (_generate_dates(start_time, count), _generate_dates(start_val, count))


def _generate_blob_ts(start_time, count):
    dates = _generate_dates(start_time, count)
    values = np.array(
        list(np.random.bytes(np.random.randint(16, 32)) for i in range(count)),
        dtype=np.object_,
    )
    return (dates, values)


def _generate_string_ts(start_time, count):
    dates = _generate_dates(start_time, count)
    values = np.array(
        [("content_" + str(item)) for item in range(count)], dtype=np.dtype("U")
    )

    return (dates, values)


def _generate_symbol_ts(start_time, count):
    dates = _generate_dates(start_time, count)
    values = np.array(
        [("symbol_" + str(item)) for item in range(count)], dtype=np.dtype("U")
    )

    return (dates, values)


def test_column_info_repr(column_name):
    double = quasardb.ColumnInfo(quasardb.ColumnType.Double, column_name)
    blob = quasardb.ColumnInfo(quasardb.ColumnType.Blob, column_name)
    int64 = quasardb.ColumnInfo(quasardb.ColumnType.Int64, column_name)
    timestamp = quasardb.ColumnInfo(quasardb.ColumnType.Timestamp, column_name)
    string = quasardb.ColumnInfo(quasardb.ColumnType.String, column_name)
    symbol = quasardb.ColumnInfo(quasardb.ColumnType.Symbol, column_name, "symtable")

    assert column_name in str(double)
    assert column_name in str(blob)
    assert column_name in str(int64)
    assert column_name in str(timestamp)
    assert column_name in str(string)
    assert column_name in str(symbol)

    assert "double" in str(double)
    assert "blob" in str(blob)
    assert "int64" in str(int64)
    assert "timestamp" in str(timestamp)
    assert "string" in str(string)
    assert "symbol" in str(symbol)


@conftest.override_cluster_endpoints(
    transports=("native", "rest-http"), security=("insecure",)
)
def test_list_columns_throws_when_table_does_not_exist(qdbd_connection, entry_name):
    table = qdbd_connection.table(entry_name)
    with pytest.raises(quasardb.AliasNotFoundError):
        table.list_columns()


@conftest.override_cluster_endpoints(
    transports=("native", "rest-http"), security=("insecure",)
)
def test_has_ttl_throws_when_table_does_not_exist(qdbd_connection, entry_name):
    table = qdbd_connection.table(entry_name)
    with pytest.raises(quasardb.AliasNotFoundError):
        table.has_ttl()


@conftest.override_cluster_endpoints(
    transports=("native", "rest-http"), security=("insecure",)
)
def test_get_ttl_throws_when_table_does_not_exist(qdbd_connection, entry_name):
    table = qdbd_connection.table(entry_name)
    with pytest.raises(quasardb.AliasNotFoundError):
        table.get_ttl()


@conftest.override_cluster_endpoints(
    transports=("native", "rest-http"), security=("insecure",)
)
def test_create_without_columns(qdbd_connection, entry_name):
    table = qdbd_connection.table(entry_name)
    table.create([])

    assert len(table.list_columns()) == 0


@conftest.override_cluster_endpoints(
    transports=("native", "rest-http"), security=("insecure",)
)
def test_create_with_shard_size_less_than_1_millisecond_throws(
    qdbd_connection, entry_name
):
    table = qdbd_connection.table(entry_name)
    with pytest.raises(quasardb.InvalidArgumentError):
        table.create([], datetime.timedelta(milliseconds=0))


@conftest.override_cluster_endpoints(
    transports=("native", "rest-http"), security=("insecure",)
)
def test_create_with_shard_size_of_1_millisecond(qdbd_connection, entry_name):
    table = qdbd_connection.table(entry_name)
    table.create([], datetime.timedelta(milliseconds=1))
    assert len(table.list_columns()) == 0


@conftest.override_cluster_endpoints(
    transports=("native", "rest-http"), security=("insecure",)
)
def test_create_with_shard_size_of_1_day(qdbd_connection, entry_name):
    table = qdbd_connection.table(entry_name)
    table.create([], datetime.timedelta(hours=24))
    assert len(table.list_columns()) == 0
    assert table.get_shard_size() == datetime.timedelta(hours=24)


@conftest.override_cluster_endpoints(
    transports=("native", "rest-http"), security=("insecure",)
)
def test_create_with_shard_size_of_4_weeks(qdbd_connection, entry_name):
    table = qdbd_connection.table(entry_name)
    table.create([], datetime.timedelta(weeks=4))
    assert len(table.list_columns()) == 0
    assert table.get_shard_size() == datetime.timedelta(weeks=4)


@conftest.override_cluster_endpoints(
    transports=("native", "rest-http"), security=("insecure",)
)
def test_create_with_shard_size_of_more_than_1_year(qdbd_connection, entry_name):
    table = qdbd_connection.table(entry_name)
    table.create([], datetime.timedelta(weeks=52))
    assert len(table.list_columns()) == 0
    assert table.get_shard_size() == datetime.timedelta(weeks=52)


@conftest.override_cluster_endpoints(
    transports=("native", "rest-http"), security=("insecure",)
)
def test_has_ttl_returns_false_when_no_ttl_set(qdbd_connection, entry_name):
    table = qdbd_connection.table(entry_name)
    table.create([])

    assert table.has_ttl() == False


@conftest.override_cluster_endpoints(
    transports=("native", "rest-http"), security=("insecure",)
)
def test_get_ttl_returns_zero_when_no_ttl_set(qdbd_connection, entry_name):
    table = qdbd_connection.table(entry_name)
    table.create([])

    assert table.has_ttl() == False
    assert table.get_ttl() == datetime.timedelta(0)


@conftest.override_cluster_endpoints(
    transports=("native", "rest-http"), security=("insecure",)
)
def test_get_ttl_returns_ttl_when_ttl_set(
    qdbd_connection, native_connection, entry_name, shard_size, ttl
):
    # REST can read the TTL but cannot set it during creation (QDB-20791).
    native_connection.table(entry_name).create([], shard_size=shard_size, ttl=ttl)
    table = qdbd_connection.table(entry_name)

    assert table.has_ttl() == True
    assert table.get_ttl() == ttl


@pytest.fixture
def endpoint_table(qdbd_connection, entry_name):
    return conftest._create_table(qdbd_connection, entry_name)


@conftest.override_cluster_endpoints(
    transports=("native", "rest-http"), security=("insecure",)
)
def test_table_layout(endpoint_table):
    """
    We have hard-coded a certain table layout, this test ensures that this is true.
    """
    expected = [
        ("the_double", quasardb.ColumnType.Double),
        ("the_blob", quasardb.ColumnType.Blob),
        ("the_string", quasardb.ColumnType.String),
        ("the_int64", quasardb.ColumnType.Int64),
        ("the_ts", quasardb.ColumnType.Timestamp),
        ("the_symbol", quasardb.ColumnType.Symbol),
    ]

    col_list = endpoint_table.list_columns()
    got = [(c.name, c.type) for c in col_list]

    assert expected == got


@conftest.override_cluster_endpoints(
    transports=("native", "rest-http"), security=("insecure",)
)
def test_column_lookup(endpoint_table):
    table = endpoint_table
    assert table.column_index_by_id("the_double") == 0
    assert table.column_index_by_id("the_blob") == 1
    assert table.column_index_by_id("the_string") == 2
    assert table.column_index_by_id("the_int64") == 3
    assert table.column_index_by_id("the_ts") == 4

    for index, col in enumerate(table.list_columns()):
        assert table.column_index_by_id(col.name) == index
        assert table.column_id_by_index(index) == col.name
        assert table.column_type_by_id(col.name) == col.type
        assert table.column_type_by_index(index) == col.type
        info = table.column_info_by_index(index)
        assert (info.name, info.type, info.symtable) == (
            col.name,
            col.type,
            col.symtable,
        )

    with pytest.raises(quasardb.Error):
        table.column_index_by_id("foobar")
    with pytest.raises(quasardb.Error):
        table.column_type_by_id("foobar")
    with pytest.raises(quasardb.Error):
        table.column_info_by_index(len(table.list_columns()))
    assert table.column_id_by_index(np.int64(0)) == "the_double"
    with pytest.raises(TypeError):
        table.column_info_by_index(0.5)
    with pytest.raises(TypeError):
        table.column_info_by_index(-1)

    with pytest.raises(TypeError):
        table.column_index_by_id(None)

    with pytest.raises(TypeError):
        table.column_index_by_id()


@conftest.override_cluster_endpoints(
    transports=("native", "rest-http"), security=("insecure",)
)
def test_cannot_double_create(endpoint_table, entry_name):
    with pytest.raises(quasardb.AliasAlreadyExistsError):
        endpoint_table.create(
            [quasardb.ColumnInfo(quasardb.ColumnType.Double, entry_name)]
        )


@conftest.override_cluster_endpoints(
    transports=("native", "rest-http"), security=("insecure",)
)
def test_retrieve_metadata_after_recreation(
    qdbd_connection, native_connection, table_name
):
    table = qdbd_connection.table(table_name)
    table.retrieve_metadata()
    table.create([])
    assert table.list_columns() == []

    # A different handle can replace the whole table under the same name.
    native = native_connection.table(table_name)
    native.remove()
    shard_size = datetime.timedelta(hours=1)
    ttl = datetime.timedelta(days=7)
    native.create(
        [quasardb.ColumnInfo(quasardb.ColumnType.Int64, "n")], shard_size, ttl
    )
    assert table.list_columns() == []
    table.retrieve_metadata()
    assert table.column_id_by_index(0) == "n"
    assert table.get_shard_size() == shard_size
    assert table.get_ttl() == ttl


def _double_col_name(table):
    return table.list_columns()[0].name


def _blob_col_name(table):
    return table.list_columns()[1].name


def _string_col_name(table):
    return table.list_columns()[2].name


def _int64_col_name(table):
    return table.list_columns()[3].name


def _ts_col_name(table):
    return table.list_columns()[4].name


def _symbol_col_name(table):
    return table.list_columns()[5].name


def _start_time(intervals):
    return intervals[0][0]


def _start_year(intervals):
    return intervals[0][0]
