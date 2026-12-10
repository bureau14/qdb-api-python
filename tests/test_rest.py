"""Exercise the REST connection lifecycle, queries, and Arrow writes."""

import asyncio
import json

import httpx
import numpy as np
import pandas as pd
import pyarrow as pa
import pytest
import conftest
import quasardb
import quasardb.numpy as qdbnp
import quasardb.pandas as qdbpd
import quasardb.rest as rest


@pytest.mark.parametrize(
    "constructor,uri",
    [
        ("Cluster", "https://[::1"),
        ("Cluster", "http://localhost:bad-port/"),
        ("RestCluster", "https://[::1"),
        ("RestCluster", "http://localhost:bad-port/"),
        ("RestCluster", "ftp://localhost"),
    ],
)
def test_invalid_uri(constructor, uri):
    with pytest.raises(quasardb.InvalidArgumentError):
        getattr(quasardb, constructor)(uri)


def _answer(conn):
    with conn.stream_query("SELECT 42 AS answer") as stream:
        return list(stream)[0]["answer"].tolist()


@conftest.override_cluster_endpoints()
def test_cluster_selects_transport_by_uri_and_matches_direct_connection(
    qdbd_connection, cluster_settings
):
    settings = cluster_settings.copy()
    uri = settings.pop("uri")
    expected_type = (
        quasardb.RestCluster if uri.startswith("http") else quasardb.quasardb.Cluster
    )
    assert isinstance(qdbd_connection, expected_type)
    assert isinstance(qdbd_connection, quasardb.Cluster) == (
        expected_type is quasardb.quasardb.Cluster
    )
    assert _answer(qdbd_connection) == [42]
    with quasardb.Cluster(uri, **settings) as positional_connection:
        assert type(positional_connection) is type(qdbd_connection)
    with expected_type(uri, **settings) as conn:
        assert conn.uri() == uri
        assert _answer(conn) == [42]
    assert not conn.is_open()
    conn.close()


def test_native_rejects_rest_option(qdbd_settings):
    with pytest.raises(TypeError):
        quasardb.Cluster(qdbd_settings["uri"]["insecure"], verify=True)


@conftest.override_cluster_endpoints(transports=("rest-http", "rest-https"))
def test_query_refreshes_token_and_retries_login(rest_connection):
    conn = rest_connection
    # A rejected access token triggers a refresh and retries the query.
    conn._tokens["access_token"] = "invalid-access-token"
    assert _answer(conn) == [42]
    assert conn._tokens["access_token"] != "invalid-access-token"

    # A rejected refresh token makes the client log in again before retrying.
    conn._tokens["access_token"] = "invalid-access-token"
    conn._tokens["refresh_token"] = "invalid-refresh-token"
    assert _answer(conn) == [42]
    assert conn._tokens["refresh_token"] != "invalid-refresh-token"


@conftest.override_cluster_endpoints(transports=("rest-https",), security=("insecure",))
@pytest.mark.parametrize(
    "options", [{}, {"verify": True}], ids=["default", "verify-true"]
)
def test_https_verification_rejects_self_signed_certificate(cluster_settings, options):
    conn = quasardb.Cluster(cluster_settings["uri"], **options)
    with pytest.raises(httpx.ConnectError, match="(?i)certificate verify failed"):
        with conn:
            pass
    assert not conn.is_open()


@pytest.mark.parametrize("constructor", ["Cluster", "RestCluster"])
def test_encryption_requires_https(constructor):
    with pytest.raises(quasardb.InvalidArgumentError, match="HTTPS"):
        getattr(quasardb, constructor)("http://127.0.0.1", enable_encryption=True)


@conftest.override_cluster_endpoints(
    transports=("rest-http", "rest-https"), security=("secure",)
)
def test_credentials_file(cluster_settings, tmp_path):
    settings = cluster_settings
    credentials = tmp_path / "user.json"
    credentials.write_text(
        json.dumps(
            {
                "username": settings["user_name"],
                "secret_key": settings["user_private_key"],
            }
        )
    )
    with quasardb.RestCluster(
        settings["uri"],
        user_security_file=str(credentials),
        cluster_public_key="ignored",
        cluster_public_key_file="ignored",
        do_version_check=True,
        client_max_parallelism=3,
        verify=settings.get("verify", True),
    ) as conn:
        assert _answer(conn) == [42]


@pytest.mark.parametrize(
    "options",
    [
        {"user_name": "incomplete"},
        {"user_private_key": "incomplete"},
        {"user_name": "u", "user_private_key": "k", "user_security_file": "unused"},
        {"user_security_file": "does-not-exist"},
    ],
)
def test_invalid_credentials(options):
    with pytest.raises(quasardb.InvalidArgumentError):
        quasardb.RestCluster("http://127.0.0.1", **options)


@pytest.mark.parametrize(
    "contents",
    [
        "{",
        "[]",
        "{}",
        '{"username": "", "secret_key": ""}',
        '{"username": 1, "secret_key": "k"}',
    ],
)
def test_malformed_credentials_file(tmp_path, contents):
    credentials = tmp_path / "user.json"
    credentials.write_text(contents)
    with pytest.raises(quasardb.InvalidArgumentError):
        quasardb.RestCluster("http://127.0.0.1", user_security_file=str(credentials))


@conftest.override_cluster_endpoints(transports=("rest-http", "rest-https"))
def test_invalid_query(rest_connection):
    with pytest.raises(quasardb.InvalidQueryError, match="400"):
        with rest_connection.stream_query("THIS IS NOT SQL"):
            pass


@conftest.override_cluster_endpoints(transports=("rest-http", "rest-https"))
def test_connection_reusable_after_stream_exit(rest_connection):
    with rest_connection.stream_query("SELECT 42 AS answer") as batches:
        next(batches)
    assert _answer(rest_connection) == [42]


@conftest.override_cluster_endpoints(transports=("rest-http", "rest-https"))
def test_closed_connection_rejects_query(rest_connection):
    rest_connection.close()
    stream = rest_connection.stream_query("SELECT 1")
    with pytest.raises(quasardb.InvalidHandleError):
        with stream:
            pass


@conftest.override_cluster_endpoints(transports=("rest-http", "rest-https"))
@pytest.mark.parametrize(
    "query,kind",
    [
        ("#sql SELECT CAST('-9223372036854775808' AS BIGINT) AS value", "i"),
        ("#sql SELECT CAST('nan' AS DOUBLE) AS value", "f"),
    ],
)
def test_rest_sentinels_are_values(rest_connection, query, kind):
    # Native writes turn these values into nulls. DuckDB literals let us check
    # that the Python client preserves a valid NaN and minimum int64.
    with rest_connection.stream_query(query) as stream:
        array = next(stream)["value"]
        assert array.dtype.kind == kind
        assert not array.mask[0]
        if kind == "i":
            assert array[0] == -(2**63)
        else:
            assert np.isnan(array[0])


@pytest.fixture
def rest_client(monkeypatch):
    client = httpx.AsyncClient

    def connect(handler):
        def route(request):
            if request.url.path == "/api/v2/auth/login":
                return httpx.Response(
                    200, json={"access_token": "access", "refresh_token": "refresh"}
                )
            assert request.headers["Authorization"] == "Bearer access"
            return handler(request)

        monkeypatch.setattr(
            rest.httpx,
            "AsyncClient",
            lambda **kwargs: client(transport=httpx.MockTransport(route), **kwargs),
        )
        return quasardb.Cluster("http://mock")

    return connect


def _arrow_request(request):
    assert request.method == "POST"
    assert request.url.path == "/api/v2/rows"
    assert request.headers["Content-Type"] == "application/vnd.apache.arrow.stream"
    with pa.ipc.open_stream(request.content) as stream:
        return stream.read_all()


def test_pandas_write_reuses_rest_table_schema(rest_client):
    # The handle is lazy. Pandas loads the schema once after creation and NumPy
    # reuses it when encoding the same handle.
    requests = []

    def respond(request):
        requests.append(request)
        if request.method == "GET":
            return httpx.Response(
                200,
                json={
                    "columns": [
                        {"name": "$timestamp", "type": "timestamp"},
                        {"name": "count", "type": "int64"},
                    ]
                },
            )
        if request.url.path == "/api/v2/tables":
            return httpx.Response(201)
        return httpx.Response(200)

    with rest_client(respond) as conn:
        table = conn.table("measurements")
        assert table.get_name() == "measurements"
        assert requests == []
        frame = pd.DataFrame(
            {"count": [42]},
            index=pd.DatetimeIndex(["2026-01-01"], tz="America/New_York"),
        )
        result = qdbpd.write_dataframe(frame, conn, table, create=True)

    assert result == [table]
    create, metadata, rows = requests
    assert (create.method, create.url.path) == ("POST", "/api/v2/tables")
    assert json.loads(create.content) == {
        "name": "measurements",
        "shard_size": 86_400_000,
        "columns": [{"name": "count", "type": "int64"}],
    }
    assert (metadata.method, metadata.url.path) == (
        "GET",
        "/api/v2/tables/measurements",
    )
    submitted = _arrow_request(rows)
    assert submitted["count"].to_pylist() == [42]
    assert submitted["$timestamp"].to_pylist() == [pd.Timestamp("2026-01-01T05:00:00")]
    assert dict(rows.url.params) == {"push-mode": "transactional"}


def test_numpy_write_serializes_destination_types_and_masks(rest_client):
    # Destination types determine the wire schema, including the integer
    # field whose input is fully masked.
    requests = []

    def respond(request):
        if request.method == "GET":
            return httpx.Response(
                200,
                json={
                    "columns": [
                        {"name": "double", "type": "double"},
                        {"name": "empty", "type": "int64"},
                        {"name": "label", "type": "string"},
                        {"name": "symbol", "type": "symbol", "symtable": "labels"},
                        {"name": "blob", "type": "blob"},
                        {"name": "time", "type": "timestamp"},
                    ]
                },
            )
        requests.append(request)
        return httpx.Response(200)

    index = np.array(
        ["2026-01-01T12:00:00.000000123", "2026-01-02"], dtype="datetime64[ns]"
    )
    times = np.array(
        ["2026-02-01T12:00:00.000000456", "2026-02-02"], dtype="datetime64[ns]"
    )
    with rest_client(respond) as conn:
        writer = conn.writer()
        [table] = qdbnp.write_arrays(
            {
                "$timestamp": index,
                "double": np.ma.array([1.5, 2.5], mask=[False, True]),
                "empty": np.ma.array([1, 2], mask=True),
                "label": np.array(["é\0x", "東京"]),
                "symbol": np.array(["buy", "sell"]),
                "blob": np.array([b"\x00\xff", b"second"], dtype=object),
                "time": np.ma.array(times, mask=[True, False]),
            },
            conn,
            "source",
            writer=writer,
            push_mode=quasardb.WriterPushMode.Fast,
            deduplicate=["$timestamp", "symbol"],
            deduplication_mode="upsert",
        )
        assert table.list_columns()[3].symtable == "labels"

    [request] = requests
    assert dict(request.url.params) == {
        "push-mode": "fast",
        "deduplication-columns": "$timestamp,symbol",
        "deduplication-mode": "upsert",
    }
    submitted = _arrow_request(request)
    assert submitted.schema == pa.schema(
        [
            ("$table", pa.string()),
            ("$timestamp", pa.timestamp("ns")),
            ("double", pa.float64()),
            ("empty", pa.int64()),
            ("label", pa.string()),
            ("symbol", pa.string()),
            ("blob", pa.binary()),
            ("time", pa.timestamp("ns")),
        ]
    )
    assert submitted.to_pydict() == {
        "$table": ["source", "source"],
        "$timestamp": list(pd.to_datetime(index)),
        "double": [1.5, None],
        "empty": [None, None],
        "label": ["é\0x", "東京"],
        "symbol": ["buy", "sell"],
        "blob": [b"\x00\xff", b"second"],
        "time": [None, pd.Timestamp(times[1])],
    }


@pytest.mark.parametrize("fail_second", [False, True])
def test_rest_write_splits_ipc_in_order(rest_client, monkeypatch, fail_second):
    # Use one real IPC body to set the cap so the check includes framing.
    # An interrupted second response must stop the write without replay.
    requests = []

    class InterruptedResponse(httpx.AsyncByteStream):
        def __aiter__(self):
            return self

        async def __anext__(self):
            raise httpx.ReadTimeout("response interrupted")

    def respond(request):
        if request.method == "GET":
            return httpx.Response(
                200, json={"columns": [{"name": "value", "type": "blob"}]}
            )
        requests.append(request)
        if fail_second and len(requests) == 2:
            return httpx.Response(200, stream=InterruptedResponse())
        return httpx.Response(200)

    index = np.arange(4).astype("datetime64[ns]")
    values = np.array([bytes([i]) * 500 for i in range(1, 5)], dtype=object)
    with rest_client(respond) as conn:
        table = conn.table("source")
        qdbnp.write_arrays([values[:1]], conn, table, index=index[:1])
        [single] = requests
        limit = len(single.content)
        requests.clear()
        monkeypatch.setattr(rest, "_MAX_ROWS_BODY_BYTES", limit)
        if fail_second:
            with pytest.raises(httpx.ReadTimeout):
                qdbnp.write_arrays([values], conn, table, index=index)
        else:
            qdbnp.write_arrays([values], conn, table, index=index)

    count = 2 if fail_second else len(values)
    assert len(requests) == count
    for request, timestamp, value in zip(requests, index[:count], values[:count]):
        assert len(request.content) == limit
        submitted = _arrow_request(request)
        np.testing.assert_array_equal(submitted["$timestamp"].to_numpy(), [timestamp])
        assert submitted["value"].to_pylist() == [value]


def test_rest_write_rejects_an_oversized_row(rest_client, monkeypatch):
    def respond(request):
        assert request.method == "GET"
        return httpx.Response(
            200, json={"columns": [{"name": "value", "type": "blob"}]}
        )

    monkeypatch.setattr(rest, "_MAX_ROWS_BODY_BYTES", 512)
    with rest_client(respond) as conn, pytest.raises(quasardb.InvalidArgumentError):
        qdbnp.write_arrays(
            [np.array([b"a" * 1024], dtype=object)],
            conn,
            "source",
            index=np.array(["2026-01-01"], dtype="datetime64[ns]"),
        )


def test_rest_write_rejects_untyped_timestamp_index(rest_client):
    def respond(request):
        assert request.method == "GET"
        return httpx.Response(
            200, json={"columns": [{"name": "count", "type": "int64"}]}
        )

    # An integer Unix timestamp would otherwise be encoded as nanoseconds.
    with rest_client(respond) as conn, pytest.raises(quasardb.IncompatibleTypeError):
        qdbnp.write_arrays(
            [np.array([42])], conn, "source", index=np.array([1767225600])
        )


def test_rest_lookup_keeps_same_name_bound_to_each_connection(rest_client):
    def serve_column(name):
        def respond(request):
            if request.method == "GET":
                return httpx.Response(
                    200, json={"columns": [{"name": name, "type": "int64"}]}
                )
            assert _arrow_request(request).column_names == [
                "$table",
                "$timestamp",
                name,
            ]
            return httpx.Response(200)

        return respond

    # Identical table names can resolve to different schemas on two endpoints.
    with rest_client(serve_column("bid")) as first, rest_client(
        serve_column("ask")
    ) as second:
        index = np.array(["2026-01-01"], dtype="datetime64[ns]")
        qdbnp.write_arrays([np.array([41])], first, "source", index=index)
        qdbnp.write_arrays([np.array([42])], second, "source", index=index)


def test_native_deduplication_accepts_comma_in_column_name(
    native_connection, table_name
):
    table = native_connection.table(table_name)
    column = "a,b"
    table.create([quasardb.ColumnInfo(quasardb.ColumnType.Int64, column)])
    index = np.array(["2026-01-01"], dtype="datetime64[ns]")

    qdbnp.write_arrays([np.array([42])], native_connection, table, index=index)
    qdbnp.write_arrays(
        [np.array([42])],
        native_connection,
        table,
        index=index,
        deduplicate=[column],
    )

    stored_index, stored_columns = qdbnp.read_arrays(native_connection, [table])
    np.testing.assert_array_equal(stored_index, index)
    assert stored_columns[column].tolist() == [42]


@conftest.override_cluster_endpoints(transports=("rest-http", "rest-https"))
def test_rest_table_and_writer_async(cluster_settings, native_connection, table_name):
    index = np.array(["2026-01-01"], dtype="datetime64[ns]")

    async def write_and_query():
        # Create, inspect, write, and query on the same connection and event loop.
        async with quasardb.Cluster(**cluster_settings) as conn:
            table = conn.table(table_name)
            columns = [quasardb.ColumnInfo(quasardb.ColumnType.Int64, "count")]
            await table.create_async(columns)
            with pytest.raises(quasardb.AliasAlreadyExistsError):
                await table.create_async(columns)
            assert [column.name for column in await table.list_columns_async()] == [
                "count"
            ]
            data = rest._RestWriterData()
            data.append(table, index, [np.ma.array([42], dtype=np.int64)])
            await conn.writer().push_async(data)
            _, result = await qdbnp.query_async(
                conn, f'SELECT "count" FROM "{table_name}"', dict=True
            )
            return result["count"].tolist()

    assert asyncio.run(write_and_query()) == [42]
    native_table = native_connection.table(table_name)
    stored_index, stored_columns = qdbnp.read_arrays(native_connection, [native_table])
    np.testing.assert_array_equal(stored_index, index)
    assert stored_columns["count"].tolist() == [42]


def test_rest_deduplication_rejects_comma_in_column_name(rest_client):
    # A comma in the schema is legal. The deduplication URL cannot address it
    # without interpreting it as two column names.
    def respond(request):
        assert request.method == "GET"
        return httpx.Response(200, json={"columns": [{"name": "a,b", "type": "int64"}]})

    with rest_client(respond) as conn, pytest.raises(quasardb.InvalidArgumentError):
        qdbnp.write_arrays(
            [np.array([42])],
            conn,
            "source",
            index=np.array(["2026-01-01"], dtype="datetime64[ns]"),
            deduplicate=True,
        )


@pytest.mark.parametrize(
    "options",
    [
        {"push_mode": quasardb.WriterPushMode.Truncate},
        {"truncate": True},
        {"truncate": ()},
        {"truncate_range": (None, None)},
        {"truncate_range": ()},
        {"write_through": False},
        {"retries": 1},
        {"range": (None, None)},
    ],
)
def test_pandas_rejects_unsupported_rest_options_before_uploading_rows(
    rest_client, options
):
    requests = []

    def respond(request):
        requests.append((request.method, request.url.path))
        if request.method == "GET":
            return httpx.Response(
                200, json={"columns": [{"name": "count", "type": "int64"}]}
            )
        return httpx.Response(201)

    frame = pd.DataFrame({"count": [42]}, index=pd.DatetimeIndex(["2026-01-01"]))
    with rest_client(respond) as conn, pytest.raises(quasardb.InvalidArgumentError):
        qdbpd.write_dataframe(frame, conn, "source", create=True, **options)

    # pandas may create a table before it delegates submission to the writer.
    assert requests == [("POST", "/api/v2/tables"), ("GET", "/api/v2/tables/source")]


def test_numpy_rejects_native_writer_on_rest_connection(rest_client, native_connection):
    def respond(request):
        pytest.fail("unexpected request: " + request.url.path)

    with rest_client(respond) as conn, pytest.raises(quasardb.InvalidArgumentError):
        qdbnp.write_arrays([], conn, "source", writer=native_connection.writer())
