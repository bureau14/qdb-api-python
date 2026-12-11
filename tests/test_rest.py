"""Real service tests for transport dispatch, REST authentication/lifecycle, and writes."""

import asyncio
import json

import httpx
import numpy as np
import pytest
import conftest
import quasardb
import quasardb.numpy as qdbnp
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


@conftest.override_cluster_endpoints(transports=("rest-http", "rest-https"))
def test_rest_table_and_writer_async(cluster_settings, native_connection, table_name):
    index = np.array(["2026-01-01"], dtype="datetime64[ns]")

    async def write_and_query():
        # Create, inspect, write, and query on the same connection and event loop.
        async with quasardb.Cluster(**cluster_settings) as conn:
            table = conn.table(table_name)
            columns = [quasardb.ColumnInfo(quasardb.ColumnType.Int64, "count")]
            await table.create_async(columns)
            returned = await table.list_columns_async()
            returned[0].name = "renamed"
            with pytest.raises(quasardb.AliasAlreadyExistsError):
                await table.create_async(
                    [quasardb.ColumnInfo(quasardb.ColumnType.Double, "other")]
                )
            assert [column.name for column in await table.list_columns_async()] == [
                "count"
            ]
            data = rest.RestWriterData()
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


@conftest.override_cluster_endpoints(transports=("rest-http", "rest-https"))
def test_rest_deduplication_rejects_comma_in_column_name(rest_connection, table_name):
    table = rest_connection.table(table_name)
    table.create([quasardb.ColumnInfo(quasardb.ColumnType.Int64, "a,b")])
    with pytest.raises(quasardb.InvalidArgumentError, match="cannot contain commas"):
        qdbnp.write_arrays(
            [np.array([42])],
            rest_connection,
            table,
            index=np.array(["2026-01-01"], dtype="datetime64[ns]"),
            deduplicate=True,
        )
