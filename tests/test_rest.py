"""Exercise REST dispatch, authentication and streaming with live and controlled responses."""

import asyncio
import json
import sys
from functools import partial

import httpx
import numpy as np
import pytest
import conftest
import quasardb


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


async def _answer_async(conn):
    async with conn.stream_query_async("SELECT 42 AS answer") as stream:
        return [value async for batch in stream for value in batch["answer"].tolist()]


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
    if uri.startswith("http"):
        assert not hasattr(qdbd_connection, "table")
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
def rest_transport(monkeypatch):
    """Route both REST clients through the test's HTTPX request handler."""

    def install(handler):
        transport = httpx.MockTransport(handler)
        for name in ("Client", "AsyncClient"):
            monkeypatch.setattr(
                httpx, name, partial(getattr(httpx, name), transport=transport)
            )

    return install


@pytest.fixture
def arrow_bytes():
    import pyarrow as pa

    sink = pa.BufferOutputStream()
    batch = pa.record_batch([pa.array([42])], names=["answer"])
    with pa.ipc.new_stream(sink, batch.schema) as writer:
        writer.write_batch(batch)
    return sink.getvalue().to_pybytes()


@pytest.fixture
def query_responses(rest_transport, arrow_bytes):
    """Serve the supplied first body and a complete result for every later query."""

    def install(first):
        responses = []

        def handle(request):
            if request.url.path.endswith("/auth/login"):
                return httpx.Response(
                    200, json={"access_token": "a", "refresh_token": "r"}
                )
            body = httpx.ByteStream(arrow_bytes) if responses else first
            response = httpx.Response(
                200, stream=body, headers={"Transfer-Encoding": "chunked"}
            )
            responses.append(response)
            return response

        rest_transport(handle)
        return responses

    return install


@pytest.mark.skipif(
    sys.version_info < (3, 11), reason="REST connections require Python 3.11"
)
def test_cancel_pending_arrow_read(query_responses):
    async def run():
        reading = asyncio.Event()

        class PendingBody(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b""
                reading.set()
                await asyncio.Event().wait()

        responses = query_responses(PendingBody())
        async with quasardb.RestCluster("http://localhost:8080") as conn:
            task = asyncio.create_task(_answer_async(conn))
            await reading.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert responses[0].is_closed
            assert await _answer_async(conn) == [42]

    asyncio.run(asyncio.wait_for(run(), timeout=10))
