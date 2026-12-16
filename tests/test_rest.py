"""Exercise REST dispatch, authentication and streaming with live and controlled responses."""

import asyncio
import json
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from functools import partial

import httpx
import numpy as np
import pytest
import conftest
import quasardb
import quasardb.numpy as qdbnp
import quasardb.pandas as qdbpd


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
        assert not hasattr(qdbd_connection, "stream_query_async")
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
    with pytest.raises(httpx.ConnectError, match="(?i)certificate verify failed"):
        quasardb.Cluster(cluster_settings["uri"], **options)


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


@conftest.override_cluster_endpoints(
    transports=("rest-http", "rest-https"), query_modes=("sync", "async")
)
def test_invalid_query(rest_query):
    # The server rejects invalid SQL before the caller reads the first batch.
    with pytest.raises(quasardb.InvalidQueryError, match="400"):
        rest_query("THIS IS NOT SQL", collect=False)


@conftest.override_cluster_endpoints(transports=("rest-http", "rest-https"))
def test_connection_reusable_after_stream_exit(rest_connection):
    with rest_connection.stream_query("SELECT 42 AS answer") as batches:
        next(batches)
    assert _answer(rest_connection) == [42]


@conftest.override_cluster_endpoints(transports=("rest-http", "rest-https"))
def test_rest_sync_lifecycle(rest_connection, cluster_settings):
    assert rest_connection.is_open()
    rest_connection.close()
    assert not rest_connection.is_open()
    assert rest_connection.uri() == cluster_settings["uri"]
    with pytest.raises(quasardb.InvalidHandleError):
        with rest_connection:
            pass
    with pytest.raises(quasardb.InvalidHandleError):
        with rest_connection.stream_query("SELECT 1"):
            pass


@conftest.override_cluster_endpoints(
    transports=("rest-http", "rest-https"), query_modes=("sync", "async")
)
@pytest.mark.parametrize(
    "query,kind",
    [
        ("#sql SELECT CAST('-9223372036854775808' AS BIGINT) AS value", "i"),
        ("#sql SELECT CAST('nan' AS DOUBLE) AS value", "f"),
    ],
)
def test_rest_sentinels_are_values(rest_query, query, kind):
    # Native writes turn these values into nulls. DuckDB literals let us check
    # that the Python client preserves a valid NaN and minimum int64.
    array = rest_query(query)[0]["value"]
    assert array.dtype.kind == kind
    assert not array.mask[0]
    if kind == "i":
        assert array[0] == -(2**63)
    else:
        assert np.isnan(array[0])


def test_native_import_without_rest_dependencies():
    subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys
sys.modules["httpx"] = sys.modules["pyarrow"] = None
import quasardb
assert quasardb.Cluster
assert "quasardb.rest" not in sys.modules
""",
        ],
        check=True,
    )


@conftest.override_cluster_endpoints(transports=("rest-http",), security=("insecure",))
def test_rest_sync_query_runs_inside_an_event_loop(cluster_settings):
    # Jupyter already runs an event loop on the thread that executes notebook cells.
    async def run():
        with quasardb.Cluster(**cluster_settings) as conn:
            assert qdbpd.query(conn, "SELECT 42 AS answer")["answer"].tolist() == [42]
        assert not conn.is_open()

    asyncio.run(run())


@conftest.override_cluster_endpoints(transports=("rest-http",), security=("insecure",))
def test_rest_sync_connection_allows_overlapping_streams(rest_connection):
    # Each worker waits at the barrier after opening its response. The second
    # arrival releases both workers to read their first batch. If the connection
    # serializes the streams, the first worker times out waiting for the second.
    both_open = threading.Barrier(2, timeout=10)

    def query(value):
        with rest_connection.stream_query(
            "SELECT {} AS answer".format(value)
        ) as stream:
            both_open.wait()
            return next(stream)["answer"].tolist()

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert list(pool.map(query, [41, 42])) == [[41], [42]]


class _AsyncPairBarrier:
    """Release both tasks once the second task arrives. Use once per pair."""

    def __init__(self):
        self._first_arrived = False
        self._both_arrived = asyncio.Event()

    async def wait(self):
        if self._first_arrived:
            self._both_arrived.set()
        else:
            self._first_arrived = True
            await self._both_arrived.wait()


@conftest.override_cluster_endpoints(transports=("rest-http",), security=("insecure",))
def test_async_rest_connection_allows_overlapping_streams(async_rest_connection):
    async def run():
        async with async_rest_connection as conn:
            both_open = _AsyncPairBarrier()

            async def query(value):
                async with conn.stream_query_async(
                    "SELECT {} AS answer".format(value)
                ) as stream:
                    # Keep each response open until the other query has one too.
                    await asyncio.wait_for(both_open.wait(), timeout=10)
                    return [batch["answer"].tolist() async for batch in stream]

            assert await asyncio.gather(query(41), query(42)) == [[[41]], [[42]]]

    asyncio.run(run())


@conftest.override_cluster_endpoints(transports=("rest-http",), security=("insecure",))
def test_async_rest_rejects_cross_loop_use(async_rest_connection):
    async def foreign(conn):
        with pytest.raises(RuntimeError, match="different event loop"):
            await conn.__aenter__()
        with pytest.raises(RuntimeError, match="different event loop"):
            async with conn.stream_query_async("SELECT 1"):
                pass
        with pytest.raises(RuntimeError, match="different event loop"):
            await conn.aclose()

    async def owner():
        async with async_rest_connection as conn:
            await asyncio.to_thread(asyncio.run, foreign(conn))
            assert conn.is_open()
            assert (await qdbpd.query_async(conn, "SELECT 42 AS answer"))[
                "answer"
            ].tolist() == [42]
        assert not conn.is_open()

    asyncio.run(owner())


@conftest.override_cluster_endpoints(transports=("rest-http", "rest-https"))
def test_async_rest_lifecycle(async_rest_connection, cluster_settings):
    conn = async_rest_connection

    async def check_inactive(state):
        assert not conn.is_open()
        assert conn.uri() == cluster_settings["uri"]
        with pytest.raises(quasardb.InvalidHandleError, match=state):
            async with conn.stream_query_async("SELECT 1"):
                pass

    async def run():
        await check_inactive("unopened")
        async with conn as entered:
            assert entered is conn and conn.is_open()
            assert conn.uri() == cluster_settings["uri"]
            assert not hasattr(conn, "stream_query")
            with pytest.raises(quasardb.InvalidHandleError):
                await conn.__aenter__()
            async with conn.stream_query_async("SELECT 42 AS answer") as stream:
                assert [batch["answer"].tolist() async for batch in stream] == [[42]]
            await conn.aclose()
        await check_inactive("not open")
        with pytest.raises(quasardb.InvalidHandleError, match="only be entered once"):
            await conn.__aenter__()

    asyncio.run(run())


@conftest.override_cluster_endpoints(transports=("rest-http", "rest-https"))
def test_concurrent_async_queries_share_refresh(async_rest_connection):
    """Ensure two rejected requests share one refresh on a live connection."""

    async def run():
        actions = []
        both_sent = _AsyncPairBarrier()

        async def record_request(request):
            actions.append(request.url.path.rsplit("/", 1)[-1])
            # Hold each request until both have captured the rejected token.
            if request.headers.get("Authorization") == "Bearer invalid-access-token":
                await both_sent.wait()

        async with async_rest_connection as conn:
            conn._client.event_hooks["request"].append(record_request)
            assert await asyncio.gather(_answer_async(conn), _answer_async(conn)) == [
                [42],
                [42],
            ]
            assert actions == ["query", "query"]

            actions.clear()
            conn._tokens["access_token"] = "invalid-access-token"
            assert await asyncio.gather(_answer_async(conn), _answer_async(conn)) == [
                [42],
                [42],
            ]
            assert actions == ["query", "query", "refresh", "query", "query"]

    asyncio.run(asyncio.wait_for(run(), timeout=10))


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


@pytest.mark.parametrize("query_mode", ["sync", "async"])
@pytest.mark.parametrize(
    "refresh_status, recovery",
    [(200, ["refresh"]), (401, ["refresh", "login"])],
    ids=["refresh", "login"],
)
def test_overlapping_rejections_with_identical_tokens(
    query_mode, rest_transport, arrow_bytes, refresh_status, recovery
):
    """Retry each query once even when the new pair has identical token text."""
    actions = []
    rejected = []
    tokens = {"access_token": "same-access", "refresh_token": "same-refresh"}

    def respond(request):
        action = request.url.path.rsplit("/", 1)[-1]
        actions.append(action)
        if action == "login":
            return httpx.Response(200, json=tokens)
        if action == "refresh":
            assert any(response.is_closed for response in rejected)
            assert json.loads(request.content) == {"refresh_token": "same-refresh"}
            return httpx.Response(refresh_status, json=tokens)
        assert request.headers["Authorization"] == "Bearer same-access"
        if actions.count("query") <= 2:
            response = httpx.Response(401, stream=httpx.ByteStream(b""))
            rejected.append(response)
            return response
        return httpx.Response(200, stream=httpx.ByteStream(arrow_bytes))

    async def run():
        both_sent = _AsyncPairBarrier()

        async def handle_async(request):
            response = respond(request)
            if response in rejected:
                await both_sent.wait()
            return response

        rest_transport(handle_async)
        async with quasardb.AsyncRestCluster("http://localhost:8080") as conn:
            assert await asyncio.gather(_answer_async(conn), _answer_async(conn)) == [
                [42],
                [42],
            ]

    if query_mode == "async":
        asyncio.run(asyncio.wait_for(run(), timeout=10))
    else:
        both_sent = threading.Barrier(2, timeout=10)

        def handle_sync(request):
            response = respond(request)
            if response in rejected:
                both_sent.wait()
            return response

        rest_transport(handle_sync)
        with quasardb.RestCluster("http://localhost:8080") as conn:
            with ThreadPoolExecutor(max_workers=2) as pool:
                assert list(pool.map(_answer, [conn, conn])) == [[42], [42]]

    assert actions == ["login", "query", "query"] + recovery + ["query", "query"]
    assert all(response.is_closed for response in rejected)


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


@pytest.mark.parametrize(
    "cluster_settings", [{"uri": "http://localhost:8080"}], ids=["mock"]
)
@pytest.mark.parametrize("entry", ["unread", "cluster", "numpy", "pandas"])
def test_async_rest_early_exit_closes_response(
    async_rest_connection, query_responses, arrow_bytes, entry
):
    responses = query_responses(httpx.ByteStream(arrow_bytes))
    query = "SELECT 42 AS answer"

    async def run():
        async with async_rest_connection as conn:
            if entry in ("unread", "cluster"):
                async with conn.stream_query_async(query) as stream:
                    if entry == "cluster":
                        await stream.__anext__()
            else:
                adapter = qdbnp if entry == "numpy" else qdbpd
                stream = adapter.stream_query_async(conn, query)
                try:
                    async for batch in stream:
                        break
                    assert not responses[0].is_closed
                finally:
                    await stream.aclose()
            assert responses[0].is_closed
            assert await _answer_async(conn) == [42]

    asyncio.run(run())


@pytest.mark.parametrize(
    "cluster_settings", [{"uri": "http://localhost:8080"}], ids=["mock"]
)
def test_cancel_pending_arrow_read(async_rest_connection, query_responses):
    async def run():
        reading = asyncio.Event()

        class PendingBody(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b""
                reading.set()
                await asyncio.Event().wait()

        responses = query_responses(PendingBody())
        async with async_rest_connection as conn:
            task = asyncio.create_task(_answer_async(conn))
            await reading.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert responses[0].is_closed
            assert await _answer_async(conn) == [42]

    asyncio.run(asyncio.wait_for(run(), timeout=10))


@pytest.mark.parametrize("query_mode", ["sync", "async"])
@pytest.mark.parametrize(
    "error",
    [httpx.ReadTimeout, httpx.RemoteProtocolError],
    ids=["timeout", "midstream"],
)
def test_rest_stream_failure_is_terminal(
    query_mode, query_responses, arrow_bytes, error
):
    class InterruptedBody(httpx.ByteStream):
        def __iter__(self):
            yield from super().__iter__()
            raise error("interrupted read")

        async def __aiter__(self):
            for chunk in self:
                yield chunk

    # Omit the eight-byte Arrow end marker so the next read hits the HTTP error.
    responses = query_responses(InterruptedBody(arrow_bytes[:-8]))
    query = "SELECT 42 AS answer"

    async def run():
        async with quasardb.AsyncRestCluster("http://localhost:8080") as conn:
            async with conn.stream_query_async(query) as stream:
                assert (await stream.__anext__())["answer"].tolist() == [42]
                with pytest.raises(error):
                    await stream.__anext__()
                with pytest.raises(StopAsyncIteration):
                    await stream.__anext__()
            assert responses[0].is_closed
            assert await _answer_async(conn) == [42]

    if query_mode == "async":
        asyncio.run(run())
    else:
        with quasardb.RestCluster("http://localhost:8080") as conn:
            with conn.stream_query(query) as stream:
                assert next(stream)["answer"].tolist() == [42]
                with pytest.raises(error):
                    next(stream)
                with pytest.raises(StopIteration):
                    next(stream)
            assert responses[0].is_closed
            assert _answer(conn) == [42]
