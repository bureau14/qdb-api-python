"""Exercise REST queries and connection lifetime against a live cluster."""

import asyncio
import json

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


async def _answer_async(conn):
    async with conn.stream_query_async("SELECT 42 AS answer") as stream:
        return [batch["answer"].tolist() async for batch in stream]


@conftest.override_cluster_endpoints(transports=("rest-http", "rest-https"))
@pytest.mark.parametrize(
    "refresh_token_valid,expected_actions",
    [
        pytest.param(True, ["refresh"], id="refresh"),
        pytest.param(False, ["refresh", "login"], id="login"),
    ],
)
def test_query_recovers_after_access_token_rejection(
    rest_connection, refresh_token_valid, expected_actions
):
    """Recover with a refresh or a new login according to the server's response."""
    # Replace issued tokens to trigger rejection without waiting for expiry.
    # 1. Keep or invalidate the refresh token to select the recovery path.
    # 2. Check the actual requests because either path can return the same rows.

    # 1. Select the recovery path.
    conn = rest_connection
    assert _answer(conn) == [42]
    _, refresh_token = conn._tokens
    if not refresh_token_valid:
        refresh_token = "invalid-refresh-token"
    conn._tokens = ("invalid-access-token", refresh_token)

    # 2. Check the recovery requests.
    actions = []

    async def record_request(request):
        if "/auth/" in request.url.path:
            actions.append(request.url.path.rsplit("/", 1)[-1])

    conn._client.event_hooks["request"].append(record_request)
    assert _answer(conn) == [42]
    assert actions == expected_actions


@conftest.override_cluster_endpoints(transports=("rest-http", "rest-https"))
def test_concurrent_async_queries_share_refresh(async_rest_connection):
    """Two concurrent queries share a refresh after both requests are rejected."""

    async def exercise():
        actions = []
        rejected_access_token = "invalid-access-token"
        rejected_requests = []
        both_rejected = asyncio.Event()

        async def record_request(request):
            if "/auth/" in request.url.path:
                actions.append(request.url.path.rsplit("/", 1)[-1])
            if (
                request.headers.get("Authorization")
                == "Bearer " + rejected_access_token
            ):
                # The first outgoing request waits for the second to use this token.
                rejected_requests.append(request)
                if len(rejected_requests) == 2:
                    both_rejected.set()
                await both_rejected.wait()

        async with async_rest_connection() as conn:
            conn._client.event_hooks["request"].append(record_request)
            assert await asyncio.gather(_answer_async(conn), _answer_async(conn)) == [
                [[42]],
                [[42]],
            ]
            assert actions == []
            _, refresh_token = conn._tokens
            conn._tokens = (rejected_access_token, refresh_token)
            answers = await asyncio.wait_for(
                asyncio.gather(_answer_async(conn), _answer_async(conn)), timeout=10
            )
            assert answers == [[[42]], [[42]]]
            assert len(rejected_requests) == 2
            assert actions == ["refresh"]

    asyncio.run(exercise())


@conftest.override_cluster_endpoints(transports=("rest-http",), security=("insecure",))
def test_overlapping_rejections_with_identical_tokens(cluster_settings, monkeypatch):
    """Retry both rejected queries after one refresh even if token text is unchanged."""

    async def exercise():
        requests = []
        both_rejected = asyncio.Event()

        async def respond(request):
            endpoint = request.url.path.rsplit("/", 1)[-1]
            requests.append(endpoint)
            if endpoint in ("login", "refresh"):
                return httpx.Response(
                    200, json={"access_token": "same", "refresh_token": "same"}
                )
            if requests.count("query") <= 2:
                if requests.count("query") == 2:
                    both_rejected.set()
                await both_rejected.wait()
                return httpx.Response(401)
            return httpx.Response(200)

        client = httpx.AsyncClient
        monkeypatch.setattr(
            httpx,
            "AsyncClient",
            lambda **kwargs: client(transport=httpx.MockTransport(respond), **kwargs),
        )
        async with quasardb.Cluster(**cluster_settings) as conn:

            async def open_query():
                async with conn.stream_query_async("SELECT 1"):
                    pass

            await asyncio.wait_for(
                asyncio.gather(open_query(), open_query()), timeout=5
            )
        assert requests == ["login", "query", "query", "refresh", "query", "query"]

    asyncio.run(exercise())


@conftest.override_cluster_endpoints(transports=("rest-http",), security=("insecure",))
def test_cancel_pending_arrow_read(async_rest_connection):
    """Release a blocked response and execute another query on the same connection."""

    async def exercise():
        reading = asyncio.Event()

        class BlockedStream(httpx.AsyncByteStream):
            def __init__(self, stream):
                self.stream = stream

            async def aclose(self):
                await self.stream.aclose()

            async def __aiter__(self):
                reading.set()
                await asyncio.Event().wait()
                yield b""

        async with async_rest_connection() as conn:

            async def hold_response(response):
                response.stream = BlockedStream(response.stream)

            hooks = conn._client.event_hooks["response"]
            hooks.append(hold_response)
            async with conn.stream_query_async("SELECT 1") as batches:
                pending = asyncio.create_task(anext(batches))
                await reading.wait()
                pending.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await pending
            hooks.remove(hold_response)
            assert await _answer_async(conn) == [[42]]

    asyncio.run(asyncio.wait_for(exercise(), timeout=10))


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
