"""Exercise REST dispatch, authentication, streaming and ingestion against a live server."""

import asyncio
import datetime
import json
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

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
        assert hasattr(qdbd_connection, "table")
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
    conn._auth.tokens["access_token"] = "invalid-access-token"
    assert _answer(conn) == [42]
    assert conn._auth.tokens["access_token"] != "invalid-access-token"

    # A rejected refresh token makes the client log in again before retrying.
    conn._auth.tokens["access_token"] = "invalid-access-token"
    conn._auth.tokens["refresh_token"] = "invalid-refresh-token"
    assert _answer(conn) == [42]
    assert conn._auth.tokens["refresh_token"] != "invalid-refresh-token"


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
    transports=("rest-http", "rest-https"), client_modes=("sync", "async")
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
    transports=("rest-http", "rest-https"), client_modes=("sync", "async")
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
import quasardb.numpy
import quasardb.pandas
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


@conftest.override_cluster_endpoints(
    transports=("rest-http", "rest-https"), client_modes=("sync", "async")
)
@pytest.mark.parametrize(
    "recovery", [["refresh"], ["refresh", "login"]], ids=["refresh", "login"]
)
def test_concurrent_queries_share_refresh(cluster_settings, client_mode, recovery):
    """Retry both rejected queries after one refresh, falling back to login on 401."""
    actions = []
    rejected = []

    def record_request(request):
        action = request.url.path.rsplit("/", 1)[-1]
        if action == "refresh":
            assert any(response.is_closed for response in rejected)
        actions.append(action)

    def invalidate(conn):
        conn._auth.tokens["access_token"] = "invalid-access-token"
        if "login" in recovery:
            conn._auth.tokens["refresh_token"] = "invalid-refresh-token"

    # Hold both 401 responses until the server has rejected the same pair twice.
    async def run():
        both_rejected = _AsyncPairBarrier()

        async def record_async(request):
            record_request(request)

        async def on_response(response):
            if response.status_code == 401 and response.request.url.path.endswith(
                "/query"
            ):
                rejected.append(response)
                await both_rejected.wait()

        async with quasardb.AsyncRestCluster(**cluster_settings) as conn:
            conn._client.event_hooks["request"].append(record_async)
            conn._client.event_hooks["response"].append(on_response)
            assert await asyncio.gather(_answer_async(conn), _answer_async(conn)) == [
                [42],
                [42],
            ]
            assert actions == ["query", "query"]
            actions.clear()
            invalidate(conn)
            return await asyncio.gather(_answer_async(conn), _answer_async(conn))

    if client_mode == "async":
        answers = asyncio.run(asyncio.wait_for(run(), timeout=10))
    else:
        both_rejected = threading.Barrier(2, timeout=10)

        def on_response(response):
            if response.status_code == 401 and response.request.url.path.endswith(
                "/query"
            ):
                rejected.append(response)
                both_rejected.wait()

        with quasardb.RestCluster(**cluster_settings) as conn:
            conn._client.event_hooks["request"].append(record_request)
            conn._client.event_hooks["response"].append(on_response)
            invalidate(conn)
            with ThreadPoolExecutor(max_workers=2) as pool:
                answers = list(pool.map(_answer, [conn, conn]))

    assert answers == [[42], [42]]
    assert actions == ["query", "query"] + recovery + ["query", "query"]
    assert len(rejected) == 2
    assert all(response.is_closed for response in rejected)


def _observe_first_response(conn, wrap=None):
    """Capture the first query response and leave the reuse check untouched."""
    responses = []

    def observe(response):
        if not responses:
            responses.append(response)
            if wrap is not None:
                response.stream = wrap(response.stream)

    async def observe_async(response):
        observe(response)

    hook = observe_async if isinstance(conn, quasardb.AsyncRestCluster) else observe
    conn._client.event_hooks["response"].append(hook)
    return responses


@conftest.override_cluster_endpoints(transports=("rest-http",), security=("insecure",))
@pytest.mark.parametrize("entry", ["unread", "cluster", "numpy", "pandas"])
def test_async_rest_early_exit_closes_response(async_rest_connection, entry):
    query = "SELECT 42 AS answer"

    async def run():
        async with async_rest_connection as conn:
            responses = _observe_first_response(conn)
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


@conftest.override_cluster_endpoints(transports=("rest-http",), security=("insecure",))
def test_cancel_pending_arrow_read(async_rest_connection):
    async def run():
        reading = asyncio.Event()

        class PendingBody(httpx.AsyncByteStream):
            def __init__(self, stream):
                self.stream = stream

            async def __aiter__(self):
                # Stall before the first byte so cancellation must close the live body.
                reading.set()
                await asyncio.Event().wait()
                async for chunk in self.stream:
                    yield chunk

            async def aclose(self):
                await self.stream.aclose()

        async with async_rest_connection as conn:
            responses = _observe_first_response(conn, PendingBody)
            task = asyncio.create_task(_answer_async(conn))
            await reading.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert responses[0].is_closed
            assert await _answer_async(conn) == [42]

    asyncio.run(asyncio.wait_for(run(), timeout=10))


@conftest.override_cluster_endpoints(
    transports=("rest-http",), security=("insecure",), client_modes=("sync", "async")
)
@pytest.mark.parametrize(
    "error",
    [httpx.ReadTimeout, httpx.RemoteProtocolError],
    ids=["timeout", "midstream"],
)
def test_rest_stream_failure_is_terminal(client_mode, cluster_settings, error):
    class InterruptedBody(httpx.SyncByteStream, httpx.AsyncByteStream):
        def __init__(self, stream):
            self.stream = stream
            self.tail = b""

        def incomplete(self, chunk):
            # Withhold the last byte so the Arrow end marker stays incomplete
            # even when the server sends the batch and marker in one chunk.
            data = self.tail + chunk
            self.tail = data[-1:]
            return data[:-1]

        def __iter__(self):
            for chunk in self.stream:
                yield self.incomplete(chunk)
            raise error("interrupted read")

        async def __aiter__(self):
            async for chunk in self.stream:
                yield self.incomplete(chunk)
            raise error("interrupted read")

        def close(self):
            self.stream.close()

        async def aclose(self):
            await self.stream.aclose()

    query = "SELECT 42 AS answer"

    async def run():
        async with quasardb.AsyncRestCluster(**cluster_settings) as conn:
            responses = _observe_first_response(conn, InterruptedBody)
            async with conn.stream_query_async(query) as stream:
                assert (await stream.__anext__())["answer"].tolist() == [42]
                with pytest.raises(error):
                    await stream.__anext__()
                with pytest.raises(StopAsyncIteration):
                    await stream.__anext__()
            assert responses[0].is_closed
            assert await _answer_async(conn) == [42]

    if client_mode == "async":
        asyncio.run(run())
    else:
        with quasardb.RestCluster(**cluster_settings) as conn:
            responses = _observe_first_response(conn, InterruptedBody)
            with conn.stream_query(query) as stream:
                assert next(stream)["answer"].tolist() == [42]
                with pytest.raises(error):
                    next(stream)
                with pytest.raises(StopIteration):
                    next(stream)
            assert responses[0].is_closed
            assert _answer(conn) == [42]


@conftest.override_cluster_endpoints(transports=("rest-http", "rest-https"))
def test_rest_deduplication_rejects_comma_in_column_name(rest_connection, table_name):
    table = rest_connection.table(table_name)
    table.create([quasardb.ColumnInfo(quasardb.ColumnType.Int64, "a,b")])
    # The client rejects this key before the server can split it into two names.
    with pytest.raises(quasardb.InvalidArgumentError, match="cannot contain commas"):
        qdbnp.write_arrays(
            [np.array([42])],
            rest_connection,
            table,
            index=np.array(["2026-01-01"], dtype="datetime64[ns]"),
            deduplicate=True,
        )


@conftest.override_cluster_endpoints(transports=("rest-http",), security=("secure",))
def test_rest_write_fetches_each_table_schema_once(rest_connection, table_name):
    requests = []
    rest_connection._client.event_hooks["request"].append(requests.append)
    df = pd.DataFrame({"n": [1]}, index=pd.to_datetime(["2026-01-01"]))
    names = [table_name, table_name + "_other"]
    handles = qdbpd.write_dataframes(
        {name: df for name in names}, rest_connection, create=True
    )
    assert [t.get_name() for t in handles] == names
    for table in handles:
        table.list_columns()[0].name = "changed"
        assert table.list_columns()[0].name == "n"
        assert table.get_shard_size() == datetime.timedelta(days=1)
        assert not table.has_ttl()
        assert table.column_index_by_id("n") == 0
    assert sum(r.method == "GET" for r in requests) == 2


@conftest.override_cluster_endpoints(transports=("rest-http",), security=("secure",))
def test_rest_write_resolves_table_from_closed_connection(
    rest_connection, native_connection, table_name, cluster_settings
):
    with quasardb.Cluster(**cluster_settings) as other:
        foreign = other.table(table_name)
    index = np.array(["2026-01-01T00:00:00.000000123"], dtype="datetime64[ns]")
    df = pd.DataFrame({"n": [1]}, index=index)
    qdbpd.write_dataframe(df, rest_connection, foreign, create=True)
    timestamps, columns = qdbnp.read_arrays(
        native_connection, [native_connection.table(table_name)]
    )
    np.testing.assert_array_equal(timestamps, index)
    assert columns["n"].tolist() == [1]


@pytest.fixture
def write_rows(request, client_mode, cluster_settings, native_connection, table_name):
    table = native_connection.table(table_name)
    table.create([quasardb.ColumnInfo(quasardb.ColumnType.Int64, "n")])

    if client_mode == "sync":
        conn = request.getfixturevalue("rest_connection")
        target = conn.table(table_name)
        target.list_columns()

    # Prime the schema before observing responses or expiring the token.
    def observe(conn, hook, expire):
        conn._client.event_hooks["response"] = [hook]
        if expire:
            conn._auth.tokens["access_token"] = "expired"

    async def write_async(values, index, on_response, expire):
        async def hook(response):
            on_response(response)

        async with quasardb.AsyncRestCluster(**cluster_settings) as conn:
            target = conn.table(table_name)
            await target.list_columns_async()
            observe(conn, hook, expire)
            await qdbnp.write_arrays_async([values], conn, target, index=index)

    def write(values, index, on_response, *, expire=False):
        if client_mode == "async":
            return asyncio.run(write_async(values, index, on_response, expire))
        observe(conn, on_response, expire)
        qdbnp.write_arrays([values], conn, target, index=index)

    return write


@conftest.override_cluster_endpoints(
    transports=("rest-http",), security=("secure",), client_modes=("sync", "async")
)
def test_rest_write_refreshes_token_and_inserts_once(
    write_rows, native_connection, table_name
):
    responses = []
    index = np.array(["2026-01-01"], dtype="datetime64[ns]")
    write_rows(np.array([2]), index, responses.append, expire=True)
    assert [r.request.url.path.split("/")[-1] for r in responses] == [
        "rows",
        "refresh",
        "rows",
    ]
    assert responses[0].status_code == 401
    assert all(r.is_closed for r in responses)
    _, columns = qdbnp.read_arrays(
        native_connection, [native_connection.table(table_name)]
    )
    assert columns["n"].tolist() == [2]


@conftest.override_cluster_endpoints(
    transports=("rest-https",), security=("secure",), client_modes=("sync", "async")
)
@conftest.override_cdtypes(np.dtype("int64"))
@conftest.override_sparsify("none")
@conftest.override_row_count(1)
class TestRestWriter:
    @pytest.fixture
    def batch(self, rest_connection, array_with_index_and_table):
        _, _, values, index, native_table = array_with_index_and_table
        table = rest_connection.table(native_table.get_name())
        table.list_columns()
        return table, index, np.ma.array(values)

    @pytest.fixture
    def requests(self, rest_connection, batch):
        requests = []
        rest_connection._client.event_hooks["request"].append(requests.append)
        return requests

    async def _observe_writes(self, conn, table, requests):
        async def record(req):
            requests.append(req)

        # Prime the schema before recording requests, as batch does for sync.
        target = None
        if table is not None:
            target = conn.table(table.get_name())
            await target.list_columns_async()
        conn._client.event_hooks["request"].append(record)
        return target

    @pytest.fixture
    def write_arrays(self, client_mode, rest_connection, cluster_settings, requests):
        def execute(data, table=None, **options):
            if client_mode == "sync":
                return qdbnp.write_arrays(data, rest_connection, table, **options)

            async def run():
                async with quasardb.AsyncRestCluster(**cluster_settings) as conn:
                    target = await self._observe_writes(conn, table, requests)
                    return await qdbnp.write_arrays_async(data, conn, target, **options)

            return asyncio.run(run())

        return execute

    def test_empty_write_sends_no_request(self, write_arrays, batch, requests):
        table, index, values = batch
        with pytest.raises(quasardb.InvalidArgumentError):
            write_arrays([])
        data = rest.RestWriterData()
        data.append(table, index[:0], [values[:0]])
        assert not data.empty()
        write_arrays([values[:0]], table, index=index[:0])
        assert not requests

    def test_missing_index_sends_no_request(self, write_arrays, batch, requests):
        table, _, values = batch
        with pytest.raises(RuntimeError):
            write_arrays([values], table)
        assert not requests

    @pytest.mark.parametrize(
        "options",
        [
            {"retries": 0},
            {"write_through": False},
            {"truncate_range": ()},
            {"push_mode": quasardb.WriterPushMode.Truncate},
            {"unsupported": True},
            {"push_mode": quasardb.WriterPushMode.Fast, "_async": True},
        ],
        ids=[
            "retries",
            "write-through",
            "truncate-range",
            "truncate",
            "unknown",
            "conflict",
        ],
    )
    def test_rejects_unsupported_options(
        self, client_mode, write_arrays, batch, requests, options
    ):
        table, index, values = batch
        # Python rejects unknown async keywords before the REST writer checks push_mode.
        error = quasardb.InvalidArgumentError
        if client_mode == "async" and options.keys() - {"push_mode"}:
            error = TypeError
        with pytest.raises(error):
            write_arrays([values], table, index=index, **options)
        assert not requests

    @pytest.mark.parametrize(
        "options",
        [
            {"deduplicate": True, "deduplication_mode": None},
            {"deduplicate": None, "deduplication_mode": "drop"},
            {"deduplicate": False, "deduplication_mode": "invalid"},
        ],
        ids=["null-mode", "null-keys", "invalid-mode"],
    )
    def test_rejects_invalid_deduplication(
        self,
        client_mode,
        rest_connection,
        async_rest_connection,
        batch,
        requests,
        options,
    ):
        table, index, values = batch
        data = rest.RestWriterData()

        async def run():
            async with async_rest_connection as conn:
                target = await self._observe_writes(conn, table, requests)
                data.append(target, index, [values])
                await conn.writer().push_async(data, **options)

        with pytest.raises(quasardb.InvalidArgumentError):
            if client_mode == "async":
                asyncio.run(run())
            else:
                data.append(table, index, [values])
                rest_connection.writer().push(data, **options)
        assert not requests

    def test_sends_push_mode(self, write_arrays, batch, requests, push_mode):
        table, index, values = batch
        write_arrays([values], table, index=index, push_mode=push_mode)
        assert requests[-1].url.params["push-mode"] == push_mode.name.lower()


@conftest.override_cluster_endpoints(
    transports=("rest-http",), security=("secure",), client_modes=("sync", "async")
)
def test_rest_split_write_stops_after_lost_ack(
    write_rows, table_name, monkeypatch, native_connection
):
    # Let the server commit the second batch, then interrupt the real response.
    # The writer must stop here because replaying the batch could duplicate rows.
    class LostAck(httpx.SyncByteStream, httpx.AsyncByteStream):
        def __init__(self, stream):
            self.stream = stream

        def __iter__(self):
            yield from self.stream
            raise httpx.ReadTimeout("lost acknowledgement")

        def close(self):
            self.stream.close()

        async def __aiter__(self):
            async for chunk in self.stream:
                yield chunk
            raise httpx.ReadTimeout("lost acknowledgement")

        async def aclose(self):
            await self.stream.aclose()

    index = np.arange(128).astype("datetime64[ns]") + np.datetime64(
        "2026-01-01", "ns"
    ).astype(np.int64)
    values = np.arange(len(index))
    responses = []

    def interrupt_second(response):
        responses.append(response)
        if len(responses) == 2:
            response.stream = LostAck(response.stream)

    monkeypatch.setattr(rest, "_max_rows_body_bytes", 1024)
    with pytest.raises(httpx.ReadTimeout, match="lost acknowledgement"):
        write_rows(values, index, interrupt_second)
    assert len(responses) == 2
    assert all(r.is_closed for r in responses)
    uploaded = []
    for response in responses:
        request = response.request
        assert request.url.path == "/api/v2/rows"
        assert request.headers["Content-Type"] == "application/vnd.apache.arrow.stream"
        assert len(request.content) <= 1024
        uploaded.extend(pa.ipc.open_stream(request.content).read_all()["n"].to_pylist())
    assert 0 < len(uploaded) < len(index)
    timestamps, columns = qdbnp.read_arrays(
        native_connection, [native_connection.table(table_name)]
    )
    np.testing.assert_array_equal(timestamps, index[: len(uploaded)])
    assert columns["n"].tolist() == uploaded == list(range(len(uploaded)))
    monkeypatch.setattr(rest, "_max_rows_body_bytes", 1)
    with pytest.raises(quasardb.InvalidArgumentError, match="single row"):
        write_rows(values[:1], index[:1], interrupt_second)
    assert len(responses) == 2


def test_rest_arrow_preserves_nan_and_nat_as_values():
    index = np.arange(2).astype("datetime64[ns]")
    schema = pa.schema(
        [
            ("$table", pa.string()),
            ("$timestamp", pa.timestamp("ns")),
            ("x", pa.float64()),
            ("ts", pa.timestamp("ns")),
        ]
    )
    columns = [
        np.ma.array([np.nan, 1.0], mask=[False, True]),
        np.ma.array(
            np.array(["NaT", "2026-01-01"], dtype="datetime64[ns]"), mask=[False, True]
        ),
    ]
    (body,) = rest._iter_arrow_requests("sample", index, columns, schema)
    batch = pa.ipc.open_stream(body).read_next_batch()
    assert batch.column(0).to_pylist() == ["sample", "sample"]
    assert np.isnan(batch.column(2)[0].as_py())
    assert batch.column(3).cast(pa.int64()).to_pylist() == [-(2**63), None]
    assert batch.column(2).is_null().to_pylist() == [False, True]


@conftest.override_cluster_endpoints(transports=("rest-http",), security=("secure",))
def test_rest_writer_submits_before_next_schema_lookup(
    rest_connection, native_connection, table_name, cluster_settings
):
    table = rest_connection.table(table_name)
    table.create([quasardb.ColumnInfo(quasardb.ColumnType.Int64, "n")])
    missing = rest_connection.table(table_name + "_missing")
    index = np.array(["2026-01-01"], dtype="datetime64[ns]")
    data = rest.RestWriterData()
    with quasardb.Cluster(**cluster_settings) as other:
        foreign = other.table(table_name)
    # The first batch should already be stored when the second lookup fails.
    for destination in (foreign, missing):
        data.append(destination, index, [np.ma.array([42], dtype=np.int64)])

    with pytest.raises(quasardb.AliasNotFoundError):
        rest_connection.writer().push(data)

    timestamps, columns = qdbnp.read_arrays(
        native_connection, [native_connection.table(table_name)]
    )
    np.testing.assert_array_equal(timestamps, index)
    assert columns["n"].tolist() == [42]


@conftest.override_cluster_endpoints(
    transports=("rest-http",), security=("insecure",), client_modes=("sync", "async")
)
def test_rest_infers_mixed_columns_without_padding(
    adapter_write, table, native_connection
):
    index = np.arange(4).astype("datetime64[ns]")
    blobs = np.ma.array(
        [b"ab\x00", 42, 17, b"x" * 500], dtype=object, mask=[False, False, True, False]
    )
    strings = ["é", np.int64(42), None, "x" * 500]
    symbols = np.array(["a", 1.5, None, "b"], dtype=object)
    adapter_write(
        qdbnp,
        {"the_blob": blobs, "the_string": strings, "the_symbol": symbols},
        table.get_name(),
        index=index,
    )

    timestamps, columns = qdbnp.read_arrays(native_connection, [table])
    np.testing.assert_array_equal(timestamps, index)
    assert columns["the_blob"].tolist() == [b"ab\x00", b"42", None, b"x" * 500]
    assert columns["the_string"].tolist() == ["é", "42", None, "x" * 500]
    assert columns["the_symbol"].tolist() == ["a", "1.5", None, "b"]
    assert blobs.data.tolist() == [b"ab\x00", 42, 17, b"x" * 500]
    assert strings[1] == 42
    assert symbols[1] == 1.5


def test_rest_writer_counts_only_visible_blob_bytes_before_encoding(monkeypatch):
    monkeypatch.setattr(rest, "_max_rows_body_bytes", 4096)
    schema = pa.schema(
        [
            ("$table", pa.string()),
            ("$timestamp", pa.timestamp("ns")),
            ("a", pa.binary()),
            ("b", pa.binary()),
        ]
    )
    index = np.arange(1).astype("datetime64[ns]")
    blob = np.ma.array([b"x" * 2500], dtype=object)
    columns = [blob, blob]
    assert not rest._estimated_payload_fits("t", 1, columns, schema)
    with pytest.raises(quasardb.InvalidArgumentError):
        list(rest._iter_arrow_requests("t", index, columns, schema))

    hidden = np.ma.array([b"x" * 8192], dtype=object, mask=[True])
    (body,) = rest._iter_arrow_requests("t", index, [blob, hidden], schema)
    batch = pa.ipc.open_stream(body).read_next_batch()
    assert batch.column(2).to_pylist() == [b"x" * 2500]
    assert batch.column(3).to_pylist() == [None]


def test_rest_writer_checks_single_text_row_against_encoded_size(monkeypatch):
    cap = 4096
    monkeypatch.setattr(rest, "_max_rows_body_bytes", cap)
    schema = pa.schema(
        [
            ("$table", pa.string()),
            ("$timestamp", pa.timestamp("ns")),
            ("text", pa.string()),
        ]
    )
    index = np.arange(1).astype("datetime64[ns]")

    # The four-byte estimate exceeds the cap, but this character takes two bytes.
    value = "é" * 1100
    (body,) = rest._iter_arrow_requests("t", index, [np.ma.array([value])], schema)
    assert pa.ipc.open_stream(body).read_all()["text"].to_pylist() == [value]

    with pytest.raises(quasardb.InvalidArgumentError, match="A single row exceeds"):
        list(rest._iter_arrow_requests("t", index, [np.ma.array([value * 2])], schema))
