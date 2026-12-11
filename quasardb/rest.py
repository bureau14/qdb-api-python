from __future__ import annotations

import asyncio
import contextlib
import datetime
import io
import json
import logging
import ssl
import sys
from contextlib import asynccontextmanager, closing, contextmanager
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncGenerator,
    AsyncIterator,
    Coroutine,
    Dict,
    Generator,
    Iterator,
    List,
    Optional,
    Sequence,
    Tuple,
    Union,
)
from urllib.parse import quote, urlsplit

import numpy as np

try:
    import httpx
    import pyarrow as pa  # type: ignore[import-untyped]
except ImportError as exc:
    raise ImportError(
        "REST connections require HTTPX and PyArrow; install it with pip install 'quasardb[rest]'"
    ) from exc

from .quasardb import (
    AliasAlreadyExistsError,
    AliasNotFoundError,
    ColumnInfo,
    ColumnType,
    Error,
    IncompatibleTypeError,
    InvalidArgumentError,
    InvalidHandleError,
    InvalidQueryError,
    Options,
    RetryOptions,
    TryAgainError,
    WriterPushMode,
)
from .typing import MaskedArrayAny, NDArrayTime

if TYPE_CHECKING:
    from typing_extensions import Buffer

logger = logging.getLogger(__name__)

_arrow_stream = "application/vnd.apache.arrow.stream"
# The REST server caps the complete ingest request body at 64 MiB.
_max_rows_body_bytes = 64 * 1024 * 1024
_column_types = {
    "blob": ColumnType.Blob,
    "double": ColumnType.Double,
    "int64": ColumnType.Int64,
    "string": ColumnType.String,
    "symbol": ColumnType.Symbol,
    "timestamp": ColumnType.Timestamp,
}
_arrow_types = {
    ColumnType.Blob: pa.binary(),
    ColumnType.Double: pa.float64(),
    ColumnType.Int64: pa.int64(),
    ColumnType.String: pa.string(),
    ColumnType.Symbol: pa.string(),
    ColumnType.Timestamp: pa.timestamp("ns"),
}
_push_modes = {
    WriterPushMode.Async: "async",
    WriterPushMode.Fast: "fast",
    WriterPushMode.Transactional: "transactional",
}


class _ArrowInput(io.RawIOBase):
    """Supply the sized reads that PyArrow's IPC stream reader requests.

    HTTPX yields chunks of arbitrary size. This adapter saves unused bytes from
    each chunk, and the standard library's io.BufferedReader combines short reads
    until PyArrow has the number of bytes it requested.

    If PyArrow exposes the C++ ipc::StreamDecoder, HTTPX chunks could be fed
    directly to that decoder. See https://github.com/apache/arrow/issues/37390.
    """

    def __init__(self, chunks: Iterator[bytes]) -> None:
        self._chunks = chunks
        self._pending = memoryview(b"")

    def readable(self) -> bool:
        return True

    def readinto(self, target: Buffer) -> int:
        """Copy up to len(target) bytes from one chunk and return the count copied."""
        view = memoryview(target).cast("B")
        if not view:
            return 0
        while not self._pending:
            chunk = next(self._chunks, None)
            if chunk is None:
                # A successful REST query ends with an explicit Arrow marker.
                # PyArrow accepts plain EOF between batches, so returning zero
                # here could silently deliver only part of a failed query.
                raise EOFError("Missing REST Arrow end-of-stream marker")
            self._pending = memoryview(chunk)
        # Slicing a memoryview keeps the unread suffix without copying its bytes.
        count = min(len(view), len(self._pending))
        view[:count] = self._pending[:count]
        self._pending = self._pending[count:]
        return count


def _credentials(
    user_name: str, user_private_key: str, user_security_file: str
) -> Dict[str, str]:
    """Build the REST login payload from a name and key, a file, or anonymous access."""
    if not all(
        isinstance(x, str) for x in (user_name, user_private_key, user_security_file)
    ):
        raise TypeError("REST credentials and security file must be strings")
    if not user_security_file:
        # Two empty strings select anonymous access. Otherwise both fields are required.
        if bool(user_name) != bool(user_private_key):
            raise InvalidArgumentError("Provide both user_name and user_private_key")
        return (
            {"username": user_name, "secret_key": user_private_key} if user_name else {}
        )

    if user_name or user_private_key:
        raise InvalidArgumentError(
            "Provide either user credentials or user_security_file"
        )
    try:
        with open(user_security_file, encoding="utf-8") as source:
            data = json.load(source)
        user_name = data["username"]
        user_private_key = data["secret_key"]
    except (OSError, ValueError, KeyError, TypeError):
        raise InvalidArgumentError(
            "Unable to read a valid user security file"
        ) from None
    if not all(
        isinstance(value, str) and value for value in (user_name, user_private_key)
    ):
        raise InvalidArgumentError("Security file credentials must be nonempty strings")
    return {"username": user_name, "secret_key": user_private_key}


def _rest_base_url(uri: str, enable_encryption: bool) -> str:
    try:
        endpoint = urlsplit(uri)
        # urlsplit validates the port only when it is accessed.
        _ = endpoint.port
    except ValueError:
        raise InvalidArgumentError("Invalid REST endpoint") from None

    if endpoint.scheme not in ("http", "https") or not endpoint.hostname:
        raise InvalidArgumentError("REST endpoint requires an HTTP(S) URI with a host")
    if endpoint.username is not None or endpoint.query or endpoint.fragment:
        raise InvalidArgumentError(
            "REST endpoint cannot contain credentials, a query, or a fragment"
        )
    if enable_encryption and endpoint.scheme != "https":
        raise InvalidArgumentError("enable_encryption=True requires an HTTPS URI")
    return endpoint._replace(path=endpoint.path.rstrip("/") + "/api/v2/").geturl()


class RestCluster:
    """Connection to the QuasarDB cluster through REST API

    Entering the connection context or making the first request authenticates the client.
    Use an instance in one mode for its lifetime. Synchronous calls must use one
    thread outside a running event loop. Asynchronous calls may run concurrently
    on one event loop. Consume each stream inside its query context and close
    all query contexts before closing the client.
    """

    def __init__(
        self,
        uri: str,
        user_name: str = "",
        user_private_key: str = "",
        cluster_public_key: str = "",
        *,
        user_security_file: str = "",
        cluster_public_key_file: str = "",
        timeout: datetime.timedelta = datetime.timedelta(minutes=1),
        do_version_check: bool = False,
        enable_encryption: bool = False,
        compression_mode: Options.Compression = Options.Compression.Balanced,
        client_max_parallelism: int = 0,
        verify: bool = True,
    ) -> None:
        base_url = _rest_base_url(uri, enable_encryption)
        seconds = timeout.total_seconds()
        if seconds <= 0:
            raise InvalidArgumentError("timeout must be positive")
        self._credentials = _credentials(
            user_name, user_private_key, user_security_file
        )
        # Report the Python requirement when the caller opens a REST connection.
        # Otherwise the first sync call raises AttributeError for asyncio.Runner.
        if sys.version_info < (3, 11):
            raise RuntimeError("REST connections require Python 3.11 or newer")
        self._uri = uri
        self._client = httpx.AsyncClient(
            base_url=base_url,
            timeout=seconds,
            verify=(
                ssl.create_default_context()
                if verify and base_url.startswith("https://")
                else verify
            ),
            headers={"Accept-Encoding": "identity"},
        )
        self._tokens: Dict[str, str] = {}
        # Pooled connections outlive each call, so synchronous operations keep
        # the same runner until the client closes.
        self._runner: Optional[asyncio.Runner] = None
        # Authentication awaits HTTP responses while other queries can start.
        # Serialize login and refresh so they update the shared tokens in order.
        self._auth_lock = asyncio.Lock()

    def _run(self, coroutine: Coroutine[Any, Any, Any]) -> Any:
        """Run a coroutine synchronously and return its result or raise its error."""
        # Runner can reject a coroutine before starting it. Close it on exit
        # so that such a failure does not leave an unawaited coroutine.
        with closing(coroutine):
            if self._runner is None:
                self._runner = asyncio.Runner(loop_factory=asyncio.new_event_loop)
            return self._runner.run(coroutine)

    async def _ensure_authenticated(self) -> None:
        if not self.is_open():
            raise InvalidHandleError("REST connection is closed")
        async with self._auth_lock:
            if not self._tokens:
                await self._authenticate()
                logger.debug(
                    "REST connection opened host=%s tls=%s",
                    self._client.base_url.host,
                    self._client.base_url.scheme == "https",
                )

    @staticmethod
    async def _raise_http_error(
        response: httpx.Response, *, query: bool = False
    ) -> None:
        """Raise the API exception with the server's error detail, if available."""
        status = response.status_code
        message = "REST HTTP {}".format(status)
        try:
            problem = json.loads(await response.aread())
        except (OSError, httpx.HTTPError, ValueError):
            problem = None
        detail = problem.get("detail") if isinstance(problem, dict) else None
        if isinstance(detail, str) and detail:
            message += ": " + detail
        if status == 503:
            raise TryAgainError(message)
        if query and status == 400:
            raise InvalidQueryError(message)
        raise Error(message)

    async def _authenticate(self, *, refresh: bool = False) -> None:
        """Log in, or refresh when refresh=True. A 401 from refresh falls back to login."""
        if refresh:
            response = await self._client.post(
                "auth/refresh", json={"refresh_token": self._tokens["refresh_token"]}
            )
            if response.status_code == 401:
                response = await self._client.post("auth/login", json=self._credentials)
        else:
            response = await self._client.post("auth/login", json=self._credentials)
        if response.status_code != 200:
            await self._raise_http_error(response)

        try:
            tokens = response.json()
            access, renewal = tokens["access_token"], tokens["refresh_token"]
        except (ValueError, TypeError, KeyError):
            # Decoder exceptions may retain a response body containing tokens.
            access = renewal = None
        if not (
            isinstance(access, str) and access and isinstance(renewal, str) and renewal
        ):
            raise Error("Unable to read REST authentication response")
        self._tokens = {"access_token": access, "refresh_token": renewal}

    @asynccontextmanager
    async def _request(
        self, method: str, path: str, **kwargs: Any
    ) -> AsyncIterator[httpx.Response]:
        """Send an authenticated request and replay once after token rejection."""
        # Queries and writes share the same token pair. Only a response that
        # rejects the token is safe to replay.
        #
        # 1. Authenticate and send with the current token pair.
        # 2. Refresh after closing a rejected response. Concurrent requests
        #    that used the same pair can share the refresh.

        # 1. Send with the current token pair.
        await self._ensure_authenticated()
        headers = dict(kwargs.pop("headers", {}))
        for attempt in range(2):
            tokens = self._tokens
            headers["Authorization"] = "Bearer " + tokens["access_token"]
            async with self._client.stream(
                method, path, headers=headers, **kwargs
            ) as response:
                if response.status_code != 401 or attempt:
                    yield response
                    return
            # 2. Refresh after closing the rejected response.
            async with self._auth_lock:
                # Each refresh installs a new pair even if the token text matches.
                if self._tokens is tokens:
                    await self._authenticate(refresh=True)

    async def aclose(self) -> None:
        if self._client.is_closed:
            return
        self._credentials.clear()
        self._tokens = {}
        await self._client.aclose()
        logger.debug("REST connection closed")

    def close(self) -> None:
        try:
            if not self._client.is_closed:
                self._run(self.aclose())
        finally:
            # HTTPX closes while its loop can still service transport cleanup.
            if self._runner is not None:
                self._runner.close()

    async def __aenter__(self) -> RestCluster:
        try:
            await self._ensure_authenticated()
        except BaseException:
            await self.aclose()
            raise
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        await self.aclose()

    def __enter__(self) -> RestCluster:
        if not self.is_open():
            raise InvalidHandleError("REST connection is closed")
        try:
            return self._run(self.__aenter__())
        except BaseException:
            self.close()
            raise

    def __exit__(self, exc_type: object, exc_value: object, exc_tb: object) -> None:
        self.close()

    def is_open(self) -> bool:
        return not self._client.is_closed

    def uri(self) -> str:
        return self._uri

    @property
    def _rest_cluster(self) -> RestCluster:
        # Pool sessions forward attributes to the underlying connection.
        return self

    def table(self, name: str) -> RestTable:
        """Return a table handle whose schema is loaded on demand."""
        return RestTable(self, name)

    def writer(self) -> RestWriter:
        return RestWriter(self)

    @asynccontextmanager
    async def stream_query_async(
        self, query: str, *, batch_size: int = 2048
    ) -> AsyncIterator[AsyncIterator[Dict[str, MaskedArrayAny]]]:
        """Stream REST query results as batches of NumPy masked arrays.

        Enter the returned context manager with ``async with`` and iterate asynchronously over the
        batches inside the block. Exiting the block closes the HTTP response.
        Arrays from batches already yielded remain valid after the block exits.

        Parameters
        ----------
        query : str
            The query to execute.
        batch_size : int, optional
            Maximum number of rows per batch. Defaults to 2048. The REST server
            accepts integers from 2048 through 65536, inclusive. Any batch may
            contain fewer rows than requested. With batch_size=0
            raises InvalidArgumentError before sending the query

        Returns
        -------
        context manager
            On entry, yields an iterator over nonempty batches. Each batch is a
            dict mapping column names to NumPy masked arrays. An empty result
            yields no batches.

            The mask comes from Arrow's validity bitmap. Valid NaN and INT64_MIN
            values remain unmasked, and typed all-null columns retain their
            Arrow-derived NumPy dtype. The native reader masks these sentinel
            values and uses float64 for entirely null result columns.

        Examples
        --------
        >>> async with conn.stream_query_async("SELECT price FROM trades", batch_size=4096) as batches:
        ...     async for batch in batches:
        ...         process(batch["price"])
        """
        if not self.is_open():
            raise InvalidHandleError("REST connection is closed")
        if not isinstance(batch_size, int):
            raise TypeError("batch_size must be an integer")
        if batch_size <= 0:
            raise InvalidArgumentError("REST batch_size must be positive")
        async with self._request(
            "POST",
            "query",
            params={"batch_size": batch_size},
            content=query.encode("utf-8"),
            headers={"Content-Type": "text/plain", "Accept": _arrow_stream},
        ) as response:
            if response.status_code != 200:
                await self._raise_http_error(response, query=True)
            async with contextlib.aclosing(_stream_batches(response)) as batches:
                yield batches

    @contextmanager
    def stream_query(
        self, query: str, *, batch_size: int = 2048
    ) -> Iterator[Iterator[Dict[str, MaskedArrayAny]]]:
        """Stream REST query results as batches of NumPy masked arrays.

        Enter the returned context manager with ``with`` and iterate over the
        batches inside the block. Exiting the block closes the HTTP response.
        Arrays from batches already yielded remain valid after the block exits.

        Parameters
        ----------
        query : str
            The query to execute.
        batch_size : int, optional
            Maximum number of rows per batch. Defaults to 2048. The REST server
            accepts integers from 2048 through 65536, inclusive. Any batch may
            contain fewer rows than requested. With batch_size=0
            raises InvalidArgumentError before sending the query

        Returns
        -------
        context manager
            On entry, yields an iterator over nonempty batches. Each batch is a
            dict mapping column names to NumPy masked arrays. An empty result
            yields no batches.

            The mask comes from Arrow's validity bitmap. Valid NaN and INT64_MIN
            values remain unmasked, and typed all-null columns retain their
            Arrow-derived NumPy dtype. The native reader masks these sentinel
            values and uses float64 for entirely null result columns.

        Examples
        --------
        >>> with conn.stream_query("SELECT price FROM trades", batch_size=4096) as batches:
        ...     for batch in batches:
        ...         process(batch["price"])
        """
        if not self.is_open():
            raise InvalidHandleError("REST connection is closed")
        # The response stays open on the same loop across successive next() calls.
        manager = self.stream_query_async(query, batch_size=batch_size)
        with contextlib.ExitStack() as stack:
            batches = self._run(manager.__aenter__())

            def exit_query(exc_type, exc_value, traceback):
                # The async context receives any exception from the caller's with block.
                return self._run(manager.__aexit__(exc_type, exc_value, traceback))

            stack.push(exit_query)

            def iterate() -> Generator[Dict[str, MaskedArrayAny], None, None]:
                while True:
                    batch = self._run(_anext_or_none(batches))
                    if batch is None:
                        return
                    yield batch

            yield stack.enter_context(closing(iterate()))


class RestTable:
    def __init__(self, cluster: RestCluster, name: str) -> None:
        self._cluster = cluster
        self._name = name
        self._columns: Optional[List[Tuple[ColumnType, str, str]]] = None
        # A concurrent lookup must finish before creation invalidates the schema.
        self._schema_lock = asyncio.Lock()

    def get_name(self) -> str:
        return self._name

    async def list_columns_async(self) -> List[ColumnInfo]:
        """Return the data columns in the order used for positional writes."""
        async with self._schema_lock:
            if self._columns is None:
                path = "tables/" + quote(self._name, safe="")
                async with self._cluster._request("GET", path) as response:
                    if response.status_code == 404:
                        raise AliasNotFoundError(self._name)
                    if not response.is_success:
                        await self._cluster._raise_http_error(response)
                    columns = await response.aread()
                # The REST schema includes the implicit index. Native list_columns
                # exposes only data columns, in their positional write order.
                self._columns = [
                    (_column_types[col["type"]], col["name"], col.get("symtable", ""))
                    for col in json.loads(columns)["columns"]
                    if col["name"] != "$timestamp"
                ]
            return [ColumnInfo(*column) for column in self._columns]

    def list_columns(self) -> List[ColumnInfo]:
        """Return the data columns in the order used for positional writes."""
        return self._cluster._run(self.list_columns_async())

    async def create_async(
        self,
        columns: Sequence[ColumnInfo],
        shard_size: datetime.timedelta = datetime.timedelta(days=1),
    ) -> None:
        """Create the table, raising AliasAlreadyExistsError on a conflict."""
        column_names = {
            column_type: name for name, column_type in _column_types.items()
        }
        payload_columns = []
        for column in columns:
            info = {"name": column.name, "type": column_names[column.type]}
            if column.type == ColumnType.Symbol:
                info["symtable"] = column.symtable
            payload_columns.append(info)
        payload = {
            "name": self._name,
            "shard_size": shard_size // datetime.timedelta(milliseconds=1),
            "columns": payload_columns,
        }
        async with self._schema_lock:
            async with self._cluster._request(
                "POST", "tables", json=payload
            ) as response:
                if response.status_code == 409:
                    raise AliasAlreadyExistsError(self._name)
                if not response.is_success:
                    await self._cluster._raise_http_error(response)
                await response.aread()

    def create(
        self,
        columns: Sequence[ColumnInfo],
        shard_size: datetime.timedelta = datetime.timedelta(days=1),
    ) -> None:
        """Create the table, raising AliasAlreadyExistsError on a conflict."""
        self._cluster._run(self.create_async(columns, shard_size))


class RestWriterData:
    """Stage table batches for RestWriter.push and RestWriter.push_async."""

    def __init__(self) -> None:
        self.batches: List[Tuple[RestTable, NDArrayTime, List[MaskedArrayAny]]] = []

    def append(
        self,
        table: RestTable,
        index: NDArrayTime,
        columns: List[MaskedArrayAny],
    ) -> None:
        """Stage normalized arrays for REST submission."""
        # Native WriterData also requires nanoseconds. Casting integers here
        # would silently interpret inputs such as Unix seconds as nanoseconds.
        index = np.asarray(index)
        if index.dtype != np.dtype("datetime64[ns]"):
            raise IncompatibleTypeError(
                "The write index must have dtype datetime64[ns]"
            )
        self.batches.append((table, index, columns))


class RestWriter:
    def __init__(self, cluster: RestCluster) -> None:
        self._cluster = cluster

    @staticmethod
    def _validate_push_options(
        push_mode: WriterPushMode,
        write_through: bool,
        retries: Union[int, RetryOptions],
        options: Dict[str, Any],
    ) -> None:
        if push_mode not in _push_modes:
            raise InvalidArgumentError(
                f"REST writes do not support {push_mode} push mode"
            )
        if write_through is not True:
            raise InvalidArgumentError(
                "REST writes do not support write_through tuning"
            )
        if type(retries) is not int or retries != 3:
            raise InvalidArgumentError("REST writes do not support retries tuning")
        if options:
            raise InvalidArgumentError(
                "Unsupported REST write options: " + ", ".join(options)
            )

    async def push_async(
        self,
        data: RestWriterData,
        *,
        push_mode: WriterPushMode = WriterPushMode.Transactional,
        deduplicate: Union[bool, List[str]] = False,
        deduplication_mode: str = "drop",
        write_through: bool = True,
        retries: Union[int, RetryOptions] = 3,
        **options: Any,
    ) -> None:
        """Submit rows by table with acknowledgement determined by the push mode.

        Earlier requests may commit if a later one fails.
        """
        # Each table has its own Arrow schema and may need several requests.
        #
        # 1. Reject options that this transport cannot honor before uploading rows.
        # 2. Derive the schema and deduplication keys from each destination table.
        # 3. Send that table's batches in order. A lost response leaves the
        #    write outcome uncertain, so the writer lets the error propagate.

        # 1. Check transport options.
        self._validate_push_options(push_mode, write_through, retries, options)

        # 2. Derive the destination schema and keys.
        for table, index, columns in data.batches:
            if not len(index):
                continue
            destination_columns = await table.list_columns_async()
            schema = pa.schema(
                [("$table", pa.string()), ("$timestamp", pa.timestamp("ns"))]
                + [(col.name, _arrow_types[col.type]) for col in destination_columns]
            )
            params = {"push-mode": _push_modes[push_mode]}
            if deduplicate is not False:
                # The server requires explicit names in an enabled mode.
                # TODO: Request a full-row option and an unambiguous column list
                # in the REST server so it can resolve these keys itself.
                names = (
                    schema.names[1:]
                    if not deduplicate or deduplicate is True
                    else deduplicate
                )
                # The server splits the URL-decoded value on commas. Escaping
                # a comma on the wire would still give the server two names.
                # TODO: Ask the REST maintainer whether this restriction is intended.
                if any("," in name for name in names):
                    raise InvalidArgumentError(
                        "REST deduplication column names cannot contain commas"
                    )
                params["deduplication-columns"] = ",".join(names)
                params["deduplication-mode"] = deduplication_mode
            # 3. Send the batches in order.
            for body in _row_bodies(table.get_name(), index, columns, schema):
                async with self._cluster._request(
                    "POST",
                    "rows",
                    params=params,
                    content=body,
                    headers={"Content-Type": _arrow_stream},
                ) as response:
                    if not response.is_success:
                        await self._cluster._raise_http_error(response)
                    await response.aread()

    def push(
        self,
        data: RestWriterData,
        *,
        push_mode: WriterPushMode = WriterPushMode.Transactional,
        deduplicate: Union[bool, List[str]] = False,
        deduplication_mode: str = "drop",
        write_through: bool = True,
        retries: Union[int, RetryOptions] = 3,
        **options: Any,
    ) -> None:
        """Submit rows by table. Earlier requests may commit if a later one fails."""
        self._cluster._run(
            self.push_async(
                data,
                push_mode=push_mode,
                deduplicate=deduplicate,
                deduplication_mode=deduplication_mode,
                write_through=write_through,
                retries=retries,
                **options,
            )
        )


def _row_bodies(
    name: str,
    index: NDArrayTime,
    columns: List[MaskedArrayAny],
    schema: pa.Schema,
) -> Iterator[bytes]:
    """Yield IPC bodies in row order, raising if a single row exceeds the cap."""
    # Recursive bisection keeps each half contiguous and visits the earlier
    # half first. Every emitted body must pass its own complete IPC size check.
    body = _serialize_rows(name, index, columns, schema)
    if body is not None:
        yield body
        return
    if len(index) == 1:
        raise InvalidArgumentError("A single row exceeds the REST request body limit")

    midpoint = len(index) // 2
    for rows in (slice(0, midpoint), slice(midpoint, None)):
        yield from _row_bodies(
            name, index[rows], [column[rows] for column in columns], schema
        )


def _serialize_rows(
    name: str,
    index: NDArrayTime,
    columns: List[MaskedArrayAny],
    schema: pa.Schema,
) -> Optional[bytes]:
    """Encode a candidate IPC stream or report that it needs a smaller slice."""
    # Measure size at increasing cost. Only the complete stream proves that
    # the candidate fits in a request.
    #
    # 1. Reject candidates whose mandatory fields alone exceed the cap.
    # 2. Encode typed arrays and check their record batch before allocating
    #    the IPC output buffer.
    # 3. Count all stream bytes before returning a request body.

    # 1. Check the mandatory fields.
    # The name bytes, UTF-8 offset and timestamp give a lower bound before
    # Arrow allocates buffers. Data columns and IPC framing can raise the size.
    if len(index) * (len(name.encode("utf-8")) + 4 + 8) > _max_rows_body_bytes:
        return None

    # 2. Encode and measure the record batch.
    try:
        arrays = [
            pa.array([name] * len(index), type=pa.string()),
            pa.array(index, type=pa.timestamp("ns")),
        ]
        for field, column in zip(list(schema)[2:], columns):
            values = column.data
            if values.dtype.kind in ("S", "U"):
                # Arrow's fixed-width NumPy conversion stops at the first NUL.
                values = values.astype(object)
            arrays.append(
                pa.array(values, mask=np.ma.getmaskarray(column), type=field.type)
            )
    except pa.ArrowCapacityError:
        # Arrow can exhaust the offset range before measuring the candidate.
        # Bisection can bring each half back within that range.
        return None

    batch = pa.RecordBatch.from_arrays(arrays, schema=schema)
    if pa.ipc.get_record_batch_size(batch) > _max_rows_body_bytes:
        return None

    # 3. Check the complete stream.
    with pa.BufferOutputStream() as output:
        with pa.ipc.new_stream(output, schema) as stream:
            stream.write_batch(batch)
        body = output.getvalue()
    # The batch size omits the stream schema and end marker.
    return body.to_pybytes() if body.size <= _max_rows_body_bytes else None


_fixed_width_dtypes = {pa.int64(): np.dtype("int64"), pa.float64(): np.dtype("float64")}


def _masked_array(array: pa.Array) -> MaskedArrayAny:
    """Convert an Arrow column to a NumPy masked array, masking only null rows."""
    if pa.types.is_dictionary(array.type):
        # A valid dictionary index can point to a null value.
        array = array.dictionary_decode()
    dtype = array.type
    # NumPy needs one boolean per row, so expand Arrow's bit-packed null mask.
    # A valid NaN stays unmasked.
    mask = array.is_null(nan_is_null=False).to_numpy(zero_copy_only=False)
    numpy_dtype: Optional[np.dtype]
    if pa.types.is_timestamp(dtype):
        if dtype.unit != "ns":
            # Scale only valid timestamps. Null slots can contain arbitrary bits.
            array = array.cast(pa.timestamp("ns", tz=dtype.tz), safe=True)
        numpy_dtype = np.dtype("datetime64[ns]")
    else:
        numpy_dtype = _fixed_width_dtypes.get(dtype)
    if numpy_dtype is not None:
        # A slice shares its original values buffer. Arrow counts the offset
        # in rows and NumPy counts it in bytes.
        data = np.frombuffer(
            array.buffers()[1],
            dtype=numpy_dtype,
            count=len(array),
            offset=array.offset * numpy_dtype.itemsize,
        )
    elif dtype in (pa.string(), pa.large_string(), pa.binary(), pa.large_binary()):
        is_text = dtype in (pa.string(), pa.large_string())
        # Arrow materializes Python strings or bytes in an object array. Fill
        # its null slots before converting text so None cannot become "None".
        data = array.to_numpy(zero_copy_only=False, writable=True)
        data[mask] = "" if is_text else b""
        if is_text:
            data = data.astype("U")
    elif pa.types.is_null(dtype):
        # An untyped NULL expression has no physical dtype. Use the native fallback.
        data = np.zeros(len(array), dtype="float64")
    else:
        raise Error("Unsupported REST Arrow column type: {}".format(dtype))
    return np.ma.array(data, mask=mask, copy=False)


async def _anext_or_none(
    batches: AsyncIterator[Dict[str, MaskedArrayAny]],
) -> Optional[Dict[str, MaskedArrayAny]]:
    # Runner.run needs a coroutine on Python 3.11/3.12/3.13, not just any awaitable.
    return await anext(batches, None)


class _ResponseChunks:
    """Supply a worker thread with chunks from an asynchronous HTTP response."""

    def __init__(self, response: httpx.Response, loop: asyncio.AbstractEventLoop):
        self._loop = loop
        self._chunks = response.aiter_raw()
        self._closed = False
        self._pending: Optional[asyncio.Task[Any]] = None

    async def _read(self) -> Optional[bytes]:
        # A worker can request a chunk just before cancellation. The loop checks
        # for cancellation and registers this task before yielding, so cancel()
        # either prevents the read or finds the task that needs interrupting.
        if self._closed:
            raise asyncio.CancelledError()
        self._pending = asyncio.current_task()
        try:
            return await anext(self._chunks, None)
        finally:
            self._pending = None

    def __iter__(self) -> Iterator[bytes]:
        while True:
            chunk = asyncio.run_coroutine_threadsafe(self._read(), self._loop).result()
            if chunk is None:
                return
            yield chunk

    def cancel(self) -> None:
        """Stop current and future reads on the response's event loop."""
        self._closed = True
        if self._pending is not None:
            self._pending.cancel()


def _decode_arrow_batches(
    response: httpx.Response, chunks: Iterator[bytes]
) -> Generator[Dict[str, MaskedArrayAny], None, None]:
    """Decode nonempty Arrow batches into NumPy masked arrays."""
    with io.BufferedReader(_ArrowInput(chunks)) as source:
        with pa.ipc.open_stream(source) as reader:
            logger.debug("REST query stream opened")
            for batch in reader:
                if batch.num_rows:
                    yield {
                        name: _masked_array(column)
                        for name, column in zip(batch.schema.names, batch.columns)
                    }

            # Arrow stops at its marker. Finish an explicitly framed HTTP body
            # so HTTPX checks its terminator and can reuse the socket.
            headers = response.headers
            if (
                "content-length" in headers
                or "chunked" in headers.get("transfer-encoding", "").lower()
            ):
                for _ in chunks:
                    pass


async def _stream_batches(
    response: httpx.Response,
) -> AsyncGenerator[Dict[str, MaskedArrayAny], None]:
    """Yield each nonempty Arrow batch as NumPy masked arrays."""
    # Yield batches as the response arrives. Awaiting the whole body would keep
    # the caller waiting for the last byte and buffer the entire result in memory.
    # PyArrow reads in a worker because a blocking read on the event loop would
    # prevent HTTPX from delivering the chunk that PyArrow is waiting for.
    #
    # 1. Supply HTTP chunks on demand through the event loop.
    # 2. Decode and convert one nonempty batch per caller request.
    # 3. On cancellation, stop fetching HTTP chunks and wait for the worker
    #    before closing the decoder. The query context then closes the response.

    # 1. Supply HTTP chunks on demand.
    loop = asyncio.get_running_loop()
    chunks = _ResponseChunks(response, loop)
    with closing(_decode_arrow_batches(response, iter(chunks))) as batches:
        # 2. Decode and convert one batch per request.
        while True:
            # The default keeps StopIteration from crossing the asyncio Future.
            worker = loop.run_in_executor(None, next, batches, None)
            try:
                # The future must track the worker until it releases the decoder.
                batch = await asyncio.shield(worker)
            except asyncio.CancelledError:
                # 3. Stop HTTP reads before closing the decoder.
                chunks.cancel()
                while not worker.done():
                    try:
                        await asyncio.wait([worker])
                    except asyncio.CancelledError:
                        # Repeated cancellation can interrupt the wait while the
                        # worker still owns the decoder.
                        continue
                if not worker.cancelled():
                    worker.exception()  # Preserve the caller's cancellation.
                raise
            if batch is None:
                return
            yield batch
