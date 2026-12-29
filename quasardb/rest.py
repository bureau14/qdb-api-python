from __future__ import annotations

import asyncio
import contextlib
import datetime
import io
import json
import logging
import ssl
import struct
import threading
from collections import deque
from contextlib import asynccontextmanager, contextmanager
from typing import (
    Any,
    AsyncGenerator,
    AsyncIterator,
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
_index_types = {
    np.dtype(f"datetime64[{unit}]"): pa.timestamp(unit)
    for unit in ("s", "ms", "us", "ns")
}
_push_modes = {
    WriterPushMode.Async: "async",
    WriterPushMode.Fast: "fast",
    WriterPushMode.Transactional: "transactional",
}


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


def _parse_tokens(response: httpx.Response) -> Dict[str, str]:
    """Validate the authentication response and return a fresh token pair."""
    if response.status_code != 200:
        raise _http_error(response.status_code, response.content, query=False)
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
    return {"access_token": access, "refresh_token": renewal}


class _QueryAuth(httpx.Auth):
    """Retry a query once after a 401. A network error can follow a successful write."""

    def __init__(self, credentials: Dict[str, str]) -> None:
        self.credentials = credentials
        self.tokens: Dict[str, str] = {}

    def authorize(self, request: httpx.Request) -> Dict[str, str]:
        """Return the exact token pair this request can have rejected."""
        tokens = self.tokens
        request.headers["Authorization"] = "Bearer " + tokens["access_token"]
        return tokens


class _SyncQueryAuth(_QueryAuth):
    def __init__(self, client: httpx.Client, credentials: Dict[str, str]) -> None:
        super().__init__(credentials)
        self.client = client
        self.lock = threading.Lock()

    def login(self) -> None:
        self.tokens = _parse_tokens(
            self.client.post("auth/login", json=self.credentials)
        )

    def sync_auth_flow(
        self, request: httpx.Request
    ) -> Generator[httpx.Request, httpx.Response, None]:
        tokens = self.authorize(request)
        response = yield request
        if response.status_code != 401:
            return

        # Release the connection before waiting. The caller holding the lock
        # may need the same pool slot to refresh the token.
        response.read()
        with self.lock:
            # Another rejected query may already have replaced this pair.
            if tokens is self.tokens:
                refresh = self.client.build_request(
                    "POST",
                    "auth/refresh",
                    json={"refresh_token": tokens["refresh_token"]},
                )
                response = self.client.send(refresh)
                if response.status_code == 401:
                    self.login()
                else:
                    self.tokens = _parse_tokens(response)

        self.authorize(request)
        yield request


class _AsyncQueryAuth(_QueryAuth):
    def __init__(self, client: httpx.AsyncClient, credentials: Dict[str, str]) -> None:
        super().__init__(credentials)
        self.client = client
        self.lock = asyncio.Lock()

    async def login(self) -> None:
        self.tokens = _parse_tokens(
            await self.client.post("auth/login", json=self.credentials)
        )

    async def async_auth_flow(
        self, request: httpx.Request
    ) -> AsyncGenerator[httpx.Request, httpx.Response]:
        tokens = self.authorize(request)
        response = yield request
        if response.status_code != 401:
            return

        # Release the connection before waiting for a refresh on the same pool.
        await response.aread()
        async with self.lock:
            if tokens is self.tokens:
                refresh = self.client.build_request(
                    "POST",
                    "auth/refresh",
                    json={"refresh_token": tokens["refresh_token"]},
                )
                response = await self.client.send(refresh)
                if response.status_code == 401:
                    await self.login()
                else:
                    self.tokens = _parse_tokens(response)

        self.authorize(request)
        yield request


class _RestConnection:
    """Share HTTP client settings and request construction
    between the synchronous and asynchronous REST clients.
    """

    def __init__(
        self,
        uri: str,
        user_name: str,
        user_private_key: str,
        *,
        user_security_file: str,
        timeout: datetime.timedelta,
        enable_encryption: bool,
        verify: bool,
    ) -> None:
        base_url = _rest_base_url(uri, enable_encryption)
        seconds = timeout.total_seconds()
        if seconds <= 0:
            raise InvalidArgumentError("timeout must be positive")
        self._credentials = _credentials(
            user_name, user_private_key, user_security_file
        )
        self._uri = uri
        self._client_options = dict(
            base_url=base_url,
            timeout=seconds,
            verify=(
                ssl.create_default_context()
                if verify and base_url.startswith("https://")
                else verify
            ),
            headers={"Accept-Encoding": "identity"},
        )

    def uri(self) -> str:
        """Return the configured URI throughout the connection lifetime."""
        return self._uri

    def _require_open(self) -> None:
        """Check that the caller can send requests on this connection."""
        raise NotImplementedError

    def _query_request(self, query: str, batch_size: int) -> Dict[str, Any]:
        """Build a REST query request for an Arrow stream."""
        # Report a closed or foreign connection before validating or encoding SQL.
        self._require_open()
        _validate_batch_size(batch_size)
        return {
            "method": "POST",
            "url": "query",
            "params": {"batch_size": batch_size},
            "content": query.encode("utf-8"),
            "headers": {"Content-Type": "text/plain", "Accept": _arrow_stream},
        }


def _error_detail(body: bytes) -> Optional[str]:
    """Extract the server's detail when the error body is a JSON object."""
    try:
        problem = json.loads(body) if body else None
    except ValueError:
        return None
    detail = problem.get("detail") if isinstance(problem, dict) else None
    return detail if isinstance(detail, str) else None


def _http_error(status: int, body: bytes, *, query: bool, endpoint: str = "") -> Error:
    """Map the HTTP status to an API exception with any server-provided detail."""
    message = "REST HTTP {}".format(status)
    detail = _error_detail(body)
    if detail:
        message += ": " + detail
    if status == 503:
        return TryAgainError(message)
    if query and status == 400:
        return InvalidQueryError(message)
    if endpoint:
        if status == 404:
            return AliasNotFoundError(message)
        if status == 409 and endpoint == "tables":
            return AliasAlreadyExistsError(message)
        if status == 400:
            return InvalidArgumentError(message)
    return Error(message)


def _release_write_streams(response: httpx.Response) -> None:
    """Break HTTPX reference cycles after reading a write acknowledgement."""
    # A bound stream points back to its response and can retain a 64 MiB
    # request until cyclic GC runs. The auth flow also reads and closes any
    # 401 before replay. Preserve the cached contents for response hooks.
    for part in response.history + [response]:
        part.stream = httpx.ByteStream(part.content)


def _validate_batch_size(batch_size: int) -> None:
    if not isinstance(batch_size, int):
        raise TypeError("batch_size must be an integer")
    if batch_size <= 0:
        raise InvalidArgumentError("REST batch_size must be positive")


class RestCluster(_RestConnection):
    """Synchronous connection to a QuasarDB cluster through the REST API.

    REST connections accept but ignore ``cluster_public_key``,
    ``cluster_public_key_file``, ``do_version_check``, ``compression_mode`` and
    ``client_max_parallelism`` for compatibility with the native client.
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
        """Open the blocking client and close it if authentication fails."""
        super().__init__(
            uri,
            user_name,
            user_private_key,
            user_security_file=user_security_file,
            timeout=timeout,
            enable_encryption=enable_encryption,
            verify=verify,
        )
        self._client = httpx.Client(**self._client_options)
        self._auth = _SyncQueryAuth(self._client, self._credentials)
        try:
            self._auth.login()
        except BaseException:
            self.close()
            raise
        logger.debug(
            "REST connection opened host=%s tls=%s",
            self._client.base_url.host,
            self._client.base_url.scheme == "https",
        )

    def _require_open(self) -> None:
        """Raise InvalidHandleError if the blocking client has closed."""
        if not self.is_open():
            raise InvalidHandleError("REST connection is closed")

    def close(self) -> None:
        """Clear credentials and close the HTTP client. Repeated calls have no effect."""
        if self._client.is_closed:
            return
        self._credentials.clear()
        self._auth.tokens = {}
        self._client.close()
        logger.debug("REST connection closed")

    def __enter__(self) -> RestCluster:
        self._require_open()
        return self

    def __exit__(self, exc_type: object, exc_value: object, exc_tb: object) -> None:
        self.close()

    def is_open(self) -> bool:
        return not self._client.is_closed

    def table(self, name: str) -> RestTable:
        """Return a table handle whose schema is loaded on demand."""
        self._require_open()
        return RestTable(self, name)

    def writer(self) -> RestWriter:
        """Return a writer bound to this connection."""
        self._require_open()
        return RestWriter(self)

    def _send_request(self, request: Dict[str, Any]) -> bytes:
        """Consume the response before the request context closes it."""
        self._require_open()
        with self._client.stream(**request, auth=self._auth) as response:
            if response.is_success:
                # A lost acknowledgement leaves the outcome uncertain.
                body = response.read()
                if request["url"] == "rows":
                    _release_write_streams(response)
                return body
            try:
                body = response.read()
            except (OSError, httpx.HTTPError):
                body = b""
            raise _http_error(
                response.status_code, body, query=False, endpoint=request["url"]
            )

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
            contain fewer rows than requested. A nonpositive batch size raises
            InvalidArgumentError before sending the query.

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
            REST returns string columns as NumPy object arrays. The native
            reader returns NumPy Unicode (``U``) arrays.

            Numeric arrays that share the Arrow batch buffer are read-only.
            If you keep a column after processing a batch, use
            ``values.copy()`` so the rest of the batch can be freed.

        Examples
        --------
        >>> with conn.stream_query("SELECT price FROM trades", batch_size=4096) as batches:
        ...     for batch in batches:
        ...         process(batch["price"])
        """
        request = self._query_request(query, batch_size)
        with self._client.stream(**request, auth=self._auth) as response:
            if response.status_code != 200:
                try:
                    body = response.read()
                except (OSError, httpx.HTTPError):
                    # An interrupted error body must preserve the HTTP status.
                    body = b""
                raise _http_error(response.status_code, body, query=True)
            with contextlib.closing(_stream_batches(response)) as batches:
                yield batches


class AsyncRestCluster(_RestConnection):
    """Asynchronous connection to a QuasarDB cluster through the REST API.

    REST connections accept but ignore ``cluster_public_key``,
    ``cluster_public_key_file``, ``do_version_check``, ``compression_mode`` and
    ``client_max_parallelism`` for compatibility with the native client.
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
        """Defer client creation until context entry."""
        super().__init__(
            uri,
            user_name,
            user_private_key,
            user_security_file=user_security_file,
            timeout=timeout,
            enable_encryption=enable_encryption,
            verify=verify,
        )
        self._client: Optional[httpx.AsyncClient] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._open = False

    def _require_owner(self) -> None:
        """Reject use before entry or from a different event loop."""
        if self._loop is None:
            raise InvalidHandleError("REST connection is unopened")
        if asyncio.get_running_loop() is not self._loop:
            raise RuntimeError("AsyncRestCluster belongs to a different event loop")

    async def __aenter__(self) -> AsyncRestCluster:
        """Bind the client to the current loop and authenticate once on entry."""
        if self._loop is not None:
            self._require_owner()
            raise InvalidHandleError("AsyncRestCluster can only be entered once")
        self._loop = asyncio.get_running_loop()
        try:
            self._client = httpx.AsyncClient(**self._client_options)
            self._auth = _AsyncQueryAuth(self._client, self._credentials)
            await self._auth.login()
        except BaseException:
            await self._close()
            raise
        self._open = True
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        """Close the client on its owning loop even if the context body raises."""
        await self.aclose()

    def is_open(self) -> bool:
        """Return true after successful entry until closure begins."""
        return self._open

    async def aclose(self) -> None:
        """Close the client on its owning loop. During login or after close this has no effect."""
        self._require_owner()
        if self._open:
            await self._close()

    async def _close(self) -> None:
        """Clear credentials and release the client, including after a failed login."""
        self._open = False
        self._credentials.clear()
        if self._client is not None:
            self._auth.tokens = {}
            await self._client.aclose()

    def _require_open(self) -> None:
        """Require an open connection on the loop that entered the context."""
        self._require_owner()
        if not self.is_open():
            raise InvalidHandleError("REST connection is not open")

    def table(self, name: str) -> AsyncRestTable:
        """Return a table handle whose schema is loaded on demand."""
        self._require_open()
        return AsyncRestTable(self, name)

    def writer(self) -> AsyncRestWriter:
        """Return a writer bound to this connection."""
        self._require_open()
        return AsyncRestWriter(self)

    async def _send_request(self, request: Dict[str, Any]) -> bytes:
        """Consume the response before the request context closes it."""
        self._require_open()
        assert self._client is not None
        async with self._client.stream(**request, auth=self._auth) as response:
            if response.is_success:
                # A lost acknowledgement leaves the outcome uncertain.
                body = await response.aread()
                if request["url"] == "rows":
                    _release_write_streams(response)
                return body
            try:
                body = await response.aread()
            except (OSError, httpx.HTTPError):
                body = b""
            raise _http_error(
                response.status_code, body, query=False, endpoint=request["url"]
            )

    @asynccontextmanager
    async def stream_query_async(
        self, query: str, *, batch_size: int = 2048
    ) -> AsyncIterator[AsyncIterator[Dict[str, MaskedArrayAny]]]:
        """Stream REST query results as batches of NumPy masked arrays.

        Use ``async with`` to open the stream and ``async for`` to read batches.
        Exiting the block closes the HTTP response.
        Arrays from batches already yielded remain valid after the block exits.
        An error or cancellation during a read ends the stream. The next
        read raises ``StopAsyncIteration`` even if the result is incomplete.
        Open a new stream to run the query again.

        Parameters
        ----------
        query : str
            The query to execute.
        batch_size : int, optional
            Maximum number of rows per batch. Defaults to 2048. The REST server
            accepts integers from 2048 through 65536, inclusive. Any batch may
            contain fewer rows than requested. A nonpositive batch size raises
            InvalidArgumentError before sending the query.

        Returns
        -------
        async context manager
            On entry, yields an async iterator over nonempty batches. Each
            batch maps column names to NumPy masked arrays. An empty result
            yields no batches.

            The mask comes from Arrow's validity bitmap. Valid NaN and INT64_MIN
            values remain unmasked, and typed all-null columns retain their
            Arrow-derived NumPy dtype. The native reader masks these sentinel
            values and uses float64 for entirely null result columns.
            REST returns string columns as NumPy object arrays. The native
            reader returns NumPy Unicode (``U``) arrays.

            Numeric arrays that share the Arrow batch buffer are read-only.
            If you keep a column after processing a batch, use
            ``values.copy()`` so the rest of the batch can be freed.

        Examples
        --------
        >>> async with conn.stream_query_async("SELECT price FROM trades", batch_size=4096) as batches:
        ...     async for batch in batches:
        ...         process(batch["price"])
        """
        request = self._query_request(query, batch_size)
        assert self._client is not None
        async with self._client.stream(**request, auth=self._auth) as response:
            if response.status_code != 200:
                try:
                    body = await response.aread()
                except (OSError, httpx.HTTPError):
                    # An interrupted error body must preserve the HTTP status.
                    body = b""
                raise _http_error(response.status_code, body, query=True)
            batches = _stream_batches_async(response)
            try:
                yield batches
            finally:
                await batches.aclose()


class _TableMetadata:
    """Keep the columns and durations from one table response together."""

    def __init__(self, body: bytes) -> None:
        schema = json.loads(body)
        self.shard_size = datetime.timedelta(milliseconds=schema["shard_size"])
        self.ttl = datetime.timedelta(milliseconds=schema["ttl"])
        # The REST schema includes the implicit index. Native list_columns
        # exposes only data columns, in their positional write order.
        self._columns = [
            (_column_types[col["type"]], col["name"], col.get("symtable", ""))
            for col in schema["columns"]
            if col["name"] != "$timestamp"
        ]

    def list_columns(self) -> List[ColumnInfo]:
        return [ColumnInfo(*column) for column in self._columns]

    def column_index_by_id(self, alias: str) -> int:
        if not isinstance(alias, str):
            raise TypeError("Expected a column name")
        for index, (_, name, _) in enumerate(self._columns):
            if name == alias:
                return index
        raise Error(f"Column not found: {alias}")

    def column_info_by_index(self, index: int) -> ColumnInfo:
        # Native takes an unsigned index. Python would select from the end.
        if index < 0:
            raise TypeError("Expected a non-negative column index")
        try:
            column = self._columns[index]
        except IndexError:
            raise Error(f"Column index out of bounds: {index}") from None
        return ColumnInfo(*column)

    def column_type_by_id(self, alias: str) -> ColumnType:
        return self._columns[self.column_index_by_id(alias)][0]


class _RestTable:
    def __init__(self, name: str) -> None:
        self._name = name
        self._metadata: Optional[_TableMetadata] = None

    def get_name(self) -> str:
        return self._name

    def _table_request(self, method: str) -> Dict[str, Any]:
        segment = quote(self._name, safe="")
        # quote leaves dots unescaped. HTTPX removes a whole "." or ".."
        # segment when it joins the table path to the base URL.
        if segment in (".", ".."):
            segment = segment.replace(".", "%2E")
        return {
            "method": method,
            "url": "tables/" + segment,
            "headers": {},
        }

    def _create_request(
        self, columns: Sequence[ColumnInfo], shard_size: datetime.timedelta
    ) -> Dict[str, Any]:
        column_names = {
            column_type: name for name, column_type in _column_types.items()
        }
        payload_columns = []
        for column in columns:
            info = {"name": column.name, "type": column_names[column.type]}
            if column.type == ColumnType.Symbol:
                info["symtable"] = column.symtable
            payload_columns.append(info)
        # The REST API cannot set a table's TTL at creation (QDB-20791).
        payload = {
            "name": self._name,
            "shard_size": shard_size // datetime.timedelta(milliseconds=1),
            "columns": payload_columns,
        }
        return {"method": "POST", "url": "tables", "json": payload, "headers": {}}


class RestTable(_RestTable):
    """Cache columns, shard size and TTL together on first access.

    Call retrieve_metadata() after another handle changes the table.
    """

    def __init__(self, cluster: RestCluster, name: str) -> None:
        super().__init__(name)
        self._cluster = cluster
        # Serialize metadata lookups with creation and removal on this handle.
        self._schema_lock = threading.Lock()

    def _get_metadata(self, *, refresh: bool = False) -> _TableMetadata:
        self._cluster._require_open()
        with self._schema_lock:
            if refresh:
                self._metadata = None
            if self._metadata is None:
                body = self._cluster._send_request(self._table_request("GET"))
                self._metadata = _TableMetadata(body)
            return self._metadata

    def retrieve_metadata(self) -> None:
        """Refresh cached metadata, leaving the cache empty for a missing table."""
        try:
            self._get_metadata(refresh=True)
        except AliasNotFoundError:
            # Native retrieve_metadata() also permits lookup before creation.
            return

    def list_columns(self) -> List[ColumnInfo]:
        """Return independent copies of the data columns in positional write order."""
        metadata = self._get_metadata()
        return metadata.list_columns()

    def get_shard_size(self) -> datetime.timedelta:
        """Return the duration of a shard."""
        metadata = self._get_metadata()
        return metadata.shard_size

    def get_ttl(self) -> datetime.timedelta:
        """Return the table TTL, or zero when expiration is disabled."""
        metadata = self._get_metadata()
        return metadata.ttl

    def has_ttl(self) -> bool:
        """Return whether the table has a nonzero TTL."""
        return bool(self.get_ttl())

    def column_index_by_id(self, alias: str) -> int:
        """Return the zero-based data column index for a name."""
        metadata = self._get_metadata()
        return metadata.column_index_by_id(alias)

    def column_type_by_id(self, alias: str) -> ColumnType:
        """Return the type of the named data column."""
        metadata = self._get_metadata()
        return metadata.column_type_by_id(alias)

    def column_info_by_index(self, index: int) -> ColumnInfo:
        """Return an independent copy of the data column at the given index."""
        metadata = self._get_metadata()
        return metadata.column_info_by_index(index)

    def column_id_by_index(self, index: int) -> str:
        """Return the name of the data column at the given index."""
        column = self.column_info_by_index(index)
        return column.name

    def column_type_by_index(self, index: int) -> ColumnType:
        """Return the type of the data column at the given index."""
        column = self.column_info_by_index(index)
        return column.type

    def remove(self) -> None:
        """Remove the table, raising AliasNotFoundError if it does not exist."""
        self._cluster._require_open()
        with self._schema_lock:
            self._metadata = None
            self._cluster._send_request(self._table_request("DELETE"))

    def create(
        self,
        columns: Sequence[ColumnInfo],
        shard_size: datetime.timedelta = datetime.timedelta(days=1),
    ) -> None:
        """Create the table, raising AliasAlreadyExistsError on a conflict.

        The next list_columns() fetches the schema even after a conflict.
        """
        self._cluster._require_open()
        with self._schema_lock:
            # Another client may have dropped or extended the table. Invalidate
            # before sending so a conflict also forces a fresh schema lookup.
            self._metadata = None
            self._cluster._send_request(self._create_request(columns, shard_size))


class AsyncRestTable(_RestTable):
    """Cache columns, shard size and TTL together on first access.

    Await retrieve_metadata_async() after another handle changes the table.
    """

    def __init__(self, cluster: AsyncRestCluster, name: str) -> None:
        super().__init__(name)
        self._cluster = cluster
        # Serialize metadata lookups with creation and removal on this handle.
        self._schema_lock = asyncio.Lock()

    async def _get_metadata(self, *, refresh: bool = False) -> _TableMetadata:
        self._cluster._require_open()
        async with self._schema_lock:
            if refresh:
                self._metadata = None
            if self._metadata is None:
                body = await self._cluster._send_request(self._table_request("GET"))
                self._metadata = _TableMetadata(body)
            return self._metadata

    async def retrieve_metadata_async(self) -> None:
        """Refresh cached metadata, leaving the cache empty for a missing table."""
        try:
            await self._get_metadata(refresh=True)
        except AliasNotFoundError:
            # Native retrieve_metadata() also permits lookup before creation.
            return

    async def list_columns_async(self) -> List[ColumnInfo]:
        """Return independent copies of the data columns in positional write order."""
        metadata = await self._get_metadata()
        return metadata.list_columns()

    async def get_shard_size_async(self) -> datetime.timedelta:
        """Return the duration of a shard."""
        metadata = await self._get_metadata()
        return metadata.shard_size

    async def get_ttl_async(self) -> datetime.timedelta:
        """Return the table TTL, or zero when expiration is disabled."""
        metadata = await self._get_metadata()
        return metadata.ttl

    async def has_ttl_async(self) -> bool:
        """Return whether the table has a nonzero TTL."""
        return bool(await self.get_ttl_async())

    async def column_index_by_id_async(self, alias: str) -> int:
        """Return the zero-based data column index for a name."""
        metadata = await self._get_metadata()
        return metadata.column_index_by_id(alias)

    async def column_type_by_id_async(self, alias: str) -> ColumnType:
        """Return the type of the named data column."""
        metadata = await self._get_metadata()
        return metadata.column_type_by_id(alias)

    async def column_info_by_index_async(self, index: int) -> ColumnInfo:
        """Return an independent copy of the data column at the given index."""
        metadata = await self._get_metadata()
        return metadata.column_info_by_index(index)

    async def column_id_by_index_async(self, index: int) -> str:
        """Return the name of the data column at the given index."""
        column = await self.column_info_by_index_async(index)
        return column.name

    async def column_type_by_index_async(self, index: int) -> ColumnType:
        """Return the type of the data column at the given index."""
        column = await self.column_info_by_index_async(index)
        return column.type

    async def remove_async(self) -> None:
        """Remove the table, raising AliasNotFoundError if it does not exist."""
        self._cluster._require_open()
        async with self._schema_lock:
            self._metadata = None
            await self._cluster._send_request(self._table_request("DELETE"))

    async def create_async(
        self,
        columns: Sequence[ColumnInfo],
        shard_size: datetime.timedelta = datetime.timedelta(days=1),
    ) -> None:
        """Create the table, raising AliasAlreadyExistsError on a conflict.

        The next list_columns_async() fetches the schema even after a conflict.
        """
        self._cluster._require_open()
        async with self._schema_lock:
            # Another client may have dropped or extended the table. Invalidate
            # before sending so a conflict also forces a fresh schema lookup.
            self._metadata = None
            await self._cluster._send_request(self._create_request(columns, shard_size))


class RestWriterData:
    """Stage table batches for RestWriter.push and AsyncRestWriter.push_async."""

    def __init__(self) -> None:
        self.batches: List[
            Tuple[
                Union[RestTable, AsyncRestTable],
                NDArrayTime,
                List[MaskedArrayAny],
                Optional[_TableMetadata],
            ]
        ] = []

    def empty(self) -> bool:
        """Return True until the first append, even if that batch has zero rows."""
        return not self.batches

    def append(
        self,
        table: Union[RestTable, AsyncRestTable],
        index: NDArrayTime,
        columns: Sequence[np.ndarray],
    ) -> None:
        """Stage plain or masked arrays with one value per timestamp.

        The index must use datetime64 seconds, milliseconds, microseconds or
        nanoseconds. The server must support the supplied Arrow timestamp unit.
        Raise InvalidArgumentError if any column length differs from the index.

        A writer on the same connection uses the column order cached at append
        time. If the schema is uncached or the writer uses another connection,
        the writer resolves the destination schema at submission.
        """
        # Arrow timestamps carry their unit. Bare integers have no such unit,
        # and a stepped NumPy unit such as 2s has no Arrow equivalent.
        index = np.asarray(index)
        if index.dtype not in _index_types:
            raise IncompatibleTypeError(
                f"Expected a datetime64 index in s, ms, us or ns, got {index.dtype}"
            )
        arrays = [np.ma.asarray(column) for column in columns]
        for column in arrays:
            if len(column) != len(index):
                raise InvalidArgumentError(
                    "every data array should be exactly the same length as the index array"
                )
        # Refresh replaces the metadata object. Keep the one that describes
        # these positional arrays so a later refresh cannot relabel them.
        metadata = table._metadata if isinstance(table, _RestTable) else None
        self.batches.append((table, index, arrays, metadata))


class _RestWriter:
    _cluster: Union[RestCluster, AsyncRestCluster]

    def _validate_push_options(
        self,
        push_mode: WriterPushMode,
        write_through: bool,
        retries: Union[int, RetryOptions],
        options: Dict[str, Any],
    ) -> Tuple[Union[bool, List[str]], str]:
        self._cluster._require_open()
        if not isinstance(push_mode, WriterPushMode) or push_mode not in _push_modes:
            raise InvalidArgumentError(
                f"REST writes do not support {push_mode} push mode"
            )
        if write_through is not True:
            raise InvalidArgumentError(
                "REST writes do not support write_through tuning"
            )
        if type(retries) is not int or retries != 3:
            raise InvalidArgumentError("REST writes do not support retries tuning")
        unsupported = [
            key for key in options if key not in ("deduplicate", "deduplication_mode")
        ]
        if unsupported:
            raise InvalidArgumentError(
                "Unsupported REST write options: " + ", ".join(unsupported)
            )

        # Native push ignores an incomplete pair. Keep these keywords in **options
        # so an explicit None still reaches validation when both are supplied.
        if "deduplicate" not in options or "deduplication_mode" not in options:
            return False, "drop"
        return options["deduplicate"], options["deduplication_mode"]

    @staticmethod
    def _batches(
        data: RestWriterData,
    ) -> Iterator[
        Tuple[
            Union[RestTable, AsyncRestTable],
            NDArrayTime,
            List[MaskedArrayAny],
            Optional[_TableMetadata],
        ]
    ]:
        """Reject empty submissions and skip batches with no rows."""
        if data.empty():
            raise InvalidArgumentError("No data written to batch writer.")
        for batch in data.batches:
            _, index, _, _ = batch
            if len(index):
                yield batch

    @staticmethod
    def _row_requests(
        table_name: str,
        index: NDArrayTime,
        columns: List[MaskedArrayAny],
        destination_columns: List[ColumnInfo],
        push_mode: WriterPushMode,
        deduplicate: Union[bool, List[str]],
        deduplication_mode: str,
    ) -> Iterator[Dict[str, Any]]:
        """Encode one table in order, applying the same deduplication keys to every slice."""
        schema = pa.schema(
            [("$table", pa.string()), ("$timestamp", _index_types[index.dtype])]
            + [(col.name, _arrow_types[col.type]) for col in destination_columns]
        )
        params = {"push-mode": _push_modes[push_mode]}
        if deduplication_mode not in ("drop", "upsert"):
            raise InvalidArgumentError(
                f"Invalid REST deduplication mode: {deduplication_mode}"
            )
        if not isinstance(deduplicate, (bool, list)):
            raise InvalidArgumentError(
                "REST deduplicate must be a bool or list of column names"
            )
        if deduplicate is not False:
            # REST requires an explicit column list for full-row deduplication
            # (QDB-20793). Include $timestamp and skip the routing field $table.
            names = (
                schema.names[1:]
                if not deduplicate or deduplicate is True
                else deduplicate
            )
            for name in names:
                if name not in schema.names[1:]:
                    raise InvalidArgumentError(f"Unknown deduplication column: {name}")
            # The server splits the column list on commas after URL decoding,
            # so even an escaped comma splits one name into two (QDB-20794).
            if any("," in name for name in names):
                raise InvalidArgumentError(
                    "REST deduplication column names cannot contain commas"
                )
            params["deduplication-columns"] = ",".join(names)
            params["deduplication-mode"] = deduplication_mode
        for body in _iter_arrow_requests(table_name, index, columns, schema):
            yield {
                "method": "POST",
                "url": "rows",
                "params": params,
                "headers": {"Content-Type": _arrow_stream},
                "content": body,
            }
            del body


class RestWriter(_RestWriter):
    def __init__(self, cluster: RestCluster) -> None:
        self._cluster: RestCluster = cluster

    def push(
        self,
        data: RestWriterData,
        *,
        push_mode: WriterPushMode = WriterPushMode.Transactional,
        write_through: bool = True,
        retries: Union[int, RetryOptions] = 3,
        **options: Any,
    ) -> None:
        """Submit rows by table with acknowledgement determined by the push mode.

        Pass deduplicate=True for full rows or a list of key columns, together
        with deduplication_mode="drop" or "upsert". Omitting either keyword
        disables deduplication.
        Each row must fit in a 64 MiB request including Arrow IPC framing.
        Earlier requests may commit if a later one fails. A lost acknowledgement
        leaves the outcome uncertain, so the writer propagates the error without
        retrying. Zero-row batches are skipped. Passing no batches raises
        InvalidArgumentError.
        """
        deduplication = self._validate_push_options(
            push_mode, write_through, retries, options
        )
        for table, index, columns, metadata in self._batches(data):
            # A foreign handle can cache a different schema for the same name.
            if not isinstance(table, RestTable) or table._cluster is not self._cluster:
                table = self._cluster.table(table.get_name())
                metadata = None
            destination_columns = (
                metadata.list_columns()
                if metadata is not None
                else table.list_columns()
            )
            for request in self._row_requests(
                table.get_name(),
                index,
                columns,
                destination_columns,
                push_mode,
                *deduplication,
            ):
                self._cluster._send_request(request)
                # Release the previous body before encoding the next one.
                del request


class AsyncRestWriter(_RestWriter):
    def __init__(self, cluster: AsyncRestCluster) -> None:
        self._cluster: AsyncRestCluster = cluster

    async def push_async(
        self,
        data: RestWriterData,
        *,
        push_mode: WriterPushMode = WriterPushMode.Transactional,
        write_through: bool = True,
        retries: Union[int, RetryOptions] = 3,
        **options: Any,
    ) -> None:
        """Submit rows by table with acknowledgement determined by the push mode.

        Pass deduplicate=True for full rows or a list of key columns, together
        with deduplication_mode="drop" or "upsert". Omitting either keyword
        disables deduplication.
        Each row must fit in a 64 MiB request including Arrow IPC framing.
        Earlier requests may commit if a later one fails. A lost acknowledgement
        leaves the outcome uncertain, so the writer propagates the error without
        retrying. Zero-row batches are skipped. Passing no batches raises
        InvalidArgumentError.
        """
        deduplication = self._validate_push_options(
            push_mode, write_through, retries, options
        )
        for table, index, columns, metadata in self._batches(data):
            # A foreign handle can cache a different schema for the same name.
            if (
                not isinstance(table, AsyncRestTable)
                or table._cluster is not self._cluster
            ):
                table = self._cluster.table(table.get_name())
                metadata = None
            destination_columns = (
                metadata.list_columns()
                if metadata is not None
                else await table.list_columns_async()
            )
            for request in self._row_requests(
                table.get_name(),
                index,
                columns,
                destination_columns,
                push_mode,
                *deduplication,
            ):
                await self._cluster._send_request(request)
                # Release the previous body before encoding the next one.
                del request


def _iter_arrow_requests(
    name: str,
    index: NDArrayTime,
    columns: List[MaskedArrayAny],
    schema: pa.Schema,
) -> Iterator[bytes]:
    """Yield IPC bodies in row order, raising if a single row exceeds the cap."""
    # Recursive bisection keeps each half contiguous and visits the earlier
    # half first. Every emitted body must pass its own complete IPC size check.
    # Arrow copies each string or blob, even when rows share one object.
    # Split large payloads before allocating those buffers. Reject a single
    # row early only when its minimum size already exceeds the limit.
    if len(columns) != len(schema) - 2:
        raise InvalidArgumentError("Column count does not match the REST table schema")
    if _estimated_payload_fits(name, len(index), columns, schema):
        body = _encode_arrow_batch(name, index, columns, schema)
        if body is not None:
            yield body
            return
    if len(index) == 1:
        raise InvalidArgumentError("A single row exceeds the REST request body limit")

    midpoint = len(index) // 2
    for rows in (slice(0, midpoint), slice(midpoint, None)):
        yield from _iter_arrow_requests(
            name, index[rows], [column[rows] for column in columns], schema
        )


def _estimate_variable_bytes(column: MaskedArrayAny, budget: int) -> int:
    """Estimate text or blob bytes, stopping once the column exceeds the budget."""
    if len(column) == 1:
        # Arrow copies the entire blob before it can measure the record batch.
        # Count only known payload bytes here. A four-byte UTF-8 estimate or
        # NumPy's fixed-width padding could reject a row that actually fits.
        if column.dtype.kind == "O":
            value = column[0]
            if isinstance(value, (bytes, bytearray, memoryview)):
                return memoryview(value).nbytes
        return 0

    if column.dtype.kind in "SU":
        # NumPy reserves four bytes per Unicode code point, enough for UTF-8.
        return column.nbytes
    if column.dtype.kind != "O":
        return 0

    # Object array nbytes counts only pointers. At 4,096 rows, compressed()
    # copies at most 32 KiB of pointers per block on 64-bit hosts. Larger blocks
    # gave little speedup in Arrow benchmarks and copy more before early exit.
    block_size = 4096
    size = 0
    for start in range(0, len(column), block_size):
        for value in column[start : start + block_size].compressed():
            if isinstance(value, (bytes, bytearray)):
                size += len(value)
            elif isinstance(value, str):
                size += 4 * len(value)
            elif isinstance(value, memoryview):
                size += value.nbytes
            if size > budget:
                return size
    return size


def _estimated_payload_fits(
    name: str, row_count: int, columns: List[MaskedArrayAny], schema: pa.Schema
) -> bool:
    """Check the minimum Arrow buffer size before estimating text and blob payloads."""
    # Arrow widens int16 to int64, so source nbytes can undercount the output.
    # Each string or binary field needs a 32-bit offset per row. The table
    # name repeats in every row, and the schema includes the timestamp.
    row_bytes = len(name.encode("utf-8")) + 4 + 8
    variable_columns = []
    for field, column in zip(list(schema)[2:], columns):
        if pa.types.is_string(field.type) or pa.types.is_binary(field.type):
            row_bytes += 4
            variable_columns.append(column)
        else:
            row_bytes += field.type.bit_width // 8
    remaining = _max_rows_body_bytes - row_count * row_bytes
    if remaining < 0:
        return False

    for column in variable_columns:
        remaining -= _estimate_variable_bytes(column, remaining)
        if remaining < 0:
            return False
    return True


def _encode_arrow_batch(
    name: str,
    index: NDArrayTime,
    columns: List[MaskedArrayAny],
    schema: pa.Schema,
) -> Optional[bytes]:
    """Encode a candidate IPC stream or report that it needs a smaller slice."""
    # Measure size at increasing cost. Only the complete stream proves that
    # the candidate fits in a request.
    #
    # 1. Encode typed arrays and check their record batch before allocating
    #    the IPC output buffer.
    # 2. Count all stream bytes before returning a request body.

    # 1. Encode and measure the record batch.
    try:
        arrays = [
            pa.array([name] * len(index), type=pa.string()),
            pa.array(index, type=schema.field(1).type),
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
        # Returning None lets the caller split a batch or report an oversized row.
        return None

    batch = pa.RecordBatch.from_arrays(arrays, schema=schema)
    if pa.ipc.get_record_batch_size(batch) > _max_rows_body_bytes:
        return None

    # 2. Closing the writer adds the end marker. The record batch size
    # excludes both that marker and the schema.
    # Calling to_pybytes() on the buffer returned by Arrow's BufferOutputStream
    # copies the entire IPC stream while the original buffer is still alive.
    # On CPython, BytesIO.getvalue() can share its buffer with the immutable
    # bytes HTTPX needs to replay the request after a 401.
    with io.BytesIO() as output:
        with pa.ipc.new_stream(output, schema) as stream:
            stream.write_batch(batch)
        if output.tell() > _max_rows_body_bytes:
            return None
        return output.getvalue()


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
        data = array.to_numpy(zero_copy_only=False, writable=True)
        # The mask distinguishes nulls from empty strings and blobs.
        data[mask] = "" if is_text else b""
    elif pa.types.is_null(dtype):
        # An untyped NULL expression has no physical dtype. Use the native fallback.
        data = np.zeros(len(array), dtype="float64")
    else:
        raise Error("Unsupported REST Arrow column type: {}".format(dtype))
    return np.ma.array(data, mask=mask, copy=False)


# Arrow IPC MessageHeader union tags from Message.fbs.
_schema, _dictionary, _record_batch = 1, 2, 3


class _Inbox(io.RawIOBase):
    """File-like object over complete, already-received byte segments."""

    def __init__(self) -> None:
        self.parts = deque()

    def readable(self) -> bool:
        return True

    def read(self, size: int) -> memoryview:
        # Never report EOF: PyArrow treats EOF between messages as a clean end.
        if not self.parts or len(self.parts[0]) != size:
            raise EOFError("Arrow reader asked for bytes that were not framed yet")
        return self.parts.popleft()


class _ArrowDecoder:
    """Decode an Arrow IPC stream without a worker thread.

    feed(chunk) accepts HTTP chunks of any size and yields the record batches
    whose bytes are now complete. Framing comes from the Arrow IPC stream format:

        <0xFFFFFFFF> <int32 metadata_len> <flatbuffer Message, padded> <body>

    The body length lives in the flatbuffer Message table (field 3, bodyLength),
    the message kind in field 1 (header_type). Both are read with struct, so no
    flatbuffers dependency is needed.

    PyArrow decodes. A persistent RecordBatchStreamReader pulls from an in-memory
    inbox only when complete messages are ready, so its reads never block and
    dictionary state (initial, delta, replacement) is handled by PyArrow itself.
    """

    def __init__(self) -> None:
        self._inbox = _Inbox()
        self._reader = None
        self.done = False
        self._kind = None
        self._start_field("prefix", 8)

    def close(self) -> None:
        if self._reader is not None:
            self._reader.close()
        self._inbox.close()

    @staticmethod
    def _message_header(metadata: memoryview) -> Tuple[int, int]:
        """Read header_type and bodyLength from a flatbuffer-encoded Message."""
        # The root points at a FlatBuffer table. Its signed displacement points
        # back to the vtable with offsets for version, header type, header and body length.
        try:
            table = struct.unpack_from("<I", metadata)[0]
            vtable = table - struct.unpack_from("<i", metadata, table)[0]
            if table < 4 or vtable < 4:
                raise ValueError
            size, width = struct.unpack_from("<HH", metadata, vtable)
            if (
                size < 8
                or vtable + size > len(metadata)
                or table + width > len(metadata)
            ):
                raise ValueError
            tag = struct.unpack_from("<H", metadata, vtable + 6)[0]
            body = (
                struct.unpack_from("<H", metadata, vtable + 10)[0] if size >= 12 else 0
            )
            if not 4 <= tag < width or (body and not 4 <= body <= width - 8):
                raise ValueError
            length = struct.unpack_from("<q", metadata, table + body)[0] if body else 0
            if length < 0:
                raise ValueError
            return metadata[table + tag], length
        except (ValueError, struct.error):
            raise Error("Invalid REST Arrow message metadata") from None

    def _start_field(self, stage: str, size: int) -> None:
        try:
            self._buffer = np.empty(size, dtype=np.uint8)
        except (MemoryError, ValueError, OverflowError):
            raise Error("Invalid REST Arrow {} size: {}".format(stage, size)) from None
        self._stage = stage
        self._offset = 0

    def _read_prefix(self, prefix: memoryview) -> None:
        """Start the metadata field or verify the explicit end marker."""
        marker, size = struct.unpack("<ii", prefix)
        if marker != -1 or size < 0:
            raise Error("Invalid REST Arrow message prefix")

        # PyArrow reads the two prefix words separately.
        self._inbox.parts.extend((prefix[:4], prefix[4:]))
        if size:
            self._start_field("metadata", size)
            return

        # PyArrow accepts plain EOF between batches, even on an interrupted
        # query. Only this marker establishes that the stream is complete.
        if self._reader is None:
            raise Error("Missing REST Arrow schema")
        # PyArrow 12 exposes an iterable reader without __next__.
        if next(iter(self._reader), None) is not None:
            raise Error("Unexpected REST Arrow batch at end of stream")
        self.done = True

    def _read_message(self) -> Optional[pa.RecordBatch]:
        """Advance PyArrow once the inbox holds a complete message."""
        if self._reader is None:
            if self._kind != _schema:
                raise Error("Expected REST Arrow schema")
            self._reader = pa.ipc.open_stream(self._inbox)
        elif self._kind == _record_batch:
            return self._reader.read_next_batch()
        # Dictionary batches stay queued until PyArrow reads the next record batch.
        elif self._kind != _dictionary:
            raise Error("Unexpected REST Arrow message type {}".format(self._kind))
        return None

    def feed(self, chunk: bytes) -> Iterator[pa.RecordBatch]:
        """Accept one chunk and yield the record batches it completed."""
        remaining = memoryview(chunk)
        while remaining and not self.done:
            # HTTP chunks can split any field. Fill the same buffer across
            # calls and let PyArrow read it directly once it is complete.
            count = min(len(remaining), len(self._buffer) - self._offset)
            end = self._offset + count
            memoryview(self._buffer)[self._offset : end] = remaining[:count]
            self._offset = end
            remaining = remaining[count:]
            if end < len(self._buffer):
                return

            self._buffer.flags.writeable = False
            field = memoryview(self._buffer)
            if self._stage == "prefix":
                self._read_prefix(field)
                continue

            self._inbox.parts.append(field)
            if self._stage == "metadata":
                self._kind, body_size = self._message_header(field)
                if body_size:
                    self._start_field("body", body_size)
                    continue

            # A message with no body is complete as soon as its metadata arrives.
            batch = self._read_message()
            self._start_field("prefix", 8)
            if batch is not None and batch.num_rows:
                yield batch


def _batch_to_masked_arrays(batch: pa.RecordBatch) -> Dict[str, MaskedArrayAny]:
    return {
        name: _masked_array(column)
        for name, column in zip(batch.schema.names, batch.columns)
    }


def _stream_batches(response: httpx.Response) -> Iterator[Dict[str, MaskedArrayAny]]:
    with contextlib.closing(_ArrowDecoder()) as decoder:
        # Sync shell, same decoder.
        for chunk in response.iter_raw():
            for batch in decoder.feed(chunk):
                yield _batch_to_masked_arrays(batch)
        if not decoder.done:
            raise Error("Missing REST Arrow end-of-stream marker")


async def _stream_batches_async(
    response: httpx.Response,
) -> AsyncGenerator[Dict[str, MaskedArrayAny], None]:
    with contextlib.closing(_ArrowDecoder()) as decoder:
        # Async shell. Yield batches as the response arrives. Awaiting the whole
        # body would keep the caller waiting for the last byte and buffer the
        # entire result in memory.
        async for chunk in response.aiter_raw():
            for batch in decoder.feed(chunk):
                yield _batch_to_masked_arrays(batch)
        if not decoder.done:
            raise Error("Missing REST Arrow end-of-stream marker")
