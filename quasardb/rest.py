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
from typing import Any, AsyncGenerator, AsyncIterator, Dict, Iterator, Optional, Tuple
from urllib.parse import urlsplit

import numpy as np

try:
    import httpx
    import pyarrow as pa  # type: ignore[import-untyped]
except ImportError as exc:
    raise ImportError(
        "REST connections require HTTPX and PyArrow; install it with pip install 'quasardb[rest]'"
    ) from exc

from .quasardb import (
    Error,
    InvalidArgumentError,
    InvalidHandleError,
    InvalidQueryError,
    Options,
    TryAgainError,
)
from .typing import MaskedArrayAny

logger = logging.getLogger(__name__)

_arrow_stream = "application/vnd.apache.arrow.stream"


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


class _RestConnection:
    """Share HTTP client settings, authentication and request construction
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
        self._tokens: Dict[str, str] = {}

    def uri(self) -> str:
        """Return the configured URI throughout the connection lifetime."""
        return self._uri

    def _auth_request(
        self, rejected: Optional[Dict[str, str]] = None
    ) -> Tuple[Optional[str], Optional[Dict[str, str]]]:
        """Select login, refresh, or no request if another caller already refreshed."""
        if rejected is None:
            return "auth/login", self._credentials

        # Two requests can send the same token before either takes the lock.
        # If another caller already replaced the rejected pair, retry with
        # the current tokens instead of refreshing a second time.
        if rejected is not self._tokens:
            return None, None
        return "auth/refresh", {"refresh_token": rejected["refresh_token"]}

    def _accept_auth_response(
        self, endpoint: str, response: httpx.Response
    ) -> Tuple[Optional[str], Optional[Dict[str, str]]]:
        """Request login after a rejected refresh or install the new token pair."""
        if endpoint == "auth/refresh" and response.status_code == 401:
            return self._auth_request()

        self._tokens = _parse_tokens(response)
        return None, None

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

    def _authorize_request(self, request: Dict[str, Any]) -> Dict[str, str]:
        """Set the bearer header and return the token pair this attempt can reject."""
        tokens = self._tokens
        request["headers"]["Authorization"] = "Bearer " + tokens["access_token"]
        return tokens


def _can_retry_request(response: httpx.Response, *, attempt: int) -> bool:
    # An interrupted request may already have taken effect. Only a 401 is replayed.
    return response.status_code == 401 and attempt == 0


def _error_detail(body: bytes) -> Optional[str]:
    """Extract the server's detail when the error body is a JSON object."""
    try:
        problem = json.loads(body) if body else None
    except ValueError:
        return None
    detail = problem.get("detail") if isinstance(problem, dict) else None
    return detail if isinstance(detail, str) else None


def _http_error(status: int, body: bytes, *, query: bool) -> Error:
    """Map the HTTP status to an API exception with any server-provided detail."""
    message = "REST HTTP {}".format(status)
    detail = _error_detail(body)
    if detail:
        message += ": " + detail
    if status == 503:
        return TryAgainError(message)
    if query and status == 400:
        return InvalidQueryError(message)
    return Error(message)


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
        self._auth_lock = threading.Lock()
        self._client = httpx.Client(**self._client_options)
        try:
            self._authenticate()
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

    def _authenticate(self, rejected: Optional[Dict[str, str]] = None) -> None:
        """Log in or refresh the rejected token pair if it is still current."""
        endpoint, payload = self._auth_request(rejected)
        while endpoint is not None:
            response = self._client.post(endpoint, json=payload)
            endpoint, payload = self._accept_auth_response(endpoint, response)

    @contextmanager
    def _request(self, request: Dict[str, Any]) -> Iterator[httpx.Response]:
        """Yield the final open response for the caller to check and consume.

        Close the first 401 before refreshing. Each attempt sets its own
        authorization header. Exit closes the response on every path.
        """
        for attempt in range(2):
            tokens = self._authorize_request(request)
            with self._client.stream(**request) as response:
                if not _can_retry_request(response, attempt=attempt):
                    yield response
                    return
            with self._auth_lock:
                self._authenticate(rejected=tokens)

    def close(self) -> None:
        """Clear credentials and close the HTTP client. Repeated calls have no effect."""
        if self._client.is_closed:
            return
        self._credentials.clear()
        self._tokens = {}
        self._client.close()
        logger.debug("REST connection closed")

    def __enter__(self) -> RestCluster:
        self._require_open()
        return self

    def __exit__(self, exc_type: object, exc_value: object, exc_tb: object) -> None:
        self.close()

    def is_open(self) -> bool:
        return not self._client.is_closed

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

            Numeric arrays that share the Arrow batch buffer are read-only.
            If you keep a column after processing a batch, use
            ``values.copy()`` so the rest of the batch can be freed.

        Examples
        --------
        >>> with conn.stream_query("SELECT price FROM trades", batch_size=4096) as batches:
        ...     for batch in batches:
        ...         process(batch["price"])
        """
        with self._request(self._query_request(query, batch_size)) as response:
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
            self._auth_lock = asyncio.Lock()
            self._client = httpx.AsyncClient(**self._client_options)
            await self._authenticate()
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
        self._tokens = {}
        if self._client is not None:
            await self._client.aclose()

    def _require_open(self) -> None:
        """Require an open connection on the loop that entered the context."""
        self._require_owner()
        if not self.is_open():
            raise InvalidHandleError("REST connection is not open")

    async def _authenticate(self, rejected: Optional[Dict[str, str]] = None) -> None:
        """Log in or refresh the rejected token pair if it is still current."""
        assert self._client is not None
        endpoint, payload = self._auth_request(rejected)
        while endpoint is not None:
            response = await self._client.post(endpoint, json=payload)
            endpoint, payload = self._accept_auth_response(endpoint, response)

    @asynccontextmanager
    async def _request(self, request: Dict[str, Any]) -> AsyncIterator[httpx.Response]:
        """Yield the final open response for the caller to check and consume.

        Close the first 401 before refreshing. Each attempt sets its own
        authorization header. Exit closes the response on every path.
        """
        assert self._client is not None
        for attempt in range(2):
            tokens = self._authorize_request(request)
            async with self._client.stream(**request) as response:
                if not _can_retry_request(response, attempt=attempt):
                    yield response
                    return
            async with self._auth_lock:
                await self._authenticate(rejected=tokens)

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

            Numeric arrays that share the Arrow batch buffer are read-only.
            If you keep a column after processing a batch, use
            ``values.copy()`` so the rest of the batch can be freed.

        Examples
        --------
        >>> async with conn.stream_query_async("SELECT price FROM trades", batch_size=4096) as batches:
        ...     async for batch in batches:
        ...         process(batch["price"])
        """
        async with self._request(self._query_request(query, batch_size)) as response:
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


def _has_http_body_framing(response: httpx.Response) -> bool:
    # Arrow stops at its marker. Finish an explicitly framed HTTP body
    # so HTTPX checks its terminator and can reuse the socket.
    headers = response.headers
    return (
        "content-length" in headers
        or "chunked" in headers.get("transfer-encoding", "").lower()
    )


def _stream_batches(response: httpx.Response) -> Iterator[Dict[str, MaskedArrayAny]]:
    with contextlib.closing(_ArrowDecoder()) as decoder:
        # Sync shell, same decoder.
        for chunk in response.iter_raw():
            for batch in decoder.feed(chunk):
                yield _batch_to_masked_arrays(batch)
            if decoder.done and not _has_http_body_framing(response):
                return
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
            if decoder.done and not _has_http_body_framing(response):
                return
        if not decoder.done:
            raise Error("Missing REST Arrow end-of-stream marker")
