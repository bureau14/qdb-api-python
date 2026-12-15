from __future__ import annotations

import asyncio
import contextlib
import datetime
import io
import json
import logging
import ssl
import struct
import sys
from collections import deque
from contextlib import asynccontextmanager, closing, contextmanager
from typing import (
    Any,
    AsyncIterator,
    Coroutine,
    Dict,
    Generator,
    Iterator,
    Optional,
    Tuple,
)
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

    Entering the connection context or opening the first query authenticates the client.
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
    async def _post_query(
        self, query: str, batch_size: int
    ) -> AsyncIterator[httpx.Response]:
        """Close the first unauthorized response before refreshing and retrying once."""
        await self._ensure_authenticated()
        body = query.encode("utf-8")
        for attempt in range(2):
            tokens = self._tokens
            headers = {
                "Content-Type": "text/plain",
                "Accept": "application/vnd.apache.arrow.stream",
                "Authorization": "Bearer " + tokens["access_token"],
            }
            async with self._client.stream(
                "POST",
                "query",
                params={"batch_size": batch_size},
                content=body,
                headers=headers,
            ) as response:
                if response.status_code == 200:
                    yield response
                    return
                if response.status_code != 401 or attempt:
                    await self._raise_http_error(response, query=True)
            # An interrupted query may already have taken effect. Only a 401 is replayed.
            async with self._auth_lock:
                # Refresh only if this request used the current token pair. Another
                # request may already have refreshed it. Each refresh installs a new
                # dictionary even when the server returns identical token strings.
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
        async with self._post_query(query, batch_size) as response:
            async with contextlib.aclosing(_stream_batches_async(response)) as batches:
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


# Arrow IPC MessageHeader union tags from Message.fbs.
_schema, _dictionary, _record_batch = 1, 2, 3


class _Inbox(io.RawIOBase):
    """File-like object over complete, already-received byte segments."""

    def __init__(self) -> None:
        self.parts = deque()

    def readable(self) -> bool:
        return True

    def read(self, size: int) -> bytes:
        parts = []
        while size:
            if not self.parts:
                # Never report EOF: PyArrow treats EOF between messages as a clean end.
                raise EOFError("Arrow reader asked for bytes that were not framed yet")
            part = self.parts.popleft()
            if len(part) > size:
                self.parts.appendleft(part[size:])
                part = part[:size]
            parts.append(part)
            size -= len(part)
        return b"".join(parts)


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
        self._pending = deque()
        self._available = 0
        self._metadata_size = None
        self._kind = None
        self._body_size = 0  # bytes required for the body stage

    def close(self) -> None:
        if self._reader is not None:
            self._reader.close()
        self._inbox.close()

    def _take(self, size: int):
        """Remove exactly size buffered bytes and stage their views without copying."""
        parts = []
        self._available -= size
        while size:
            part = self._pending.popleft()
            if len(part) > size:
                self._pending.appendleft(part[size:])
                part = part[:size]
            parts.append(part)  # hand over without copying
            size -= len(part)
        self._inbox.parts.extend(parts)
        return parts

    @staticmethod
    def _message_header(metadata: bytes) -> Tuple[int, int]:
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

    def feed(self, chunk: bytes) -> Iterator[pa.RecordBatch]:
        """Accept one chunk and yield the record batches it completed."""
        # HTTP chunks can split any field or contain many batches.
        # 1. Read the prefix. Require explicit EOS because PyArrow accepts
        #    plain EOF between batches even when a query was interrupted.
        # 2. Stage metadata and body in the inbox. Each _take moves a complete
        #    field, so the next chunk resumes at the first incomplete field.
        # 3. Open one reader on the schema. Advance it only at a complete
        #    record batch or EOS so it can consume queued dictionaries.
        if chunk:
            self._pending.append(memoryview(chunk))
            self._available += len(chunk)
        while not self.done:
            # 1. Prefix and EOS.
            if self._metadata_size is None:
                if self._available < 8:
                    return
                marker, size = struct.unpack("<ii", b"".join(self._take(8)))
                if marker != -1 or size < 0:
                    raise Error("Invalid REST Arrow message prefix")
                if size == 0:
                    if self._reader is None:
                        raise Error("Missing REST Arrow schema")
                    # PyArrow 12 exposes an iterable reader without __next__.
                    if next(iter(self._reader), None) is not None:
                        raise Error("Unexpected REST Arrow batch at end of stream")
                    self.done = True
                    return
                self._metadata_size = size
            # 2. Metadata and body.
            if self._kind is None:
                if self._available < self._metadata_size:
                    return
                metadata = b"".join(self._take(self._metadata_size))
                self._kind, self._body_size = self._message_header(metadata)
            if self._available < self._body_size:
                return
            self._take(self._body_size)
            # 3. Yield before decoding any later messages in the same chunk.
            kind = self._kind
            self._metadata_size = self._kind = None
            if self._reader is None:
                if kind != _schema:
                    raise Error("Expected REST Arrow schema")
                self._reader = pa.ipc.open_stream(self._inbox)
            elif kind == _record_batch:
                batch = self._reader.read_next_batch()
                if batch.num_rows:
                    yield batch
            # Dictionary batches stay queued; the next record batch reads them.
            elif kind != _dictionary:
                raise Error("Unexpected REST Arrow message type {}".format(kind))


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


async def _stream_batches_async(
    response: httpx.Response,
) -> AsyncIterator[Dict[str, MaskedArrayAny]]:
    with contextlib.closing(_ArrowDecoder()) as decoder:
        # Async shell. Yield batches as the response arrives. Awaiting the whole
        # body would keep the caller waiting for the last byte and buffer the
        # entire result in memory.
        async for chunk in response.aiter_raw():
            if decoder.done:
                continue
            for batch in decoder.feed(chunk):
                yield _batch_to_masked_arrays(batch)
            if decoder.done and not _has_http_body_framing(response):
                return
        if not decoder.done:
            raise Error("Missing REST Arrow end-of-stream marker")
