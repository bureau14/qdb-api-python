"""Query QuasarDB over HTTP using synchronous or asynchronous REST connections."""

from __future__ import annotations

import asyncio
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
    Callable,
    Coroutine,
    Dict,
    Generator,
    Iterator,
    Optional,
    Tuple,
    TypeVar,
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

if TYPE_CHECKING:
    from typing_extensions import Buffer

logger = logging.getLogger(__name__)
_T = TypeVar("_T")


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
    """One HTTPX AsyncClient with sync and asyncio interfaces (Python 3.11+).

    Use an instance in one mode for its lifetime. Synchronous calls must use one
    thread outside a running event loop. Asynchronous calls may run concurrently
    on one event loop. Consume each stream inside its query context and close
    all query contexts before closing the client.

    Authentication happens on context entry or the first query.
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
        self._tokens: Optional[Tuple[str, str]] = None
        # Pooled connections outlive each call, so synchronous operations keep
        # the same runner until the client closes.
        self._runner: Optional[asyncio.Runner] = None
        # Authentication awaits HTTP responses while other queries can start.
        # Serialize login and refresh so they update the shared tokens in order.
        self._auth_lock = asyncio.Lock()

    def _run(self, coroutine: Coroutine[Any, Any, _T]) -> _T:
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
            if self._tokens is None:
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
            assert self._tokens is not None
            response = await self._client.post(
                "auth/refresh", json={"refresh_token": self._tokens[1]}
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
        self._tokens = (access, renewal)

    @asynccontextmanager
    async def _post_query(
        self, query: str, batch_size: int
    ) -> AsyncIterator[httpx.Response]:
        """Close the first unauthorized response before refreshing and retrying once."""
        await self._ensure_authenticated()
        body = query.encode("utf-8")
        for attempt in range(2):
            tokens = self._tokens
            assert tokens is not None
            headers = {
                "Content-Type": "text/plain",
                "Accept": "application/vnd.apache.arrow.stream",
                "Authorization": "Bearer " + tokens[0],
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
                # A refresh can issue identical token text. Each new pair identifies
                # a separate login or refresh on this connection.
                if self._tokens is tokens:
                    await self._authenticate(refresh=True)

    async def aclose(self) -> None:
        if self._client.is_closed:
            return
        self._credentials.clear()
        self._tokens = None
        await self._client.aclose()
        logger.debug("REST connection closed")

    def close(self) -> None:
        if self._client.is_closed and self._runner is None:
            return
        try:
            self._run(self.aclose())
        finally:
            # HTTPX closes while its loop can still service transport cleanup.
            if self._runner is not None:
                self._runner.close()
                self._runner = None

    async def __aenter__(self) -> RestCluster:
        if not self.is_open():
            raise InvalidHandleError("REST connection is closed")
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
        The first iteration reads the Arrow schema.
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
            batches = _astream_batches(response, batch_size)
            try:
                yield batches
            finally:
                await batches.aclose()

    @contextmanager
    def stream_query(
        self, query: str, *, batch_size: int = 2048
    ) -> Iterator[Iterator[Dict[str, MaskedArrayAny]]]:
        """Stream REST query results as batches of NumPy masked arrays.

        Enter the returned context manager with ``with`` and iterate over the
        batches inside the block. Exiting the block closes the HTTP response.
        The first iteration reads the Arrow schema.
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
        manager = self.stream_query_async(query, batch_size=batch_size)
        batches = self._run(manager.__aenter__())

        def iterate() -> Generator[Dict[str, MaskedArrayAny], None, None]:
            while True:
                batch = self._run(_anext_or_none(batches))
                if batch is None:
                    return
                yield batch

        iterator = iterate()
        try:
            yield iterator
        except BaseException:
            if not self._run(manager.__aexit__(*sys.exc_info())):
                raise
        else:
            self._run(manager.__aexit__(None, None, None))
        finally:
            iterator.close()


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


def _stream_batches(
    reader: pa.RecordBatchReader,
    response: httpx.Response,
    chunks: Iterator[bytes],
    batch_size: int,
) -> Iterator[Dict[str, MaskedArrayAny]]:
    for batch in reader:
        # Some REST servers send larger Arrow batches than the requested maximum.
        for offset in range(0, batch.num_rows, batch_size):
            part = batch.slice(offset, batch_size)
            yield {
                name: _masked_array(column)
                for name, column in zip(part.schema.names, part.columns)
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


async def _anext_or_none(
    batches: AsyncIterator[Dict[str, MaskedArrayAny]],
) -> Optional[Dict[str, MaskedArrayAny]]:
    # Runner.run needs a coroutine on Python 3.11/3.12/3.13, not just any awaitable.
    return await anext(batches, None)


async def _astream_batches(
    response: httpx.Response,
    batch_size: int,
) -> AsyncGenerator[Dict[str, MaskedArrayAny], None]:
    """Pull HTTP bytes on the loop, and decode one batch at a time in a worker.

    No producer queue and no whole-response buffering. All use of the Arrow
    reader, including opening and closing it, is sequential and off the loop.
    """
    # PyArrow asks for bytes synchronously while HTTPX receives them on the event loop.
    # 1. Route the worker's reads to the loop that owns the response.
    # 2. On cancellation, stop new reads and join the worker before releasing its input.
    # 3. Advance the reader on demand and close it when iteration ends.

    # 1. Route reads to the HTTP loop.
    loop = asyncio.get_running_loop()
    chunks = response.aiter_raw()
    stopped = False
    pull_task: Optional[asyncio.Task[Any]] = None

    async def pull_chunk() -> Optional[bytes]:
        nonlocal pull_task
        # Both fields belong to the event-loop thread. A fetch submitted just
        # after cancellation must not start another HTTP read.
        if stopped:
            raise asyncio.CancelledError()
        pull_task = asyncio.current_task()
        try:
            return await anext(chunks, None)
        finally:
            pull_task = None

    def blocking_chunks() -> Iterator[bytes]:
        while True:
            # This function only runs in the worker. Calling result() on the
            # event-loop thread would deadlock the HTTP read it is waiting for.
            chunk = asyncio.run_coroutine_threadsafe(pull_chunk(), loop).result()
            if chunk is None:
                return
            yield chunk

    def decode() -> Generator[Dict[str, MaskedArrayAny], None, None]:
        sync_chunks = blocking_chunks()
        with io.BufferedReader(_ArrowInput(sync_chunks)) as source:
            with pa.ipc.open_stream(source) as reader:
                logger.debug("REST query stream opened")
                yield from _stream_batches(reader, response, sync_chunks, batch_size)

    # 2. Join cancelled worker operations.
    async def in_worker(function: Callable[..., _T], *args: Any) -> _T:
        nonlocal stopped
        job = asyncio.create_task(asyncio.to_thread(function, *args))
        try:
            return await asyncio.shield(job)
        except asyncio.CancelledError:
            stopped = True
            if pull_task is not None:
                # Cancel the actual asyncio task, not the concurrent Future.
                # The worker must wait for async network cleanup to finish.
                pull_task.cancel()
            # Cancelling to_thread cannot stop its Python thread. Join it while
            # the loop still runs, before closing its reader or HTTP response.
            while not job.done():
                try:
                    await asyncio.shield(job)
                except asyncio.CancelledError:
                    pass
                except Exception:
                    break
            if not job.cancelled():
                job.exception()  # Retrieve an error; preserve caller cancellation.
            raise

    # 3. Advance and close the reader.
    decoded = decode()
    try:
        while True:
            # Never propagate StopIteration through an asyncio Future.
            batch = await in_worker(next, decoded, None)
            if batch is None:
                return
            yield batch
    finally:
        stopped = True
        await in_worker(decoded.close)
