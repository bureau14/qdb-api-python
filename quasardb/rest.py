from __future__ import annotations

import datetime
import io
import json
import logging
import ssl
from contextlib import contextmanager
from typing import TYPE_CHECKING, Dict, Iterator, Optional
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
        self._uri = uri
        self._client = httpx.Client(
            base_url=base_url,
            timeout=seconds,
            trust_env=False,
            verify=(
                ssl.create_default_context()
                if verify and base_url.startswith("https://")
                else verify
            ),
            headers={"Accept-Encoding": "identity"},
        )
        self._access_token = ""
        self._refresh_token = ""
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

    def _raise_http_error(
        self, response: httpx.Response, *, query: bool = False
    ) -> None:
        """Read the error response, redact credentials and raise the API exception."""
        status = response.status_code
        message = "REST HTTP {}".format(status)
        try:
            problem = json.loads(response.read())
        except (OSError, httpx.HTTPError, ValueError):
            # Partial bodies and parse exceptions can contain credentials.
            problem = None
        detail = problem.get("detail") if isinstance(problem, dict) else None
        if isinstance(detail, str) and detail:
            # Backend diagnostics can echo a private key or session token.
            for secret in (
                self._credentials.get("secret_key"),
                self._access_token,
                self._refresh_token,
            ):
                if secret:
                    detail = detail.replace(secret, "[redacted]")
            message += ": " + detail
        if status == 503:
            raise TryAgainError(message)
        if query and status == 400:
            raise InvalidQueryError(message)
        raise Error(message)

    def _authenticate(self, *, refresh: bool = False) -> None:
        """Log in, or refresh when refresh=True. A 401 from refresh falls back to login."""
        if refresh:
            response = self._client.post(
                "auth/refresh", json={"refresh_token": self._refresh_token}
            )
            if response.status_code == 401:
                response = self._client.post("auth/login", json=self._credentials)
        else:
            response = self._client.post("auth/login", json=self._credentials)
        if response.status_code != 200:
            self._raise_http_error(response)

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
        self._access_token, self._refresh_token = access, renewal

    @contextmanager
    def _post_query(self, query: str, batch_size: int) -> Iterator[httpx.Response]:
        """Close the first unauthorized response before refreshing and retrying once."""
        body = query.encode("utf-8")
        for attempt in range(2):
            headers = {
                "Content-Type": "text/plain",
                "Accept": "application/vnd.apache.arrow.stream",
                "Authorization": "Bearer " + self._access_token,
            }
            with self._client.stream(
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
                    self._raise_http_error(response, query=True)
            # An interrupted query may already have taken effect. Only a 401 is replayed.
            self._authenticate(refresh=True)

    def close(self) -> None:
        if self._client.is_closed:
            return
        self._credentials.clear()
        self._access_token = ""
        self._refresh_token = ""
        self._client.close()
        logger.debug("REST connection closed")

    def __enter__(self) -> RestCluster:
        return self

    def __exit__(self, exc_type: object, exc_value: object, exc_tb: object) -> None:
        self.close()

    def is_open(self) -> bool:
        return not self._client.is_closed

    def uri(self) -> str:
        return self._uri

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
            contain fewer rows than requested.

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
        with self.stream_query_arrow(query, batch_size=batch_size) as batches:
            yield (
                {
                    name: _masked_array(column)
                    for name, column in zip(batch.schema.names, batch.columns)
                }
                for batch in batches
            )

    @contextmanager
    def stream_query_arrow(
        self, query: str, *, batch_size: int = 2048
    ) -> Iterator[Iterator[pa.RecordBatch]]:
        """Yield Arrow query batches with dictionaries decoded and timestamps in timezone-free nanoseconds."""
        if not self.is_open():
            raise InvalidHandleError("REST connection is closed")
        if not isinstance(batch_size, int):
            raise TypeError("batch_size must be an integer")
        if batch_size <= 0:
            raise InvalidArgumentError("REST batch_size must be positive")

        with self._post_query(query, batch_size) as response:
            chunks = response.iter_raw()
            source = io.BufferedReader(_ArrowInput(chunks))
            with source, pa.ipc.open_stream(source) as reader:
                logger.debug("REST query stream opened")
                yield _stream_batches(reader, response, chunks)


_fixed_width_dtypes = {pa.int64(): np.dtype("int64"), pa.float64(): np.dtype("float64")}


def _normalize_query_batch(batch: pa.RecordBatch) -> pa.RecordBatch:
    """Decode dictionaries and standardize timestamps before yielding to query consumers."""
    original_schema = batch.schema
    schema = original_schema
    columns = batch.columns
    for i, field in enumerate(schema):
        array = columns[i]
        if pa.types.is_dictionary(array.type):
            # A valid dictionary index can point to a null value.
            array = array.dictionary_decode()
        if pa.types.is_timestamp(array.type) and array.type != pa.timestamp("ns"):
            # Scale valid timestamps only. Null slots can contain arbitrary bits.
            array = array.cast(pa.timestamp("ns"), safe=True)
        if array.type != field.type:
            columns[i] = array
            schema = schema.set(i, field.with_type(array.type))
    if schema is original_schema:
        return batch
    return pa.RecordBatch.from_arrays(columns, schema=schema)


def _masked_array(array: pa.Array) -> MaskedArrayAny:
    """Convert an Arrow column to a NumPy masked array, masking only null rows."""
    dtype = array.type
    # NumPy needs one boolean per row, so expand Arrow's bit-packed null mask.
    # A valid NaN stays unmasked.
    mask = array.is_null(nan_is_null=False).to_numpy(zero_copy_only=False)
    numpy_dtype: Optional[np.dtype]
    if pa.types.is_timestamp(dtype):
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
) -> Iterator[pa.RecordBatch]:
    for batch in reader:
        if batch.num_rows:
            yield _normalize_query_batch(batch)
    # Arrow stops at its marker. Finish an explicitly framed HTTP body
    # so HTTPX checks its terminator and can reuse the socket.
    headers = response.headers
    if (
        "content-length" in headers
        or "chunked" in headers.get("transfer-encoding", "").lower()
    ):
        for _ in chunks:
            pass
