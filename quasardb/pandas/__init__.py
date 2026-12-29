# pylint: disable=C0103,C0111,C0302,R0903

# Copyright (c) 2009-2021, quasardb SAS. All rights reserved.
# All rights reserved.
#
# Redistribution and use in source and binary forms, with or without
# modification, are permitted provided that the following conditions are met:
#
#    * Redistributions of source code must retain the above copyright
#      notice, this list of conditions and the following disclaimer.
#    * Redistributions in binary form must reproduce the above copyright
#      notice, this list of conditions and the following disclaimer in the
#      documentation and/or other materials provided with the distribution.
#    * Neither the name of quasardb nor the names of its contributors may
#      be used to endorse or promote products derived from this software
#      without specific prior written permission.
#
# THIS SOFTWARE IS PROVIDED BY QUASARDB AND CONTRIBUTORS ``AS IS'' AND ANY
# EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
# WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
# DISCLAIMED. IN NO EVENT SHALL THE REGENTS AND CONTRIBUTORS BE LIABLE FOR ANY
# DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
# (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
# LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND
# ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
# (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
# SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
#
from __future__ import annotations

import itertools
import logging
import warnings
from datetime import timedelta
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncGenerator,
    Dict,
    Iterable,
    Iterator,
    List,
    Optional,
    Tuple,
    Union,
)

import quasardb
import quasardb.numpy as qdbnp
import quasardb.table_cache as table_cache
from quasardb.quasardb import Cluster, Table
from quasardb.typing import ClusterConnection, DType, MaskedArrayAny, Range, RangeSet

if TYPE_CHECKING:
    from quasardb.rest import AsyncRestTable, AsyncRestWriter

logger = logging.getLogger("quasardb.pandas")


class PandasRequired(ImportError):
    """
    Exception raised when trying to use QuasarDB pandas integration, but
    pandas has not been installed.
    """

    pass


try:
    import numpy as np
    import numpy.ma as ma
    import pandas as pd
    from pandas.core.api import DataFrame, Series
    from pandas.core.base import PandasObject  # type: ignore[attr-defined]

except ImportError:
    raise PandasRequired("The pandas library is required to handle pandas data formats")


# Constant mapping of numpy dtype to QuasarDB column type
# TODO(leon): support this natively in qdb C api ? we have everything we need
#             to understand dtypes.
_dtype_map: Dict[Any, quasardb.ColumnType] = {
    np.dtype("int64"): quasardb.ColumnType.Int64,
    np.dtype("int32"): quasardb.ColumnType.Int64,
    np.dtype("float64"): quasardb.ColumnType.Double,
    np.dtype("object"): quasardb.ColumnType.String,
    np.dtype("M8[ns]"): quasardb.ColumnType.Timestamp,
    np.dtype("datetime64[ns]"): quasardb.ColumnType.Timestamp,
    "int64": quasardb.ColumnType.Int64,
    "int32": quasardb.ColumnType.Int64,
    "float32": quasardb.ColumnType.Double,
    "float64": quasardb.ColumnType.Double,
    "timestamp": quasardb.ColumnType.Timestamp,
    "string": quasardb.ColumnType.String,
    "bytes": quasardb.ColumnType.Blob,
    "floating": quasardb.ColumnType.Double,
    "integer": quasardb.ColumnType.Int64,
    "bytes": quasardb.ColumnType.Blob,
    "string": quasardb.ColumnType.String,
    "datetime64": quasardb.ColumnType.Timestamp,
}

# Type hint for TableLike parameter
TableLike = Union[str, Table]


def _concat_frames(frames: Iterable[pd.DataFrame]) -> pd.DataFrame:
    # Pandas 3 ignores copy and warns when it is supplied. Older versions
    # can avoid a copy when the whole result fits in one batch.
    if int(pd.__version__.split(".")[0]) < 3:
        return pd.concat(frames, copy=False)  # type: ignore[call-overload]
    return pd.concat(frames)


async def stream_query_async(
    cluster: quasardb.AsyncRestCluster,
    query: str,
    *,
    index: Optional[Union[str, int]] = None,
    batch_size: Optional[int] = 2**16,
) -> AsyncGenerator[pd.DataFrame, None]:
    """
    Execute a query and stream the results as pandas DataFrames. Returns an
    async generator yielding one DataFrame per batch. Useful when traversing a
    large result set which does not fit into memory.

    Empty results and DML statements yield zero batches (an empty
    generator). Dtypes and the column set are stable across batches because
    the schema is probed once when the stream is opened.

    Parameters:
    -----------

    cluster : quasardb.AsyncRestCluster
      Enter with ``async with quasardb.AsyncRestCluster(uri) as conn``.

    query : str
      The query to execute.

    index : optional[str | int]
      If a string (e.g. `$timestamp`), that column becomes the DataFrame
      index, named after it; a masked/null value in it raises ValueError at
      the offending batch. If an int, selects the index column by position
      and the index is named after that argument.
      If not provided, the index is a running 0..n-1 named "$index" that
      continues across batches, so concatenating all batches reproduces
      `query_async()`.

    batch_size : optional[int]
      The maximum number of rows per yielded DataFrame. If unset, uses 2^16
      (65536) rows as batch size by default.
      The REST server accepts integer batch sizes
      from 2048 through 65536 rows, inclusive. Any DataFrame may contain fewer
      rows than requested.

    Examples:
    ---------

    >>> from contextlib import aclosing
    >>> async with quasardb.AsyncRestCluster(uri) as conn:
    ...     stream = qdbpd.stream_query_async(conn, "SELECT * FROM my_table")
    ...     async with aclosing(stream):
    ...         async for df in stream:
    ...             process(df)
    """
    name = "$index" if index is None else index
    stream = qdbnp.stream_query_async(
        cluster, query, index=index, dict=True, batch_size=batch_size
    )
    try:
        async for rows, columns in stream:
            # An index that shares a REST column keeps the entire Arrow batch alive.
            yield pd.DataFrame(columns, index=pd.Index(rows, copy=True, name=name))
    finally:
        await stream.aclose()


async def query_async(
    cluster: quasardb.AsyncRestCluster,
    query: str,
    index: Optional[Union[str, int]] = None,
) -> pd.DataFrame:
    """
    Execute *query* and return the result as a pandas DataFrame.

    Equivalent to concatenating all `stream_query_async()` batches; prefer
    `stream_query_async()` when the result may not fit into memory.

    Parameters
    ----------
    cluster : quasardb.AsyncRestCluster
        Enter with ``async with quasardb.AsyncRestCluster(uri) as conn``.

    query : str
        The query to execute.

    index : str | int | None, default None
        Column to use as index.  When None a synthetic index is created and
        named "$index".
    """
    stream = stream_query_async(cluster, query, index=index)
    frames = [frame async for frame in stream]
    if frames:
        return _concat_frames(frames)
    return _empty_query_frame(index)


def _empty_query_frame(index: Optional[Union[str, int]]) -> pd.DataFrame:
    name = "$index" if index is None else index
    return pd.DataFrame(
        {}, index=pd.Index(np.array([], dtype="datetime64[ns]"), name=name)
    )


def query(
    cluster: ClusterConnection,
    query: str,
    index: Optional[Union[str, int]] = None,
    blobs: bool = False,
    numpy: bool = True,
) -> pd.DataFrame:
    """
    Execute *query* and return the result as a pandas DataFrame.

    Equivalent to concatenating all `stream_query()` batches; prefer
    `stream_query()` when the result may not fit into memory.

    Parameters
    ----------
    cluster : quasardb.Cluster or quasardb.RestCluster
        Active connection to the QuasarDB cluster.

    query : str
        The query to execute.

    index : str | int | None, default None
        Column to use as index.  When None a synthetic index is created and
        named "$index".

    blobs, numpy
        DEPRECATED - no longer used.  Supplying a non-default value raises a
        DeprecationWarning and the argument is ignored.
    """
    # ------------------------------------------------------------------ deprecations
    if blobs is not False:
        warnings.warn(
            "`blobs` is deprecated and will be removed in a future version; "
            "the argument is ignored.",
            DeprecationWarning,
            stacklevel=2,
        )
    if numpy is not True:
        warnings.warn(
            "`numpy` is deprecated and will be removed in a future version; "
            "the argument is ignored.",
            DeprecationWarning,
            stacklevel=2,
        )
    # ------------------------------------------------------------------------------

    logger.debug("querying and returning as DataFrame: %s", query)

    dfs = stream_query(cluster, query, index=index)

    # Detect the empty stream via StopIteration rather than catching the
    # ValueError pd.concat raises for it: concat drives the generator, and
    # catching ValueError would also swallow conversion errors raised while
    # streaming (e.g. a masked named index).
    it = iter(dfs)
    try:
        head = next(it)
    except StopIteration:
        # Zero-batch stream (empty result or DML): a zero-row C result
        # carries no schema, so column names are unavailable. Reproduce the
        # legacy empty shape: an empty frame with a named datetime64[ns]
        # index.
        return _empty_query_frame(index)

    # No ignore_index here: the streamed "$index" already continues across
    # batches (0..n-1), and plain concat preserves the index name, which
    # ignore_index would drop.
    return _concat_frames(itertools.chain([head], it))


def stream_query(
    cluster: ClusterConnection,
    query: str,
    *,
    index: Optional[Union[str, int]] = None,
    batch_size: Optional[int] = 2**16,
) -> Iterator[pd.DataFrame]:
    """
    Execute a query and stream the results as pandas DataFrames. Returns a
    generator yielding one DataFrame per batch. Useful when traversing a
    large result set which does not fit into memory.

    Empty results and DML statements yield zero batches (an empty
    generator). Dtypes and the column set are stable across batches because
    the schema is probed once when the stream is opened.

    Parameters:
    -----------

    cluster : quasardb.Cluster or quasardb.RestCluster
      Active connection to the QuasarDB cluster.

    query : str
      The query to execute.

    index : optional[str | int]
      If a string (e.g. `$timestamp`), that column becomes the DataFrame
      index, named after it; a masked/null value in it raises ValueError at
      the offending batch. If an int, selects the index column by position
      and the index is named after that argument.
      If not provided, the index is a running 0..n-1 named "$index" that
      continues across batches, so concatenating all batches reproduces
      `query()`.

    batch_size : optional[int]
      The maximum number of rows per yielded DataFrame. If unset, uses 2^16
      (65536) rows as batch size by default. Native clusters fill each DataFrame
      except the last. With batch_size=0, native connections yield the entire
      result as one DataFrame and REST connections raise InvalidArgumentError.
      The REST server accepts integer batch sizes
      from 2048 through 65536 rows, inclusive. Any DataFrame may contain fewer
      rows than requested.

    Examples:
    ---------

    >>> for df in qdbpd.stream_query(conn, "SELECT * FROM my_table"):
    ...     process(df)
    """
    index_name = "$index" if index is None else index
    for idx, m in qdbnp.stream_query(
        cluster, query, index=index, dict=True, batch_size=batch_size
    ):
        # An index that shares a REST column keeps the entire Arrow batch alive.
        yield pd.DataFrame(m, index=pd.Index(idx, copy=True, name=index_name))


def stream_dataframes(
    conn: Cluster,
    tables: List[TableLike],
    *,
    batch_size: Optional[int] = 2**16,
    column_names: Optional[List[str]] = None,
    ranges: Optional[RangeSet] = None,
) -> Iterator[pd.DataFrame]:
    """
    Read a Pandas Dataframe from a QuasarDB Timeseries table. Returns a generator with dataframes of size `batch_size`, which is useful
    when traversing a large dataset which does not fit into memory.

    Parameters:
    -----------

    conn : quasardb.Cluster
      Connection to the QuasarDB database.

    tables : list[str | quasardb.Table]
      QuasarDB tables to stream, as a list of strings or quasardb table objects.

    batch_size : int
      The amount of rows to fetch in a single read operation. If unset, uses 2^16 (65536) rows
      as batch size by default.

    column_names : optional list
      List of columns to read in dataframe. The timestamp column '$timestamp' is
      always read.

      Defaults to all columns.

    ranges: optional list
      A list of time ranges to read, represented as tuples of Numpy datetime64[ns] objects.
      Defaults to the entire table.

    """
    for idx, xs in qdbnp.stream_arrays(
        conn,
        tables,
        batch_size=batch_size,
        column_names=column_names,
        ranges=ranges,
    ):
        yield pd.DataFrame(xs, index=pd.Index(idx, copy=False, name="$timestamp"))


def stream_dataframe(
    conn: Cluster,
    table: TableLike,
    *,
    batch_size: Optional[int] = 2**16,
    column_names: Optional[List[str]] = None,
    ranges: Optional[RangeSet] = None,
) -> Iterator[pd.DataFrame]:
    """
    Read a single table and return a stream of dataframes. This is a convenience function that wraps around
    `stream_dataframes`.
    """
    # For backwards compatibility, we drop the `$table` column returned: this is not strictly
    # necessary, but it also is somewhat reasonable to drop it when we're reading from a single
    # table, which is the case here.
    clean_df_fn = lambda df: df.drop(columns=["$table"]) if not column_names else df

    return (
        clean_df_fn(df)
        for df in stream_dataframes(
            conn,
            [table],
            batch_size=batch_size,
            column_names=column_names,
            ranges=ranges,
        )
    )


def read_dataframe(
    conn: Cluster,
    table: TableLike,
    *,
    batch_size: Optional[int] = 2**16,
    column_names: Optional[List[str]] = None,
    ranges: Optional[RangeSet] = None,
) -> pd.DataFrame:
    """
    Read a Pandas Dataframe from a QuasarDB Timeseries table. Wraps around stream_dataframes(), and
    returns everything as a single dataframe. batch_size is always explicitly set to 0.


    Parameters:
    -----------

    conn : quasardb.Cluster
      Connection to the QuasarDB database.

    table : str | quasardb.Table
      QuasarDB table to stream, either as a string or a table object. When re-executing the same function
      multiple times on the same tables, providing the table as an object has a performance benefit.

    """

    if batch_size is not None and batch_size != 0:
        logger.warning(
            "Providing a batch size with read_dataframe is unsupported, overriding batch_size to 65536."
        )
        logger.warning(
            "If you wish to traverse the data in smaller batches, please use: stream_dataframe()."
        )
        batch_size = 2**16

    # Note that this is *lazy*, dfs is a generator, not a list -- as such, dataframes will be
    # fetched on-demand, which means that an error could occur in the middle of processing
    # dataframes.
    dfs = stream_dataframe(
        conn, table, batch_size=batch_size, column_names=column_names, ranges=ranges
    )

    # if result of stream_dataframe is empty this could result in ValueError on pd.concat()
    # as stream_dataframe is a generator there is no easy way to check for this condition without evaluation
    # the most simple way is to catch the ValueError and return an empty DataFrame
    try:
        return _concat_frames(dfs)
    except ValueError as e:
        logger.error(
            "Error while concatenating dataframes. This can happen if result set is empty. Returning empty dataframe. Error: %s",
            e,
        )
        return pd.DataFrame()


def _extract_columns(
    df: pd.DataFrame, cinfos: List[Tuple[str, quasardb.ColumnType]]
) -> Dict[str, MaskedArrayAny]:
    """
    Converts dataframe to a number of numpy arrays, one for each column.

    Arrays will be indexed by relative offset, in the same order as the table's columns.
    If a table column is not present in the dataframe, it it have a None entry.
    If a dataframe column is not present in the table, it will be ommitted.
    """
    ret: Dict[str, MaskedArrayAny] = {}

    # Grab all columns from the DataFrame in the order of table columns,
    # put None if not present in df.
    for i in range(len(cinfos)):
        (cname, _) = cinfos[i]

        if cname in df.columns:
            arr = df[cname].array
            ret[cname] = ma.masked_array(arr.to_numpy(copy=False), mask=arr.isna())

    return ret


def _normalize_frames(dfs, create: bool, shard_size: Optional[timedelta]):
    """Normalize frame pairs and reject shard sizes that cannot take effect."""
    if isinstance(dfs, dict):
        dfs = list(dfs.items())

    if shard_size is not None and not create:
        raise ValueError("Invalid argument: shard size provided while create is False")
    return dfs


def _prepare_frame(
    df: pd.DataFrame, columns: List[quasardb.ColumnInfo]
) -> Dict[str, MaskedArrayAny]:
    """Sort rows and extract arrays in the destination's column order."""
    if not df.index.is_monotonic_increasing:
        logger.warning(
            "dataframe index is unsorted, resorting dataframe based on index"
        )
        df = df.sort_index().reindex()

    # Pandas can promote sparse integers to floats. Extract masked arrays so
    # NumPy can convert each column using the stored schema and its null mask.
    cinfos = [(x.name, x.type) for x in columns]
    data = _extract_columns(df, cinfos)
    # Keep the index in the same masked-array format as the data columns.
    data["$timestamp"] = ma.masked_array(
        df.index.to_numpy(copy=False, dtype="datetime64[ns]")
    )

    return data


def write_dataframes(
    dfs: Union[
        Dict[qdbnp.WriteTableLike, pd.DataFrame],
        List[Tuple[qdbnp.WriteTableLike, pd.DataFrame]],
    ],
    cluster: ClusterConnection,
    *,
    create: bool = False,
    shard_size: Optional[timedelta] = None,
    # numpy.write_arrays passthrough options
    dtype: Optional[
        Union[DType, Dict[str, Optional[DType]], List[Optional[DType]]]
    ] = None,
    push_mode: Optional[quasardb.WriterPushMode] = None,
    _async: bool = False,
    fast: bool = False,
    truncate: Union[bool, Range] = False,
    truncate_range: Optional[Range] = None,
    deduplicate: Union[bool, str, List[str]] = False,
    deduplication_mode: str = "drop",
    infer_types: bool = True,
    writer: Optional[qdbnp.WriteWriter] = None,
    write_through: bool = True,
    retries: Union[int, quasardb.RetryOptions] = 3,
    **kwargs: Any,
) -> List[qdbnp.WriteTable]:
    """
    Store dataframes into a table. Any additional parameters not documented here
    are passed to numpy.write_arrays(). Please consult the pydoc of that function
    for additional accepted parameters.

    Parameters:
    -----------

    dfs: dict[str | quasardb.Table | RestTable | AsyncRestTable, pd.DataFrame] | list[tuple[str | quasardb.Table | RestTable | AsyncRestTable, pd.DataFrame]]
      This can be either a dict that maps table (either objects or names) to a dataframe, or a list
      of (table, dataframe) pairs.
      An empty collection raises InvalidArgumentError.

    cluster: quasardb.Cluster or quasardb.RestCluster
      Active connection to the QuasarDB cluster, including pooled sessions.

    create: optional bool
      Whether to create the table. Defaults to False.

    shard_size: optional datetime.timedelta
      The shard size of the timeseries you wish to create when `create` is True.

    writer: optional quasardb.Writer or RestWriter
      Use a native writer or the writing REST connection's own writer.

    Adapter validation failures leave created tables in place without submitting
    rows. Earlier REST requests can commit before a later request fails.
    """

    # Prepare each frame against the destination schema and let NumPy submit it.
    #
    # 1. Check the writer before creating tables, then prepare each frame
    #    against the stored schema, which may differ from the inferred one.
    # 2. Pass the prepared frames to NumPy for transport-specific submission.

    # 1. Validate the destination and prepare the frames.
    qdbnp._validate_write_connection(cluster, writer, asynchronous=False)
    dfs = _normalize_frames(dfs, create, shard_size)

    dfs_ = []
    for table, df in dfs:
        table = table_cache.resolve(table, cluster)
        dfs_.append((table, df))

    data_by_table = []

    for table, df in dfs_:
        logger.debug("quasardb.pandas.write_dataframe, create = %s", create)
        assert isinstance(df, pd.DataFrame)

        if create:
            _create_table_from_df(df, table, shard_size)

        data_by_table.append((table, _prepare_frame(df, table.list_columns())))

    # 2. Submit the prepared frames.
    kwargs["deprecation_stacklevel"] = kwargs.get("deprecation_stacklevel", 1) + 1
    return qdbnp.write_arrays(
        data_by_table,
        cluster,
        table=None,
        index=None,
        dtype=dtype,
        push_mode=push_mode,
        _async=_async,
        fast=fast,
        truncate=truncate,
        truncate_range=truncate_range,
        deduplicate=deduplicate,
        deduplication_mode=deduplication_mode,
        infer_types=infer_types,
        writer=writer,
        write_through=write_through,
        retries=retries,
        **kwargs,
    )


def write_dataframe(
    df: pd.DataFrame,
    cluster: ClusterConnection,
    table: qdbnp.WriteTableLike,
    *,
    create: bool = False,
    shard_size: Optional[timedelta] = None,
    # numpy.write_arrays passthrough options
    dtype: Optional[
        Union[DType, Dict[str, Optional[DType]], List[Optional[DType]]]
    ] = None,
    push_mode: Optional[quasardb.WriterPushMode] = None,
    _async: bool = False,
    fast: bool = False,
    truncate: Union[bool, Range] = False,
    truncate_range: Optional[Range] = None,
    deduplicate: Union[bool, str, List[str]] = False,
    deduplication_mode: str = "drop",
    infer_types: bool = True,
    writer: Optional[qdbnp.WriteWriter] = None,
    write_through: bool = True,
    retries: Union[int, quasardb.RetryOptions] = 3,
    **kwargs: Any,
) -> List[qdbnp.WriteTable]:
    """
    Store a single dataframe into a table. Takes the same arguments as `write_dataframes`, except only
    a single df/table combination.
    """
    kwargs["deprecation_stacklevel"] = kwargs.get("deprecation_stacklevel", 1) + 1
    return write_dataframes(
        [(table, df)],
        cluster,
        create=create,
        shard_size=shard_size,
        dtype=dtype,
        push_mode=push_mode,
        _async=_async,
        fast=fast,
        truncate=truncate,
        truncate_range=truncate_range,
        deduplicate=deduplicate,
        deduplication_mode=deduplication_mode,
        infer_types=infer_types,
        writer=writer,
        write_through=write_through,
        retries=retries,
        **kwargs,
    )


async def write_dataframes_async(
    dfs: Union[
        Dict[qdbnp.WriteTableLike, pd.DataFrame],
        List[Tuple[qdbnp.WriteTableLike, pd.DataFrame]],
    ],
    cluster: quasardb.AsyncRestCluster,
    *,
    create: bool = False,
    shard_size: Optional[timedelta] = None,
    # numpy.write_arrays_async passthrough options
    dtype: Optional[
        Union[DType, Dict[str, Optional[DType]], List[Optional[DType]]]
    ] = None,
    push_mode: quasardb.WriterPushMode = quasardb.WriterPushMode.Transactional,
    deduplicate: Union[bool, str, List[str]] = False,
    deduplication_mode: str = "drop",
    infer_types: bool = True,
    writer: Optional[AsyncRestWriter] = None,
) -> List[AsyncRestTable]:
    """
    Store dataframes into a table. See numpy.write_arrays_async() for the
    dtype, push_mode, deduplicate, deduplication_mode and infer_types options.

    Parameters:
    -----------

    dfs: dict[str | quasardb.Table | RestTable | AsyncRestTable, pd.DataFrame] | list[tuple[str | quasardb.Table | RestTable | AsyncRestTable, pd.DataFrame]]
      This can be either a dict that maps table (either objects or names) to a dataframe, or a list
      of (table, dataframe) pairs.
      An empty collection raises InvalidArgumentError.

    cluster: quasardb.AsyncRestCluster
      Active asynchronous REST connection to the QuasarDB cluster.

    create: optional bool
      Whether to create the table. Defaults to False.

    shard_size: optional datetime.timedelta
      The shard size of the timeseries you wish to create when `create` is True.

    writer: optional AsyncRestWriter
      Supply a writer obtained from `cluster.writer()` on the same connection.

    Returns a list of AsyncRestTable handles in input order. Awaiting a write
    defaults to Transactional. WriterPushMode.Async selects buffered server
    acknowledgement.

    Adapter validation failures leave created tables in place without submitting
    rows. Earlier REST requests can commit before a later request fails.
    """
    qdbnp._validate_write_connection(cluster, writer, asynchronous=True)
    data_by_table = []
    for target, df in _normalize_frames(dfs, create, shard_size):
        table = table_cache.resolve(target, cluster)
        assert isinstance(df, pd.DataFrame)
        if create:
            columns = _infer_columns(df)
            try:
                if not shard_size:
                    await table.create_async(columns)
                else:
                    await table.create_async(columns, shard_size)
            except quasardb.AliasAlreadyExistsError:
                # The existing table can have a different column order or types.
                pass
        schema = await table.list_columns_async()
        data_by_table.append((table, _prepare_frame(df, schema)))

    return await qdbnp.write_arrays_async(
        data_by_table,
        cluster,
        table=None,
        index=None,
        dtype=dtype,
        push_mode=push_mode,
        deduplicate=deduplicate,
        deduplication_mode=deduplication_mode,
        infer_types=infer_types,
        writer=writer,
    )


async def write_dataframe_async(
    df: pd.DataFrame,
    cluster: quasardb.AsyncRestCluster,
    table: qdbnp.WriteTableLike,
    *,
    create: bool = False,
    shard_size: Optional[timedelta] = None,
    # numpy.write_arrays_async passthrough options
    dtype: Optional[
        Union[DType, Dict[str, Optional[DType]], List[Optional[DType]]]
    ] = None,
    push_mode: quasardb.WriterPushMode = quasardb.WriterPushMode.Transactional,
    deduplicate: Union[bool, str, List[str]] = False,
    deduplication_mode: str = "drop",
    infer_types: bool = True,
    writer: Optional[AsyncRestWriter] = None,
) -> List[AsyncRestTable]:
    """
    Store a single dataframe into a table. Takes the same arguments as `write_dataframes_async`, except only
    a single df/table combination.
    """
    return await write_dataframes_async(
        [(table, df)],
        cluster,
        create=create,
        shard_size=shard_size,
        dtype=dtype,
        push_mode=push_mode,
        deduplicate=deduplicate,
        deduplication_mode=deduplication_mode,
        infer_types=infer_types,
        writer=writer,
    )


def write_pinned_dataframe(
    df: pd.DataFrame,
    cluster: ClusterConnection,
    table: qdbnp.WriteTableLike,
    *,
    create: bool = False,
    shard_size: Optional[timedelta] = None,
    # numpy.write_arrays passthrough options
    dtype: Optional[
        Union[DType, Dict[str, Optional[DType]], List[Optional[DType]]]
    ] = None,
    push_mode: Optional[quasardb.WriterPushMode] = None,
    _async: bool = False,
    fast: bool = False,
    truncate: Union[bool, Range] = False,
    truncate_range: Optional[Range] = None,
    deduplicate: Union[bool, str, List[str]] = False,
    deduplication_mode: str = "drop",
    infer_types: bool = True,
    writer: Optional[qdbnp.WriteWriter] = None,
    write_through: bool = True,
    retries: Union[int, quasardb.RetryOptions] = 3,
    **kwargs: Any,
) -> List[qdbnp.WriteTable]:
    """
    Legacy wrapper around write_dataframe()
    """
    logger.warning(
        "write_pinned_dataframe is deprecated and will be removed in a future release."
    )
    logger.warning("Please use write_dataframe directly instead")
    kwargs["deprecation_stacklevel"] = 2
    return write_dataframe(
        df,
        cluster,
        table,
        create=create,
        shard_size=shard_size,
        dtype=dtype,
        push_mode=push_mode,
        _async=_async,
        fast=fast,
        truncate=truncate,
        truncate_range=truncate_range,
        deduplicate=deduplicate,
        deduplication_mode=deduplication_mode,
        infer_types=infer_types,
        writer=writer,
        write_through=write_through,
        retries=retries,
        **kwargs,
    )


def _infer_columns(df: pd.DataFrame) -> List[quasardb.ColumnInfo]:
    """Infer column definitions for table creation from the frame's values and dtypes."""
    cols = list()

    dtypes = _get_inferred_dtypes(df)

    logger.info("got inferred dtypes: %s", dtypes)
    for c in df.columns:
        dt = dtypes[c]
        ct = _dtype_to_column_type(df[c].dtype, dt)
        logger.debug(
            "probed pandas dtype %s to inferred dtype %s and map to quasardb column type %s",
            df[c].dtype,
            dt,
            ct,
        )
        cols.append(quasardb.ColumnInfo(ct, c))

    return cols


def _create_table_from_df(
    df: pd.DataFrame, table: qdbnp.WriteTable, shard_size: Optional[timedelta] = None
) -> qdbnp.WriteTable:
    cols = _infer_columns(df)

    try:
        if not shard_size:
            table.create(cols)
        else:
            table.create(cols, shard_size)
    except quasardb.AliasAlreadyExistsError:
        # TODO(leon): warn? how?
        pass

    return table


def _dtype_to_column_type(dt: Any, inferred: Any) -> quasardb.ColumnType:
    res = _dtype_map.get(inferred, None)
    if res is None:
        res = _dtype_map.get(dt, None)

    if res is None:
        raise ValueError("Incompatible data type: ", dt)

    return res


def _get_inferred_dtypes(df: pd.DataFrame) -> Dict[str, str]:
    dtypes = {}
    for i in range(len(df.columns)):
        c = df.columns[i]
        dt = pd.api.types.infer_dtype(df[c].values)
        logger.debug("Determined dtype of column %s to be %s", c, dt)
        dtypes[c] = dt
    return dtypes


def _get_inferred_dtypes_indexed(df: pd.DataFrame) -> List[str]:
    dtypes = _get_inferred_dtypes(df)
    # Performance improvement: avoid a expensive dict lookups by indexing
    # the column types by relative offset within the df.
    return list(dtypes[c] for c in df.columns)
