# pylint: disable=C0103,C0111,C0302,R0903

# Copyright (c) 2009-2022, quasardb SAS. All rights reserved.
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

import logging
import time
import warnings
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncGenerator,
    Dict,
    Iterable,
    Iterator,
    List,
    Optional,
    Sequence,
    Tuple,
    Type,
    Union,
)

import quasardb
import quasardb.table_cache as table_cache
from quasardb.quasardb import Cluster, Table, Writer
from quasardb.typing import (
    ClusterConnection,
    DType,
    MaskedArrayAny,
    NDArrayAny,
    NDArrayTime,
    RangeSet,
)

if TYPE_CHECKING:
    from quasardb.rest import AsyncRestTable, AsyncRestWriter, RestTable, RestWriter

logger = logging.getLogger("quasardb.numpy")


TableLike = Union[str, Table]
WriteTable = Union[Table, "RestTable"]
WriteTableLike = Union[TableLike, "RestTable", "AsyncRestTable"]
WriteWriter = Union[Writer, "RestWriter"]
IndexedMaskedArrays = Tuple[NDArrayTime, Dict[str, MaskedArrayAny]]


class NumpyRequired(ImportError):
    """
    Exception raised when trying to use QuasarDB pandas integration, but
    pandas has not been installed.
    """

    pass


try:
    import numpy as np
    import numpy.ma as ma

except ImportError as err:
    logger.exception(err)
    raise NumpyRequired(
        "The numpy library is required to handle numpy arrays formats"
    ) from err


class IncompatibleDtypeError(TypeError):
    """
    Exception raised when a provided dtype is not the expected dtype.
    """

    def __init__(
        self,
        cname: Optional[str] = None,
        ctype: Optional[quasardb.ColumnType] = None,
        expected: Optional[List[DType]] = None,
        provided: Optional[DType] = None,
    ):
        self.cname = cname
        self.ctype = ctype
        self.expected = expected
        self.provided = provided
        super().__init__(self.msg())

    def msg(self) -> str:
        return "Data for column '{}' with type '{}' was provided in dtype '{}' but need '{}'.".format(
            self.cname, self.ctype, self.provided, self.expected
        )


class IncompatibleDtypeErrors(TypeError):
    """
    Wraps multiple dtype errors
    """

    def __init__(self, xs: List[IncompatibleDtypeError]):
        self.xs = xs
        super().__init__(self.msg())

    def msg(self) -> str:
        return "\n".join(x.msg() for x in self.xs)


class InvalidDataCardinalityError(ValueError):
    """
    Raised when the provided data arrays doesn't match the table's columns.
    """

    def __init__(self, data: List[Any], cinfos: List[Any]) -> None:
        self.data = data
        self.cinfos = cinfos
        super().__init__(self.msg())

    def msg(self) -> str:
        return "Provided data array length '{}' exceeds amount of table columns '{}', unable to map data to columns".format(
            len(self.data), len(self.cinfos)
        )


# Native inference defaults to the first dtype for each column type.
# The C++ writer can convert the remaining dtypes directly.
_ctype_to_dtype: Dict[quasardb.ColumnType, List[DType]] = {
    quasardb.ColumnType.String: [np.dtype("U")],
    quasardb.ColumnType.Symbol: [np.dtype("U")],
    quasardb.ColumnType.Int64: [np.dtype("i8"), np.dtype("i4"), np.dtype("i2")],
    quasardb.ColumnType.Double: [np.dtype("f8"), np.dtype("f4")],
    quasardb.ColumnType.Blob: [np.dtype("S"), np.dtype("O")],
    quasardb.ColumnType.Timestamp: [np.dtype("datetime64[ns]")],
}


# Arrow accepts variable-length values directly. Fixed-width NumPy strings
# pad every row to the longest value and lose trailing NUL bytes in blobs.
_rest_dtypes = {
    **_ctype_to_dtype,
    quasardb.ColumnType.String: [np.dtype("O"), np.dtype("U")],
    quasardb.ColumnType.Symbol: [np.dtype("O"), np.dtype("U")],
    quasardb.ColumnType.Blob: [np.dtype("O"), np.dtype("S")],
}


def _best_dtype_for_ctype(
    ctype: quasardb.ColumnType,
    values: Any,
    write_dtypes: Dict[quasardb.ColumnType, List[DType]],
) -> DType:
    """Choose the NumPy dtype for a column when the caller omits it.

    The native writer reads fixed-width blobs faster. REST prefers object
    arrays for variable-length text and blobs to avoid padding.
    """
    accepted = write_dtypes[ctype]
    default = accepted[0]
    if default.kind != "O" or not isinstance(values, np.ndarray):
        return default

    if values.dtype.kind in "SU":
        # Keep compatible fixed-width arrays so the size estimate can use nbytes.
        return values.dtype if _dtype_found(values.dtype, accepted) else default
    if values.dtype.kind != "O":
        # Boxing numeric arrays leaves them numeric. Use NumPy's native
        # text conversion for string, symbol and blob destinations.
        return _ctype_to_dtype[ctype][0]

    return default


def _convert_rest_numbers(
    column: MaskedArrayAny, ctype: quasardb.ColumnType
) -> MaskedArrayAny:
    """Format visible numbers in a variable-length REST column."""
    # Casting the entire column to U or S pads each row to the longest
    # value. In S arrays, NumPy also treats trailing NULs in blobs as padding.
    # Copy only when a conversion would otherwise change the caller's data.
    converted = column
    mask = ma.getmask(column)
    for i, value in enumerate(column.data):
        if isinstance(value, (int, float, complex, np.number)) and (
            mask is ma.nomask or not mask[i]
        ):
            if converted is column:
                converted = column.copy()
            text = str(value)
            converted.data[i] = (
                text.encode("ascii") if ctype == quasardb.ColumnType.Blob else text
            )
    return converted


def _coerce_dtype(
    dtype: Optional[
        Union[DType, Dict[str, Optional[DType]], Sequence[Optional[DType]]]
    ],
    columns: List[Tuple[str, quasardb.ColumnType]],
) -> List[Optional[DType]]:
    if dtype is None:
        dtype = [None] * len(columns)

    if isinstance(dtype, np.dtype):
        dtype = [dtype]

    if type(dtype) is dict:
        # Conveniently look up column index by label
        offsets: Dict[str, int] = {}
        for i in range(len(columns)):
            (cname, _) = columns[i]
            offsets[cname] = i

        # Now convert the provided dtype dict to a list that matches
        # the relative offset within the table.
        #
        # Any columns not provided will have a 'None' dtype.
        dtype_: List[Optional[DType]] = [None] * len(columns)

        for k, dt in dtype.items():
            if not k in offsets:
                logger.warning(
                    "Forced dtype provided for column '%s' = %s, but that column is not found in the table. Skipping...",
                    k,
                )

            i = offsets[k]
            dtype_[i] = dt

        dtype = dtype_

    if type(dtype) is not list:
        raise ValueError(
            "Forced dtype argument provided, but the argument has an incompatible type. Expected: list-like or dict-like, got: {}".format(
                type(dtype)
            )
        )

    if len(dtype) is not len(columns):
        raise ValueError(
            "Expected exactly one dtype for each column, but {} dtypes were provided for {} columns".format(
                len(dtype), len(columns)
            )
        )

    return list(dtype)


def _prepare_write_arrays(
    dtype: List[Optional[DType]],
    columns: List[Tuple[str, quasardb.ColumnType]],
    data: List[Any],
    write_dtypes: Dict[quasardb.ColumnType, List[DType]],
    infer_types: bool,
) -> List[MaskedArrayAny]:
    """Apply the requested or inferred dtype and mask each input column."""
    arrays = []
    for i, (name, ctype) in enumerate(columns):
        infer = infer_types is True and dtype[i] is None
        if infer:
            dtype[i] = _best_dtype_for_ctype(ctype, data[i], write_dtypes)
            logger.debug(
                "using inferred dtype '%s' for column '%s' with type %s",
                dtype[i],
                name,
                ctype,
            )
        column = _ensure_ma(data[i], dtype[i])
        # REST infers object arrays for variable-length text and blobs.
        # When both dtypes are object, _coerce_data skips conversion, but
        # Arrow still needs numbers formatted as strings or bytes.
        if (
            write_dtypes is _rest_dtypes
            and infer
            and dtype[i] == np.dtype("O")
            and column.dtype.kind == "O"
        ):
            column = _convert_rest_numbers(column, ctype)
        arrays.append(column)
    return _coerce_data(arrays, dtype)


def _is_all_masked(xs: Any) -> bool:
    if ma.isMA(xs):
        return ma.size(xs) == ma.count_masked(xs)

    if np.size(xs) == 0:
        # Empty lists are considered "masked"
        return True

    if xs.dtype == np.object_ and xs[0] is None:
        # Very likely that all is None at this point, we can try a more "expensive"
        # probing function
        #
        # We'll defer to the Python `all` function, as Numpy doesn't really have great
        # built-ins for object arrays
        return all(x is None for x in xs)

    logger.debug(
        "{} is not a masked array, not convertible to requested type... ".format(
            type(xs)
        )
    )

    # This array is *not* a masked array, it's *not* convertible to the type we want,
    # and it's *not* an object array.
    #
    # The best we can do at this point is emit a warning and defer to the (expensive)
    # python-based function as well.
    return all(x is None for x in xs)


def dtypes_equal(lhs: DType, rhs: DType) -> bool:
    if lhs.kind == "U" or lhs.kind == "S":
        # Unicode and string data has variable length encoding, which means their itemsize
        # can be anything.
        #
        # We only care about dtype kind in this case.
        return lhs.kind == rhs.kind

    return lhs == rhs


def _dtype_found(needle: DType, haystack: List[DType]) -> bool:
    """
    Returns True if one of the dtypes in `haystack` matches that of `needle`.
    """
    for x in haystack:
        if dtypes_equal(needle, x) is True:
            return True

    return False


def _validate_dtypes(
    data: List[Any],
    columns: List[Tuple[str, quasardb.ColumnType]],
    write_dtypes: Dict[quasardb.ColumnType, List[DType]],
) -> None:
    errors = list()

    for data_, (cname, ctype) in zip(data, columns):
        expected_ = write_dtypes[ctype]

        logger.debug("data_.dtype = %s, expected_ = %s", data_.dtype, expected_)

        if not _dtype_found(data_.dtype, expected_):
            errors.append(
                IncompatibleDtypeError(
                    cname=cname, ctype=ctype, provided=data_.dtype, expected=expected_
                )
            )

    if len(errors) > 0:
        raise IncompatibleDtypeErrors(errors)


def _coerce_deduplicate(
    deduplicate: Union[bool, str, List[str]],
    deduplication_mode: str,
    columns: List[Tuple[str, quasardb.ColumnType]],
) -> Union[bool, List[str]]:
    """
    Throws an error when 'deduplicate' options are incorrect.
    """
    cnames = [cname for (cname, _) in columns]

    if deduplication_mode not in ["drop", "upsert"]:
        raise RuntimeError(
            "deduplication_mode should be one of ['drop', 'upsert'], got: {}".format(
                deduplication_mode
            )
        )

    if isinstance(deduplicate, bool):
        return deduplicate

    # Special value of $timestamp, hardcoded
    if isinstance(deduplicate, str) and deduplicate == "$timestamp":
        deduplicate = ["$timestamp"]
    cnames.append("$timestamp")

    if not isinstance(deduplicate, list):
        raise TypeError(
            "drop_duplicates should be either a bool or a list, got: "
            + str(type(deduplicate))
        )

    for column_name in deduplicate:
        if not column_name in cnames:
            raise RuntimeError(
                "Provided deduplication column name '{}' not found in table columns.".format(
                    column_name
                )
            )

    return deduplicate


def _clean_nulls(xs: MaskedArrayAny, dtype: DType) -> MaskedArrayAny:
    """
    Numpy's masked arrays have a downside that in case they're not able to convert a (masked!) value to
    the desired dtype, they raise an error. So, for example, if I have a masked array of objects that
    look like this

    xs: [1.234 <pd.NA> 5.678]
    mask: [1 0 1]

    even though pd.NA is not "visible", because it cannot be converted to a float(), the operation will
    fail!

    This function fixes this by replacing the null values with an acceptable value that can always be
    converted to the desired dtype.
    """

    assert ma.isMA(xs)

    if xs.dtype is not np.dtype("object"):
        return xs

    fill_value: Any = None
    if dtype == np.float64 or dtype == np.float32 or dtype == np.float16:
        fill_value = float("nan")
    elif dtype == np.int64 or dtype == np.int32 or dtype == np.int16:
        fill_value = -1
    elif dtype == np.dtype("datetime64[ns]"):
        fill_value = np.datetime64("nat")

    mask = xs.mask
    xs_ = xs.filled(fill_value)

    return ma.array(xs_, mask=mask)


def _coerce_data(
    data: List[MaskedArrayAny], dtype: List[Optional[DType]]
) -> List[MaskedArrayAny]:
    """
    Coerces each numpy array of `data` to the dtype present in `dtype`.
    """

    assert len(data) == len(dtype)

    for i in range(len(data)):
        dtype_ = dtype[i]
        data_ = data[i]

        if dtype_ is not None and dtypes_equal(data_.dtype, dtype_) == False:
            data_ = _clean_nulls(data_, dtype_)

            assert ma.isMA(data_)

            logger.debug(
                "data for column with offset %d was provided in dtype '%s', but need '%s': converting data...",
                i,
                data_.dtype,
                dtype_,
            )

            logger.debug("dtype of data[%d] before: %s", i, data_.dtype)
            logger.debug("type of data[%d] after: %s", i, type(data_))
            logger.debug("size of data[%d] after: %s", i, ma.size(data_))
            logger.debug("data of data[%d] after: %s", i, data_)

            try:
                data[i] = ma.masked_array(data_.astype(dtype_))
            except TypeError as err:
                # One 'bug' is that, if everything is masked, the underlying data type can be
                # pretty much anything.
                if _is_all_masked(data_):
                    logger.debug(
                        "array completely empty, re-initializing to empty array of '%s'",
                        dtype_,
                    )
                    data[i] = ma.masked_all(ma.size(data_), dtype=dtype_)

                # Another 'bug' is that when the input data is objects, we may have null-like values (like pd.NA)
                # that cannot easily be converted to, say, float.
                else:
                    logger.error(
                        "An error occured while coercing input data type from dtype '%s' to dtype '%s': ",
                        data_.dtype,
                        dtype_,
                    )
                    logger.exception(err)
                    raise err

            assert data[i].dtype.kind == dtype_.kind

            logger.debug("type of data[%d] after: %s", i, type(data[i]))
            logger.debug("size of data[%d] after: %s", i, ma.size(data[i]))
            logger.debug("data of data[%d] after: %s", i, data[i])
            assert ma.size(data[i]) == ma.size(data_)

    return data


def _ensure_list(
    xs: Union[List[Any], Dict[Any, Any], NDArrayAny],
    cinfos: List[Tuple[str, quasardb.ColumnType]],
    write_dtypes: Dict[quasardb.ColumnType, List[DType]],
    row_count: int,
) -> List[Any]:
    """
    If input data is a dict, ensures it's converted to a list with the correct
    offsets.
    """
    if isinstance(xs, list):
        return xs

    if isinstance(xs, np.ndarray):
        ret = []
        for x in xs:
            ret.append(x)

        return ret

    # As we only accept list-likes or dicts as input data, it *must* be a dict at this
    # point
    assert isinstance(xs, dict)
    # A frame with no matching columns must not silently insert all-null rows.
    if not xs or all(value is None for value in xs.values()):
        raise ValueError("No data arrays provided")

    ret = []
    for name, ctype in cinfos:
        if name in xs:
            ret.append(xs[name])
        else:
            ret.append(ma.masked_all(row_count, dtype=write_dtypes[ctype][0]))
    return ret


def _coerce_retries(
    retries: Optional[Union[int, quasardb.RetryOptions]],
) -> quasardb.RetryOptions:
    if retries is None:
        return quasardb.RetryOptions()
    elif isinstance(retries, int):
        return quasardb.RetryOptions(retries=retries)
    elif isinstance(retries, quasardb.RetryOptions):
        return retries
    else:
        raise TypeError(
            "retries should either be an integer or quasardb.RetryOptions, got: "
            + str(type(retries))
        )


def _kwarg_deprecation_warning(
    old_kwarg: str,
    old_value: Any,
    new_kwargs: List[str],
    new_values: List[Any],
    stacklevel: int,
) -> None:
    new_declaration = ", ".join(
        f"{new_kwarg}={new_value}"
        for new_kwarg, new_value in zip(new_kwargs, new_values)
    )
    warnings.warn(
        f"The argument '{old_kwarg}' <{type(old_value).__name__}> is deprecated and will be removed in a future version. "
        f"Please use '{new_declaration}' instead.",
        DeprecationWarning,
        stacklevel=stacklevel + 1,
    )


def _type_check(
    var: Any,
    var_name: str,
    target_type: Type,
    raise_error: bool = True,
    allow_none: bool = True,
) -> bool:
    if allow_none and var is None:
        return True
    if not isinstance(var, target_type):
        if raise_error:
            raise quasardb.InvalidArgumentError(
                f"Invalid '{var_name}' type, expected: {target_type}, got: {type(var)}"
            )
        return False
    return True


def _ensure_ma(xs: Any, dtype: Optional[DType] = None) -> MaskedArrayAny:
    # Don't bother if we're already a masked array
    if ma.isMA(xs):
        return xs

    if not isinstance(xs, np.ndarray):
        logger.debug("Provided data is not a numpy array: %s", type(xs))
        xs = np.array(xs, dtype=dtype)

    logger.debug("coercing array with dtype: %s", xs.dtype)

    if xs.dtype.kind in ["O", "U", "S"]:
        logger.debug("Data is object-like, masking None values")

        mask = xs == None
        return ma.masked_array(data=xs, mask=mask)
    else:
        logger.debug("Automatically masking invalid numbers")
        return ma.masked_invalid(xs, copy=False)


def ensure_ma(
    xs: Any, dtype: Optional[Union[DType, List[Optional[DType]]]] = None
) -> Union[List[MaskedArrayAny], MaskedArrayAny]:
    if isinstance(dtype, list):
        assert isinstance(xs, list) == True
        return [_ensure_ma(xs_, dtype_) for (xs_, dtype_) in zip(xs, dtype)]

    return _ensure_ma(xs, dtype)


def _concat_masked(xs: List[MaskedArrayAny]) -> MaskedArrayAny:
    if len(xs) == 0:
        return ma.masked_array(np.array([]))
    if len(xs) == 1:
        return xs[0]

    return ma.concatenate(xs)


def _reader_batch_to_arrays(batch: Dict[str, MaskedArrayAny]) -> IndexedMaskedArrays:
    assert "$timestamp" in batch

    idx = batch["$timestamp"]
    xs = {cname: values for (cname, values) in batch.items() if cname != "$timestamp"}

    return idx, xs


def _concat_array_batches(xs: Iterable[IndexedMaskedArrays]) -> IndexedMaskedArrays:
    idx_batches: List[NDArrayTime] = []
    value_batches: Dict[str, List[MaskedArrayAny]] = {}

    for idx, batch in xs:
        idx_batches.append(idx)

        for cname, values in batch.items():
            value_batches.setdefault(cname, []).append(values)

    if len(idx_batches) == 0:
        raise ValueError("No array batches to concatenate")

    if len(idx_batches) == 1:
        return idx_batches[0], {
            cname: batches[0] for cname, batches in value_batches.items()
        }

    return np.concatenate(idx_batches), {
        cname: _concat_masked(batches) for (cname, batches) in value_batches.items()
    }


def read_arrays(
    conn: Cluster,
    tables: List[TableLike],
    *,
    batch_size: Optional[int] = 2**16,
    column_names: Optional[Sequence[str]] = None,
    ranges: Optional[RangeSet] = None,
) -> IndexedMaskedArrays:
    """
    Read any number of columns from tables as numpy masked arrays.

    Parameters:
    -----------

    conn: quasardb.Cluster
      Connection to the QuasarDB database.

    tables : list[str | quasardb.Table]
      QuasarDB tables to read, as a list of strings or quasardb table objects.

    batch_size : int
      The amount of rows to fetch in a single read operation. If unset, uses 2^16
      (65536) rows as batch size by default.

    column_names: optional sequence[str]
      Column names to read.
      If None or an empty sequence is provided, all table columns are read.

    ranges: optional list[tuple]
      Time ranges to read.
      If None, the full available range is read.

    Returns:
    --------

    tuple[numpy.ndarray, dict[str, numpy.ma.MaskedArray]]
      A pair consisting of the shared timestamp index and a mapping of column
      names to masked arrays.

    Examples:
    ---------

    Read all columns:

    >>> idx, cols = qdbnp.read_arrays(conn, [my_table], column_names=[])

    Read a subset of columns for a given time range:

    >>> idx, cols = qdbnp.read_arrays(
    ...     conn,
    ...     [my_table],
    ...     column_names=["open", "close"],
    ...     ranges=[(start, end)],
    ... )
    >>> opens = cols["open"]
    >>> closes = cols["close"]
    """
    xs = stream_arrays(
        conn,
        tables,
        batch_size=batch_size,
        column_names=column_names,
        ranges=ranges,
    )

    try:
        return _concat_array_batches(xs)
    except ValueError as e:
        logger.error(
            "Error while concatenating arrays. This can happen if result set is empty. Returning empty arrays. Error: %s",
            e,
        )
        return np.array([], dtype=np.dtype("datetime64[ns]")), {}


def stream_arrays(
    conn: Cluster,
    tables: List[TableLike],
    *,
    batch_size: Optional[int] = 2**16,
    column_names: Optional[Sequence[str]] = None,
    ranges: Optional[RangeSet] = None,
) -> Iterator[IndexedMaskedArrays]:
    """
    Read one or more tables as numpy masked arrays. Returns a generator with
    indexed batches of size `batch_size`, which is useful when traversing a
    large dataset which does not fit into memory.
    """
    # Sanitize batch_size
    if batch_size is None:
        batch_size = 2**16
    elif not isinstance(batch_size, int):
        raise TypeError(
            "batch_size should be an integer, but got: {} with value {}".format(
                type(batch_size), str(batch_size)
            )
        )

    kwargs: Dict[str, Any] = {"batch_size": batch_size}

    if column_names:
        kwargs["column_names"] = column_names

    if ranges:
        kwargs["ranges"] = ranges

    coerce_table_name_fn = lambda x: x if isinstance(x, str) else x.get_name()
    kwargs["table_names"] = [coerce_table_name_fn(x) for x in tables]
    with conn.reader(**kwargs) as reader:
        for batch in reader:
            yield _reader_batch_to_arrays(batch)


def _validate_write_connection(
    cluster, writer, *, asynchronous: bool
) -> Union[ClusterConnection, quasardb.AsyncRestCluster]:
    """Check the writer type and REST connection ownership before table creation."""
    conn = quasardb.pool.unwrap(cluster)
    if isinstance(conn, Cluster):
        if asynchronous:
            raise quasardb.InvalidArgumentError("Async writes require AsyncRestCluster")
        _type_check(writer, "writer", Writer)
        return conn

    from quasardb.rest import AsyncRestCluster, AsyncRestWriter, RestCluster, RestWriter

    if asynchronous:
        connection_type, writer_type = AsyncRestCluster, AsyncRestWriter
    else:
        connection_type, writer_type = RestCluster, RestWriter
    _type_check(conn, "cluster", connection_type, allow_none=False)
    _type_check(writer, "writer", writer_type)
    # A writer from another REST connection would submit rows there even
    # though pandas creates tables on the supplied connection.
    if writer is not None and writer._cluster is not conn:
        raise quasardb.InvalidArgumentError(
            f"Expected {writer_type.__name__} from the writing connection"
        )
    return conn


def _write_options(
    data,
    table,
    *,
    push_mode,
    deduplicate,
    deduplication_mode,
    native,
    kwargs,
    _async=False,
    fast=False,
    truncate=False,
    truncate_range=None,
):
    """Normalize single-table input and reconcile legacy flags with the push mode."""
    if table:
        logger.debug("table explicitly provided, assuming single-table write")
        data = [(table, data)]

    _type_check(push_mode, "push_mode", target_type=quasardb.WriterPushMode)
    # Skip this helper and the public NumPy entry point when reporting warnings.
    deprecation_stacklevel = kwargs.pop("deprecation_stacklevel", 1) + 2

    if isinstance(truncate, tuple):
        # The legacy tuple supplies both the truncate mode and its range.
        _kwarg_deprecation_warning(
            "truncate",
            truncate,
            ["push_mode", "truncate_range"],
            [quasardb.WriterPushMode.Truncate, truncate],
            deprecation_stacklevel,
        )
        truncate_range = truncate_range or truncate
        truncate = True

    kwarg_to_mode = {
        # "kwarg": (kwarg_type, kwarg_push_mode, is_deprecated)
        "fast": (bool, quasardb.WriterPushMode.Fast, True),
        "_async": (bool, quasardb.WriterPushMode.Async, True),
        "truncate": (bool, quasardb.WriterPushMode.Truncate, True),
        "truncate_range": (tuple, quasardb.WriterPushMode.Truncate, False),
    }

    for kwarg, info in kwarg_to_mode.items():
        expected_type, mode, deprecated = info
        kwarg_value = locals()[kwarg]
        _type_check(kwarg_value, kwarg, target_type=expected_type)

        if kwarg_value:
            if push_mode and push_mode != mode:
                raise quasardb.InvalidArgumentError(
                    f"Found '{kwarg}' in kwargs, but push mode is already set to {push_mode}"
                )
            push_mode = mode
            if deprecated:
                _kwarg_deprecation_warning(
                    kwarg, kwarg_value, ["push_mode"], [mode], deprecation_stacklevel
                )

    if not push_mode:
        push_mode = quasardb.WriterPushMode.Transactional

    # Preserve writer-specific options such as mock_failures for native retry tests.
    kwargs.update(
        push_mode=push_mode,
        deduplicate=deduplicate,
        deduplication_mode=deduplication_mode,
    )
    if truncate_range or (not native and truncate_range is not None):
        kwargs["range"] = truncate_range
    return data, kwargs


def _stage_arrays(
    batch, table, columns, data, *, index, dtype, infer_types, write_dtypes, options
):
    """Validate one table against its destination schema and stage its aligned arrays."""
    cinfos = [(column.name, column.type) for column in columns]
    dtype = _coerce_dtype(dtype, cinfos)
    if index is None and isinstance(data, dict) and "$timestamp" in data:
        # Keep the caller's dictionary reusable. With an explicit index,
        # $timestamp is ignored like any other non-data column.
        data = data.copy()
        index = data.pop("$timestamp")
        if ma.isMA(index):
            index = index.data
    if index is None:
        raise RuntimeError("Invalid index: no index provided.")

    arrays = _ensure_list(data, cinfos, write_dtypes, len(index))
    if len(arrays) != len(cinfos):
        raise InvalidDataCardinalityError(arrays, cinfos)
    arrays = _prepare_write_arrays(dtype, cinfos, arrays, write_dtypes, infer_types)
    # Validate in Python while we still have the column names for dtype errors.
    _validate_dtypes(arrays, cinfos, write_dtypes)
    options["deduplicate"] = _coerce_deduplicate(
        options["deduplicate"], options["deduplication_mode"], cinfos
    )
    batch.append(table, index, arrays)
    return len(index)


def write_arrays(
    data: Any,
    cluster: ClusterConnection,
    table: Optional[WriteTableLike] = None,
    *,
    dtype: Optional[
        Union[DType, Dict[str, Optional[DType]], List[Optional[DType]]]
    ] = None,
    index: Optional[NDArrayTime] = None,
    # TODO: Set the default push_mode after removing _async, fast and truncate
    push_mode: Optional[quasardb.WriterPushMode] = None,
    _async: bool = False,
    fast: bool = False,
    truncate: Union[bool, Tuple[Any, ...]] = False,
    truncate_range: Optional[Tuple[Any, ...]] = None,
    deduplicate: Union[bool, str, List[str]] = False,
    deduplication_mode: str = "drop",
    infer_types: bool = True,
    writer: Optional[WriteWriter] = None,
    write_through: bool = True,
    retries: Union[int, quasardb.RetryOptions] = 3,
    # We accept additional kwargs that will be passed through the writer.push() methods
    **kwargs: Any,
) -> List[WriteTable]:
    """
    Write multiple aligned numpy arrays to a table.

    A REST write can span multiple requests. If a later request fails, earlier
    rows may already be stored.

    Parameters:
    -----------

    data: Iterable of np.array, or dict-like of str:np.array
      Numpy arrays to write into the database. Can either be a list of numpy arrays,
      in which case they are expected to be in the same order as table.list_columns(),
      and an array is provided for each of the columns. Pass an explicit index for this form.

      Alternatively, a dict of key/values may be provided, where the key is expected
      to be a table column label, and the value is expected to be a np.array. Without an explicit
      index, include '$timestamp' in the dictionary.

      In all cases, all numpy arrays are expected to be of exactly the same length as the
      index.

    cluster: quasardb.Cluster or quasardb.RestCluster
      Active connection to the QuasarDB cluster

    table: quasardb.Table, RestTable, AsyncRestTable or str
      Either a string or a reference to a QuasarDB Timeseries table object.
      For example, 'my_table' or cluster.table('my_table') are both valid values.


    index: optional np.array with dtype datetime64[ns]
      An explicit index takes precedence over the dictionary's '$timestamp'.
      Missing both raises RuntimeError.

    dtype: optional dtype, list of dtype, or dict of dtype
      Optional data type to force. If a single dtype, will force that dtype to all
      columns. If list-like, will map dtypes to dataframe columns by their offset.
      If dict-like, will map dtypes to dataframe columns by their label.

      If a dtype for a column is provided in this argument, and infer_types is also
      True, this argument takes precedence.

    deduplicate: bool or list[str]
      Enables server-side deduplication of data when it is written into the table.
      When True, automatically deduplicates rows when all values of a row are identical.
      When a list of strings is provided, deduplicates only based on the values of
      these columns.

      Defaults to False.

    deduplication_mode: 'drop' or 'upsert'
      When `deduplicate` is enabled, decides how deduplication is performed. 'drop' means
      any newly written duplicates are dropped, where 'upsert' means that the previously
      written data is updated to reflect the new data.

      Defaults to 'drop'.

    infer_types: optional bool
      Convert input columns to the destination types, such as integers to doubles.
      REST inference keeps NumPy Unicode arrays for strings and symbols and byte
      string arrays for blobs. It uses object arrays for variable-length values
      to avoid padding and preserve trailing NUL bytes in Python bytes objects.

      Defaults to True. For production use cases where you want to avoid implicit conversions,
      we recommend setting this to False.

    push_mode: optional quasardb.WriterPushMode
      The mode used for inserting data. Must be a `WriterPushMode` enumeration item.
      Available options:
      * `Truncate`: Truncate (also referred to as upsert) the data in-place. Will detect time range
        to truncate from the time range inside the dataframe. Available on native connections only.
      * `Async`: Uses asynchronous insertion API where commits are buffered server-side and
        acknowledged before they are written to disk. If you insert to the same table from
        multiple processes, setting this to True may improve performance.
      * `Fast`: Whether to use 'fast push'. If you incrementally add small batches of data to table,
        you may see better performance if you set this to True.
      * `Transactional`: Ensures full transactional consistency.

      Defaults to `Transactional`.

    truncate: optional bool
      **DEPRECATED** - Use `push_mode=WriterPushMode.Truncate` instead.
      Truncate (also referred to as upsert) the data in-place. Will detect time range to truncate
      from the time range inside the dataframe. Available on native connections only.

      Defaults to False.

    truncate_range: optional tuple
      Time range to truncate from the time range inside the dataframe. Available on native connections only.

    _async: optional bool
      **DEPRECATED** - Use `push_mode=WriterPushMode.Async` instead.
      If true, uses asynchronous insertion API where commits are buffered server-side and
      acknowledged before they are written to disk. If you insert to the same table from
      multiple processes, setting this to True may improve performance.

      Defaults to False.

    fast: optional bool
      **DEPRECATED** - Use `push_mode=WriterPushMode.Fast` instead.
      Whether to use 'fast push'. If you incrementally add small batches of data to table,
      you may see better performance if you set this to True.

      Defaults to False.

    write_through: optional bool
      On native connections, True (the default) bypasses caching after the
      write and False leaves caching to the server. REST accepts True without
      sending a cache setting and raises InvalidArgumentError for False.

    writer: optional quasardb.Writer or RestWriter
      Supply a writer obtained from `cluster.writer()` on the same connection.

      Reuse of the Writer allows for some performance improvements.

    retries: optional int or quasardb.RetryOptions
      Number of times the native writer retries when the async pipeline is full
      or the server asks it to try again, for example after a transaction conflict.

      Retries with exponential backoff, starts at 3 seconds, and doubles every retry attempt.

      Alternatively, a quasardb.RetryOptions object can be passed to more carefully fine-tune
      retry behavior.

      REST accepts only the default.
    """

    # Stage all tables before submitting rows to the native or REST writer.
    #
    # 1. Check the writer and normalize options, including legacy push mode flags.
    # 2. Choose a batch container that accepts the normalized arrays.
    # 3. Resolve each table before preparing its columns in schema order.
    # 4. Submit the prepared batch through the writer for this connection.

    # 1. Validate the connection and options.
    connection = _validate_write_connection(cluster, writer, asynchronous=False)
    native_writer = isinstance(connection, Cluster)
    pairs, options = _write_options(
        data,
        table,
        push_mode=push_mode,
        _async=_async,
        fast=fast,
        truncate=truncate,
        truncate_range=truncate_range,
        deduplicate=deduplicate,
        deduplication_mode=deduplication_mode,
        native=native_writer,
        kwargs=kwargs,
    )

    # 2. Choose a batch container.
    if writer is None:
        writer = cluster.writer()

    write_dtypes = _ctype_to_dtype if native_writer else _rest_dtypes
    if native_writer:
        batch = quasardb.WriterData()
    else:
        from quasardb.rest import RestWriterData

        batch = RestWriterData()

    # 3. Prepare the columns in schema order.
    destinations = []
    n_rows = 0
    for target, values in pairs:
        destination = table_cache.resolve(target, cluster)
        columns = destination.list_columns()
        n_rows += _stage_arrays(
            batch,
            destination,
            columns,
            values,
            index=index,
            dtype=dtype,
            infer_types=infer_types,
            write_dtypes=write_dtypes,
            options=options,
        )
        destinations.append(destination)

    # 4. Submit the prepared batch.
    options["write_through"] = write_through
    options["retries"] = _coerce_retries(retries) if native_writer else retries
    logger.debug("pushing %d rows", n_rows)
    start = time.time()
    writer.push(batch, **options)
    logger.debug("pushed %d rows in %s seconds", n_rows, (time.time() - start))
    return destinations


async def write_arrays_async(
    data: Any,
    cluster: quasardb.AsyncRestCluster,
    table: Optional[WriteTableLike] = None,
    *,
    dtype: Optional[
        Union[DType, Dict[str, Optional[DType]], List[Optional[DType]]]
    ] = None,
    index: Optional[NDArrayTime] = None,
    push_mode: quasardb.WriterPushMode = quasardb.WriterPushMode.Transactional,
    deduplicate: Union[bool, str, List[str]] = False,
    deduplication_mode: str = "drop",
    infer_types: bool = True,
    writer: Optional[AsyncRestWriter] = None,
) -> List[AsyncRestTable]:
    """
    Write multiple aligned numpy arrays to a table.

    A REST write can span multiple requests. If a later request fails, earlier
    rows may already be stored.

    Parameters:
    -----------

    data: Iterable of np.array, or dict-like of str:np.array
      Numpy arrays to write into the database. Can either be a list of numpy arrays,
      in which case they are expected to be in the same order as the result of table.list_columns_async(),
      and an array is provided for each of the columns. Pass an explicit index for this form.

      Alternatively, a dict of key/values may be provided, where the key is expected
      to be a table column label, and the value is expected to be a np.array. Without an explicit
      index, include '$timestamp' in the dictionary.

      In all cases, all numpy arrays are expected to be of exactly the same length as the
      index.

    cluster: quasardb.AsyncRestCluster
      Active connection to the QuasarDB cluster

    table: quasardb.Table, RestTable, AsyncRestTable or str
      Either a string or a reference to a QuasarDB Timeseries table object.
      For example, 'my_table' or cluster.table('my_table') are both valid values.

      Foreign handles identify tables by name on the writing connection.
      With table=None, pass ordered (table, data) pairs.

    index: optional np.array with dtype datetime64[ns]
      An explicit index takes precedence over the dictionary's '$timestamp'.
      Missing both raises RuntimeError.

    dtype: optional dtype, list of dtype, or dict of dtype
      Optional data type to force. If a single dtype, will force that dtype to all
      columns. If list-like, will map dtypes to dataframe columns by their offset.
      If dict-like, will map dtypes to dataframe columns by their label.

      If a dtype for a column is provided in this argument, and infer_types is also
      True, this argument takes precedence.

    deduplicate: bool or list[str]
      Enables server-side deduplication of data when it is written into the table.
      When True, automatically deduplicates rows when all values of a row are identical.
      When a list of strings is provided, deduplicates only based on the values of
      these columns.

      Defaults to False.

    deduplication_mode: 'drop' or 'upsert'
      When `deduplicate` is enabled, decides how deduplication is performed. 'drop' means
      any newly written duplicates are dropped, where 'upsert' means that the previously
      written data is updated to reflect the new data.

      Defaults to 'drop'.

    infer_types: optional bool
      Convert input columns to the destination types, such as integers to doubles.
      REST inference keeps NumPy Unicode arrays for strings and symbols and byte
      string arrays for blobs. It uses object arrays for variable-length values
      to avoid padding and preserve trailing NUL bytes in Python bytes objects.

      Defaults to True. For production use cases where you want to avoid implicit conversions,
      we recommend setting this to False.

    push_mode: optional quasardb.WriterPushMode
      The mode used for inserting data. Must be a `WriterPushMode` enumeration item.
      Available options:
      * `Async`: Uses asynchronous insertion API where commits are buffered server-side and
        acknowledged before they are written to disk. If you insert to the same table from
        multiple processes, setting this to True may improve performance.
      * `Fast`: Whether to use 'fast push'. If you incrementally add small batches of data to table,
        you may see better performance if you set this to True.
      * `Transactional`: REST applies the transaction to each request separately.

      Defaults to `Transactional`. Awaiting the coroutine does not select
      `WriterPushMode.Async`.

    writer: optional AsyncRestWriter
      Supply a writer obtained from `cluster.writer()` on the same connection.

    Returns:
    --------
    A list of AsyncRestTable handles in input order, even for one table.
    """
    _validate_write_connection(cluster, writer, asynchronous=True)
    pairs, options = _write_options(
        data,
        table,
        push_mode=push_mode,
        deduplicate=deduplicate,
        deduplication_mode=deduplication_mode,
        native=False,
        kwargs={},
    )
    if writer is None:
        writer = cluster.writer()

    from quasardb.rest import RestWriterData

    batch = RestWriterData()
    write_dtypes = _rest_dtypes

    # Validate in input order so a bad table stops further lookups before any rows leave.
    destinations = []
    n_rows = 0
    for target, values in pairs:
        destination = table_cache.resolve(target, cluster)
        columns = await destination.list_columns_async()
        n_rows += _stage_arrays(
            batch,
            destination,
            columns,
            values,
            index=index,
            dtype=dtype,
            infer_types=infer_types,
            write_dtypes=write_dtypes,
            options=options,
        )
        destinations.append(destination)

    logger.debug("pushing %d rows", n_rows)
    start = time.time()
    await writer.push_async(batch, **options)
    logger.debug("pushed %d rows in %s seconds", n_rows, (time.time() - start))
    return destinations


def _xform_query_results(
    xs: Sequence[Tuple[str, MaskedArrayAny]],
    index: Optional[Union[str, int]],
    dict: bool,
    offset: int = 0,
) -> Tuple[NDArrayAny, Union[Dict[str, MaskedArrayAny], List[MaskedArrayAny]]]:
    if len(xs) == 0:
        return (np.array([], np.dtype("datetime64[ns]")), {} if dict else [])

    n = None
    for x in xs:
        assert isinstance(x, tuple)

        if n is None:
            n = x[1].size
        else:
            assert x[1].size == n

    if index is None:
        # Generate a range, put it in the front of the result list,
        # recurse and tell the function to use that index.
        #
        # When called per streamed batch, the default index must continue where
        # the previous batch ended so that concatenating batches reproduces
        # 0..n-1; a plain arange(n) would restart at 0 for every batch.
        assert isinstance(n, int)
        xs_: Sequence[Tuple[str, MaskedArrayAny]] = [
            ("$index", ma.masked_array(np.arange(offset, offset + n)))
        ] + list(xs)

        return _xform_query_results(xs_, "$index", dict, offset=offset)

    if isinstance(index, str):
        for i in range(len(xs)):
            (cname, _) = xs[i]
            if cname == index:
                # Now we know that this column has offset `i`,
                # recurse with that offset
                return _xform_query_results(xs, i, dict, offset=offset)

        raise KeyError(
            "Unable to resolve index column: column not found in results: {}".format(
                index
            )
        )

    if not isinstance(index, int):
        raise TypeError(
            "Unable to resolve index column: unrecognized type {}: {}".format(
                type(index), index
            )
        )

    assert isinstance(xs, list)
    idx = xs[index][1]
    del xs[index]

    # Our index *must* be a masked array, and there should be no
    # masked items: we cannot not have an index for a certain row.
    if ma.isMA(idx):
        if ma.count_masked(idx) > 0:
            raise ValueError(
                "Invalid index: null values detected. An index is never allowed to have null values."
            )

        assert isinstance(idx.data, np.ndarray)
        idx = idx.data

    if dict:
        return idx, {x[0]: x[1] for x in xs}
    else:
        return idx, [x[1] for x in xs]


def stream_query(
    cluster: ClusterConnection,
    query: str,
    *,
    index: Optional[Union[str, int]] = None,
    dict: bool = False,
    batch_size: Optional[int] = 2**16,
) -> Iterator[
    Tuple[NDArrayAny, Union[Dict[str, MaskedArrayAny], List[MaskedArrayAny]]]
]:
    """
    Execute a query and stream the results as numpy arrays. Returns a generator
    yielding one `(index, dict | list[np.array])` pair per batch, with the same
    shape `query()` returns. Useful when traversing a large result set which
    does not fit into memory.

    Parameters:
    -----------

    cluster : quasardb.Cluster or quasardb.RestCluster
      Active connection to the QuasarDB cluster

    query : str
      The query to execute.

    index : optional[str | int]
      If provided, resolves column and uses that as the index. If string (e.g.
      `$timestamp`), uses that column as the index. If int (e.g. `1`), looks up
      the column based on that offset. A masked value in a named index column
      raises ValueError at the offending batch.
      If not provided, the default index is a running 0..n-1 that continues
      across batches.

    dict : bool
      If true, returns data arrays as a dict, otherwise a list of np.arrays.
      Defaults to False.

    batch_size : optional[int]
      The maximum number of rows per yielded batch. If unset, uses 2^16 (65536)
      rows as batch size by default. Native clusters fill each batch except the
      last. With batch_size=0, native connections yield the entire
      result as one batch and REST connections raise InvalidArgumentError.
      The REST server accepts integer batch sizes from 2048
      through 65536 rows, inclusive, and may return fewer rows in any batch.

    Returns:
    --------

    iterator[tuple[numpy.ndarray, dict[str, numpy.ma.MaskedArray] | list[numpy.ma.MaskedArray]]]
      One (index, columns) pair per batch. Dtypes are stable across batches
      because the schema is probed once when the stream is opened. Empty
      results yield zero batches. Results with duplicate column names collapse
      to the last occurrence.

      REST returns string columns as NumPy ``object`` arrays. The native
      client returns NumPy Unicode (``U``) arrays.

      On REST connections, numeric arrays that share the Arrow batch buffer are
      read-only. If you keep a column after processing a batch, use
      ``values.copy()`` so the rest of the batch can be freed.

    Examples:
    ---------

    >>> for idx, cols in qdbnp.stream_query(
    ...     conn, "SELECT * FROM my_table", dict=True
    ... ):
    ...     process(idx, cols)
    """
    # Sanitize batch_size
    if batch_size is None:
        batch_size = 2**16
    elif not isinstance(batch_size, int):
        raise TypeError(
            "batch_size should be an integer, but got: {} with value {}".format(
                type(batch_size), str(batch_size)
            )
        )

    offset = 0
    with cluster.stream_query(query, batch_size=batch_size) as stream:
        for batch in stream:
            # The list copy is required because _xform_query_results mutates
            # its argument via del; dict insertion order preserves the result
            # column order, so an int index offset means the same thing as it
            # does in query().
            xs = list(batch.items())
            n = xs[0][1].size if xs else 0
            yield _xform_query_results(xs, index, dict, offset=offset)
            offset += n


_QueryBatch = Tuple[NDArrayAny, Dict[str, MaskedArrayAny]]


def _copy_read_only_arrays(
    batch: Tuple[NDArrayAny, Union[Dict[str, MaskedArrayAny], List[MaskedArrayAny]]]
) -> _QueryBatch:
    # A single REST column or index can keep the entire Arrow batch alive.
    # Copy its read-only views on arrival so we can free each column's inputs
    # as soon as we concatenate it. Native arrays and generated indexes are
    # writable and already independent, so they pass through without a copy.
    index, columns = batch
    assert isinstance(columns, dict)
    for name, values in columns.items():
        if not values.flags.writeable:
            columns[name] = values.copy()
    if not index.flags.writeable:
        index = index.copy()
    return index, columns


def _concat_query_batches(
    batches: List[_QueryBatch], as_dict: bool
) -> Tuple[NDArrayAny, Union[Dict[str, MaskedArrayAny], List[MaskedArrayAny]]]:
    if not batches:
        # A zero-row C result carries no schema. Preserve the legacy shape.
        return np.array([], np.dtype("datetime64[ns]")), {} if as_dict else []

    if len(batches) == 1:
        index, columns = batches[0]
    else:
        index = np.concatenate([rows for rows, _ in batches])
        parts = [columns for _, columns in batches]
        batches.clear()
        # The stream fixes column order across batches. Pop each column's
        # inputs so they are freed before we allocate the next output.
        columns = {
            name: _concat_masked([batch.pop(name) for batch in parts])
            for name in list(parts[0])
        }

    return index, columns if as_dict else list(columns.values())


async def stream_query_async(
    cluster: quasardb.AsyncRestCluster,
    query: str,
    *,
    index: Optional[Union[str, int]] = None,
    dict: bool = False,
    batch_size: Optional[int] = 2**16,
) -> AsyncGenerator[
    Tuple[NDArrayAny, Union[Dict[str, MaskedArrayAny], List[MaskedArrayAny]]], None
]:
    """
    Execute a query and stream the results as numpy arrays. Returns an async generator
    yielding one `(index, dict | list[np.array])` pair per batch, with the same
    shape `query_async()` returns. Useful when traversing a large result set which
    does not fit into memory.

    Parameters:
    -----------

    cluster : quasardb.AsyncRestCluster
      Enter with ``async with quasardb.AsyncRestCluster(uri) as conn``.

    query : str
      The query to execute.

    index : optional[str | int]
      If provided, resolves column and uses that as the index. If string (e.g.
      `$timestamp`), uses that column as the index. If int (e.g. `1`), looks up
      the column based on that offset. A masked value in a named index column
      raises ValueError at the offending batch.
      If not provided, the default index is a running 0..n-1 that continues
      across batches.

    dict : bool
      If true, returns data arrays as a dict, otherwise a list of np.arrays.
      Defaults to False.

    batch_size : optional[int]
      The maximum number of rows per yielded batch. If unset, uses 2^16 (65536)
      rows as batch size by default.
      The REST server accepts integer batch sizes from 2048
      through 65536 rows, inclusive, and may return fewer rows in any batch.

    Returns:
    --------

    async_iterator[tuple[numpy.ndarray, dict[str, numpy.ma.MaskedArray] | list[numpy.ma.MaskedArray]]]
      One (index, columns) pair per batch. Dtypes are stable across batches
      because the schema is probed once when the stream is opened. Empty
      results yield zero batches. Results with duplicate column names collapse
      to the last occurrence.

      REST returns string columns as NumPy ``object`` arrays. The native
      client returns NumPy Unicode (``U``) arrays.

      On REST connections, numeric arrays that share the Arrow batch buffer are
      read-only. If you keep a column after processing a batch, use
      ``values.copy()`` so the rest of the batch can be freed.

    Examples:
    ---------

    >>> from contextlib import aclosing
    >>> async with quasardb.AsyncRestCluster(uri) as conn:
    ...     stream = qdbnp.stream_query_async(conn, "SELECT * FROM my_table", dict=True)
    ...     async with aclosing(stream):
    ...         async for idx, cols in stream:
    ...             process(idx, cols)
    """
    offset = 0
    async with cluster.stream_query_async(
        query, batch_size=2**16 if batch_size is None else batch_size
    ) as stream:
        async for batch in stream:
            rows, columns = _xform_query_results(
                list(batch.items()), index, dict, offset=offset
            )
            offset += rows.size
            yield rows, columns


async def query_async(
    cluster: quasardb.AsyncRestCluster,
    query: str,
    index: Optional[Union[str, int]] = None,
    dict: bool = False,
) -> Tuple[NDArrayAny, Union[Dict[str, MaskedArrayAny], List[MaskedArrayAny]]]:
    """
    Execute a query and return the results as numpy arrays. The shape of the return value
    is always:

      tuple[index, dict | list[np.array]]


    If `dict` is True, constructs a dict[str, np.array] where the key is the column name.
    Otherwise, it returns a list of all the individual data arrays.

    Results with duplicate column names collapse to the last occurrence.

    REST returns string columns as NumPy ``object`` arrays. The native
    client returns NumPy Unicode (``U``) arrays.

    Parameters:
    -----------

    cluster : quasardb.AsyncRestCluster
      Enter with ``async with quasardb.AsyncRestCluster(uri) as conn``.

    query : str
      The query to execute.

    index : optional[str | int]
      If provided, resolves column and uses that as the index. If string (e.g. `$timestamp`), uses
      that column as the index. If int (e.g. `1`), looks up the column based on that offset.

    dict : bool
      If true, returns data arrays as a dict, otherwise a list of np.arrays.
      Defaults to False.

    """
    stream = stream_query_async(cluster, query, index=index, dict=True)
    batches = [_copy_read_only_arrays(batch) async for batch in stream]
    return _concat_query_batches(batches, as_dict=dict)


def query(
    cluster: ClusterConnection,
    query: str,
    index: Optional[Union[str, int]] = None,
    dict: bool = False,
) -> Tuple[NDArrayAny, Union[Dict[str, MaskedArrayAny], List[MaskedArrayAny]]]:
    """
    Execute a query and return the results as numpy arrays. The shape of the return value
    is always:

      tuple[index, dict | list[np.array]]


    If `dict` is True, constructs a dict[str, np.array] where the key is the column name.
    Otherwise, it returns a list of all the individual data arrays.

    Results with duplicate column names collapse to the last occurrence.

    REST returns string columns as NumPy ``object`` arrays. The native
    client returns NumPy Unicode (``U``) arrays.

    Parameters:
    -----------

    cluster : quasardb.Cluster or quasardb.RestCluster
      Active connection to the QuasarDB cluster

    query : str
      The query to execute.

    index : optional[str | int]
      If provided, resolves column and uses that as the index. If string (e.g. `$timestamp`), uses
      that column as the index. If int (e.g. `1`), looks up the column based on that offset.

    dict : bool
      If true, returns data arrays as a dict, otherwise a list of np.arrays.
      Defaults to False.

    """

    stream = stream_query(cluster, query, index=index, dict=True)
    batches = [_copy_read_only_arrays(batch) for batch in stream]
    return _concat_query_batches(batches, as_dict=dict)
