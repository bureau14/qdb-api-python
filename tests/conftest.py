# pylint: disable=C0103,C0111,C0302,W0212
import asyncio
import os
import json
import random
import string
import pytest
import numpy as np
import numpy.ma as ma
import pandas as pd
import datetime
import pprint
from functools import partial

import quasardb
import quasardb.numpy as qdbnp
import quasardb.pandas as qdbpd

pp = pprint.PrettyPrinter()


def connect(uri):
    return quasardb.Cluster(uri)


def config():
    return {
        "uri": {"insecure": "qdb://127.0.0.1:2836", "secure": "qdb://127.0.0.1:2838"}
    }


def _qdbd_settings():
    user_key = {}
    cluster_key = ""

    with open("../user_private.key", "r") as user_key_file:
        user_key = json.load(user_key_file)
    with open("../cluster_public.key", "r") as cluster_key_file:
        cluster_key = cluster_key_file.read()
    return {
        "uri": {"insecure": "qdb://127.0.0.1:2836", "secure": "qdb://127.0.0.1:2838"},
        "security": {
            "user_name": user_key["username"],
            "user_private_key": user_key["secret_key"],
            "cluster_public_key": cluster_key,
            "user_private_key_file": "../user_private.key",
            "cluster_public_key_file": "../cluster_public.key",
            "enable_encryption": os.environ.get("QDB_ENCRYPT_TRAFFIC", "0") != "0",
        },
    }


def override_cluster_endpoints(
    transports=("native", "rest-http", "rest-https"),
    security=("insecure", "secure"),
    client_modes=None,
):
    """Run an opted-in test on the selected transports and backends."""
    endpoints = []
    for transport in transports:
        for backend in security:
            endpoint = (transport, backend)
            name = "-".join(endpoint)
            if client_modes is None:
                endpoints.append(pytest.param(endpoint, id=name))
                continue
            for mode in client_modes:
                if mode == "async" and transport == "native":
                    continue
                endpoints.append(pytest.param(endpoint, mode, id=f"{name}-{mode}"))

    if client_modes is None:
        return pytest.mark.parametrize("endpoint", endpoints, indirect=True)
    return pytest.mark.parametrize(
        ("endpoint", "client_mode"), endpoints, indirect=["endpoint"], scope="module"
    )


@pytest.fixture
def rest_query(client_mode, cluster_settings):
    """Open a REST query and optionally collect its batches before closing."""

    def execute(query, *, collect=True, **kwargs):
        if client_mode == "sync":
            with quasardb.Cluster(**cluster_settings) as conn:
                with conn.stream_query(query, **kwargs) as stream:
                    return list(stream) if collect else None

        async def run():
            async with quasardb.AsyncRestCluster(**cluster_settings) as conn:
                async with conn.stream_query_async(query, **kwargs) as stream:
                    return [batch async for batch in stream] if collect else None

        return asyncio.run(run())

    return execute


@pytest.fixture
def adapter_query(client_mode, cluster_settings, qdbd_connection):
    def execute(adapter, query, *, stream=False, **kwargs):
        if client_mode == "sync":
            if stream:
                return list(adapter.stream_query(qdbd_connection, query, **kwargs))
            return adapter.query(qdbd_connection, query, **kwargs)

        async def run():
            async with quasardb.AsyncRestCluster(**cluster_settings) as conn:
                if stream:
                    batches = adapter.stream_query_async(conn, query, **kwargs)
                    return [batch async for batch in batches]
                return await adapter.query_async(conn, query, **kwargs)

        return asyncio.run(run())

    return execute


@pytest.fixture
def adapter_write(client_mode, cluster_settings, qdbd_connection):
    def execute(adapter, data, table, **kwargs):
        if client_mode == "sync":
            if adapter is qdbnp:
                return adapter.write_arrays(data, qdbd_connection, table, **kwargs)
            return adapter.write_dataframe(data, qdbd_connection, table, **kwargs)

        async def run():
            async with quasardb.AsyncRestCluster(**cluster_settings) as conn:
                if adapter is qdbnp:
                    return await adapter.write_arrays_async(data, conn, table, **kwargs)
                return await adapter.write_dataframe_async(data, conn, table, **kwargs)

        return asyncio.run(run())

    return execute


@pytest.fixture(scope="module")
def endpoint(request):
    return getattr(request, "param", ("native", "insecure"))


def _cluster_settings(transport, qdbd_security, qdbd_settings):
    connection = {"uri": qdbd_settings["uri"][qdbd_security]}
    if qdbd_security == "secure":
        security = qdbd_settings["security"]
        for key in ("user_name", "user_private_key", "cluster_public_key"):
            connection[key] = security[key]
        if transport == "native":
            connection["enable_encryption"] = security["enable_encryption"]
    if transport != "native":
        endpoints = {
            ("rest-http", "insecure"): "http://127.0.0.1:40080",
            ("rest-http", "secure"): "http://127.0.0.1:40081",
            ("rest-https", "insecure"): "https://127.0.0.1:40443",
            ("rest-https", "secure"): "https://127.0.0.1:40444",
        }
        connection["uri"] = endpoints[transport, qdbd_security]
    if connection["uri"].startswith("https://"):
        # The test servers generate self-signed certificates.
        connection["verify"] = False
    return connection


@pytest.fixture(scope="module")
def cluster_settings(endpoint, qdbd_settings):
    transport, security = endpoint
    return _cluster_settings(transport, security, qdbd_settings)


@pytest.fixture(scope="module")
def native_connection(endpoint, qdbd_settings):
    # Seed and purge the backend that serves the selected read endpoint.
    _, security = endpoint
    settings = _cluster_settings("native", security, qdbd_settings)
    with quasardb.Cluster(**settings) as conn:
        conn.purge_all(datetime.timedelta(minutes=1))
        yield conn


@pytest.fixture(scope="module")
def qdbd_settings():
    return _qdbd_settings()


def create_qdbd_connection(settings, purge=False):
    conn = connect(settings.get("uri").get("insecure"))

    if purge is True:
        conn.purge_all(datetime.timedelta(minutes=1))

    return conn


@pytest.fixture(scope="module")
def qdbd_secure_connection(qdbd_settings):
    settings = _cluster_settings("native", "secure", qdbd_settings)
    with quasardb.Cluster(**settings) as conn:
        conn.purge_all(datetime.timedelta(minutes=1))
        yield conn


@pytest.fixture(scope="module")
def qdbd_connection(endpoint, native_connection, cluster_settings):
    transport, _ = endpoint
    if transport == "native":
        yield native_connection
    else:
        with quasardb.Cluster(**cluster_settings) as conn:
            yield conn


@pytest.fixture(params=["secure", "insecure"])
def qdbd_direct_connection(request):
    settings = _qdbd_settings()

    if request.param == "insecure":
        return quasardb.Node(settings.get("uri").get("insecure").replace("qdb://", ""))
    elif request.param == "secure":
        return quasardb.Node(
            settings.get("uri").get("secure").replace("qdb://", ""),
            user_name=settings.get("security").get("user_name"),
            user_private_key=settings.get("security").get("user_private_key"),
            cluster_public_key=settings.get("security").get("cluster_public_key"),
            enable_encryption=settings.get("security").get("enable_encryption"),
        )


def _random_identifier():
    return "".join(random.choice(string.ascii_lowercase) for _ in range(16))


def _random_string():
    return "".join(
        random.choice(string.ascii_uppercase + string.digits) for _ in range(16)
    )


@pytest.fixture
def random_identifier():
    return _random_identifier()


@pytest.fixture
def random_string():
    return _random_string()


@pytest.fixture
def column_name():
    return _random_identifier()


@pytest.fixture
def symbol_table_name():
    return _random_identifier()


@pytest.fixture
def tag_name():
    return _random_identifier()


@pytest.fixture
def tag_names():
    return sorted(
        [
            "".join(random.choice(string.ascii_lowercase) for _ in range(16))
            for _ in range(10)
        ]
    )


@pytest.fixture
def entry_name(random_string):
    return _random_string()


@pytest.fixture
def random_blob(random_string):
    return np.random.bytes(16)


@pytest.fixture
def random_integer():
    return random.randint(-1000000000, 1000000000)


@pytest.fixture
def random_double():
    return random.uniform(-1.0, 1.0)


def _random_timestamp(base):
    # XXX(leon): Round base to seconds, because we truncate things to milliseconds at some
    #            point, due to lacking Python support at various places.
    start = base.replace(microsecond=0)

    # 10 years in milliseconds
    max_offset = 315360000000

    return start + datetime.timedelta(milliseconds=random.randrange(max_offset))


@pytest.fixture
def random_timestamp(datetime_now_tz):
    return _random_timestamp(datetime_now_tz)


@pytest.fixture
def blob_entry(qdbd_connection, entry_name):
    return qdbd_connection.blob(entry_name)


@pytest.fixture
def string_entry(qdbd_connection, entry_name):
    return qdbd_connection.string(entry_name)


@pytest.fixture
def integer_entry(qdbd_connection, entry_name):
    return qdbd_connection.integer(entry_name)


@pytest.fixture
def double_entry(qdbd_connection, entry_name):
    return qdbd_connection.double(entry_name)


@pytest.fixture
def timestamp_entry(qdbd_connection, entry_name):
    return qdbd_connection.timestamp(entry_name)


@pytest.fixture
def table_name(entry_name):
    return entry_name


def _create_table(c, table_name):
    t = c.table(table_name)
    double_col = quasardb.ColumnInfo(quasardb.ColumnType.Double, "the_double")
    blob_col = quasardb.ColumnInfo(quasardb.ColumnType.Blob, "the_blob")
    string_col = quasardb.ColumnInfo(quasardb.ColumnType.String, "the_string")
    int64_col = quasardb.ColumnInfo(quasardb.ColumnType.Int64, "the_int64")
    ts_col = quasardb.ColumnInfo(quasardb.ColumnType.Timestamp, "the_ts")
    symbol_col = quasardb.ColumnInfo(
        quasardb.ColumnType.Symbol, "the_symbol", "symtable"
    )

    t.create([double_col, blob_col, string_col, int64_col, ts_col, symbol_col])
    return t


@pytest.fixture
def table(native_connection, entry_name):
    return _create_table(native_connection, entry_name)


@pytest.fixture
def secure_table(qdbd_secure_connection, entry_name):
    return _create_table(qdbd_secure_connection, entry_name)


@pytest.fixture
def intervals():
    start_time = np.datetime64("2017-01-01", "ns")
    return [(start_time, start_time + np.timedelta64(1, "s"))]


def create_many_intervals():
    start_time = np.datetime64("2017-01-01", "ns")
    return np.array(
        [(start_time + np.timedelta64(i, "s")) for i in range(10000)]
    ).astype("datetime64[ns]")


@pytest.fixture
def many_intervals():
    return create_many_intervals()


@pytest.fixture(params=[224, 288], ids=["row_count=224", "row_count=288"])
def row_count(request):
    yield request.param


@pytest.fixture(
    params=[56, 112, 224, 448, 896],
    ids=[
        "batch_size=56",
        "batch_size=112",
        "batch_size=224",
        "batch_size=448",
        "batch_size=896",
    ],
)
def reader_batch_size(request):
    yield request.param


# Makes it easier to "select" a row count.
def override_row_count(x):
    return pytest.mark.parametrize("row_count", [x], ids=["row_count={}".format(x)])


@pytest.fixture(
    params=[1, 2, 4, 8, 16],
    ids=["df_count=1", "df_count=2", "df_count=4", "df_count=8", "df_count=16"],
)
def df_count(request):
    yield request.param


@pytest.fixture(
    params=[
        quasardb.WriterPushMode.Fast,
        quasardb.WriterPushMode.Transactional,
        quasardb.WriterPushMode.Async,
    ],
    ids=["fast", "transactional", "async"],
)
def push_mode(request):
    yield request.param


@pytest.fixture(
    params=[1, 60, 3600, 86400],
    ids=["shard_size=1s", "shard_size=1min", "shard_size=1h", "shard_size=1d"],
)
def shard_size(request):
    import datetime

    yield datetime.timedelta(seconds=request.param)


@pytest.fixture(
    params=[1, 60, 3600, 86400, 604800, 7776000],
    ids=["ttl=1s", "ttl=1min", "ttl=1h", "ttl=1day", "ttl=1week", "ttl=90days"],
)
def ttl(request):
    import datetime

    yield datetime.timedelta(seconds=request.param)


def _sparsify(perc, xs):
    # Randomly make a bunch of elements null, we make use of Numpy's masked
    # arrays for this: keep track of a separate boolean 'mask' array, which
    # determines whether or not an item in the array is None.
    #
    # `perc` denotes the percentage of "sparsity", where 100 means no None
    # elements, and 0 means everything is None
    assert perc <= 100
    assert perc >= 0
    assert type(perc) == int

    n = len(xs)

    if perc == 0:
        # When everything is 0, don't use a masked array; it's more "intrusive"
        # if we would just literally return an array with nulls, we don't need
        # a mask here.
        return np.full(n, None)
    elif perc == 100:
        return xs

    choices = np.full(100, True)
    choices[:perc] = False

    mask = np.random.choice(a=choices, size=n)

    return ma.array(data=xs, mask=mask)


no_sparsify = [lambda x: x]


@pytest.fixture(
    params=[100, 50, 0], ids=["sparsify=none", "sparsify=partial", "sparsify=all"]
)
def sparsify(request):
    return partial(_sparsify, request.param)


# Makes it easier to "select" a sparsification mode.
#
# TODO(leon): accept array of sparsify types we accept, so that you can select e.g. ['partial', 'none']
def override_sparsify(x):
    m = {
        "none": partial(_sparsify, 100),
        "partial": partial(_sparsify, 50),
        "all": partial(_sparsify, 0),
    }

    xs = m[x]
    return pytest.mark.parametrize("sparsify", [xs], ids=[x])


def _gen_floating(n, low=-100.0, high=100.0):
    return np.random.uniform(low, high, n)


def _gen_float64(n, low=-100.0, high=100.0):
    return _gen_floating(n, low=low, high=high).astype(np.float64)


def _gen_float32(n, low=-100.0, high=100.0):
    return _gen_floating(n, low=low, high=high).astype(np.float32)


def _gen_float16(n, low=-100.0, high=100.0):
    return _gen_floating(n, low=low, high=high).astype(np.float16)


def _gen_integer(n):
    return np.random.randint(-100, 100, n)


def _gen_int64(n):
    return _gen_integer(n).astype(np.int64)


def _gen_int32(n):
    return _gen_integer(n).astype(np.int32)


def _gen_int16(n):
    return _gen_integer(n).astype(np.int16)


def _gen_string(n):
    # Slightly hacks, but for testing purposes the contents of the strings
    # being floats allows us to always cast these strings to other types as
    # well.
    return list(str(x) for x in _gen_floating(n, low=0))


def _gen_unicode_word(n):

    ###
    # XXX(leon): i have no time to fully investigate right now, but under certain environments,
    #            for some reason, this causes problems. it *may* be related to reusing memory
    #            of underlying numpy arrays or something like that, i do not know exactly, but
    #            it complains about unicode conversion errors if you generate multiple dataframes.
    #
    #            need to dig deeper, but don't have time right now. i think maybe we're reusing
    #            the same numpy array memory arenas in multiple dataframes or something like that.
    #            but as of now, 2023-09-14, i am too busy. if this ever causes problems down the
    #            road, Mea Culpa, it is my fault.

    try:
        get_char = unichr
    except NameError:
        get_char = chr

    include_ranges = [
        (0x0021, 0x0021),
        (0x0023, 0x0026),
        (0x0028, 0x007E),
        (0x00A1, 0x00AC),
        (0x00AE, 0x00FF),
        (0x0100, 0x017F),
        (0x0180, 0x024F),
        (0x2C60, 0x2C7F),
        (0x16A0, 0x16F0),
        (0x0370, 0x0377),
        (0x037A, 0x037E),
        (0x0384, 0x038A),
        (0x038C, 0x038C),
    ]

    alphabet = [
        get_char(code_point)
        for current_range in include_ranges
        for code_point in range(current_range[0], current_range[1] + 1)
    ]

    return "".join(random.choice(alphabet) for i in range(n))


def _gen_unicode(n):
    """
    Returns `n` strings of length max<n, 256>
    """

    min_word_length = 1
    max_word_length = n

    # Cap the word length at 256
    if max_word_length > 256:
        max_word_length = 256

    if max_word_length < 16:
        max_word_length = 16

    wordslengths = np.random.randint(8, 100, n)
    xs = list(
        _gen_unicode_word(random.randint(min_word_length, max_word_length))
        for i in range(n)
    )

    return np.array(xs, dtype="U")


def _gen_blob(n):
    return list(x.encode("utf-8") for x in _gen_string(n))


def _gen_datetime64(n, precision):
    start_time = np.datetime64("2017-01-01", precision)

    dt = np.dtype("datetime64[{}]".format(precision))
    return np.array([(start_time + np.timedelta64(i, "s")) for i in range(n)]).astype(
        dt
    )


def _gen_datetime64_s(n):
    return _gen_datetime64(n, "s")


def _gen_datetime64_ms(n):
    return _gen_datetime64(n, "ms")


def _gen_datetime64_ns(n):
    return _gen_datetime64(n, "ns")


def _gen_timestamp(n):
    return _gen_datetime64_ns(n)


_dtype_to_column_type = {
    np.dtype("int64"): quasardb.ColumnType.Int64,
    np.dtype("int32"): quasardb.ColumnType.Int64,
    np.dtype("int16"): quasardb.ColumnType.Int64,
    np.dtype("float64"): quasardb.ColumnType.Double,
    np.dtype("float32"): quasardb.ColumnType.Double,
    np.dtype("float16"): quasardb.ColumnType.Double,
    np.dtype("unicode"): quasardb.ColumnType.String,
    np.dtype("bytes"): quasardb.ColumnType.Blob,
    np.dtype("datetime64[ns]"): quasardb.ColumnType.Timestamp,
    np.dtype("datetime64[ms]"): quasardb.ColumnType.Timestamp,
    np.dtype("datetime64[s]"): quasardb.ColumnType.Timestamp,
}


_generators = {
    quasardb.ColumnType.Int64: {
        np.dtype("int64"): (True, _gen_int64),
        np.dtype("int32"): (True, _gen_int32),
        np.dtype("int16"): (True, _gen_int16),
    },
    quasardb.ColumnType.Double: {
        np.dtype("float64"): (True, _gen_float64),
        np.dtype("float32"): (True, _gen_float32),
        np.dtype("float16"): (False, _gen_float16),
    },
    quasardb.ColumnType.Timestamp: {
        np.dtype("datetime64[ns]"): (True, _gen_datetime64_ns),
        np.dtype("datetime64[ms]"): (False, _gen_datetime64_ms),
        np.dtype("datetime64[s]"): (False, _gen_datetime64_s),
    },
    quasardb.ColumnType.String: {
        np.dtype("unicode"): (True, _gen_unicode),
        np.dtype("object"): (False, _gen_string),
    },
    quasardb.ColumnType.Blob: {np.dtype("bytes"): (True, _gen_blob)},
}


def _cdtype_to_generator(cdtype):
    (ctype, dtype) = cdtype

    assert ctype in _generators
    assert dtype in _generators[ctype]

    (native, gen) = _generators[ctype][dtype]
    return gen


# Flatten the nested dicts of generators into a list, for easier
# processing.
all_generators = []
for ctype, m in _generators.items():
    for dtype, (native, gen) in m.items():
        all_generators.append((ctype, dtype, native, gen))


def _filter_cdtypes(fn):
    """
    Returns array of cdtypes from the generators where fn(..) yields
    true.
    """
    return [
        (ctype, dtype)
        for (ctype, dtype, native, gen) in all_generators
        if fn(ctype, dtype, native)
    ]


# Extract a list of all 'cdtypes', a List[Tuple[ctype, dtype]] from these
# gengerators.
all_cdtypes = [(ctype, dtype) for (ctype, dtype, _, _) in all_generators]

# Native 'cdtypes' is a List[Tuple[ctype, dtype]] of generators that are
# natively parsable from the C++ backend.
native_cdtypes = _filter_cdtypes(lambda ctype, dtype, native: native is True)

# Native 'cdtypes' is a List[Tuple[ctype, dtype]] of generators that need to be
# converted to another type before sending over to the C++ backend.
inferrable_cdtypes = _filter_cdtypes(lambda ctype, dtype, native: native is False)


assert set(all_cdtypes) == set([*native_cdtypes, *inferrable_cdtypes])


def _cdtype_to_param_id(cdtype):
    (ctype, dtype) = cdtype

    ctype_str = str(ctype).split(".")
    ctype_str = ctype_str[-1].lower()

    return "ctype={}-dtype={}{}".format(ctype_str, dtype.char, dtype.itemsize)


def _cdtypes_to_params(xs):
    ids = [_cdtype_to_param_id(x) for x in xs]
    return [pytest.param(cdtype, id=id_) for (cdtype, id_) in zip(xs, ids)]


gen_native_cdtype = native_cdtypes
gen_inferrable_cdtype = inferrable_cdtypes
gen_any_cdype = all_cdtypes


# Makes it easier to "select" a specific column/dtype combination, also
# ensuring the correct friendly "ids" are injected.
#
# It works by overwriting the output of 'gen_cdtype', which affects the
# entire fixture chain/tree.
def override_cdtypes(args):
    if not isinstance(args, list):
        return override_cdtypes([args])

    m = {"native": native_cdtypes, "inferrable": inferrable_cdtypes, "any": all_cdtypes}

    xs = []

    for arg in args:
        if arg in m:
            xs.extend(m[arg])
        elif isinstance(arg, np.dtype):
            xs.extend(list(_filter_cdtypes(lambda ctype, dtype, native: dtype == arg)))

    param_ids = [_cdtype_to_param_id(x) for x in xs]
    return pytest.mark.parametrize("gen_cdtype", xs, ids=param_ids)


# If anyone asks for just "any" cdtype, we're going to default to generate
# natively supported ones only
@pytest.fixture(params=native_cdtypes, ids=_cdtype_to_param_id)
def gen_cdtype(request):
    yield request.param


# We can use these to override the type of cdtype chosen down the fixture
# dependency tree. You can use `pytest.mark.parametrize(...)` in the
# test definition itself to do this.
gen_native_cdtype = native_cdtypes
gen_inferrable_cdtype = inferrable_cdtypes


def _gen_array(cdtype, sparsify, row_count):

    (ctype, dtype) = cdtype

    assert isinstance(ctype, quasardb.ColumnType)
    assert isinstance(dtype, np.dtype)

    fn = _cdtype_to_generator(cdtype)
    xs = fn(row_count)
    xs = sparsify(xs)

    if isinstance(xs, list):
        xs = np.array(xs, dtype=dtype)

    return (ctype, dtype, xs)


@pytest.fixture(params=[np.datetime64("2017-01-01", "ns")], ids=["start_date=20170101"])
def start_date(request):
    yield request.param


@pytest.fixture
def gen_array(gen_cdtype, sparsify, row_count):
    return _gen_array(gen_cdtype, sparsify, row_count)


@pytest.fixture
def gen_arrays(gen_cdtype, sparsify, row_count):
    """
    Like gen_array, but instead returns multiple arrays with the same row count, column type and data type.
    Useful if you want to test inserting multiple arrays of the same type.
    """
    column_count = 2

    (ctype1, dtype1, xs1) = _gen_array(gen_cdtype, sparsify, row_count)
    (ctype2, dtype2, xs2) = _gen_array(gen_cdtype, sparsify, row_count)

    assert ctype1 == ctype2
    assert dtype1 == dtype2

    return (ctype1, dtype1, [xs1, xs2])


def _array_with_index_and_table(
    qdbd_connection, table_name, column_name, ctype, dtype, data, start_date, row_count
):

    index = pd.Index(
        pd.date_range(start_date, periods=row_count, freq="s"), name="$timestamp"
    ).to_numpy(dtype=np.dtype("datetime64[ns]"))

    table = qdbd_connection.table(table_name)

    columns = [quasardb.ColumnInfo(ctype, column_name)]
    table.create(columns)
    return (ctype, dtype, data, index, table)


@pytest.fixture
def array_with_index_and_table(
    native_connection, table_name, column_name, gen_array, start_date, row_count
):
    (ctype, dtype, array) = gen_array

    return _array_with_index_and_table(
        native_connection,
        table_name,
        column_name,
        ctype,
        dtype,
        array,
        start_date,
        row_count,
    )


@pytest.fixture
def arrays_with_index_and_table(
    native_connection, table_name, column_name, gen_arrays, start_date, row_count
):
    (ctype, dtype, arrays) = gen_arrays

    return _array_with_index_and_table(
        native_connection,
        table_name,
        column_name,
        ctype,
        dtype,
        arrays,
        start_date,
        row_count,
    )


@pytest.fixture(
    params=["bool", "column_name", "$timestamp"],
    ids=[
        "deduplicate=True",
        "deduplicate=[$timestamp, column_name]",
        "deduplicate=[$timestamp]",
    ],
)
def deduplicate(request, column_name):
    if request.param == "bool":
        return True
    elif request.param == "column_name":
        return ["$timestamp", column_name]
    else:
        assert request.param == "$timestamp"
        return "$timestamp"


@pytest.fixture(params=["drop", "upsert"])
def deduplication_mode(request):
    return request.param


@pytest.fixture(params=["s"], ids=["frequency=s"])
def frequency(request):
    yield request.param


@pytest.fixture
def gen_index(start_date, row_count, frequency):
    return pd.Index(
        pd.date_range(start_date, periods=row_count, freq=frequency), name="$timestamp"
    )


def _do_gen_series(gen_series, index):
    (ctype, dtype, data) = gen_series
    return (ctype, dtype, pd.Series(data, index))


@pytest.fixture
def gen_series_fn(gen_array, gen_index):
    partial(_do_gen_series, gen_index)


@pytest.fixture
def gen_series(gen_array, gen_index):
    return _do_gen_series(gen_array, gen_index)


@pytest.fixture
def series_with_table(qdbd_connection, table_name, column_name, gen_series):
    (ctype, dtype, series) = gen_series

    table = qdbd_connection.table(table_name)

    columns = [quasardb.ColumnInfo(ctype, column_name)]
    table.create(columns)
    return (ctype, dtype, series, table)


def _do_gen_df(gen_array, gen_index, column_name):
    (ctype, dtype, xs) = gen_array
    idx = gen_index

    return (
        ctype,
        dtype,
        pd.DataFrame(data={column_name: np.copy(xs)}, index=np.copy(idx)),
    )


@pytest.fixture
def gen_df_fn(gen_array, gen_index, column_name):
    return partial(_do_gen_df, gen_array, gen_index, column_name)


@pytest.fixture
def gen_df(gen_array, gen_index, column_name):
    return _do_gen_df(gen_array, gen_index, column_name)


@pytest.fixture
def df_with_table(native_connection, table_name, column_name, gen_df):
    (ctype, dtype, df) = gen_df

    table = native_connection.table(table_name)

    columns = [quasardb.ColumnInfo(ctype, column_name)]
    table.create(columns)
    return (ctype, dtype, df, table)


@pytest.fixture
def dfs_with_tables(qdbd_connection, table_name, column_name, df_count, gen_df_fn):

    ret = []

    for i in range(0, df_count):
        table_name_ = "{}{}".format(table_name, i)

        (ctype, dtype, df) = gen_df_fn()

        table = qdbd_connection.table(table_name_)
        columns = [quasardb.ColumnInfo(ctype, column_name)]
        table.create(columns)

        ret.append((ctype, dtype, df, table))

    return ret


@pytest.fixture(
    params=[
        quasardb.ColumnType.Int64,
        quasardb.ColumnType.Double,
        quasardb.ColumnType.Blob,
        quasardb.ColumnType.String,
        quasardb.ColumnType.Timestamp,
        quasardb.ColumnType.Symbol,
    ],
    ids=["int64", "double", "blob", "string", "timestamp", "symbol"],
)
def column_type(request):
    param = request.param
    yield param


timedelta_min = datetime.timedelta(minutes=5)
timedelta_max = datetime.timedelta(days=7)
timedelta_delta = timedelta_max - timedelta_min
timedelta_exp = 2
timedeltas = list()
offset = 1


def jitter(n, low=0.9, high=1.1):
    # Jittering helps randomize the values a bit, and also ensure we're
    # getting microseconds and the likes.
    return n * random.uniform(low, high)


while offset < timedelta_delta.total_seconds():
    timedeltas.append(timedelta_min + datetime.timedelta(seconds=offset))
    offset *= int(jitter(timedelta_exp))


@pytest.fixture(
    params=timedeltas,
    ids=["delta={}s".format(int(x.total_seconds())) for x in timedeltas],
)
def timedelta(request):
    return request.param


@pytest.fixture(params=[datetime.timezone.utc], ids=["utc"])
def timezone(request):
    yield request.param


@pytest.fixture
def datetime_utcnow():
    return datetime.datetime.utcnow()


@pytest.fixture
def datetime_now():
    return datetime.datetime.now()


@pytest.fixture
def datetime_now_tz(timezone):
    return datetime.datetime.now(tz=timezone)


@pytest.fixture(params=["now_without_tz", "now_with_local_tz", "now_with_utc_tz"])
def datetime_(request):
    x = None
    if request.param == "now_without_tz":
        # Just calling `now()` yields a "bare" datetime, which is _implied_ to be
        # local time (but not guaranteed). Specifically, `utcnow()` also creates
        # a bare datetime but instead reflects UTC time, but using this method
        # is actively discouraged in favor of `now(tz=timezone.utc)`.
        x = datetime.datetime.now()
    elif request.param == "now_with_utc_tz":
        x = datetime.datetime.now(tz=datetime.timezone.utc)
    elif request.param == "now_with_local_tz":
        # This is a bit of a trick, but just calling `astimezone()` without arguments
        # reinterprets a "bare" datetime as local time
        x = datetime.datetime.now().astimezone()
    else:
        raise RuntimeError("unrecognized: " + request.param)

    return x - datetime.timedelta(microseconds=x.microsecond)


@pytest.fixture(params=[qdbpd.write_dataframe])
def qdbpd_write_fn(request):
    yield request.param


@pytest.fixture(params=[qdbpd.write_dataframes])
def qdbpd_writes_fn(request):
    yield request.param


def _query_style_numpy(conn, query):
    return qdbpd.query(conn, query, numpy=True)


def _query_style_regular(conn, query):
    return qdbpd.query(conn, query, numpy=False)


query_fns = {"query_numpy": _query_style_numpy, "query_regular": _query_style_regular}


@pytest.fixture(params=["query_numpy", "query_regular"])
def qdbpd_query_fn(request):
    yield query_fns[request.param]


@pytest.fixture
def column_info(column_name, column_type, symbol_table_name):
    if column_type == quasardb.ColumnType.Symbol:
        return quasardb.ColumnInfo(column_type, column_name, symbol_table_name)

    return quasardb.ColumnInfo(column_type, column_name)


@pytest.fixture
def table_1col(qdbd_connection, table_name, column_info):
    t = qdbd_connection.ts(table_name)
    t.create([column_info])
    return t


###
# Retry-related fixtures, including failure mocks
#


@pytest.fixture(
    params=[0, 1, 2, 4],
    ids=["retry_count=0", "retry_count=1", "retry_count=2", "retry_count=4"],
)
def retry_count(request):
    return request.param


@pytest.fixture(
    params=[
        datetime.timedelta(milliseconds=500),
        datetime.timedelta(seconds=1),
        datetime.timedelta(seconds=3),
    ],
    ids=["retry_delay=500ms", "retry_delay=1s", "retry_delay=3s"],
)
def retry_delay(request):
    return request.param


@pytest.fixture(
    params=[1, 2, 4], ids=["retry_exponent=1", "retry_exponent=2", "retry_exponent=4"]
)
def retry_exponent(request):
    return request.param


@pytest.fixture
def retry_options(retry_count, retry_delay, retry_exponent):
    return quasardb.RetryOptions(
        retries=retry_count, delay=retry_delay, exponent=retry_exponent
    )


@pytest.fixture(
    params=[0, 1, 2], ids=["failure_count=0", "failure_count=1", "failure_count=2"]
)
def mock_failure_count(request):
    return request.param


@pytest.fixture
def mock_failure_options(mock_failure_count):
    return quasardb.MockFailureOptions(failures=mock_failure_count)


@pytest.fixture
def rest_connection(cluster_settings):
    with quasardb.Cluster(**cluster_settings) as conn:
        yield conn


@pytest.fixture
def async_rest_connection(cluster_settings):
    """Leave entry and closure to the test so both run on its event loop."""
    return quasardb.AsyncRestCluster(**cluster_settings)
