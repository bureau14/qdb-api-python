import re
import pytest
import conftest
import quasardb
import quasardb.pool as pool
import quasardb.table_cache as table_cache


@conftest.override_cluster_endpoints()
def test_can_create_pool(cluster_settings):
    # Basic test whether whether we can create a new pool

    with pool.SingletonPool(**cluster_settings) as p:
        pass


@conftest.override_cluster_endpoints()
def test_can_acquire_connection(cluster_settings):
    # Basic test whether whether we can acquire a new connection

    with pool.SingletonPool(**cluster_settings) as p:
        with p.connect() as conn:
            pass


@conftest.override_cluster_endpoints()
def test_releases_connection_in_with_block(cluster_settings):
    # Tests whether pool.release() is invoked with a connection after a `with` block,
    # rather than actually closing a connection

    the_conn = None

    with pool.SingletonPool(**cluster_settings) as p:
        with p.connect() as conn:
            the_conn = conn
            assert the_conn.is_open() is True

        assert the_conn.is_open() is True


@conftest.override_cluster_endpoints()
def test_cleans_connections_after_pool_close(cluster_settings):
    # Verifies whether a pool cleans up all connections after it is closed

    the_conn = None

    with pool.SingletonPool(**cluster_settings) as p:
        with p.connect() as conn:
            the_conn = conn
            assert the_conn.is_open() is True

        assert the_conn.is_open() is True

    assert the_conn.is_open() is False


def test_use_acquired_connection(entry_name):
    # Ensures the connection returned by `pool.connect()` is actually a usable
    # QuasarDB connection. It's relevant because we extend the connection class
    # for our SingletonPool.

    with pool.SingletonPool(uri="qdb://127.0.0.1:2836") as p:
        with p.connect() as conn:
            conn.integer(entry_name).put(1234)
            assert conn.integer(entry_name).get() == 1234


def test_uninitialized_singleton():
    # Tests whether an error is thrown if we use the singleton without initialization
    with pytest.raises(AssertionError, match=r"Global connection pool uninitialized"):
        print("pool.instance() = {}".format(pool.instance()))


def test_singleton():
    pool.initialize(uri="qdb://127.0.0.1:2836")
    assert isinstance(pool.instance(), pool.SingletonPool)


def test_singleton_checks_type():
    # Tests whether an error is thrown if we initialize the pool with an incorrect
    # arg.
    with pytest.raises(TypeError):
        pool.initialize("Foo")


@pool.with_conn()
def _test_default_decorator_impl(conn):
    # Default decorator just inserts the pool as the first arg
    return conn


def test_default_decorator():
    assert isinstance(_test_default_decorator_impl(), pool.SessionWrapper)


@pool.with_conn(arg="foo")
def _test_kwargs_decorator_impl(entry_name, foo):
    # We can use arg= to specify a specific kwarg that should be used
    return foo


def test_kwarg_decorator(entry_name):
    assert isinstance(_test_kwargs_decorator_impl(entry_name), pool.SessionWrapper)


@pool.with_conn(arg=1)
def _test_positional_args_decorator_impl(entry_name, conn, another_entry_name):
    # We expect the pool to be injected at exactly position 1
    return conn


def test_positional_args_decorator(entry_name):
    assert isinstance(
        _test_positional_args_decorator_impl(entry_name, entry_name),
        pool.SessionWrapper,
    )


@conftest.override_cluster_endpoints(transports=("rest-http",), security=("secure",))
def test_pooled_rest_connection_ignores_cached_native_table(
    cluster_settings, native_connection, table_name
):
    table = native_connection.table(table_name)
    table.create([quasardb.ColumnInfo(quasardb.ColumnType.Int64, "n")])
    table_cache.store(table)
    with pool.SingletonPool(**cluster_settings) as p:
        with p.connect() as conn:
            handle = table_cache.lookup(table_name, conn)
            assert handle is not table
            assert table_cache.resolve(handle, conn) is handle
            assert handle.list_columns()[0].name == "n"
    assert table_cache.lookup(table_name, native_connection) is table
