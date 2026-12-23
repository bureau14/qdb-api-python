from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Dict, Optional, Union

from quasardb.pool import unwrap
from quasardb.quasardb import Cluster, Table
from quasardb.typing import ClusterConnection

if TYPE_CHECKING:
    from quasardb.rest import RestTable

logger = logging.getLogger("quasardb.table_cache")

_cache: Dict[str, Table] = {}


def clear() -> None:
    global _cache
    logger.info("Clearing table cache")
    _cache = {}


def exists(table_name: str) -> bool:
    """
    Returns true if table already exists in table cache.
    """
    return table_name in _cache


def store(table: Table, table_name: Optional[str] = None) -> Table:
    """
    Stores a table into the cache. Ensures metadata is retrieved. This is useful if you want
    to retrieve all table metadata at the beginning of a process, to avoid doing expensive
    lookups in undesired code paths.

    Returns a reference to the table being stored.
    """
    if table_name is None:
        table_name = table.get_name()

    if exists(table_name):
        logger.warning("Table already in cache, overwriting: %s", table_name)

    logger.debug("Caching table %s", table_name)
    _cache[table_name] = table

    table.retrieve_metadata()

    return table


def lookup(table_name: str, conn: ClusterConnection) -> Union[Table, RestTable]:
    """
    Retrieves a native table from _cache if it already exists. If it does not
    exist, looks up the table from `conn` and puts it in the cache.
    """
    conn = unwrap(conn)
    if not isinstance(conn, Cluster):
        # Native store() eagerly retrieves metadata. REST handles load their schema
        # on first use and belong to the connection that fetches it.
        return conn.table(table_name)
    if exists(table_name):
        return _cache[table_name]

    logger.debug("table %s not yet found, looking up", table_name)
    table = conn.table(table_name)

    return store(table, table_name)


def resolve(
    table: Union[str, Table, RestTable], conn: ClusterConnection
) -> Union[Table, RestTable]:
    """Resolve a table on the connection that will write it."""
    if isinstance(table, str):
        return lookup(table, conn)

    conn = unwrap(conn)
    if isinstance(table, Table):
        reuse = isinstance(conn, Cluster)
    else:
        reuse = table._cluster is conn
    if reuse:
        return table
    # Foreign handles name the destination. Fetch its schema on the writing connection.
    return conn.table(table.get_name())
