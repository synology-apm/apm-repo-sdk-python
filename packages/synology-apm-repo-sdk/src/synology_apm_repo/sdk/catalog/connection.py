"""``Connection``: one backup source (a ``db/connection_config`` row), and
``connections()``, a plain SQLite read that never touches Pool or
Composition.

``workload_config`` has no ``connection_config_id`` column: a workload
belongs to a connection through ``copy_target_version``, the only table
holding both ids.
"""

from __future__ import annotations

import asyncio
import dataclasses

from ..dedup.repository import DedupRepo
from ..errors import NotFoundError
from ..identifiers import ConnectionConfigId, ConnectionId, WorkloadId
from ..storage.base import list_names
from ..storage.layout import RepoKind
from ..storage.table import Column, Table, as_int, as_str, sql_placeholders


@dataclasses.dataclass(frozen=True, slots=True)
class Connection:
    """One backup source: a ``db/connection_config`` row, i.e. a distinct
    originating APM this repository has received Copy data from.

    Attributes:
        connection_config_id: The row's id, local to this catalog's database.
        connection_id: The source's own id, as named in link records.
        display_name: The source's name from its link record (FORMAT-SPEC.md:
            Connections), or ``connection_id``
            when none matches.
    """

    connection_config_id: ConnectionConfigId
    connection_id: ConnectionId
    display_name: str


_CONNECTION_CONFIG_COLUMNS = [Column("connection_config_id"), Column("connection_id")]


async def connections(repo: DedupRepo) -> list[Connection]:
    """Every backup source in ``repo``, sorted by ``display_name``
    (case-insensitive); ``connection_config`` has no time field to sort by.
    """
    config_db, display_name_candidates = await asyncio.gather(
        repo.db("connection_config"), _connection_display_name_candidates(repo)
    )
    table = await Table.create(config_db, "connection_config", _CONNECTION_CONFIG_COLUMNS)
    result = []
    async for row in table.select():
        connection_id = as_str(row["connection_id"])
        result.append(
            Connection(
                connection_config_id=ConnectionConfigId(as_int(row["connection_config_id"])),
                connection_id=ConnectionId(connection_id),
                display_name=_connection_display_name(display_name_candidates, connection_id),
            )
        )
    result.sort(key=lambda connection: connection.display_name.casefold())
    return result


async def workload_ids_by_connection(
    repo: DedupRepo, connection_config_ids: list[ConnectionConfigId]
) -> dict[ConnectionConfigId, list[WorkloadId]]:
    """Each connection's workload ids, through ``copy_target_version``, in
    one query; a connection with none is absent."""
    if not connection_config_ids:
        return {}
    placeholders = sql_placeholders(len(connection_config_ids))
    conn = await repo.db("copy_target_version")
    cursor = await conn.execute(
        "SELECT DISTINCT connection_config_id, workload_id FROM copy_target_version "
        f"WHERE connection_config_id IN ({placeholders})",
        connection_config_ids,
    )
    rows = await cursor.fetchall()
    result: dict[ConnectionConfigId, list[WorkloadId]] = {}
    for connection_config_id, workload_id in rows:
        result.setdefault(ConnectionConfigId(as_int(connection_config_id)), []).append(WorkloadId(workload_id))
    return result


async def _connection_display_name_candidates(repo: DedupRepo) -> list[str]:
    """Every link name in the repository (``vault_link_key`` rows, or the
    object-storage ``link/`` directory), for ``_connection_display_name``
    to match against."""
    if repo.layout.kind is RepoKind.VAULT:
        try:
            conn = await repo.db("vault_link_key")
            cursor = await conn.execute("SELECT key FROM vault_link_key")
            return [row[0] for row in await cursor.fetchall()]
        except NotFoundError:
            return []
    if repo.layout.key_root is not None:
        try:
            return await list_names(repo.store, f"{repo.layout.key_root}/link")
        except NotFoundError:
            return []
    return []


def _connection_display_name(candidates: list[str], connection_id: str) -> str:
    """The name part of ``connection_id``'s ``<connection_id>_<x>_<name>``
    entry in ``candidates``, else ``connection_id`` itself."""
    prefix = f"{connection_id}_"
    match = next((c for c in candidates if c.startswith(prefix)), None)
    if match is None:
        return connection_id
    parts = match.split("_", 2)
    return parts[2] if len(parts) >= 3 else connection_id
