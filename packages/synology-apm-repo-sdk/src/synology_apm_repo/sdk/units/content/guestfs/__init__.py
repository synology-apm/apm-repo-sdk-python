"""The file systems inside a version's disk images, read with fs-inspect (the
``synology-fs-inspect`` package): every disk of a version opened as one disk set
(``VersionVolumes``), so volumes spanning disks (LVM, md, LDM, ZFS) are found; its volumes
named and ordered from the disks alone (fs-inspect's catalog); folders, subfolders first
then by entry id, within a byte budget (``FolderCache``); a guest file as content
(``GuestFile``), its folder's small files read ahead together once a second one is read;
the disks and volumes verified through fs-inspect's own checks (``verify_guest``).

fs-inspect reads a disk through its ``ContentSource`` (``disk_source``) from threads of
its own, each read a coroutine on the caller's event loop; every fs-inspect call runs on
its own thread pool, never asyncio's default executor, so the two never wait on each
other.
"""

from __future__ import annotations

from ._errors import error_of, sdk_error
from ._file import GuestFile
from ._listing import LISTED, Folder, FolderCache
from ._source import disk_source
from ._verify import verify_guest
from ._volumes import GuestVolume, OpenDisks, VersionCatalog, VersionVolumes, unreadable

__all__ = [
    "LISTED",
    "Folder",
    "FolderCache",
    "GuestFile",
    "GuestVolume",
    "OpenDisks",
    "VersionCatalog",
    "VersionVolumes",
    "disk_source",
    "error_of",
    "sdk_error",
    "unreadable",
    "verify_guest",
]
