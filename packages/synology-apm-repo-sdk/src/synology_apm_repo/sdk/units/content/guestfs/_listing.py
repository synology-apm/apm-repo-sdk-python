"""``FolderCache``: guest folders' listings, in listing order, kept within a byte budget."""

from __future__ import annotations

import asyncio
import dataclasses
from array import array
from collections import OrderedDict

import fs_inspect as fi
from fs_inspect.aio import default_runner

from ._errors import sdk_error
from ._volumes import GuestVolume

#: What the folders of one version's volumes may hold together, in bytes.
FOLDERS_BUDGET = 64 << 20

#: How a guest entry is read, listed, looked up or walked alike: its entry stat (the
#: directory's copy on FAT, exFAT and NTFS, where NTFS's may lag its record) and its link target.
LISTED = fi.DirOptions(want=fi.Want.LINK, entry_stat=True)

type _Key = tuple[str, fi.NodeId]


@dataclasses.dataclass(frozen=True, slots=True)
class Folder:
    """One guest folder's entries.

    Attributes:
        listing: Its entries with entry stats and link targets, in the volume's order (held on the
            fs-inspect side); ``listing.find`` finds an entry by its id (``fs_inspect.Listed.id``).
        order: The listing's indices in listing order: folders first, then by entry id.
        nbytes: What it weighs, for the cache's budget.
    """

    listing: fi.Listing
    order: array[int]
    nbytes: int

    @classmethod
    async def of(cls, listing: fi.Listing) -> Folder:
        """``listing`` ordered (folders first, then by entry id) on fs-inspect's threads."""
        order = await default_runner().run(listing.order, fi.DirOrder.DIRS_FIRST)
        return cls(listing, array("I", order), listing.memory_bytes + 4 * len(order))


class FolderCache:
    """Folders by volume and folder node, the least recently used dropped past ``budget``
    bytes; concurrent first listings of a folder share one."""

    def __init__(self, budget: int = FOLDERS_BUDGET) -> None:
        self._budget = budget
        self._held = 0
        self._folders: OrderedDict[_Key, Folder] = OrderedDict()
        self._inflight: dict[_Key, asyncio.Future[Folder]] = {}

    @property
    def held_bytes(self) -> int:
        """The bytes the folders held weigh."""
        return self._held

    async def get(self, volume: GuestVolume, folder: fi.NodeId, path: str) -> Folder:
        """Folder ``folder`` (at guest ``path``) of ``volume``.

        Raises:
            NotFoundError: There is no such folder.
            InvalidArgumentError: It is not a folder.
            DataCorruptError: Its structures are damaged.
        """
        key = (volume.id, folder)
        found = self._folders.get(key)
        if found is not None:
            self._folders.move_to_end(key)
            return found
        pending = self._inflight.get(key)
        if pending is None:
            pending = asyncio.ensure_future(self._list(volume, folder, path))
            self._inflight[key] = pending
            pending.add_done_callback(lambda _: self._inflight.pop(key, None))
        found = await asyncio.shield(pending)
        if key not in self._folders:
            self._folders[key] = found
            self._held += found.nbytes
            while self._held > self._budget and len(self._folders) > 1:
                _, dropped = self._folders.popitem(last=False)
                self._held -= dropped.nbytes
        return found

    def held(self, volume: GuestVolume, folder: fi.NodeId) -> Folder | None:
        """Folder ``folder`` of ``volume`` when held, without listing it."""
        return self._folders.get((volume.id, folder))

    async def _list(self, volume: GuestVolume, folder: fi.NodeId, path: str) -> Folder:
        try:
            listing = await volume.fs.dir(folder, LISTED).collect()
        except fi.FsInspectError as exc:
            raise sdk_error(exc, path) from exc
        return await Folder.of(listing)

    def clear(self) -> None:
        """Drop every folder."""
        self._folders.clear()
        self._held = 0
