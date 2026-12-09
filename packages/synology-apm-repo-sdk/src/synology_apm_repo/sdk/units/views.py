"""How a version's content is read: the ``View`` a ``NodeRef`` carries.

A version of disks (VM, PC, PS) reads two ways: ``BrowseView``, the files inside the
volumes of its disks, and ``BackupView``, the backup's own items (disk images, a VM's
configuration files). The same ref segments name different nodes in each, so the view is
part of what a ref names. Any other version reads the same in both; a SaaS version also
reads as its object index (``ObjectIndexView``).
"""

from __future__ import annotations

import dataclasses


@dataclasses.dataclass(frozen=True, slots=True)
class BrowseView:
    """The default view: the files inside a version's volumes for a version of disks,
    the decoded items for any other."""


@dataclasses.dataclass(frozen=True, slots=True)
class BackupView:
    """The backup's own items: a version of disks' disk images and configuration
    files; any other version reads as in ``BrowseView``."""


@dataclasses.dataclass(frozen=True, slots=True)
class ObjectIndexView:
    """A SaaS version's object-name index listed as it is stored, with no
    application-layer decoding: a diagnostic view exposing internal names and object
    ids.

    Attributes:
        object_db_id: List this ObjectDB's objects by id
            (``"<streamUuid>_<offset>_<length>"``) instead of the index's named entries.
    """

    object_db_id: str | None = None


type View = BrowseView | BackupView | ObjectIndexView
"""How a ref reads its version, as ``BrowseView``, ``BackupView`` or ``ObjectIndexView``."""
