"""How an item is opened for an export: for a disk image, whether the blocks its guest
file systems do not use count as data (``Unused``), and what the opening came to
(``OpenedItem``)."""

from __future__ import annotations

import dataclasses
import enum

from ..errors import ApmRepoError
from .base import RestorableUnit


class Unused(enum.Enum):
    """Whether a disk's blocks that no guest file system uses count as its data.

    Attributes:
        OMIT: They do not: the disk's data is what the backup holds within the blocks its
            file systems use (fs-inspect's map of the disk; what it cannot read counts as
            used). Deleted files' old contents and the files a map leaves out (the page
            file, the hibernation file, the shadow-copy area) are not restored; an export
            leaves them as holes or writes zeros there (``Holes``).
        KEEP: They do: every block the backup holds is restored, old contents included.
    """

    OMIT = "omit"
    KEEP = "keep"


@dataclasses.dataclass(frozen=True, slots=True)
class DiskReadOptions:
    """How a disk image is read for an export (``UnitProvider.open_for_export``).

    Attributes:
        unused: Whether unused blocks count as data (default: they do not).
    """

    unused: Unused = Unused.OMIT


@dataclasses.dataclass(frozen=True, slots=True)
class OpenedItem:
    """An item opened for an export (``UnitProvider.open_for_export``).

    Attributes:
        unit: The item, whose content reads as ``unused`` says.
        unused: For a disk image, what was applied: ``KEEP`` when asked for, or when
            ``OMIT`` could not be (``fallback`` says why); ``None`` for any other item.
        fallback: Why a disk image is read whole although ``OMIT`` was asked for: what
            its file systems use could not be told (a disk set fs-inspect cannot
            interpret). ``None`` when it is read as asked.
    """

    unit: RestorableUnit
    unused: Unused | None = None
    fallback: ApmRepoError | None = None
