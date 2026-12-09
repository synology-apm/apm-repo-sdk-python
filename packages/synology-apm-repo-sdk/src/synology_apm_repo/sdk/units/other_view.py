"""What a ref names in its version's other view (``OtherViewMatch``), when it names
nothing in its own: ``VersionViews.locate`` returns one as ``Elsewhere``, and
``presentation.wording.other_view_message`` words it."""

from __future__ import annotations

import dataclasses

from .node_ref import NodeRef


@dataclasses.dataclass(frozen=True, slots=True)
class DiskImageMatch:
    """A ``BrowseView`` ref that goes through a disk image among the version's backup items.

    Attributes:
        image: The disk image's ref (``BackupView``).
        version: The version's ref, in the view of the ref looked for.
        volumes: The volumes living on the image (``BrowseView`` refs), in order.
    """

    image: NodeRef
    version: NodeRef
    volumes: tuple[NodeRef, ...] = ()

    @property
    def found(self) -> NodeRef:
        """The ref to go to in the other view, ``image``."""
        return self.image


@dataclasses.dataclass(frozen=True, slots=True)
class BackupItemMatch:
    """A ``BrowseView`` ref naming a backup item other than a disk image.

    Attributes:
        item: The backup item's ref (``BackupView``).
        version: The version's ref, in the view of the ref looked for.
    """

    item: NodeRef
    version: NodeRef

    @property
    def found(self) -> NodeRef:
        """The ref to go to in the other view, ``item``."""
        return self.item


@dataclasses.dataclass(frozen=True, slots=True)
class VolumePathMatch:
    """A ``BackupView`` ref naming a place in the version's volumes.

    Attributes:
        place: The place's ref (``BrowseView``).
        version: The version's ref, in the view of the ref looked for.
    """

    place: NodeRef
    version: NodeRef

    @property
    def found(self) -> NodeRef:
        """The ref to go to in the other view, ``place``."""
        return self.place


type OtherViewMatch = DiskImageMatch | BackupItemMatch | VolumePathMatch
"""What a ref names in its version's other view; every ref in it has the form (human or
canonical) of the ref looked for."""
