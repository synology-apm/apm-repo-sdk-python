"""``Node.handle`` types of a VM/PC/PS version's ``BackupView``. ``units/device.py``
(VM) and ``units/device_pcps.py`` (PC/PS listing) each build nodes carrying one, and
``DeviceProvider``'s ``children()``/``unit()`` dispatch on its class.
"""

from __future__ import annotations

import dataclasses


@dataclasses.dataclass(frozen=True, slots=True)
class DeviceRoot:
    """A VM version's "Devices" root."""


@dataclasses.dataclass(frozen=True, slots=True)
class PcpsRoot:
    """A PC/PS version's "Disks" root."""


@dataclasses.dataclass(frozen=True, slots=True)
class Device:
    """One VM device, listing its objects."""

    config_device_id: int


@dataclasses.dataclass(frozen=True, slots=True)
class VmObject:
    """One VM object: a dedup disk image (``dedup_object``) or a plain
    sidecar file under the version's ``copy_meta_file`` directory."""

    object_id: int
    data_format: int | None
    file_path: str
    src_file_path: str
    dedup_object: bool
    unsupported: bool
    """A dedup object in a data format this SDK refuses (a CBT chain)."""


@dataclasses.dataclass(frozen=True, slots=True)
class PcpsFragment:
    """One registered fragment of a PC/PS disk; ``file_size`` is ``None``
    when ``file_meta.file_size`` is NULL."""

    fid: int
    src_file_path: str
    file_size: int | None


@dataclasses.dataclass(frozen=True, slots=True)
class PcpsDisk:
    """One PC/PS disk, assembled from its fragments when opened."""

    disk_uuid: str
    disk_index: str
    fragments: tuple[PcpsFragment, ...]
