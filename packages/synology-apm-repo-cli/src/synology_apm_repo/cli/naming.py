"""Display-name and per-``Node`` helpers shared by ``ls``/``tree``/``find``, so their outputs
can't disagree on the same catalog/workload/version/node: a node's ``--json`` entry
(``node_json``, ``note_json``) and its human-readable line (``node_line``, ``note_line``),
each from the ``Node`` and ``presentation``.
"""

from __future__ import annotations

import dataclasses
from typing import assert_never

from synology_apm_repo.sdk import (
    Access,
    Catalog,
    DiskImage,
    DiskUnreadable,
    FolderNote,
    Incomplete,
    IndexUnreadable,
    Link,
    MissingFragments,
    MissingObjects,
    Node,
    NodeRef,
    NoFileSystems,
    RawChatId,
    Readable,
    Repository,
    Unavailable,
    Unreadable,
    Version,
    VolumeFacts,
    VolumeReadable,
    VolumeState,
    Workload,
    disambiguate_catalogs,
    disambiguate_versions,
    disambiguate_workloads,
    node_kind_label,
)
from synology_apm_repo.sdk.presentation import NOTE_ICON, format_bytes, safe, visible
from synology_apm_repo.sdk.presentation.wording import access_suffix, incomplete_text, note_text, volume_lines


def display_ref(node: Node, fs_path: str) -> str:
    """``node.ref`` with its repo path replaced by the ``fs_path`` the
    command was given, so the printed ref works as a CLI argument from the
    same working directory (``node.ref.repo_path`` is the store-relative
    ``layout.repo_root``)."""
    return str(dataclasses.replace(node.ref, repo_path=fs_path))


async def named_catalogs(repo: Repository) -> list[tuple[str, Catalog]]:
    """Every catalog in ``repo``, paired with its disambiguated display name."""
    catalogs = await repo.catalogs()
    return list(zip(disambiguate_catalogs(catalogs), catalogs, strict=True))


async def named_workloads(catalog: Catalog) -> list[tuple[str, Workload]]:
    """Same idea as ``named_catalogs``, one level down."""
    workloads = await catalog.workloads()
    return list(zip(disambiguate_workloads(workloads), workloads, strict=True))


async def named_versions(catalog: Catalog, workload: Workload) -> list[tuple[str, Version]]:
    """Same idea as ``named_catalogs``, for a workload's versions."""
    versions = await catalog.versions(workload)
    return list(zip(disambiguate_versions(versions), versions, strict=True))


def _ref_text(ref: NodeRef, fs_path: str) -> str:
    """``ref`` with its repo path replaced by ``fs_path`` (``display_ref``)."""
    return str(dataclasses.replace(ref, repo_path=fs_path))


def _access_json(access: Access) -> dict[str, str]:
    match access:
        case Readable():
            return {"state": "readable"}
        case Unavailable(reason=reason):
            return {"state": "unavailable", "why": reason.value}
        case other:
            assert_never(other)


def _incomplete_json(incomplete: Incomplete) -> dict[str, object]:
    match incomplete:
        case MissingFragments(missing=missing, total=total):
            return {"kind": "missing_fragments", "missing": missing, "total": total}
        case RawChatId(why=why):
            return {"kind": "raw_chat_id", "why": why.value}
        case other:
            assert_never(other)


def _volume_state_json(state: VolumeState) -> dict[str, str]:
    match state:
        case VolumeReadable(readability=readability):
            return {"state": "readable", "readability": readability.value}
        case Unreadable() as why:
            return {"state": "unreadable", "why": why.value}
        case other:
            assert_never(other)


def _disk_json(disk: DiskImage, fs_path: str | None) -> dict[str, str]:
    payload = {"name": disk.name}
    if fs_path is not None:
        payload["ref"] = _ref_text(disk.ref, fs_path)
    return payload


def _volume_json(facts: VolumeFacts, fs_path: str | None) -> dict[str, object]:
    payload: dict[str, object] = {"key": facts.key, "state": _volume_state_json(facts.state)}
    if facts.fs is not None:
        payload["fs"] = facts.fs
    if facts.label is not None:
        payload["label"] = facts.label
    payload["disks"] = [_disk_json(disk, fs_path) for disk in facts.disks]
    if facts.container is not None:
        payload["container"] = {"kind": facts.container.kind, "name": facts.container.name}
    return payload


def node_json(node: Node, *, fs_path: str | None) -> dict[str, object]:
    """``node`` as one ``--json`` entry (the CLI README's "JSON" section): ``name``,
    ``kind``, ``size``, ``access``, and those of ``ref`` (given ``fs_path``, under
    ``--ref``), ``incomplete``, ``link_target`` and ``volume`` that apply."""
    payload: dict[str, object] = {"name": node.name, "kind": node_kind_label(node), "size": node.size}
    if fs_path is not None:
        payload["ref"] = display_ref(node, fs_path)
    payload["access"] = _access_json(node.access)
    if node.incomplete is not None:
        payload["incomplete"] = _incomplete_json(node.incomplete)
    match node.of:
        case Link(target=target):
            payload["link_target"] = target
        case VolumeFacts() as facts:
            payload["volume"] = _volume_json(facts, fs_path)
        case None:
            pass
        case other:
            assert_never(other)
    return payload


def note_json(note: FolderNote, *, fs_path: str | None) -> dict[str, object]:
    """A folder's note as one ``--json`` entry of ``notes``: its ``kind`` and what it
    carries."""
    match note:
        case DiskUnreadable(disk=disk, problem=problem):
            return {"kind": "disk_unreadable", "disk": _disk_json(disk, fs_path), "problem": problem.value}
        case NoFileSystems():
            return {"kind": "no_file_systems"}
        case MissingObjects(count=count):
            return {"kind": "missing_objects", "count": count}
        case IndexUnreadable():
            return {"kind": "index_unreadable"}
        case other:
            assert_never(other)


def _volume_part(label: str, value: str) -> str:
    """One of a volume's ``volume_lines`` in a listing line: a disk or container after
    its label (``on Disk 1``), the rest as they are."""
    return f"{label} {value}" if label in ("on", "in") else value


def node_note(node: Node, *, verbose: bool) -> str:
    """What a human-readable line shows after a node's name and size: a symlink's
    ``-> target``, or a volume's file system and state, and under ``verbose`` the disk
    images and container it is on; what is incomplete; ``""`` when none applies."""
    parts: list[str] = []
    match node.of:
        case Link(target=target):
            parts.append(f"-> {visible(target)}")
        case VolumeFacts() as facts:
            lines = dict(volume_lines(facts))
            labels = ("file system", "state", "on", "in") if verbose else ("file system", "state")
            parts.extend(_volume_part(label, lines[label]) for label in labels if label in lines)
    if node.incomplete is not None:
        parts.append(f"incomplete: {incomplete_text(node.incomplete)}")
    return ", ".join(parts)


def node_line(node: Node, *, fs_path: str | None, verbose: bool) -> str:
    """``node``'s human-readable listing line (Rich markup): its name, then
    ``node_suffix``."""
    return f"{safe(visible(node.name))}{node_suffix(node, fs_path=fs_path, verbose=verbose)}"


def node_suffix(node: Node, *, fs_path: str | None, verbose: bool, with_size: bool = True) -> str:
    """What a human-readable listing line shows after a node's name (Rich markup): its
    size (``with_size``), note, ref (given ``fs_path``, under ``--ref``/``--verbose``),
    then the icon of what its content lacks, which shows by default as user-facing
    backup-completeness information (ARCHITECTURE.md's Presentation section)."""
    size = f" ({format_bytes(node.size)})" if with_size and node.size is not None else ""
    note = node_note(node, verbose=verbose)
    note_suffix = f"  [dim]{safe(note)}[/dim]" if note else ""
    ref_suffix = f"  [dim]{safe(display_ref(node, fs_path))}[/dim]" if fs_path is not None else ""
    return f"{size}{note_suffix}{ref_suffix}{access_suffix(node.access)}"


def note_line(note: FolderNote) -> str:
    """A folder's note as a human-readable line (Rich markup), after its entries."""
    return f"[yellow]{NOTE_ICON} {safe(note_text(note))}[/yellow]"
