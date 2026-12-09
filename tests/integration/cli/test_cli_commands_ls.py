"""Regression tests for ``synology-apm-repo-cli ls``. With ``--profile``
supplying the store, a ref's ``fs_path`` half is empty, so every ref is
written ``#<fragment>``. Human-ref resolution is covered synthetically by
``tests/unit/cli/test_cli_commands_tree.py`` and ``tests/unit/sdk/test_units_node_ref.py``.

Fixture: ``cli_ls_vault_plain.json.gz``, recorded against ``vault-plain``; it holds
the disk image reads listing the VM version's volumes takes.
"""

from __future__ import annotations

import json
from collections.abc import Callable

import pytest

from support.cli import invoke
from support.recording.sample_constants import VAULT_PLAIN_VM_REF, VAULT_PLAIN_VM_VERSION_UID


@pytest.fixture(autouse=True)
def _replay(patch_profile_store: Callable[..., None]) -> None:
    patch_profile_store("cli_ls_vault_plain.json.gz")


def _rows(output: str) -> list[str]:
    """``ls``'s output lines minus its "... elapsed ..." progress line."""
    return [line for line in output.strip().splitlines() if "elapsed" not in line]


def test_bare_path_lists_backup_sources_replayed() -> None:
    result = invoke(["ls", "#", "--profile", "anything"])
    assert len(_rows(result.output)) == 2  # vault-plain's real 2 connections
    assert "connection_config_id" not in result.output


def test_version_lists_devices_in_its_backup_items_replayed() -> None:
    result = invoke(["ls", VAULT_PLAIN_VM_REF, "--no-browse", "--profile", "anything"])
    assert len(_rows(result.output)) == 1  # the version's one real device


def test_version_lists_its_volumes_by_default_replayed(patch_profile_store: Callable[..., None]) -> None:
    # allow_content=True: listing the volumes parses the disk image's real bytes.
    patch_profile_store("cli_ls_vault_plain.json.gz", allow_content=True)
    result = invoke(["ls", VAULT_PLAIN_VM_REF, "--profile", "anything"])
    assert [row.split()[0] for row in _rows(result.output)] == ["EFI", "Partition", "Recovery"]


def test_a_disk_image_ref_read_in_the_volumes_names_its_volumes_replayed(
    patch_profile_store: Callable[..., None],
) -> None:
    patch_profile_store("cli_ls_vault_plain.json.gz", allow_content=True)
    disk = f"{VAULT_PLAIN_VM_REF}/device:241/object:1"
    result = invoke(["ls", disk, "--profile", "anything"], exit_code=None)
    message = "".join(result.output.split())
    assert result.exit_code != 0
    assert "isadiskimage,abackupitem:itsvolumesare" in message
    assert message.count(f"{VAULT_PLAIN_VM_REF}/part-") == 3
    assert message.endswith(";add--no-browsetoreadtheimageitself")


def test_version_lists_a_windows_vms_volumes_by_place_replayed(
    patch_profile_store: Callable[..., None],
) -> None:
    # allow_content=True: listing the volumes parses the disk image's real bytes.
    patch_profile_store("cli_ls_vault_plain.json.gz", allow_content=True)

    payload = json.loads(invoke(["--json", "ls", "--ref", VAULT_PLAIN_VM_REF, "--profile", "anything"]).stdout)
    rows = payload["entries"]

    volumes = [row["volume"] for row in rows]
    assert [(row["name"], volume.get("fs")) for row, volume in zip(rows, volumes, strict=True)] == [
        ("EFI system partition", "fat32"),
        ("Partition 3", "ntfs"),
        ("Recovery", "ntfs"),
    ]
    assert all("mount" not in volume for volume in volumes), "the CLI reads no guest configuration"
    # Its ref names it by its key.
    assert rows[1]["ref"].endswith("/" + volumes[1]["key"])
    # All three live on the version's one disk image.
    assert len({tuple(d["name"] for d in volume["disks"]) for volume in volumes}) == 1
    assert len(volumes[0]["disks"]) == 1


def test_device_lists_disk_and_delta_replayed() -> None:
    result = invoke(["ls", f"{VAULT_PLAIN_VM_REF}/device:241", "--no-browse", "--profile", "anything"])
    assert "0bab024f-b2c8-4fe4-90e0-877b9a9974fb.img" in result.output
    assert "0bab024f-b2c8-4fe4-90e0-877b9a9974fb.img.delta" in result.output


def test_json_output_is_valid_replayed() -> None:
    result = invoke(["--json", "ls", "#", "--profile", "anything"])
    rows = json.loads(result.stdout)["entries"]
    assert len(rows) == 2  # vault-plain's real 2 connections
    assert all(isinstance(r["name"], str) and r["name"] for r in rows)


def test_verbose_shows_canonical_ref_replayed() -> None:
    result = invoke(["--verbose", "ls", f"{VAULT_PLAIN_VM_REF}/device:241", "--no-browse", "--profile", "anything"])
    assert f"cat:1/wl:2/ver:{VAULT_PLAIN_VM_VERSION_UID}" in result.output


def test_bare_ref_flag_shows_canonical_ref_without_verbose_replayed() -> None:
    result = invoke(["ls", f"{VAULT_PLAIN_VM_REF}/device:241", "--no-browse", "--profile", "anything", "--ref"])
    assert f"cat:1/wl:2/ver:{VAULT_PLAIN_VM_VERSION_UID}" in result.output


def test_unknown_backup_source_fails_cleanly_replayed() -> None:
    result = invoke(["ls", "#NoSuchSource", "--profile", "anything"], exit_code=None)
    assert result.exit_code != 0
    assert "no backup source named" in result.output
