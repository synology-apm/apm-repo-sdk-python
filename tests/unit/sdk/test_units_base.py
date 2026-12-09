"""Unit tests for ``synology_apm_repo.sdk.units.base``."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import cast

import pytest

from support.refs import browse_ref
from synology_apm_repo.sdk.units.base import (
    READABLE,
    ContentSource,
    Lack,
    Node,
    NoFileSystems,
    Page,
    Readability,
    RestorableUnit,
    Unavailable,
    UnitKind,
    Unreadable,
    VolumeFacts,
    VolumeReadable,
    node_kind_label,
)


def test_node_default_details_is_an_independent_dict_per_instance() -> None:
    a = Node(ref=browse_ref("repo", "a"), name="a", is_leaf=True)
    b = Node(ref=browse_ref("repo", "b"), name="b", is_leaf=True)
    assert a.details == b.details == {}
    assert a.details is not b.details


def test_unit_kind_values_are_stable_strings() -> None:
    assert UnitKind.DISK_IMAGE.value == "disk_image"
    assert UnitKind.RAW_OBJECT.value == "raw_object"


def test_restorable_unit_from_node_copies_every_node_field_and_applies_changes() -> None:
    dt = datetime.fromtimestamp(0, UTC)
    node = Node(
        ref=browse_ref("repo", "a"),
        name="a",
        is_leaf=True,
        kind=UnitKind.FILE,
        size=3,
        mtime=dt,
        access=Unavailable(Lack.ENCRYPTED),
        details={"path": "/a"},
        handle=("key",),
    )
    content = object()
    unit = RestorableUnit.from_node(node, cast(ContentSource, content), size=4)
    assert (unit.name, unit.kind, unit.mtime, unit.access, unit.details) == (
        "a",
        UnitKind.FILE,
        dt,
        Unavailable(Lack.ENCRYPTED),
        {"path": "/a"},
    )
    assert unit.size == 4
    assert unit.handle == ("key",)
    assert unit.content is content


def test_node_kind_label_uses_the_real_kind_when_set() -> None:
    node = Node(ref=browse_ref("repo", "a"), name="a", is_leaf=True, kind=UnitKind.MAIL)
    assert node_kind_label(node) == UnitKind.MAIL.value


@pytest.mark.parametrize(
    ("is_leaf", "expected"),
    [
        pytest.param(False, "folder", id="folder_for_a_kindless_container"),
        pytest.param(True, "item", id="item_for_a_kindless_leaf"),
    ],
)
def test_node_kind_label_falls_back(is_leaf: bool, expected: str) -> None:
    node = Node(ref=browse_ref("repo", "a"), name="a", is_leaf=is_leaf)
    assert node_kind_label(node) == expected


def test_a_node_is_readable_unless_it_says_otherwise() -> None:
    ref = browse_ref("repo", "f")
    assert Node(ref=ref, name="f", is_leaf=True).access == READABLE
    assert Node(ref=ref, name="f", is_leaf=True, access=Unavailable(Lack.CLOUD_ONLY)).access == Unavailable(
        Lack.CLOUD_ONLY
    )


def test_a_volume_states_its_key_and_is_readable_by_default() -> None:
    facts = VolumeFacts(key="p1")
    assert facts.state == VolumeReadable(Readability.FULL)
    assert VolumeFacts(key="p2", state=Unreadable.DAMAGED).state is Unreadable.DAMAGED


def test_a_page_has_no_notes_by_default() -> None:
    assert Page([]).notes == ()
    assert Page([], (NoFileSystems(),)).notes == (NoFileSystems(),)
