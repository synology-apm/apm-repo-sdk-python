"""Unit tests for ``synology-apm-repo-cli export`` of a single item: destination
handling, ``--holes``/``--unused``/``--acl``/``--force``/``--quiet``/``--key``/``--profile``/
``--object-db-id``/``--workers``/``--concurrent-reads``, the success summary,
and failure reporting (unavailable content, out of space)."""

from __future__ import annotations

import errno
import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any, Self

import pytest

from support.cli import invoke
from support.fakes import faithful_to
from support.refs import browse_ref
from synology_apm_repo.sdk import DiskReadOptions, ObjectIndexView, Unused, View
from synology_apm_repo.sdk.api import Frame, Repository
from synology_apm_repo.sdk.dedup.export_scheduler import ExportTuning
from synology_apm_repo.sdk.errors import DataCorruptError, DataMissingError
from synology_apm_repo.sdk.export import ExportContext, ExportOptions, ExportResult, ExportWriter, Holes, MetadataFacet
from synology_apm_repo.sdk.units.base import ContentSource, MissingFragments, RestorableUnit, UnitKind
from synology_apm_repo.sdk.units.node_ref import NodeRef
from unit.cli.export_fakes import DiskImageViews, disk_image_frame, item_frame
from unit.cli.session_fakes import FakeSession, install_fake_session


@faithful_to(ContentSource)
class _RecordingBucketBackedSource:
    """A ``ContentSource`` whose ``export_range()`` writes one byte and
    records the ``holes``, ``tuning`` and ``metadata`` it received."""

    size = 1

    def __init__(self) -> None:
        self.received_holes: Holes | None = None
        self.received_tuning: object = None
        self.received_metadata: frozenset[MetadataFacet] | None = None

    async def read(self, offset: int = 0, length: int | None = None) -> bytes:
        raise AssertionError("not used in this test")

    def stream(self, block: int = 0) -> AsyncIterator[tuple[int, bytes]]:
        raise AssertionError("not used in this test")

    async def planned_bytes(self, start: int, end: int) -> int:
        return end - start

    async def export_range(self, sink: ExportWriter, start: int, end: int, ctx: ExportContext, /) -> ExportResult:
        self.received_holes = ctx.options.holes
        self.received_tuning = ctx.options.tuning
        self.received_metadata = ctx.options.metadata
        await sink.write_at(0, b"x")
        return ExportResult(bytes_written=1, logical_size=1, holes=0, zeros=0)

    def once(self) -> Self:
        return self


@faithful_to(ContentSource)
class _FixedResultSource(_RecordingBucketBackedSource):
    """Writes one byte and reports a fixed result with distinct written,
    logical, hole and zero-fill counts."""

    async def export_range(self, sink: ExportWriter, start: int, end: int, ctx: ExportContext, /) -> ExportResult:
        await sink.write_at(0, b"x")
        return ExportResult(bytes_written=100, logical_size=400, holes=250, zeros=50)


@faithful_to(Repository)
class _ItemRepo:
    """Resolves every ref to ``unit``, recording the view each call asked for."""

    def __init__(self, unit: RestorableUnit) -> None:
        self._unit = unit
        self.views: list[View] = []

    async def locate(self, ref: NodeRef) -> Frame:
        self.views.append(ref.view)
        return item_frame(self._unit)


def _item_unit(content: object, *, incomplete: MissingFragments | None = None) -> RestorableUnit:
    return RestorableUnit(
        ref=browse_ref("", "item"),
        name="item",
        is_leaf=True,
        incomplete=incomplete,
        content=content,  # type: ignore[arg-type]
    )


def _fake_session_returning(
    monkeypatch: pytest.MonkeyPatch, content: object, *, incomplete: MissingFragments | None = None
) -> type[FakeSession]:
    return install_fake_session(monkeypatch, [_ItemRepo(_item_unit(content, incomplete=incomplete))])


@faithful_to(ContentSource)
class _ContentUnavailableSource:
    """A guest file's content source whose ``export_range()`` raises
    ``DataMissingError`` (a cloud-sync placeholder with no local data)."""

    size = 4096

    async def read(self, offset: int = 0, length: int | None = None) -> bytes:
        raise AssertionError("not used in this test")

    def stream(self, block: int = 0) -> AsyncIterator[tuple[int, bytes]]:
        raise AssertionError("not used in this test")

    async def planned_bytes(self, start: int, end: int) -> int:
        return end - start

    async def export_range(self, sink: ExportWriter, start: int, end: int, ctx: ExportContext, /) -> ExportResult:
        raise DataMissingError("cloud-sync placeholder — no local data at backup time")

    def once(self) -> Self:
        return self


def test_exporting_a_content_unavailable_placeholder_fails_cleanly(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = _ContentUnavailableSource()
    _fake_session_returning(monkeypatch, content)
    dst = tmp_path / "out.bin"
    result = invoke(["export", "somewhere", "-o", str(dst)], exit_code=1)
    assert "cloud-sync placeholder" in result.output
    assert not dst.exists()


def test_existing_destination_is_refused_without_force(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    content = _RecordingBucketBackedSource()
    _fake_session_returning(monkeypatch, content)
    dst = tmp_path / "out.bin"
    dst.write_bytes(b"original content")
    result = invoke(["export", "somewhere", "-o", str(dst)], exit_code=1)
    assert result.stdout == ""
    message = " ".join(result.stderr.split())  # Rich wraps the long temp path
    assert message.startswith("error: ") and message.endswith(
        "already exists — pass --force to overwrite it (only for a single item; a folder REF needs a directory)"
    )
    assert dst.read_bytes() == b"original content"


def test_existing_destination_is_overwritten_with_force(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    content = _RecordingBucketBackedSource()
    _fake_session_returning(monkeypatch, content)
    dst = tmp_path / "out.bin"
    dst.write_bytes(b"original content")
    invoke(["export", "somewhere", "-o", str(dst), "--force"])
    assert dst.read_bytes() == b"x"


@pytest.mark.parametrize(("argv", "holes"), [([], Holes.LEAVE), (["--holes", "zero"], Holes.ZERO)])
def test_holes_flag_says_how_ranges_holding_no_data_are_written(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, argv: list[str], holes: Holes
) -> None:
    content = _RecordingBucketBackedSource()
    _fake_session_returning(monkeypatch, content)
    dst = tmp_path / "out.bin"
    invoke(["export", "somewhere", "-o", str(dst), *argv])
    assert content.received_holes is holes


@pytest.mark.parametrize(
    ("argv", "metadata"),
    [([], ExportOptions().metadata), (["--acl"], ExportOptions().metadata | {MetadataFacet.ACL, MetadataFacet.OWNER})],
)
def test_acl_flag_adds_the_acl_and_owner_to_the_metadata_written(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, argv: list[str], metadata: frozenset[MetadataFacet]
) -> None:
    content = _RecordingBucketBackedSource()
    _fake_session_returning(monkeypatch, content)
    invoke(["export", "somewhere", "-o", str(tmp_path / "out.bin"), *argv])
    assert content.received_metadata == metadata
    assert (MetadataFacet.ACL in metadata) is bool(argv)


def test_acl_help_says_the_guests_permissions_may_deny_the_current_user() -> None:
    result = invoke(["export", "--help"])
    help_text = " ".join(result.stdout.replace("│", " ").split())
    assert "--acl" in help_text
    assert "permissions then apply on this machine and may deny the current user access" in help_text


@pytest.mark.parametrize("flag", ["--no-sparse", "--sparse"])
def test_the_old_sparse_switches_are_gone(tmp_path: Path, flag: str) -> None:
    invoke(["export", "somewhere", "-o", str(tmp_path / "out.bin"), flag], exit_code=2)


def test_workers_flag_forwards_the_worker_count(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    content = _RecordingBucketBackedSource()
    _fake_session_returning(monkeypatch, content)
    invoke(["export", "somewhere", "-o", str(tmp_path / "out.bin"), "--workers", "2"])
    assert isinstance(content.received_tuning, ExportTuning)
    assert content.received_tuning.workers == 2


def test_without_workers_flag_the_sdk_default_applies(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    content = _RecordingBucketBackedSource()
    _fake_session_returning(monkeypatch, content)
    invoke(["export", "somewhere", "-o", str(tmp_path / "out.bin")])
    assert content.received_tuning == ExportTuning()


def test_concurrent_reads_flag_forwards_the_read_count_with_the_default_workers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = _RecordingBucketBackedSource()
    _fake_session_returning(monkeypatch, content)
    invoke(["export", "somewhere", "-o", str(tmp_path / "out.bin"), "--concurrent-reads", "2"])
    assert content.received_tuning == ExportTuning(workers=ExportTuning().workers, max_concurrent_reads=2)


def test_workers_flag_alone_keeps_the_default_concurrent_reads(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    content = _RecordingBucketBackedSource()
    _fake_session_returning(monkeypatch, content)
    invoke(["export", "somewhere", "-o", str(tmp_path / "out.bin"), "--workers", "2"])
    assert content.received_tuning == ExportTuning(workers=2, max_concurrent_reads=ExportTuning().max_concurrent_reads)


def test_a_concurrent_read_count_below_one_is_a_usage_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    content = _RecordingBucketBackedSource()
    _fake_session_returning(monkeypatch, content)
    dst = tmp_path / "out.bin"
    result = invoke(["export", "somewhere", "-o", str(dst), "--concurrent-reads", "0"], exit_code=2)
    assert "--concurrent-reads" in result.output
    assert content.received_holes is None and not dst.exists()


@pytest.mark.parametrize("count", ["-1", "62"])
def test_a_worker_count_out_of_range_is_a_usage_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, count: str
) -> None:
    content = _RecordingBucketBackedSource()
    _fake_session_returning(monkeypatch, content)
    dst = tmp_path / "out.bin"
    result = invoke(["export", "somewhere", "-o", str(dst), "--workers", count], exit_code=2)
    assert "--workers" in result.output
    assert content.received_holes is None and not dst.exists()


def test_success_summary_reports_real_bytes_written_holes_and_zeros(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = _FixedResultSource()
    _fake_session_returning(monkeypatch, content)
    dst = tmp_path / "out.bin"
    result = invoke(["export", "somewhere", "-o", str(dst)])
    # Rich wraps at the terminal width, so compare whitespace-collapsed output.
    collapsed = " ".join(result.output.split())
    assert "exported" in collapsed
    assert dst.name in collapsed
    assert "100 B written" in collapsed
    assert "400 B logical" in collapsed
    assert "250 B holes" in collapsed
    assert "50 B zero-fill" in collapsed


def test_json_reports_the_byte_counts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _fake_session_returning(monkeypatch, _FixedResultSource())
    dst = tmp_path / "out.bin"
    result = invoke(["--json", "export", "somewhere", "-o", str(dst)])
    assert json.loads(result.stdout) == {
        "kind": "item",
        "output": str(dst),
        "bytes_written": 100,
        "logical_size": 400,
        "holes": 250,
        "zeros": 50,
        "incomplete": [],
    }


@pytest.mark.parametrize("flag", ["-q", "--quiet"])
def test_quiet_suppresses_the_success_summary_but_still_writes_the_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, flag: str
) -> None:
    content = _FixedResultSource()
    _fake_session_returning(monkeypatch, content)
    dst = tmp_path / "out.bin"
    result = invoke([flag, "export", "somewhere", "-o", str(dst)])
    assert result.stdout == ""
    assert dst.read_bytes() == b"x"


@pytest.mark.parametrize("flag", ["-q", "--quiet"])
def test_quiet_does_not_hide_an_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, flag: str) -> None:
    content = _RecordingBucketBackedSource()
    _fake_session_returning(monkeypatch, content)
    dst = tmp_path / "out.bin"
    dst.write_bytes(b"original content")

    result = invoke([flag, "export", "somewhere", "-o", str(dst)], exit_code=1)
    assert result.stdout == ""
    assert "already exists" in result.stderr
    assert dst.read_bytes() == b"original content"


@pytest.mark.parametrize("args", [[], ["-q"]])
def test_an_incomplete_item_is_exported_and_reported_so_on_stderr(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, args: list[str]
) -> None:
    _fake_session_returning(monkeypatch, _RecordingBucketBackedSource(), incomplete=MissingFragments(2, 3))
    dst = tmp_path / "out.bin"
    result = invoke([*args, "export", "somewhere", "-o", str(dst)])
    shown = " ".join(result.stderr.split())
    assert (
        "incomplete: 2 of 3 parts of this disk are missing from the backup; they read as zeros" in shown
    )  # shown even under -q
    assert dst.read_bytes() == b"x"


def test_json_lists_an_incomplete_item_by_its_file_name(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _fake_session_returning(monkeypatch, _RecordingBucketBackedSource(), incomplete=MissingFragments(2, 3))
    dst = tmp_path / "out.bin"
    result = invoke(["--json", "export", "somewhere", "-o", str(dst)])
    assert json.loads(result.stdout)["incomplete"] == [
        {"path": "out.bin", "reason": "2 of 3 parts of this disk are missing from the backup; they read as zeros"}
    ]


def test_object_db_id_asks_resolve_for_that_object_index_view(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo = _ItemRepo(_item_unit(_RecordingBucketBackedSource()))
    install_fake_session(monkeypatch, [repo])
    dst = tmp_path / "out.bin"
    invoke(["export", "somewhere", "-o", str(dst), "--object-db-id", "obj-42"])
    assert repo.views == [ObjectIndexView("obj-42")]


def test_missing_output_parent_directory_is_created(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    content = _RecordingBucketBackedSource()
    _fake_session_returning(monkeypatch, content)
    dst = tmp_path / "does" / "not" / "exist" / "out.bin"
    assert not dst.parent.exists()
    invoke(["export", "somewhere", "-o", str(dst)])
    assert dst.read_bytes() == b"x"


def test_key_reaches_session_open(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    session = _fake_session_returning(monkeypatch, _RecordingBucketBackedSource())

    key = "AliceKey0001@AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="
    invoke(["export", "somewhere", "-o", str(tmp_path / "out.bin"), "--key", key])
    assert [call["key"] for call in session.open_calls] == [key]


def test_profile_flag_opens_the_profile_store_not_a_local_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    session = _fake_session_returning(monkeypatch, _RecordingBucketBackedSource())
    fake_store = object()

    async def fake_store_from_profile(profile: str | None) -> object:
        assert profile == "myprofile"
        return fake_store

    monkeypatch.setattr("synology_apm_repo.cli.repo_session.store_from_profile", fake_store_from_profile)
    dst = tmp_path / "out.bin"
    invoke(["export", "somewhere", "-o", str(dst), "--profile", "myprofile"])
    # The ref's path becomes the store-relative root.
    assert [(call["source"], call["root"]) for call in session.open_calls] == [(fake_store, "somewhere")]


@faithful_to(ContentSource)
class _FailingWriteSource(_RecordingBucketBackedSource):
    """Writes some bytes (or none), then fails with the given ``OSError``."""

    size = 4096

    def __init__(self, code: int, *, write_first: bool = True) -> None:
        super().__init__()
        self._code = code
        self._write_first = write_first

    async def planned_bytes(self, start: int, end: int) -> int:
        return end - start

    async def export_range(self, sink: ExportWriter, start: int, end: int, ctx: ExportContext, /) -> ExportResult:
        if self._write_first:
            await sink.write_at(0, b"partial")
        raise OSError(self._code, "No space left on device" if self._code == errno.ENOSPC else "synthetic failure")


def _squash(text: str) -> str:
    """``text`` without whitespace, since Rich wraps CLI messages mid-path."""
    return "".join(text.split())


class TestOutOfSpace:
    """ENOSPC/EDQUOT get an actionable message, not the generic "internal error"."""

    def _export(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source: object, *extra: str) -> tuple[Any, Path]:
        _fake_session_returning(monkeypatch, source)
        dst = tmp_path / "out.bin"
        return invoke(["export", "somewhere", "-o", str(dst), *extra], exit_code=None), dst

    @pytest.mark.parametrize("code", [errno.ENOSPC, errno.EDQUOT])
    def test_running_out_of_room_mid_export_is_reported_helpfully(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, code: int
    ) -> None:
        result, dst = self._export(tmp_path, monkeypatch, _FailingWriteSource(code))
        assert result.exit_code == 1
        assert result.stdout == ""
        assert _squash(result.stderr) == _squash(
            f"error: not enough free space to write {dst} (No space left on device) — "
            "partial file removed (use --keep-partial to keep it)"
        )
        assert not dst.exists()
        assert not (tmp_path / "out.bin.part").exists()

    def test_keep_partial_reports_the_file_that_was_kept(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        result, dst = self._export(tmp_path, monkeypatch, _FailingWriteSource(errno.ENOSPC), "--keep-partial")
        assert result.exit_code == 1
        assert _squash(result.stderr) == _squash(
            f"error: not enough free space to write {dst} (No space left on device) — partial file kept as out.bin.part"
        )
        assert (tmp_path / "out.bin.part").exists()

    def test_failing_before_the_first_byte_says_nothing_was_written(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        result, dst = self._export(tmp_path, monkeypatch, _FailingWriteSource(errno.ENOSPC, write_first=False))
        assert result.exit_code == 1
        assert _squash(result.stderr) == _squash(
            f"error: not enough free space to write {dst} (No space left on device) — no output file was ever written"
        )
        assert not dst.exists()
        assert not (tmp_path / "out.bin.part").exists()

    def test_any_other_oserror_is_still_an_unexpected_failure(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        result, _ = self._export(tmp_path, monkeypatch, _FailingWriteSource(errno.EIO))
        assert result.exit_code == 1
        assert result.stdout == ""
        assert "internalerror" in _squash(result.stderr)
        assert "notenoughfreespace" not in _squash(result.stderr)


@faithful_to(Repository)
class _DiskImageRepo:
    """Resolves every ref to a disk image read through ``views``."""

    def __init__(self, views: DiskImageViews, image: RestorableUnit) -> None:
        self._frame = disk_image_frame(views, image)

    async def locate(self, ref: NodeRef) -> Frame:
        return self._frame


def _disk_image(content: object) -> RestorableUnit:
    return RestorableUnit(
        ref=browse_ref("", "Disk 1"),
        name="Disk 1",
        is_leaf=True,
        kind=UnitKind.DISK_IMAGE,
        content=content,  # type: ignore[arg-type]
    )


@pytest.mark.parametrize(
    ("argv", "read_as", "holes"),
    [
        pytest.param([], Unused.OMIT, Holes.LEAVE, id="omit_by_default"),
        pytest.param(["--unused", "omit"], Unused.OMIT, Holes.LEAVE, id="omit"),
        pytest.param(["--unused", "omit", "--holes", "zero"], Unused.OMIT, Holes.ZERO, id="omit_zeroed"),
        pytest.param(["--unused", "keep"], Unused.KEEP, Holes.LEAVE, id="keep"),
        pytest.param(["--unused", "keep", "--holes", "zero"], Unused.KEEP, Holes.ZERO, id="keep_zeroed"),
    ],
)
def test_a_disk_image_is_read_and_written_as_unused_says(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, argv: list[str], read_as: Unused, holes: Holes
) -> None:
    content = _RecordingBucketBackedSource()
    image = _disk_image(content)
    views = DiskImageViews(image)
    install_fake_session(monkeypatch, [_DiskImageRepo(views, image)])
    dst = tmp_path / "disk.img"

    result = invoke(["--json", "export", "somewhere", "-o", str(dst), *argv])

    assert views.reads == [DiskReadOptions(unused=read_as)]
    assert content.received_holes is holes
    report = json.loads(result.stdout)
    assert (report["unused"], report["unused_fallback"]) == (read_as.value, None)


def test_a_disk_image_whose_file_systems_cannot_be_interpreted_is_restored_whole_with_a_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = _RecordingBucketBackedSource()
    image = _disk_image(content)
    views = DiskImageViews(image, fallback=DataCorruptError("the partition table is damaged"))
    install_fake_session(monkeypatch, [_DiskImageRepo(views, image)])

    told = invoke(["export", "somewhere", "-o", str(tmp_path / "disk.img")])
    result = invoke(["--json", "export", "somewhere", "-o", str(tmp_path / "json" / "disk.img")])

    assert "every block of disk.img is restored" in told.stderr
    assert "the partition table is damaged" in told.stderr
    report = json.loads(result.stdout)  # under --json, the report alone says it
    assert report["unused"] == "keep" and "the partition table is damaged" in report["unused_fallback"]
    assert content.received_holes is Holes.LEAVE


def test_unused_leaves_an_item_that_is_not_a_disk_image_as_it_is(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = _RecordingBucketBackedSource()
    _fake_session_returning(monkeypatch, content)
    dst = tmp_path / "out.bin"

    result = invoke(["--json", "export", "somewhere", "-o", str(dst), "--unused", "keep"])

    assert content.received_holes is Holes.LEAVE
    assert "unused" not in json.loads(result.stdout)
