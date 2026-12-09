"""Unit tests for ``sdk/presentation/export_report.py``."""

from __future__ import annotations

import errno
from pathlib import Path

import pytest
from inline_snapshot import snapshot

from support.fakes import faithful_to
from synology_apm_repo.sdk.dedup.export_sink import AbortOutcome, ExportSink
from synology_apm_repo.sdk.presentation.export_report import (
    ExportTracker,
    is_out_of_space,
    leftover_note,
    out_of_space_message,
    unfinished_folder_note,
)
from synology_apm_repo.sdk.presentation.export_target import part_path_for
from synology_apm_repo.sdk.presentation.format import quote


@pytest.mark.parametrize("code", [errno.ENOSPC, errno.EDQUOT])
def test_a_full_filesystem_or_quota_is_out_of_space(code: int) -> None:
    assert is_out_of_space(OSError(code, "no room"))


@pytest.mark.parametrize("exc", [OSError(errno.EIO, "io"), OSError("no errno"), ValueError("x"), RuntimeError()])
def test_anything_else_is_not_out_of_space(exc: BaseException) -> None:
    assert not is_out_of_space(exc)


@pytest.mark.parametrize(
    ("outcome", "hint", "expected"),
    [
        (AbortOutcome(kept=False, ever_written=False), False, "no output file was ever written"),
        (AbortOutcome(kept=False, ever_written=False), True, "no output file was ever written"),
        (AbortOutcome(kept=False, ever_written=True), False, "partial file removed"),
        (AbortOutcome(kept=False, ever_written=True), True, "partial file removed (use --keep-partial to keep it)"),
        (AbortOutcome(kept=True, ever_written=True), False, "partial file kept as out.bin.part"),
        (AbortOutcome(kept=True, ever_written=True), True, "partial file kept as out.bin.part"),
    ],
)
def test_leftover_note_states_what_was_left_behind(outcome: AbortOutcome, hint: bool, expected: str) -> None:
    assert leftover_note(outcome, "out.bin.part", keep_partial_hint=hint) == expected


def test_out_of_space_message_names_the_destination_and_what_was_left() -> None:
    output = Path("/data/out.bin")  # rendered with the platform's own separator

    message = out_of_space_message(output, "partial file kept as out.bin.part")

    assert message == (
        f"not enough free space to write {output} (No space left on device) — partial file kept as out.bin.part"
    )


def test_out_of_space_message_without_a_note_names_only_the_destination() -> None:
    assert out_of_space_message(Path("out.bin")) == snapshot(
        "not enough free space to write out.bin (No space left on device)"
    )


def test_an_unfinished_folder_is_named_only_while_its_part_folder_stands_alone(tmp_path: Path) -> None:
    output = tmp_path / "out"
    assert unfinished_folder_note(output) is None

    part_path_for(output).mkdir()
    assert unfinished_folder_note(output) == f"the files exported so far are in {quote(str(part_path_for(output)))}"

    output.mkdir()
    assert unfinished_folder_note(output) is None


@faithful_to(ExportSink)
class _RecordingSink:
    def __init__(self, outcome: AbortOutcome) -> None:
        self.path = Path("out.bin.part")
        self.aborts = 0
        self._outcome = outcome

    async def abort(self) -> AbortOutcome:
        self.aborts += 1
        return self._outcome


async def test_tracker_without_an_item_in_flight_has_no_leftover_and_aborts_nothing() -> None:
    tracker = ExportTracker(Path("out.bin"))

    assert await tracker.leftover() is None
    assert tracker.files_note() is None
    assert await tracker.out_of_space() == snapshot("not enough free space to write out.bin (No space left on device)")


async def test_tracker_aborts_the_item_in_flight_and_reports_what_it_left() -> None:
    sink = _RecordingSink(AbortOutcome(kept=True, ever_written=True))
    tracker = ExportTracker(Path("dst"), total=3)
    tracker.item_started(sink, Path("dst/a.bin"), "a.bin")

    assert await tracker.leftover() == "partial file kept as out.bin.part"
    assert sink.aborts == 1
    assert (tracker.destination, tracker.label) == (Path("dst/a.bin"), "a.bin")
    assert tracker.files_note() == "0 of 3 files had been exported"


async def test_a_finished_item_leaves_nothing_to_abort() -> None:
    sink = _RecordingSink(AbortOutcome(kept=False, ever_written=True))
    tracker = ExportTracker(Path("dst"), total=2)
    tracker.item_started(sink, Path("dst/a.bin"), "a.bin")
    tracker.item_finished()

    assert await tracker.leftover() is None
    assert sink.aborts == 0
    assert tracker.files_note() == "1 of 2 files had been exported"
