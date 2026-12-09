"""``synology-apm-repo-cli cat <ref>`` — write one unit's content to stdout;
diagnostics and errors go to stderr. The content goes through the export
engine (``run_export``) into a sink that writes each segment to stdout in
order, with what holds no data written as zeros (``Holes.ZERO``): a unit can
be a multi-GB disk image, so only a few segments are held at once.
``--offset``/``--length`` export the range they name, from ``--offset``
rounded down to 4096 bytes (where the engine can start), and leave out of
the output what lies before ``--offset``.
"""

from __future__ import annotations

import asyncio
import sys
from typing import IO, Annotated, override

import typer

from synology_apm_repo.cli.asyncio_support import typer_async
from synology_apm_repo.cli.browse import parse_ref_argument, resolve_restorable
from synology_apm_repo.cli.options import KeyOption, NoBrowseOption, ObjectDbIdOption, ProfileOption, ref_view
from synology_apm_repo.cli.repo_session import opened_repo
from synology_apm_repo.cli.state import CliState
from synology_apm_repo.cli.strings import CAT_LENGTH_HELP, CAT_OFFSET_HELP, REF_HELP_SINGLE_ITEM
from synology_apm_repo.sdk.export import BufferedExportSink, ExportOptions, FlushableSegment, Holes, run_export

#: Bytes per segment written to stdout, a CLI-local choice (a multiple of 4096).
_SEGMENT_SIZE = 8 << 20  # 8 MiB
#: Where an export may start: ``--offset`` is rounded down to a multiple of it.
_ALIGN = 4096


class StdoutSink(BufferedExportSink):
    """An ``ExportSink`` writing the export, in order, to a binary stream,
    leaving out its first ``skip`` bytes (fewer than one segment).

    Holes reach the stream as zeros: a segment reads as zero where nothing was
    written. A failed export leaves on the stream what was already written.
    """

    def __init__(self, out: IO[bytes], *, skip: int = 0, segment_size: int = _SEGMENT_SIZE) -> None:
        if not 0 <= skip < segment_size:
            raise ValueError(f"skip must be within one segment ({segment_size} bytes), got {skip}")
        super().__init__(segment_size)
        self._out = out
        self._skip = skip

    @override
    async def create_destination(self, logical_size: int, *, holes: Holes) -> None:
        pass

    @override
    async def flush_segment(self, segment: FlushableSegment) -> None:
        skip = self._skip if segment.index == 0 else 0
        async for block in segment.blocks():
            if skip >= len(block):
                skip -= len(block)
                continue
            # Released here: the segment releases only the views it handed out, and a
            # slice the stream kept would hold its shared memory open.
            with block[skip:] as part:
                await asyncio.to_thread(self._out.write, part)
            skip = 0

    @override
    async def finalize_destination(self) -> None:
        await asyncio.to_thread(self._out.flush)

    @override
    async def discard_destination(self) -> bool:
        await asyncio.to_thread(self._out.flush)
        return True  # what was written to the stream stays there


@typer_async
async def cat(
    ctx: typer.Context,
    ref: Annotated[str, typer.Argument(help=REF_HELP_SINGLE_ITEM)],
    key: KeyOption = None,
    offset: Annotated[int, typer.Option("--offset", min=0, help=CAT_OFFSET_HELP)] = 0,
    length: Annotated[int | None, typer.Option("--length", min=0, help=CAT_LENGTH_HELP)] = None,
    no_browse: NoBrowseOption = False,
    object_db_id: ObjectDbIdOption = None,
    profile: ProfileOption = None,
) -> None:
    """Write REF's content to stdout."""
    state: CliState = ctx.obj
    parsed = parse_ref_argument(ref, ref_view(ctx, no_browse=no_browse, object_db_id=object_db_id))
    async with opened_repo(parsed.fs_path, key, profile=profile, state=state) as repo:
        resolved = await resolve_restorable(
            repo,
            parsed.node_ref,
            ref=ref,
            hint="use `ls`/`tree` to see what's inside it",
        )
        content = resolved.content
        if content.size is None:
            # A lazily assembled source only knows its size once built.
            await content.read(0, 0)
        size = content.size
        if length == 0 or (size is not None and offset >= size):
            return  # nothing asked for, or nothing there
        start = offset - offset % _ALIGN
        end = None if length is None else offset + length
        sink = StdoutSink(sys.stdout.buffer, skip=offset - start, segment_size=_SEGMENT_SIZE)
        await run_export(content, sink, ExportOptions(holes=Holes.ZERO), start=start, end=end)
