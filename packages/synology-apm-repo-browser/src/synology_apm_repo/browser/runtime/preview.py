"""``load_preview``: reads a leaf's content and renders its detail-pane
preview."""

from __future__ import annotations

import asyncio
import dataclasses

from synology_apm_repo.browser.core.unit.select import PreviewPlan
from synology_apm_repo.sdk import ApmRepoError, Node, UnitProvider


@dataclasses.dataclass(frozen=True, slots=True)
class PreviewText:
    text: str


@dataclasses.dataclass(frozen=True, slots=True)
class PreviewError:
    message: str


#: ``None``: the renderer had nothing to show.
PreviewResult = PreviewText | PreviewError | None


async def load_preview(provider: UnitProvider, node: Node, plan: PreviewPlan, *, read_limit: int) -> PreviewResult:
    """Reads up to ``read_limit`` bytes of ``node``'s content as ``plan`` says (its
    start, or its end) and renders them. Rendering runs in ``asyncio.to_thread()``
    (CPU-bound). Every ``Exception`` becomes a result, an SDK error by its
    ``safe_message``; cancellation propagates."""
    try:
        unit = await provider.unit(node)
        content = unit.content
        offset = 0
        if plan.from_end:
            # A zero-length read builds LazyArtifact content, whose size
            # is None until then.
            await content.read(0, 0)
            if content.size is not None and content.size > read_limit:
                offset = content.size - read_limit
        data = await content.read(offset, read_limit)
        # Renderers take bytes; a preview read is capped at read_limit, so the copy is small.
        preview = await asyncio.to_thread(plan.render, bytes(data))
    except ApmRepoError as exc:
        return PreviewError(exc.safe_message)
    except Exception as exc:  # noqa: BLE001
        return PreviewError(str(exc))
    return PreviewText(preview) if preview else None
