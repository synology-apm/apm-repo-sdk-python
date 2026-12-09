"""Commands the app-level ``update()`` returns, carried out by
``runtime/app_effects.py``.
"""

from __future__ import annotations

import dataclasses
from pathlib import Path

from synology_apm_repo.browser.core.app.model import ExportTarget
from synology_apm_repo.browser.core.keys import JobId, ViewsHandle
from synology_apm_repo.browser.core.notify import Notify as Notify
from synology_apm_repo.sdk import Unused
from synology_apm_repo.sdk.export import Holes


@dataclasses.dataclass(frozen=True, slots=True)
class RunExport:
    """Starts the export. ``group`` is the worker group its ``Job``
    carries, so a later ``CancelGroup`` reaches exactly this run."""

    job_id: JobId
    group: str
    target: ExportTarget
    dst: Path
    holes: Holes
    unused: Unused


@dataclasses.dataclass(frozen=True, slots=True)
class CancelGroup:
    """Cancels every worker in ``group``."""

    group: str


@dataclasses.dataclass(frozen=True, slots=True)
class HoldViews:
    """Keeps the views ``views`` holds open for an export until its ``ReleaseViews``,
    whoever else releases them meanwhile."""

    views: ViewsHandle


@dataclasses.dataclass(frozen=True, slots=True)
class ReleaseViews:
    """Ends a ``HoldViews`` for an export that never ran (cancelled while queued); one
    that ran releases them itself."""

    views: ViewsHandle


AppCmd = RunExport | CancelGroup | HoldViews | ReleaseViews | Notify
