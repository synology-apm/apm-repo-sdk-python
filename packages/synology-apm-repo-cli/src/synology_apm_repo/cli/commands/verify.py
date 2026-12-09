"""``synology-apm-repo-cli verify <repo> [--level quick|full] [--guest] [--data]`` — integrity check.

Without ``--guest``/``--data`` it checks the repository's own data at ``--level``. ``--guest``
checks the guest file systems inside the disk versions instead (``VerifyScope.GUEST``);
``--data`` adds every guest file's content (``GUEST_DATA``) and implies ``--guest``.
``--json`` prints ``{"level", "scope", "problem_count", "findings"}``, ``scope`` the
checked parts' names (``["guest", "guest_data"]``).
"""

from __future__ import annotations

from typing import Annotated

import typer

from synology_apm_repo.cli.asyncio_support import typer_async
from synology_apm_repo.cli.consoles import console
from synology_apm_repo.cli.errors import ExitCode
from synology_apm_repo.cli.options import KeyOption, ProfileOption, RepoArgument
from synology_apm_repo.cli.paging import render
from synology_apm_repo.cli.progress_render import build_progress_meter
from synology_apm_repo.cli.repo_session import opened_repo_or_profile
from synology_apm_repo.cli.state import CliState
from synology_apm_repo.cli.strings import (
    VERIFY_CONCURRENT_DECODES_HELP,
    VERIFY_CONCURRENT_READS_HELP,
    VERIFY_DATA_HELP,
    VERIFY_GUEST_HELP,
    VERIFY_LEVEL_HELP,
)
from synology_apm_repo.sdk import Finding, VerifyLevel, VerifyOptions, VerifyScope, VerifyTuning
from synology_apm_repo.sdk.presentation import VerifySummary, group_count_label, safe, summarize_findings


def _build_report(summary: VerifySummary, options: VerifyOptions, *, verbose: bool) -> dict[str, object]:
    """``--json``'s object: the level, what was checked, the unresolved-finding
    count exit status 3 is decided by, and every finding."""
    # ref is an internal NodeRef identifier, so it is --verbose-gated.
    findings = [
        {
            "stage": f.stage,
            "symptom": f.symptom.value,
            "path": f.path,
            "detail": f.detail,
            **({"ref": f.ref} if verbose and f.ref is not None else {}),
        }
        for f in summary.findings
    ]
    return {
        "level": options.level.value,
        "scope": options.scope.names,
        "problem_count": summary.problem_count,
        "findings": findings,
    }


def _finding_ref_suffix(finding: Finding, *, verbose: bool) -> str:
    return f" ({safe(finding.ref)})" if verbose and finding.ref is not None else ""


def _render_human(summary: VerifySummary, options: VerifyOptions, *, verbose: bool) -> None:
    # A level says how deep the repository's own data was checked: none applies without it.
    level = options.level.value if VerifyScope.REPOSITORY in options.scope else None
    headline = summary.headline(level)
    if headline is None:
        console.print("[green]clean[/green] — no findings" + (f" at level={level}" if level is not None else ""))
        return
    console.print(headline)
    # Every group, even a single-member one, renders header plus instance lines.
    for group in summary.groups:
        rep = group[0].finding
        # symptom/stage are pure structure, unescaped; path/detail/ref can
        # embed real content-derived text (a file_map path, a filename
        # near a composition offset), so those go through safe() first.
        console.print(f"  [{rep.symptom.value}] {rep.stage}: {safe(group[0].template)} ({group_count_label(group)})")
        for aug in group:
            line = f"    - {safe(aug.finding.path)}"
            if aug.variable_parts:
                line += f" — {safe(aug.variable_parts)}"
            console.print(line + _finding_ref_suffix(aug.finding, verbose=verbose))


def _tuning(*, concurrent_reads: int | None, concurrent_decodes: int | None) -> VerifyTuning:
    """The ``VerifyTuning`` the given flags ask for, the SDK's defaults for the rest."""
    given = {
        name: value
        for name, value in (("max_concurrent_reads", concurrent_reads), ("max_concurrent_decodes", concurrent_decodes))
        if value is not None
    }
    return VerifyTuning(**given)


def _scope(*, guest: bool, data: bool) -> VerifyScope:
    """What ``--guest``/``--data`` ask to check: the repository's own data without them,
    the guest file systems instead with ``--guest``, their files' content too with
    ``--data`` (which implies ``--guest``)."""
    if data:
        return VerifyScope.GUEST | VerifyScope.GUEST_DATA
    return VerifyScope.GUEST if guest else VerifyScope.REPOSITORY


@typer_async
async def verify(
    ctx: typer.Context,
    repo: RepoArgument = None,
    key: KeyOption = None,
    level: Annotated[VerifyLevel, typer.Option("--level", help=VERIFY_LEVEL_HELP)] = VerifyLevel.QUICK,
    concurrent_reads: Annotated[
        int | None, typer.Option("--concurrent-reads", min=1, help=VERIFY_CONCURRENT_READS_HELP)
    ] = None,
    concurrent_decodes: Annotated[
        int | None, typer.Option("--concurrent-decodes", min=1, help=VERIFY_CONCURRENT_DECODES_HELP)
    ] = None,
    guest: Annotated[bool, typer.Option("--guest", help=VERIFY_GUEST_HELP)] = False,
    data: Annotated[bool, typer.Option("--data", help=VERIFY_DATA_HELP)] = False,
    profile: ProfileOption = None,
) -> None:
    """Run an integrity check against REPO and report every Finding; exits 3 when any is still unresolved."""
    state: CliState = ctx.obj
    verify_meter = build_progress_meter(state)
    options = VerifyOptions(
        level,
        _scope(guest=guest, data=data),
        _tuning(concurrent_reads=concurrent_reads, concurrent_decodes=concurrent_decodes),
    )
    async with opened_repo_or_profile(ctx, repo, key, profile=profile) as repository:
        # Two stages: one "items" tick per discovered workload/version, then
        # one per bucket checked ("bytes" at FULL, "buckets" at QUICK).
        # With --guest, one "items" tick per disk version verified.
        findings = await repository.verify(options, progress=verify_meter.update)
        summary = summarize_findings(findings)

    report = _build_report(summary, options, verbose=state.verbose)
    render(console, state, json=report, human=lambda: _render_human(summary, options, verbose=state.verbose), page=True)
    if summary.problem_count:
        raise typer.Exit(code=ExitCode.FINDINGS)
