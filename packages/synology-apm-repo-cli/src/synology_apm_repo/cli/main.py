"""Entry point for the ``synology-apm-repo-cli`` command."""

from __future__ import annotations

from importlib.metadata import version as _pkg_version
from pathlib import Path
from typing import Annotated

import typer

from synology_apm_repo.cli.commands import cache as cache_cmd
from synology_apm_repo.cli.commands import cat as cat_cmd
from synology_apm_repo.cli.commands import doctor as doctor_cmd
from synology_apm_repo.cli.commands import du as du_cmd
from synology_apm_repo.cli.commands import dump as dump_cmd
from synology_apm_repo.cli.commands import export as export_cmd
from synology_apm_repo.cli.commands import find as find_cmd
from synology_apm_repo.cli.commands import key as key_cmd
from synology_apm_repo.cli.commands import ls as ls_cmd
from synology_apm_repo.cli.commands import profile as profile_cmd
from synology_apm_repo.cli.commands import tree as tree_cmd
from synology_apm_repo.cli.commands import verify as verify_cmd
from synology_apm_repo.cli.consoles import console, escape_unencodable_output
from synology_apm_repo.cli.state import CliState, ProgressMode
from synology_apm_repo.cli.strings import (
    APP_HELP,
    DISK_CACHE_DIR_HELP,
    DISK_CACHE_MIB_HELP,
    JSON_HELP,
    NO_DISK_CACHE_HELP,
    NO_INPUT_HELP,
    PROGRESS_HELP,
    QUIET_HELP,
    TRACE_HELP,
    VERBOSE_HELP,
    VERSION_HELP,
)
from synology_apm_repo.sdk import DEFAULT_DISK_CACHE_BYTES
from synology_apm_repo.sdk.presentation import configure_logging

app = typer.Typer(
    name="synology-apm-repo-cli",
    help=APP_HELP,
    no_args_is_help=True,
    # Click's own default is ["--help"] only; -h is accepted as the other
    # half of that pair. Click inherits context_settings into every
    # subcommand's own context, so this covers `<command> -h` too.
    context_settings={"help_option_names": ["-h", "--help"]},
)


def _version_callback(value: bool) -> None:
    """``--version``'s eager callback: read from the installed
    distribution metadata rather than a second hardcoded literal that
    ``scripts/check_version_consistency.py`` would need to also watch."""
    if value:
        console.print(f"synology-apm-repo-cli {_pkg_version('synology-apm-repo-cli')}")
        raise typer.Exit()


@app.callback()
def _root(
    ctx: typer.Context,
    verbose: Annotated[bool, typer.Option("--verbose", help=VERBOSE_HELP)] = False,
    json_output: Annotated[bool, typer.Option("--json", help=JSON_HELP)] = False,
    progress: Annotated[ProgressMode, typer.Option("--progress", help=PROGRESS_HELP)] = ProgressMode.AUTO,
    trace: Annotated[bool, typer.Option("--trace", help=TRACE_HELP)] = False,
    quiet: Annotated[bool, typer.Option("--quiet", "-q", help=QUIET_HELP)] = False,
    no_input: Annotated[bool, typer.Option("--no-input", help=NO_INPUT_HELP)] = False,
    disk_cache_dir: Annotated[
        Path | None, typer.Option("--disk-cache-dir", metavar="DIR", help=DISK_CACHE_DIR_HELP)
    ] = None,
    disk_cache_mib: Annotated[
        int, typer.Option("--disk-cache-mib", metavar="MIB", min=64, max=1 << 24, help=DISK_CACHE_MIB_HELP)
    ] = DEFAULT_DISK_CACHE_BYTES >> 20,
    no_disk_cache: Annotated[bool, typer.Option("--no-disk-cache", help=NO_DISK_CACHE_HELP)] = False,
    version: Annotated[
        bool, typer.Option("--version", callback=_version_callback, is_eager=True, help=VERSION_HELP)
    ] = False,
) -> None:
    """Root callback: keeps every subcommand explicit rather than Typer's
    single-command collapse, and is where the global ``--verbose``/
    ``--json``/``--progress``/``--trace``/``--quiet``/``--no-input`` flags
    and the disk cache's options live — every subcommand reads them via
    ``ctx.obj``. ``--version`` is eager and exits before any of this runs."""
    if no_disk_cache and disk_cache_dir is not None:
        raise typer.BadParameter("--no-disk-cache and --disk-cache-dir contradict each other")
    ctx.obj = CliState(
        verbose=verbose,
        json=json_output,
        progress=progress,
        trace=trace,
        quiet=quiet,
        no_input=no_input,
        disk_cache_dir=disk_cache_dir,
        disk_cache_mib=disk_cache_mib,
        no_disk_cache=no_disk_cache,
    )


app.command("doctor")(doctor_cmd.doctor)
app.command("ls")(ls_cmd.ls)
app.command("tree")(tree_cmd.tree)
app.command("find")(find_cmd.find_entries)
app.command("du")(du_cmd.disk_usage)
app.command("cat")(cat_cmd.cat)
app.command("export")(export_cmd.export)
app.command("key")(key_cmd.key)
app.command("verify")(verify_cmd.verify)
app.add_typer(cache_cmd.app, name="cache")
app.add_typer(dump_cmd.app, name="dump")
app.add_typer(profile_cmd.app, name="profile")


def main() -> None:  # pragma: no cover - real sys.argv/sys.exit; every test drives ``app`` via CliRunner instead
    escape_unencodable_output()
    # Silences dependency logging by default, or redirects it to a file via
    # SYNOLOGY_APM_REPO_LOG — shared with the TUI's own call site
    # (browser/app.py::main()).
    configure_logging()
    app()


if __name__ == "__main__":
    main()
