"""Shared ``typer`` ``Annotated`` aliases for the ``--key``/``--profile``/
``--object-db-id``/``--no-browse`` options and the ``REPO`` argument, so every command
taking one declares it the same way.
"""

from __future__ import annotations

from typing import Annotated

import typer

from synology_apm_repo.cli.strings import (
    KEY_HELP,
    NO_BROWSE_CONFLICT,
    NO_BROWSE_HELP,
    OBJECT_DB_ID_HELP,
    PROFILE_OPTION_HELP,
    REPO_PATH_HELP,
)
from synology_apm_repo.sdk import BackupView, BrowseView, KeyMaterialError, ObjectIndexView, View, validate_key_string


def _parse_key(value: str) -> str:
    """``--key`` checked while the command line is read, so a malformed key
    is a usage error."""
    try:
        validate_key_string(value)
    except KeyMaterialError as exc:
        raise typer.BadParameter(exc.safe_message) from None
    return value


def _parse_optional_key(value: str) -> str | None:
    """``_parse_key``, but an empty value is no key."""
    return _parse_key(value) if value else None


#: No alias carries a default (Typer rejects one set both in the annotation
#: and on the parameter), so every call site writes its own ``= None``.
KeyOption = Annotated[str | None, typer.Option("--key", help=KEY_HELP, parser=_parse_optional_key, metavar="<str>")]
RequiredKeyOption = Annotated[str, typer.Option("--key", help=KEY_HELP, parser=_parse_key, metavar="<str>")]
ProfileOption = Annotated[str | None, typer.Option("--profile", help=PROFILE_OPTION_HELP)]
ObjectDbIdOption = Annotated[str | None, typer.Option("--object-db-id", help=OBJECT_DB_ID_HELP)]
NoBrowseOption = Annotated[bool, typer.Option("--no-browse", help=NO_BROWSE_HELP)]


def ref_view(ctx: typer.Context, *, no_browse: bool, object_db_id: str | None) -> View:
    """The view ``--no-browse``/``--object-db-id`` ask REF to be read in; both at once is
    a usage error."""
    if no_browse and object_db_id is not None:
        ctx.fail(NO_BROWSE_CONFLICT)
    if object_db_id is not None:
        return ObjectIndexView(object_db_id)
    return BackupView() if no_browse else BrowseView()


RepoArgument = Annotated[str | None, typer.Argument(help=REPO_PATH_HELP)]
