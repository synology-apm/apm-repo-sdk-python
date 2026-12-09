"""Lock source check: every package in uv.lock comes from PyPI or this workspace.

A dependency resolved from anywhere else -- a git repository, a URL, a local
path outside ``packages/``, another index -- would enter a release without
the review a PyPI release gets. Each ``[[package]]`` entry's ``source`` must
be either the PyPI registry or an editable workspace member under
``packages/``. The one exception is a package the internal-only part of
``pyproject.toml`` (after ``INTERNAL_MARKER``) takes from a local directory,
from exactly that directory: the public tree ends above the marker, so there
the check allows no directory at all.

Exit code 0 = clean; non-zero = errors printed to stderr.
"""

from __future__ import annotations

import sys
import tomllib
from pathlib import Path
from typing import Any

ROOT = Path(__file__).parent.parent
LOCK_PATH = ROOT / "uv.lock"
PYPROJECT_PATH = ROOT / "pyproject.toml"
INTERNAL_MARKER = "<!-- INTERNAL-ONLY-START -->"
PYPI = "https://pypi.org/simple"


def _internal_directories() -> dict[str, str]:
    """The local directory each package named in the internal-only part of
    ``pyproject.toml``'s ``[tool.uv.sources]`` comes from; empty without that part."""
    _, marker, internal = PYPROJECT_PATH.read_text(encoding="utf-8").partition(INTERNAL_MARKER)
    if not marker:
        return {}
    # The marker sits in a comment: the TOML starts on the next line.
    sources = tomllib.loads(internal.partition("\n")[2]).get("tool", {}).get("uv", {}).get("sources", {})
    return {name: source["path"] for name, source in sources.items() if "path" in source}


def _source_error(package: dict[str, Any], internal: dict[str, str]) -> str | None:
    """Why ``package``'s source is not allowed, or ``None`` when it is."""
    name = package.get("name", "<unnamed>")
    source = package.get("source", {})
    if source.get("registry") == PYPI:
        return None
    if name in internal and source.get("directory") == internal[name]:
        return None
    editable = source.get("editable")
    if isinstance(editable, str) and editable.startswith("packages/"):
        return None
    return f"{name} {package.get('version', '')}: source {source!r} is neither {PYPI} nor a workspace member"


def main() -> int:
    with open(LOCK_PATH, "rb") as f:
        packages = tomllib.load(f).get("package", [])

    internal = _internal_directories()
    errors = [error for package in packages if (error := _source_error(package, internal)) is not None]
    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1

    local = sum(1 for package in packages if "directory" in package.get("source", {}))
    where = f", {local} from a local checkout the internal-only part names" if local else ""
    print(f"OK: all {len(packages)} locked packages come from PyPI or the workspace{where}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
