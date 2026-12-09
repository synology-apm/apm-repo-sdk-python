"""Tests for scripts/check_lock_sources.py."""

from __future__ import annotations

from pathlib import Path
from types import ModuleType

import pytest

from support.modules import load_module

_SCRIPT_PATH = Path(__file__).resolve().parents[3] / "scripts" / "check_lock_sources.py"


@pytest.fixture
def check_lock_sources() -> ModuleType:
    return load_module("check_lock_sources", _SCRIPT_PATH)


def _write_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, module: ModuleType, *sources: str, internal: str | None = None
) -> None:
    """A lock whose package ``pkg{i}`` has source ``sources[i]``, beside a
    ``pyproject.toml`` whose internal-only part is ``internal`` (none: the public form)."""
    entries = "".join(
        f'[[package]]\nname = "pkg{i}"\nversion = "1.0"\nsource = {source}\n\n' for i, source in enumerate(sources)
    )
    path = tmp_path / "uv.lock"
    path.write_text(f"version = 1\n\n{entries}")
    monkeypatch.setattr(module, "LOCK_PATH", path)
    pyproject = tmp_path / "pyproject.toml"
    tail = "" if internal is None else f"\n# {module.INTERNAL_MARKER}\n{internal}"
    pyproject.write_text(f'[tool.uv.workspace]\nmembers = ["packages/*"]\n{tail}')
    monkeypatch.setattr(module, "PYPROJECT_PATH", pyproject)


_PYPI = '{ registry = "https://pypi.org/simple" }'
_MEMBER = '{ editable = "packages/synology-apm-repo-sdk" }'


class TestMain:
    def test_pypi_and_workspace_members_pass(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
        check_lock_sources: ModuleType,
    ) -> None:
        _write_lock(tmp_path, monkeypatch, check_lock_sources, _PYPI, _MEMBER)

        assert check_lock_sources.main() == 0
        assert "all 2 locked packages" in capsys.readouterr().out

    @pytest.mark.parametrize(
        "source",
        [
            '{ registry = "https://test.pypi.org/simple" }',
            '{ git = "https://github.com/example/pkg?rev=abc#abc" }',
            '{ url = "https://example.com/pkg-1.0.tar.gz" }',
            '{ path = "../pkg" }',
            '{ editable = "../elsewhere" }',
        ],
    )
    def test_any_other_source_fails_naming_the_package(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
        check_lock_sources: ModuleType,
        source: str,
    ) -> None:
        _write_lock(tmp_path, monkeypatch, check_lock_sources, _PYPI, source)

        assert check_lock_sources.main() == 1
        err = capsys.readouterr().err
        assert "ERROR: pkg1 1.0: source" in err
        assert "pkg0" not in err

    def test_a_directory_the_internal_part_names_passes(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, check_lock_sources: ModuleType
    ) -> None:
        internal = '[tool.uv.sources]\npkg1 = { path = "../dep" }\n'
        _write_lock(tmp_path, monkeypatch, check_lock_sources, _PYPI, '{ directory = "../dep" }', internal=internal)

        assert check_lock_sources.main() == 0

    @pytest.mark.parametrize(
        ("internal", "source"),
        [
            # The public form: no internal part, so no directory.
            (None, '{ directory = "../dep" }'),
            # Another package's source, or another directory.
            ('[tool.uv.sources]\npkg0 = { path = "../dep" }\n', '{ directory = "../dep" }'),
            ('[tool.uv.sources]\npkg1 = { path = "../dep" }\n', '{ directory = "../other" }'),
            # An internal part with no sources allows nothing.
            ("", '{ directory = "../dep" }'),
        ],
    )
    def test_a_directory_the_internal_part_does_not_name_fails(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
        check_lock_sources: ModuleType,
        internal: str | None,
        source: str,
    ) -> None:
        _write_lock(tmp_path, monkeypatch, check_lock_sources, _PYPI, source, internal=internal)

        assert check_lock_sources.main() == 1
        assert "ERROR: pkg1 1.0: source" in capsys.readouterr().err

    def test_the_real_lock_passes(self, check_lock_sources: ModuleType) -> None:
        assert check_lock_sources.main() == 0
