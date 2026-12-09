"""Unit tests for ``synology_apm_repo.sdk.presentation.icons``."""

from __future__ import annotations

from synology_apm_repo.sdk.presentation.icons import LACK_ICON
from synology_apm_repo.sdk.units.base import Lack


def test_lack_icon_keys_are_lack_values() -> None:
    assert set(LACK_ICON) <= {lack.value for lack in Lack}
    assert LACK_ICON[Lack.CLOUD_ONLY.value] == "☁"
    assert LACK_ICON[Lack.ENCRYPTED.value] == "🔒"
