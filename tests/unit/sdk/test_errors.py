"""Unit tests for ``synology_apm_repo.sdk.errors``."""

from __future__ import annotations

import pickle

import pytest

from synology_apm_repo.sdk import errors
from synology_apm_repo.sdk.profiles import errors as profile_errors


def test_hierarchy_relationships() -> None:
    assert issubclass(errors.DataCorruptError, errors.FormatError)
    assert issubclass(errors.UnsupportedVersionError, errors.FormatError)
    assert issubclass(errors.ChunkCompactedError, errors.FormatError)
    assert issubclass(errors.KeyRequiredError, errors.KeyMaterialError)
    assert issubclass(errors.KeyMismatchError, errors.KeyMaterialError)
    for cls in (
        errors.FormatError,
        errors.KeyMaterialError,
        errors.NotFoundError,
        errors.UnsupportedDataFormatError,
    ):
        assert issubclass(cls, errors.ApmRepoError)


def test_none_of_the_hierarchy_shadows_builtin_keyerror() -> None:
    # A ``KeyError`` would be caught by unrelated ``except KeyError`` blocks.
    for name in dir(errors):
        obj = getattr(errors, name)
        if isinstance(obj, type) and issubclass(obj, Exception):
            assert obj.__name__ != "KeyError"
            assert not issubclass(obj, KeyError)


def test_a_missing_file_the_records_name_becomes_corruption() -> None:
    missing = errors.NotFoundError("no such file", ref="db/x")
    corrupt = errors.DataCorruptError.from_missing(missing)
    assert type(corrupt) is errors.DataCorruptError
    assert (corrupt.safe_message, corrupt.ref) == ("no such file", "db/x")


def test_message_includes_ref() -> None:
    exc = errors.NotFoundError("no such file", ref="db/file_map")
    assert str(exc) == "no such file [ref=db/file_map]"
    assert exc.safe_message == "no such file"
    assert exc.ref == "db/file_map"


def test_message_without_ref_is_just_the_message() -> None:
    exc = errors.StorageBackendError("plain message")
    assert str(exc) == "plain message"
    assert exc.ref is None


def test_profile_not_found_is_a_not_found() -> None:
    exc = profile_errors.ProfileNotFoundError("no such profile", ref="my-profile")
    assert isinstance(exc, errors.NotFoundError)
    assert isinstance(exc, errors.ApmRepoError)
    assert "my-profile" in str(exc)


def test_profile_config_corrupt_is_not_repository_data_corruption() -> None:
    exc = profile_errors.ProfileConfigCorruptError("bad schema_version", ref="profiles.json")
    assert isinstance(exc, errors.ApmRepoError)
    assert not isinstance(exc, errors.FormatError)
    assert "profiles.json" in str(exc)


def test_data_missing_is_not_a_not_found_error() -> None:
    exc = errors.DataMissingError("chunk 7 is not in this copy", ref="Pool/0/7.buk")
    assert isinstance(exc, errors.ApmRepoError)
    # SDK call sites catch NotFoundError to skip an absent optional item;
    # this one must propagate past them.
    assert not isinstance(exc, errors.NotFoundError)
    assert not issubclass(errors.DataMissingError, errors.NotFoundError)


def test_profile_secret_backend_unavailable_is_not_key_material_error() -> None:
    exc = profile_errors.ProfileSecretBackendUnavailableError("no usable OS keyring backend")
    assert isinstance(exc, errors.ApmRepoError)
    # KeyMaterialError is the repository's encryption key, unrelated to a
    # profile's OS-keyring secret.
    assert not isinstance(exc, errors.KeyMaterialError)
    assert not issubclass(profile_errors.ProfileSecretBackendUnavailableError, errors.KeyMaterialError)


def _all_error_classes() -> list[type[errors.ApmRepoError]]:
    return [
        obj
        for module in (errors, profile_errors)
        for obj in vars(module).values()
        if isinstance(obj, type)
        and issubclass(obj, errors.ApmRepoError)
        and obj is not errors.ApmRepoError
        and obj.__module__ == module.__name__
    ]


@pytest.mark.parametrize("cls", _all_error_classes(), ids=lambda cls: cls.__name__)
def test_every_error_states_a_nature(cls: type[errors.ApmRepoError]) -> None:
    assert isinstance(cls("x").nature, errors.Nature)


def test_only_the_data_s_own_facts_are_definite() -> None:
    assert {n for n in errors.Nature if n.definite} == {
        errors.Nature.CORRUPT,
        errors.Nature.DATA_MISSING,
        errors.Nature.UNSUPPORTED,
    }


def test_the_base_is_never_raised_and_a_subclass_needs_a_nature() -> None:
    with pytest.raises(TypeError, match="raise a subclass"):
        errors.ApmRepoError("no nature")
    with pytest.raises(TypeError, match="states no nature"):
        type("Bare", (errors.ApmRepoError,), {})


@pytest.mark.parametrize("cls", _all_error_classes(), ids=lambda cls: cls.__name__)
def test_every_error_survives_a_pickle_round_trip(cls: type[errors.ApmRepoError]) -> None:
    """An export worker's failure reaches its parent process by pickle."""
    original = cls("bad thing", ref="a/b")

    copy = pickle.loads(pickle.dumps(original))

    assert type(copy) is cls
    assert (str(copy), copy.safe_message, copy.ref) == (str(original), original.safe_message, "a/b")
