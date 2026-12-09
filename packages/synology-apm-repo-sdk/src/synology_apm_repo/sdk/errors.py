"""Exception hierarchy for synology-apm-repo-sdk.

Every ``ApmRepoError`` may carry a ``ref``: the node/file the error refers
to, as a plain string (a store-relative path, a ``file_map`` path,
``str(node_ref)``, ...). A message says what failed and what to do.

The hierarchy covers repository data, backend and worker failures, and
``InvalidArgumentError``; other argument and programmer errors raise stdlib
``ValueError``/``IndexError``.
Names avoid shadowing builtins such as ``KeyError``.

Every error class has one ``Nature``: what kind of fact it states, and so whether a
caller may keep it as the answer (``Nature.definite``) or try again later.
Cancellation is ``asyncio.CancelledError``, never an ``ApmRepoError``.
"""

from __future__ import annotations

import enum
from typing import ClassVar, override


class Nature(enum.Enum):
    """What an ``ApmRepoError`` states (``ApmRepoError.nature``)."""

    IO = "io"
    """The storage backend or a worker failed; retrying may succeed."""
    PERMISSION_DENIED = "permission_denied"
    """The OS or backend denied the access."""
    CORRUPT = "corrupt"
    """Repository data does not decode, or fails an integrity check."""
    DATA_MISSING = "data_missing"
    """Data the backup refers to is not in this repository copy."""
    UNSUPPORTED = "unsupported"
    """Data this SDK deliberately does not read (a format, a feature, a size past its
    limits)."""
    REQUEST = "request"
    """The caller's request cannot be acted on as given, because what it names does not
    exist, is malformed or ambiguous, has no content, or needs a key."""

    @property
    def definite(self) -> bool:
        """Whether the error is a fact about the data, the same on every try (so it may be
        kept as the answer), rather than about the backend or the request."""
        return self in (Nature.CORRUPT, Nature.DATA_MISSING, Nature.UNSUPPORTED)


class ApmRepoError(Exception):
    """Base of all errors raised by synology-apm-repo-sdk; only its subclasses are
    raised, each of one ``nature`` (a subclass without one is refused when defined).

    Raises:
        TypeError: ``ApmRepoError`` itself is instantiated, or a subclass without a
            ``nature`` is defined.
    """

    nature: ClassVar[Nature]
    """What the error states."""

    @override
    def __init_subclass__(cls) -> None:
        super().__init_subclass__()
        if not isinstance(getattr(cls, "nature", None), Nature):
            raise TypeError(f"{cls.__name__} states no nature")

    def __init__(self, message: str, *, ref: str | None = None) -> None:
        if type(self) is ApmRepoError:
            raise TypeError("raise a subclass of ApmRepoError, each of one nature")
        self.ref = ref
        self._message = message
        parts = [message]
        if ref is not None:
            parts.append(f"[ref={ref}]")
        super().__init__(" ".join(parts))

    @property
    def safe_message(self) -> str:
        """The message alone, without the ``[ref=...]`` tag ``str(exc)``
        appends — for a presentation layer's non-verbose
        rendering. ``str(exc)`` keeps the full detail."""
        return self._message


class FormatError(ApmRepoError):
    """The bytes at ``ref`` do not match the on-disk format they were
    expected to have (magic mismatch, CRC mismatch, unsupported header
    version, truncated file, ...)."""

    nature = Nature.CORRUPT


class DataCorruptError(FormatError):
    """An integrity check failed: a magic, CRC32 or other self-consistency
    check did not match, so the bytes did not survive intact."""

    @classmethod
    def from_missing(cls, exc: NotFoundError) -> DataCorruptError:
        """``exc``'s message and ``ref`` as corruption: for a file
        the repository's own records name (a listing, a probe that just
        found it), absent is damage, not a lookup miss. Raise it ``from
        exc``."""
        return cls(exc.safe_message, ref=exc.ref)


class UnsupportedVersionError(FormatError):
    """The on-disk format version is one this SDK does not read: a newer
    major version, or an obsolete layout."""

    nature = Nature.UNSUPPORTED


class ChunkCompactedError(FormatError):
    """SizeStore reports ``CompressType.COMPACTED`` for this chunk — the
    data was reclaimed by the write-side compactor and can no longer be
    read (FORMAT-SPEC.md: SizeStore)."""

    nature = Nature.DATA_MISSING


class KeyMaterialError(ApmRepoError):
    """The key string itself (``<userKeyID>@<base64(userKey)>``) is
    malformed, or does not match this repository's wrapped VaultKey."""

    nature = Nature.REQUEST


class KeyRequiredError(KeyMaterialError):
    """The repository, or the data being read, is encrypted but no key was
    supplied."""


class KeyMismatchError(KeyMaterialError):
    """The supplied key does not unwrap this repository's VaultKey, or was
    already rejected by ``Repository.set_key()`` (FORMAT-SPEC.md: Keys)."""


class InvalidArgumentError(ApmRepoError, ValueError):
    """The caller's ref or path cannot be acted on as given — malformed
    past parsing, too short, or matching several candidates — as opposed
    to naming something that does not exist. Also a ``ValueError``."""

    nature = Nature.REQUEST


class NotFoundError(ApmRepoError):
    """What the caller names (a ref, a path, a version, a profile) does not exist — as
    opposed to existing but being unreadable, or to data the backup refers to being
    missing (``DataMissingError``)."""

    nature = Nature.REQUEST


class DataMissingError(ApmRepoError):
    """Data the backup refers to is not in this repository copy: a file its records name,
    a bucket a composition points at, part of a disk image or of a guest file. Says
    nothing about damage, and is deliberately not a ``NotFoundError``, so code skipping
    absent names doesn't swallow it."""

    nature = Nature.DATA_MISSING


class NotRestorableError(ApmRepoError):
    """A resolved node/item that has no restorable content: a folder, a
    group, a node whose ``Node.access`` is ``Unavailable`` (a cloud-only or
    encrypted guest file, a link, a volume that cannot be read), or one whose
    data turns out to be missing when opened."""

    nature = Nature.REQUEST


class PermissionDeniedError(ApmRepoError):
    """The OS or backend denied reading or listing an existing path;
    deliberately not a ``NotFoundError``, so code skipping absent paths
    doesn't swallow it."""

    nature = Nature.PERMISSION_DENIED


class StorageBackendError(ApmRepoError):
    """The storage backend failed to serve a request — a network or
    transport failure, a timeout, a service-side error, or an OS-level I/O
    error. Not a statement about the repository's data, so code that turns
    unreadable data into a finding re-raises it instead."""

    nature = Nature.IO


class UnsupportedDataFormatError(ApmRepoError):
    """The content exists but this version of the SDK deliberately refuses
    to interpret it (e.g. a CBT merge chain) rather than risk emitting
    silently-wrong bytes."""

    nature = Nature.UNSUPPORTED


class ResourceLimitExceededError(ApmRepoError):
    """A requested size exceeds a safety ceiling (a guard against a corrupt
    or hostile repository's implausible sizes, e.g. one ``DedupFile.read()``)
    or the free disk space a temporary copy needs with a reserve left
    over (``storage.disk_space``); not a claim that the bytes are damaged."""

    nature = Nature.UNSUPPORTED


class WorkerProcessError(ApmRepoError):
    """A worker process of an export or a FULL verify died (killed, out of
    memory, crashed), so the operation was aborted. Not a statement about
    the repository's data."""

    nature = Nature.IO
