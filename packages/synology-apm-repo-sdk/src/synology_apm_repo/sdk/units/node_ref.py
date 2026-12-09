"""``NodeRef`` — a stable string address for any browsable
node, shared by CLI arguments, TUI breadcrumbs/bookmarks and error
messages.

Three shapes share the same ``<repo-path>#<seg>/<seg>/...`` structure.
The machine-made ones start their fragment with ``@``, so which shape a
ref is never depends on what a display name looks like:

======================================================  =====================================================
shape                                                   example
======================================================  =====================================================
canonical (``@cat:``/``wl:``/``ver:`` prefixed)         ``repository#@cat:1/wl:2/ver:abc-uid/Inbox/Subject``
raw (``file_map`` fallback axis, diagnostic-mode only)  ``repository#@raw/VM-uid/.../disk.img``
human (display names, everything else)                  ``repository#Test-Workload-01/CORP-PC-001/2026-08-07 09:00``
======================================================  =====================================================

A human ref whose first name starts with ``@`` writes it as ``%40``.

Canonical refs are stable across display-name changes — the right form
for scripts and bookmarks. Human refs are what breadcrumbs and ``ls``
show; ``disambiguate`` appends a hash suffix when two same-level nodes
would otherwise show the same name. Below the version, a provider defines
the segments: in a version's volumes (``BrowseView`` of a version of disks) a
volume's canonical segment is its fs-inspect key and its human one its name, and
an entry's is its fs-inspect id in both.

**View**: a ref also carries the ``View`` it reads its version in
(``units.views``), since the same segments name different nodes in a
version's volumes and in its backup items. Every ref is made with its view:
the view is not part of the string form, so ``NodeRef.parse`` takes it, and
every node a provider lists carries its provider's. A version's own ref has the
same segments in every view, so a ref of a version's root reads in the view it is
parsed in.

**Escaping**: a segment may itself contain ``#``, ``/``, ``%``, or a character
``presentation.visible`` escapes (a control or bidirectional formatting
character) — each is percent-encoded before segments join with ``/``, decoded
back on split, so ``NodeRef.parse(str(ref), view=ref.view)`` gives
``ref`` back: the segments survive, the view only when passed again.
``repo_path`` itself is never encoded
(split off at the *first* ``#``), so a literal ``#`` inside it can't
round-trip. A lone empty-string segment (``NodeRef(path, ("",), view=...)``) isn't
representable either: it encodes identically to no segments at all.
"""

from __future__ import annotations

import dataclasses
import enum
import hashlib
from collections import Counter
from collections.abc import Sequence
from typing import TYPE_CHECKING, Protocol, override
from urllib.parse import unquote

from ..identifiers import CatalogId, VersionUid, WorkloadId, resolve_catalog_id
from ..presentation.format import invisible
from .views import BrowseView, View

if TYPE_CHECKING:
    from ..catalog.version import Version
    from ..catalog.workload import Workload
    from ..dedup.repository import DedupRepo

_RESERVED = frozenset("#/%")


class RefKind(enum.Enum):
    """Which of the module docstring's three shapes a ``NodeRef`` is."""

    CANONICAL = "canonical"
    RAW = "raw"
    HUMAN = "human"


def _encode_segment(segment: str) -> str:
    out: list[str] = []
    for ch in segment:
        if ch in _RESERVED or invisible(ch):
            out.extend(f"%{b:02X}" for b in ch.encode("utf-8"))
        else:
            out.append(ch)
    return "".join(out)


def _decode_segment(segment: str) -> str:
    try:
        return unquote(segment, errors="strict")
    except UnicodeDecodeError:
        raise ValueError(f"invalid percent-encoding in segment {segment!r}") from None


#: Starts the fragment of a canonical or raw ref.
_MACHINE_SIGIL = "@"


@dataclasses.dataclass(frozen=True, slots=True)
class NodeRef:
    """``repo_path`` is a store-relative or filesystem path to the
    repository root (unencoded — it is a path, not ref content);
    ``segments`` are the decoded logical path components after the ``#``
    (a canonical ref's first three keep their ``cat:``/``wl:``/``ver:``,
    a raw ref's first is ``raw``); ``kind`` is which shape it is; ``view``
    (keyword-only, always given) is how it reads its version, compared with
    the rest but not written by ``str()``.
    """

    repo_path: str
    segments: tuple[str, ...] = ()
    kind: RefKind = RefKind.HUMAN
    view: View = dataclasses.field(kw_only=True)

    @override
    def __str__(self) -> str:
        encoded = "/".join(_encode_segment(s) for s in self.segments)
        if self.kind is not RefKind.HUMAN:
            encoded = _MACHINE_SIGIL + encoded
        elif encoded.startswith(_MACHINE_SIGIL):
            encoded = "%40" + encoded[1:]
        return f"{self.repo_path}#{encoded}"

    @classmethod
    def parse(cls, text: str, *, view: View) -> NodeRef:
        """Inverse of ``__str__``, reading its version in ``view``: the string form carries
        no view, so the caller names the one it means.

        Raises:
            ValueError: ``text`` has no ``#`` at all (not a ref), its ``@``
                form is neither ``@cat:`` nor ``@raw``, or a segment's
                percent-encoding is not valid UTF-8.
        """
        if "#" not in text:
            raise ValueError(f"not a NodeRef (missing '#'): {text!r}")
        repo_path, fragment = text.split("#", 1)
        kind = RefKind.HUMAN
        if fragment.startswith(_MACHINE_SIGIL):
            fragment = fragment.removeprefix(_MACHINE_SIGIL)
            head = fragment.split("/", 1)[0]
            if head == "raw":
                kind = RefKind.RAW
            elif head.startswith("cat:"):
                kind = RefKind.CANONICAL
            else:
                raise ValueError(f"not a NodeRef ('@' must start '@cat:' or '@raw'): {text!r}")
        segments = tuple(_decode_segment(part) for part in fragment.split("/")) if fragment else ()
        return cls(repo_path, segments, kind, view=view)

    @property
    def canonical_ids(self) -> tuple[CatalogId, WorkloadId, VersionUid] | None:
        """``(catalog_id, workload_id, version_uid)`` if this is a
        canonical ref with a well-formed prefix, else ``None``.
        ``catalog_id`` is a plain string, never parsed as an int here — an
        object-storage ``CatalogId`` is a repo-id string, not always an
        integer the way a vault's ``connection_config_id`` is."""
        if self.kind is not RefKind.CANONICAL:
            return None
        try:
            catalog_id = self.segments[0].removeprefix("cat:")
            workload_id = int(self.segments[1].removeprefix("wl:"))
            version_uid = self.segments[2].removeprefix("ver:")
        except (IndexError, ValueError):
            return None
        return CatalogId(catalog_id), WorkloadId(workload_id), VersionUid(version_uid)

    @property
    def extra_segments(self) -> tuple[str, ...]:
        """Segments beyond the fixed prefix — the provider-internal path
        (mail folder, mail subject, ...) for canonical refs; the
        ``file_map`` path's own components (one per path segment — join
        with ``"/"`` to recover the literal path) for raw; everything, for
        human refs."""
        kind = self.kind
        if kind is RefKind.CANONICAL:
            return self.segments[3:]
        if kind is RefKind.RAW:
            return self.segments[1:]
        return self.segments

    # -- construction helpers ---------------------------------------

    @classmethod
    def canonical(
        cls,
        repo_path: str,
        *,
        catalog_id: CatalogId,
        workload_id: WorkloadId,
        version_uid: VersionUid,
        extra: Sequence[str] = (),
        view: View,
    ) -> NodeRef:
        return cls(
            repo_path,
            (f"cat:{catalog_id}", f"wl:{workload_id}", f"ver:{version_uid}", *extra),
            RefKind.CANONICAL,
            view=view,
        )

    @classmethod
    def raw(cls, repo_path: str, file_map_path: str) -> NodeRef:
        """A ``file_map`` path's ref, one segment per path component ("raw/VM-uid/dir/disk.img").
        It names no version, so no view tells it apart: its view is ``BrowseView``."""
        return cls(repo_path, ("raw", *file_map_path.split("/")), RefKind.RAW, view=BrowseView())

    @classmethod
    def human(cls, repo_path: str, *names: str, view: View) -> NodeRef:
        return cls(repo_path, tuple(names), view=view)

    def child(self, *extra: str) -> NodeRef:
        """Extends this ref's segments by ``extra`` — for a provider
        appending segments to an already-resolved node's ref (a
        diagnostic leaf, synthetic entry, ...), not the version root
        (``canonical_ref_for`` covers that)."""
        return dataclasses.replace(self, segments=(*self.segments, *extra))

    def in_view(self, view: View) -> NodeRef:
        """This ref, reading its version in ``view``."""
        return dataclasses.replace(self, view=view)


def canonical_ref_for(repo: DedupRepo, version: Version, extra: Sequence[str] = (), *, view: View) -> NodeRef:
    """``NodeRef.canonical`` for ``version``, within ``repo``, in ``view``.

    ``catalog_id`` is ``repo.layout.repo_id`` when set (unique per bucket),
    else ``version.connection_config_id`` — unique within a vault, and an
    object-storage repo with no derivable repo-id is the only catalog
    reachable from its root."""
    catalog_id = resolve_catalog_id(repo.layout.repo_id, version.connection_config_id)
    return NodeRef.canonical(
        repo.layout.repo_root,
        catalog_id=catalog_id,
        workload_id=version.workload_id,
        version_uid=version.version_uid,
        extra=extra,
        view=view,
    )


class _HasCatalogIdentity(Protocol):
    """Structural stand-in for ``api.Catalog``, which sits in a layer above
    this module."""

    @property
    def display_name(self) -> str: ...
    @property
    def catalog_id(self) -> CatalogId: ...


def catalog_pairs(catalogs: Sequence[_HasCatalogIdentity]) -> list[tuple[str, str]]:
    """``(display_name, catalog_id)`` pairs, in ``catalogs``' own order —
    feeds ``disambiguate()``/``match_display_name()``."""
    return [(c.display_name, str(c.catalog_id)) for c in catalogs]


def workload_pairs(workloads: Sequence[Workload]) -> tuple[list[tuple[str, str]], list[str | None]]:
    """Same shape as ``catalog_pairs``, for ``Workload``, plus each
    workload's ``type_hint`` — feeds ``disambiguate()``'s ``hints``
    alongside its ``pairs``."""
    return [(w.display_name, w.workload_uid) for w in workloads], [w.type_hint for w in workloads]


def version_pairs(versions: Sequence[Version]) -> list[tuple[str, str]]:
    """Same shape as ``catalog_pairs``, for ``Version``."""
    return [(v.display_name, v.version_uid) for v in versions]


def disambiguate(names_and_ids: Sequence[tuple[str, str]], *, hints: Sequence[str | None] | None = None) -> list[str]:
    """Append a disambiguating suffix to every name that collides with
    another at the same tree level (the same call's list); names with no
    collision are returned unchanged. ``names_and_ids`` is
    ``(display_name, canonical_id)`` — the stable id, never the display
    name, is what the hash fallback is derived from, so a suffix stays
    the same across renames.

    ``hints`` (parallel, ``None`` where inapplicable) is a human
    differentiator such as ``sub_type``: one GWS/M365 account can produce
    several ``Workload`` rows sharing one ``display_name`` (the account's
    name/email), so a hash alone reads as duplicates. A hint that
    resolves the collision is used instead (``"Alice Example <...> · MAIL"``);
    the hash still applies, appended after the hint, to whatever the
    hint doesn't resolve.
    """
    resolved_hints: Sequence[str | None] = hints if hints is not None else [None] * len(names_and_ids)
    counts = Counter(name for name, _ in names_and_ids)

    candidates: list[str] = []
    for (name, _canonical_id), hint in zip(names_and_ids, resolved_hints, strict=True):
        if counts[name] > 1 and hint:
            candidates.append(f"{name} · {hint}")
        else:
            candidates.append(name)

    candidate_counts = Counter(candidates)

    result = []
    for (_name, canonical_id), candidate in zip(names_and_ids, candidates, strict=True):
        if candidate_counts[candidate] > 1:
            suffix = hashlib.sha256(canonical_id.encode("utf-8")).hexdigest()[:4]
            result.append(f"{candidate} #{suffix}")
        else:
            result.append(candidate)
    return result


def disambiguate_catalogs(catalogs: Sequence[_HasCatalogIdentity]) -> list[str]:
    """Disambiguated display names for ``catalogs``, in the same order."""
    return disambiguate(catalog_pairs(catalogs))


def disambiguate_workloads(workloads: Sequence[Workload], *, use_type_hint: bool = True) -> list[str]:
    """Same idea as ``disambiguate_catalogs``, for ``Workload``, folding
    in ``workload_pairs()``'s ``type_hint`` disambiguation hint by
    default. ``use_type_hint=False`` skips it, for ``workloads`` already
    grouped by ``type_hint``."""
    pairs, hints = workload_pairs(workloads)
    return disambiguate(pairs, hints=hints if use_type_hint else None)


def disambiguate_versions(versions: Sequence[Version]) -> list[str]:
    """Same idea as ``disambiguate_catalogs``, for ``Version``."""
    return disambiguate(version_pairs(versions))


def match_display_name[T](
    target: str,
    pairs: Sequence[tuple[str, str]],
    objects: Sequence[T],
    *,
    hints: Sequence[str | None] | None = None,
) -> T | None:
    """Match ``target`` against the *displayed* form of ``pairs``
    (``(display_name, stable_id)``) after running the collision suffix
    through ``disambiguate`` — the same transform ``ls``/``tree`` apply,
    so a name copied straight out of their output resolves back exactly.

    ``hints`` must match whatever the display side passed to its own
    ``disambiguate`` call for these same ``pairs``."""
    for name, obj in zip(disambiguate(pairs, hints=hints), objects, strict=True):
        if name == target:
            return obj
    return None


def ambiguous_matches(
    target: str,
    pairs: Sequence[tuple[str, str]],
    *,
    hints: Sequence[str | None] | None = None,
) -> list[str]:
    """The disambiguated names among ``pairs`` whose *pre-suffix* display
    name equals ``target``. Meant to be called only after
    ``match_display_name`` returned ``None`` for the same
    ``target``/``pairs``/``hints`` — under that precondition, a
    non-empty result means ``target`` collided at this level (real
    ambiguity); empty means it doesn't exist here at all."""
    return [name for (raw, _id), name in zip(pairs, disambiguate(pairs, hints=hints), strict=True) if raw == target]
