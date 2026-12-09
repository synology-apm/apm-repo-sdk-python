"""``db/<name>`` and ``repo_info`` generation selection: ``Generations``, which
``dedup/repository.py`` holds one of per opened repository. A vault takes the
largest sequence suffix (``resolve_seq_path``); S3/Azure takes the rule below
(FORMAT-SPEC.md: Generation selection), which lives only here.

The naive "largest ``.<N>`` suffix" rule (``resolve_seq_file``) is not enough
here: a ``db/<name>`` generation can be written to S3/Azure before its
transaction commits, so the largest suffix can be uncommitted or superseded.
The answer needs the transaction log:

1. **``latest_txn``** (``Generations.latest_transaction_id``): the largest
   ``repo_transactions/repo_transaction.<N>`` filename, opened and
   parsed — the answer is that file's *embedded* ``transaction_id``,
   never the filename's own ``<N>`` (the two are not the same number).
2. **``file_map``/``repo_info``** (anything not in ``SUPPLEMENTAL_TABLES``):
   among ``db/<name>.<N>``'s suffixes, the largest one **strictly less
   than** ``latest_txn`` — a generation written at or after the latest
   committed transaction is exactly the "written but not yet committed"
   case above.
3. **The 9 supplemental tables** (``SUPPLEMENTAL_TABLES``) use an
   independent, simpler rule: the largest suffix that also has a
   matching ``suppl_transaction_ids/<N>`` marker file — a numbering
   completely unrelated to ``repo_transactions/``'s own.

A logical name with no ``.<N>`` variant falls back to the bare name.
"""

from __future__ import annotations

from ..asynccache import AsyncKeyedCache
from ..errors import NotFoundError
from ..format.repo_transaction import parse_repo_transaction
from .base import ObjectStore, join_path
from .dircache import DirCache
from .layout import RepoKind, RepoLayout
from .seqid import resolve_seq_path

#: The supplemental tables, resolved by the ``suppl_transaction_ids/`` marker
#: rule, not the transaction-log rule (FORMAT-SPEC.md: Generation
#: selection). ``copy_target_file`` is listed for completeness; it shares
#: ``copy_target_version``'s physical file (see ``PHYSICAL_NAME_ALIASES``).
SUPPLEMENTAL_TABLES = frozenset(
    {
        "agent_connection",
        "connection_config",
        "copy_file",
        "copy_source_version",
        "copy_target_version",
        "copy_target_version_meta",
        "copy_target_file",
        "file_meta",
        "workload_config",
    }
)

#: Logical ``db/<name>`` names with no on-disk object of their own:
#: ``copy_target_file`` lives inside the ``copy_target_version[.N]`` file.
#: ``DedupRepo.db`` applies it before generation resolution, on both layouts.
PHYSICAL_NAME_ALIASES: dict[str, str] = {"copy_target_file": "copy_target_version"}

REPO_TRANSACTIONS_DIR = "repo_transactions"
SUPPL_TRANSACTION_IDS_DIR = "suppl_transaction_ids"


def _numeric_suffixes(names: list[str], base: str) -> list[int]:
    """The ``<N>`` of every ``<base>.<N>`` entry in ``names`` with an ASCII
    decimal ``<N>``; bare ``<base>`` never matches."""
    prefix = base + "."
    result = []
    for name in names:
        if name.startswith(prefix):
            suffix = name[len(prefix) :]
            if suffix.isascii() and suffix.isdigit():
                result.append(int(suffix))
    return result


class Generations:
    """The generation each logical name of one opened repository resolves to
    (``repo_info``, ``db/<name>``): on a ``RepoKind.OBJECT_STORE`` layout by
    FORMAT-SPEC.md: Generation selection, on a ``VAULT`` by the
    sequence-suffix rule (``resolve_seq_path``).

    Every name is chosen against one committed transaction: the latest
    transaction id is read once and kept until ``invalidate``, as
    ``dir_cache`` keeps the listings it is chosen from.

    Args:
        store: The repository's store.
        layout: The repository's layout; its ``repo_root`` holds
            ``repo_transactions`` and ``suppl_transaction_ids``.
        dir_cache: Lists every directory a resolution reads.
    """

    def __init__(self, store: ObjectStore, layout: RepoLayout, dir_cache: DirCache) -> None:
        self._store = store
        self._layout = layout
        self._dir_cache = dir_cache
        self._transactions_dir = join_path(layout.repo_root, REPO_TRANSACTIONS_DIR)
        self._suppl_dir = join_path(layout.repo_root, SUPPL_TRANSACTION_IDS_DIR)
        self._latest: AsyncKeyedCache[None, int] = AsyncKeyedCache(self._read_latest, maxsize=1)

    @property
    def dir_cache(self) -> DirCache:
        """The listings resolutions are chosen from."""
        return self._dir_cache

    def invalidate(self) -> None:
        """Forget the transaction id and the listings; the next resolution
        reads them again."""
        self._latest.invalidate()
        self._dir_cache.invalidate()

    async def latest_transaction_id(self) -> int:
        """The latest *committed* transaction id: the ``transaction_id``
        embedded in the highest-numbered ``repo_transaction.<N>`` file.

        Raises:
            NotFoundError: ``repo_transactions`` holds no ``repo_transaction.<N>``.
            DataCorruptError: That file is corrupt (see ``parse_repo_transaction``).
        """
        return await self._latest.resolve(None)

    async def _read_latest(self, _: None) -> int:
        names = await self._dir_cache.listdir(self._transactions_dir)
        suffixes = _numeric_suffixes(names, "repo_transaction")
        if not suffixes:
            raise NotFoundError("no repo_transaction.<N> files found", ref=self._transactions_dir)
        path = join_path(self._transactions_dir, f"repo_transaction.{max(suffixes)}")
        return parse_repo_transaction(await self._store.read(path)).transaction_id

    async def resolve(self, dir_path: str, name: str) -> str:
        """The store path of logical ``name`` in ``dir_path``. On object
        storage: the largest ``.<N>`` strictly less than the latest committed
        transaction for most tables, the largest ``.<N>`` with a matching
        ``suppl_transaction_ids`` marker for the supplemental tables, and the
        bare name when no ``.<N>`` variant exists.

        Raises:
            NotFoundError: No file matches ``name``, or ``.<N>`` variants
                exist but none is valid under the applicable rule (an
                inconsistent or partial repository copy), or
                ``repo_transactions`` holds no ``repo_transaction.<N>``.
            DataCorruptError: The latest ``repo_transaction.<N>`` is corrupt.
        """
        if self._layout.kind is not RepoKind.OBJECT_STORE:
            return await resolve_seq_path(self._dir_cache, dir_path, name)
        suffixes = _numeric_suffixes(await self._dir_cache.listdir(dir_path), name)
        if not suffixes:
            return join_path(dir_path, name)
        if name in SUPPLEMENTAL_TABLES:
            markers = await self._dir_cache.listdir(self._suppl_dir)
            suppl_ids = {int(n) for n in markers if n.isascii() and n.isdigit()}
            valid = [s for s in suffixes if s in suppl_ids]
            if not valid:
                raise NotFoundError(
                    f"no {name!r} generation has a matching supplemental marker",
                    ref=f"{dir_path}: candidates={sorted(suffixes)} markers={sorted(suppl_ids)} "
                    f"suppl_dir={self._suppl_dir!r}",
                )
        else:
            latest_txn = await self.latest_transaction_id()
            valid = [s for s in suffixes if s < latest_txn]
            if not valid:
                raise NotFoundError(
                    f"no {name!r} generation is committed",
                    ref=f"{dir_path}: candidates={sorted(suffixes)} latest_txn={latest_txn}",
                )
        return join_path(dir_path, f"{name}.{max(valid)}")
