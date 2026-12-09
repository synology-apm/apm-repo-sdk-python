# Architecture

This document is the stable design contract of this repository: the layers,
the packaging, and the conventions that hold across every feature. It is for
contributors who need to know where code belongs and why it is shaped the way
it is. A module's own docstring explains the details of that module.

---

## What this project is

An offline, read-only reader for Synology ActiveProtect's dedup backup
repository format (APV/Object-Storage). It never talks to a running
ActiveProtect service. It decodes the on-disk bytes of a *copied-out* dedup
repository directly, following [`FORMAT-SPEC.md`](FORMAT-SPEC.md). Its users
do support and forensics work: verifying a landed backup, or extracting a
single file, mailbox item or disk image without the original backup service.

Three distributions, one uv workspace:

| distribution | import | role |
|---|---|---|
| `synology-apm-repo-sdk` | `synology_apm_repo.sdk` | Pure Python, offline, read-only. Layered bottom-up; no console scripts, no UI dependency. |
| `synology-apm-repo-cli` | `synology_apm_repo.cli` | Thin CLI, depends only on the SDK. Used by scripts, CI, and integration tests. |
| `synology-apm-repo-browser` | `synology_apm_repo.browser` | Textual TUI, depends only on the SDK (never on the CLI). |

`synology_apm_repo/` is a PEP 420 native namespace package: no distribution
ships an `__init__.py` at that level. Only these three distributions share
it; the distribution names (`synology-apm-repo-*`) carry the family identity,
not the import root.

A distribution that ships a command names its console script after itself
(`synology-apm-repo-cli`, `synology-apm-repo-browser`; the SDK has none), and
that is the only name. `uvx <dist>` and `pipx run <dist>` run the same-named
command by default; any other name would force `--from` on every call.

---

## Reading a file, end to end

The path a read takes through the layers below:

1. A caller opens a `Session` and gets a `Repository` (one vault or bucket).
2. A `NodeRef` names a place. `Repository.locate()` picks the `Catalog` (one
   connection) and the version, and opens the version's `VersionViews`.
3. The `VersionViews` hands out the `UnitProvider` for the view the ref reads
   in. The provider lists folders (`children`) and opens a leaf (`unit`) as a
   `RestorableUnit` whose `content` is a `ContentSource`.
4. The content reads through a `DedupFile`: the composition record's chunk
   map turns a file offset into chunk addresses.
5. `Pool` reads those chunks from bucket files, decrypting and decompressing
   them.
6. Every byte comes from an `ObjectStore` (local disk, S3, Azure or SMB).

---

## Layers and their contracts

Each layer is *self-contained*: the layer above needs one data type and one
narrow method set from the layer below, never knowledge of what is two layers
down. This is the most important structural rule in the codebase. "Does this
belong here" almost always reduces to "which layer's contract does this
touch".

| layer | module | responsibility |
|---|---|---|
| Repository Layer | `api/` (+ `diagnostics.py`/`export.py` siblings) | `Session`/`Repository`/`Catalog` facade, re-exported by the top-level `sdk` package: the entry point for every consumer |
| Unit Layer | `units/` (minus `content/`; includes the `saas/` subpackage: Mail/Drive/Contact/Calendar/Site/Teams/raw providers) | tree navigation: `Node`/`RestorableUnit`/`UnitProvider`/`NodeRef`, provider skeletons, dispatch |
| Content Layer | `units/content/` | concrete `ContentSource` implementations + pure content-rendering functions |
| Catalog Layer | `catalog/` | `Connection`/`Workload`/`Version`: plain SQLite, cheap to enumerate |
| Dedup Layer | `dedup/` | `DedupFile`/`ByteRangeView`: `(stream, session, offset) → bytes`, the core contract |
| Storage Layer | `storage/` | `ObjectStore` + path/generation resolution (seq-id, S3 multi-generation rules) |
| Codec Layer | `format/` | pure `bytes ↔ dataclass` codecs, zero I/O |

```mermaid
graph BT
    Codec["Codec Layer<br/>format/"]
    Storage["Storage Layer<br/>storage/"]
    Dedup["Dedup Layer<br/>dedup/"]
    Catalog["Catalog Layer<br/>catalog/"]
    Content["Content Layer<br/>units/content/"]
    Unit["Unit Layer<br/>units/ (tree navigation)"]
    Repository["Repository Layer<br/>api/"]

    Storage --> Codec
    Dedup --> Storage
    Dedup --> Codec
    Catalog --> Storage
    Catalog --> Dedup
    Content --> Dedup
    Content --> Storage
    Unit --> Catalog
    Unit --> Content
    Unit --> Dedup
    Unit --> Storage
    Repository --> Unit
    Repository --> Catalog
    Repository --> Dedup
    Repository --> Storage

    Content -. "implements Unit Layer's ContentSource contract" .-> Unit
```

### Modules outside the stack

Some modules are not layers. Any layer may import them:

| module | what it holds | may import |
|---|---|---|
| kernel primitives: `errors.py`, `identifiers.py`, `names.py`, `findings.py`, `asynccache.py`, `cachemanager.py`, `concurrency.py`, `positional_io.py` | shared types and helpers | no layered package |
| `_util/` | guarded JSON parsing, close sweeps and cancellation-safe cleanup, `AsyncOnce` lazy init | no layered package |
| `presentation/` | rendering every frontend shares | no layered package, except `presentation/wording.py`: it reads the Unit Layer's types and ranks with that layer |
| `profiles/` | saved S3/Azure/SMB connection profiles | the modules above, and of the Storage Layer only: `storage.base.ObjectStore`, `storage.smb.DEFAULT_SMB_PORT`, each backend's `*StoreDescriptor` (whose `cache_identity` names a profile's store in the disk cache) and, lazily, `list_buckets`/`list_containers`, to build and enumerate the stores it returns |

`scripts/check_sdk_layers.py` (run by `make test`) enforces the layer
direction and the rules in this table. It also checks that `units/content/`
reaches the Unit Layer only through `units/base.py` and
`units/provider_kit.py`, that every top-level module is classified, and that
there are no import cycles.

### Why Catalog sits below Unit

The Catalog Layer only consumes Storage and Dedup: it reads `db/*` SQLite
tables. The Unit Layer needs catalog's `Version`/`Workload` dataclasses to know
which `copy_meta_file` directory or SaaS stream to open. The reverse order
would be circular. Dispatch (`provider_for(version)`) therefore lives in
`units/dispatch.py`, not in `catalog`: catalog exports plain data, never
behavior.

### The shared contract: `DedupFile`

Every layer above Dedup depends on `DedupFile`. Anything that can compute
`(stream_id, session_id, comp_offset)` gets a logical file with
`read(offset, length)`; Catalog and above never touch buckets, chunks or
crypto. The second shared primitive is `ByteRangeView`, a sub-range of a
`DedupFile`. FS uses it for `content_dedup_id` + `file_size`, SaaS for
`object_table.(offset, length)`.

---

## Codec Layer: `format/`, zero I/O

Pure `bytes → dataclass` and `bytes → bytes` functions: header parsing,
chunk-map decoding, SizeStore bit-unpacking, compression, AES-CTR/GCM crypto.
This is the only layer that tracks the on-disk spec bit for bit, and the
easiest to test with synthetic bytes. Nothing here is async.

`compression.iter_decompressed_zstd()` yields decompressed pieces and checks
a running total against a ceiling. A caller writing to a real file
(`storage/sqlite_source.py`'s `_peel_into()`, the streaming form of `peel()`)
therefore never holds the whole payload in memory, which bounds a
decompression bomb. The write itself happens one layer up.
`decompress_zstd_stream()` is the `bytes → bytes` wrapper over the same
generator.

Any layer may import a narrow `format/` function directly. The "never two
layers down" rule is about another layer's *state* and *I/O*, and a pure codec
function has neither. `catalog/version.py`'s `decrypt_version_spec`,
`units/saas/services.py`'s `zstd_content_size` and `api/catalog.py`'s
`RepoInfo` are intentional skip-layer imports.

---

## Storage Layer: `storage/`, getting the bytes

### The `ObjectStore` contract

`ObjectStore` has four `async def` read methods (`read`/`size`/`exists`/
`listdir`) plus `close()` (a no-op where nothing is held, as for
`LocalFsStore`), and nothing else.

- `listdir` returns `Entry(name, size, is_dir, version)` values sorted by name. A
  file carries the size its listing reported (S3/Azure list responses,
  `scandir` and SMB directory entries all have it, so a sized listing costs no
  extra request); a directory has `None` and `is_dir`, as the listing says
  (an S3/Azure common prefix, a `scandir`/SMB directory entry). A remote
  file also carries its `version` (S3's and Azure's ETag, SMB's change
  time), which changes whenever it is rewritten; a local one has `None`.
  `list_names()` is the names-only view.
- Every backend failure surfaces as `NotFoundError`, `PermissionDeniedError`
  or `StorageBackendError` (network, timeout, service or OS I/O error), never
  a client library's own exception.
- Code that turns unreadable data into a verify finding, a skipped layout or
  a stopped walk re-raises `StorageBackendError`: a transport failure says
  nothing about the data.
- **No backend caches anything per path.** Every `read()` is a fresh fetch
  (open + pread + close for `LocalFsStore`/`SmbStore`, a new request for
  `S3Store`/`AzureStore`). The only state shared across calls is a
  transport-level connection pool.

### Backends

| backend | I/O model | connection pool |
|---|---|---|
| `LocalFsStore` (the common case) | thread hop per syscall (see "Async-native, by design") | none |
| `S3Store`, `AzureStore` | native async, on `aiohttp` | `aiohttp`'s TCP/TLS reuse |
| `SmbStore` | thread hop, on a bounded thread pool of its own | independent SMB sessions |

All four are always installed. Their third-party client libraries are
imported lazily, so a caller that never uses them does not pay the import
cost.

`smbprotocol`'s `smbclient` module has no async surface, so `SmbStore`
follows `LocalFsStore`'s thread-hop shape. It uses its own bounded pool rather
than the loop's default executor: a timed-out call's thread cannot be stopped,
and a stalled server would otherwise starve every other `to_thread()` user.
It pools independent sessions because SMB2's credit-window flow control
starts each connection with room for one request in flight; separate sessions
let requests overlap.

### SQLite on top of `ObjectStore`

`storage/sqlite.py`'s `open_sqlite()` and `storage/sqlite_source.py`'s
`SqliteSource`/`peel()` are free functions built on `ObjectStore`, not
protocol methods. Every backend needs them identically:

- `open_sqlite()` materializes the WAL sidecars of an unencrypted on-disk
  SQLite file.
- `peel()` strips the envelope (`aHlT` AES-CTR, zstd frames) of an encrypted
  blob before a SQLite file exists.

Every temp file either one writes first passes `storage/disk_space.py`'s
`reserve_disk_space()`. The write's largest possible size (a plain payload's
length, a zstd frame's declared size, else the caller's fallback cap) must
fit while leaving a reserve free for the rest of the machine; the module
docstring gives the formula. The check counts what this process's other
unfinished temp writes on that disk already hold. A frame with neither a
declared size nor a cap holds the bytes it has written so far, and stops
before it would reach into the reserve or those holds.

### Disk cache of a remote store

`storage/block_cache.py`'s `DiskCache` keeps, on local disk, 256 KiB blocks
of a remote store's bucket files, composition sub-files and the database
files the SDK copies whole, as stored (still encrypted). Each command is a
process of its own, so it is what lets a later command, or the TUI and a
command running at once, read what an earlier one fetched.

- **Which stores.** `await DiskCache.open(dir, max_bytes=...)` prepares a
  directory, raising `OSError` if it cannot be made. A `Session` is given
  one at construction (`Session(disk_cache=...)`) and reads through it
  every store it discovers or opens whose `StoreDescriptor` names a
  `cache_identity`: where the store is, never a secret. The S3, Azure and
  SMB stores, whose listings carry versions, name one; a local store, or
  one built on an injected client, is read as it is. The cache wraps any
  `TracingStore`, so a trace shows only real store calls. A `CachingStore` over a described store is
  itself described (`CachingStoreDescriptor`), so an export's worker
  processes read through the same directory. The CLI opens one per command
  run with a `--profile` (but `dump`, which opens no `Session`), the TUI one
  per process at start-up.
- **Keys.** A file is cached only once a listing in this run gave its size
  and version (S3's and Azure's ETag, SMB's change time), which the SDK lists
  anyway to pick a sequence suffix. A block's name carries its store, and its
  file's path, size and version, so a rewritten file misses instead of being
  served stale.
- **Location.** `default_disk_cache_dir()`:
  `$SYNOLOGY_APM_REPO_DISK_CACHE_DIR`, else `synology-apm-repo/disk-cache-python`
  in the user's cache folder (`%LOCALAPPDATA%`, `~/Library/Caches`,
  `$XDG_CACHE_HOME` or `~/.cache`), one subdirectory per store. A saved
  profile's `descriptor()` names the same `cache_identity` as the store it
  opens.
- **Admission, sharing and eviction** are in `storage/block_cache.py`'s
  module docstring: the reader decides what is kept (`ObjectStore.read`'s
  `admit`: an `Admit.PASS` read, an export's or verify's sweep or content
  read once ("The read contract"), adds no blocks); processes read and
  write without a lock; and eviction deletes the least recently used blocks,
  every store's together, past the evicting process's `max_bytes`
  (`DEFAULT_DISK_CACHE_BYTES`, 10 GiB, by default).
  `disk_cache_usage()` and `clear_disk_cache()` (the CLI's `cache
  info|clear`) show and delete it.

### Directory listing cache

`DirCache` caches directory listings, bounded by count. Listing again on
every lookup would make an export O(n²), or on object storage cost hundreds of
paginated list calls. It keeps the sizes each listing reports, so a caller
that needs a bucket's size (`Pool.bucket_size`, verify) reads it from the
entry path resolution already filled.

A `DedupRepo` owns two instances, so a scan cannot evict what a lookup
depends on:

- `dir_scan`: Pool leaf directories and Composition directories, which a bulk
  walk touches by the hundreds;
- `dir_fixed`: the few metadata directories (`db`, the repository root,
  `suppl_transaction_ids`, `repo_transactions`), held by the repository's
  `Generations`, which also keeps the latest transaction id read: every
  `repo_info`/`db/<name>` generation an open repository picks is chosen
  against that one transaction.

---

## Dedup Layer: `dedup/`, the core contract

The only layer that knows about chunks, buckets and encryption.

### Reading a logical file

- `Pool`/`BucketReader` open `.buk` files and decode 4096-byte chunks:
  decrypt, then decompress, never the other order.
- `CompositionReader` opens a composition record through the repository's
  `CompositionRoot`, which holds the repo-wide caches of records and of
  chunk-map pages; its `CompositionRecord` pages through the chunk-map
  array. `verify` walks a chunk map it repaired from parity through a
  separate record (`CompositionRecord.repaired`); the stored record keeps
  what storage holds.
- `DedupFile.read_into()` (and the `read()`/`views()`/`stream()` built on it)
  combines these into a byte-addressable logical file. `CompositionRecord`
  finds the page holding an offset without scanning the array, a hard
  performance requirement: one file's chunk-map array can hold tens of
  millions of entries. A small array is read whole by its first search; a
  larger one is searched in O(log pages) rounds of page reads, and a forward
  walk reads ahead in growing runs (`dedup/composition_reader.py`).
- `DedupRepo` (`dedup/repository.py`, one opened repository) hands these out:
  `open_file()`/`open_composition()` for a `DedupFile`,
  `composition_reader()`, and `new_pool(verify=...)` for an operation that
  needs a `Pool` with its own caches and verify policy. No caller builds them
  from the repository's root paths.

An interactive `read_into()`/`read()` is always bounded by its caller. It
expands chunk runs per bucket (`dedup_file.py`'s `_bucket_groups()`, over
`chunk_walk.iter_chunk_runs()`) and reads each bucket's chunks in one
`Pool.place_chunks()` call, through its chunk cache (`_fill_groups()`): one
bucket's groups together, up to `_READ_BUCKETS_IN_FLIGHT` buckets at once.
Each chunk is copied into the caller's buffer as its decode block decodes,
so a bucket's read holds one block's plaintext, not all of it.

### Sweeps: `chunk_walk.py`

`chunk_walk.py` (`plan_chunks_windowed()`/`exec_chunks()`) is the
plan/execute engine for every sweep of more than one chunk over an unbounded
range (export, and verify FULL's per-bucket decode). It groups DATA chunks by
`(stream_id, bucket_id)` and fetches them with merged reads per bucket, so a
dedup'd file's scattered chunk references are read in disk order instead of
re-visiting the same `.buk` file at random.

Export and verify FULL both read through `chunk_walk.read_verified_blocks()`.
It hands over each 1024-chunk block before decoding the next (a bucket in
flight holds its reads plus one block of plaintext) and reads the bucket's
stored fingerprints once.

### Export

A content source exports a range of itself:
`ContentSource.export_range(writer, start, end, ctx)` writes `[start, end)` at
offsets relative to `start`, and `planned_bytes(start, end)` is the progress
total (the bytes it will write as data).

- `ExportOptions` is what the caller asks for: `holes` (`Holes.LEAVE` leaves
  the ranges with no data unwritten where the writer reads them back as zero,
  `Holes.ZERO` writes them as zeros), `progress` (called with bytes done and
  the total) and `ExportTuning`.
- `ExportContext` is one export's run state, apart from the options: the
  progress count, the bucket-reader cache every range of the export shares,
  and the worker pool the ranges share when the export has several parts
  (`share_workers()`: started by the first window worth it, then used by every
  later one). `run_export()` opens one per export and closes it after.
- Dedup-backed content has its own engine:
  `export_scheduler.py::export_to_writer()`, used by
  `DedupFile.export_range()`/`ByteRangeView.export_range()` and, per fragment
  through `export_fragments_to_writer()`, by the Content Layer's
  `VirtualDiskContentSource`. Its `planned_bytes` is the real `DATA` bytes.
  The test suite keeps a naive per-chunk export as an independent correctness
  oracle.
- Every other `ReadIntoContent` (local files, guest files, built artifacts)
  shares `range_export.py::export_data_ranges()`. It reads only the
  source's `data_ranges` (widened to 4096-byte boundaries), cut into blocks, in
  windows of `ExportTuning.read_block` bytes (default 8 MiB), each window one
  vectored read, two windows in flight. It hands the writer every write and
  zero-fill in offset order; a window is written once it is read whole. A
  block is the window split among the source's `queue_depth()` reads, at least
  1 MiB. A guest file reads a window as one fs-inspect `File.read_ranges`, which
  reaches its disk as `read_batch`es, each one `read_ranges` planned by bucket;
  other sources read a window's blocks through `read_into()`, `queue_depth()` at
  once.
- A disk's `export_range` (`RandomAccessContent`) also takes a mask, `within`:
  only the data inside its spans is data, the rest of the range holes, in one
  export (for dedup-backed content, one plan: `plan_chunks_windowed(within=)`).

**Unused blocks.** A disk image opened for an export
(`UnitProvider.open_for_export(node, DiskReadOptions)`, which `DeviceProvider`
overrides for its disk images) decides whether the blocks no guest file system
uses count as data (`Unused`). With `Unused.OMIT`, the
default, its content is `units/content/used_ranges.py`'s
`UsedRangesContent`: the disk's data within fs-inspect's map of the disk
(`DiskSet.map`, `BlockClass.USED`, widened to 4096 bytes; what fs-inspect
cannot read counts as used); the map comes from `DiskViews`, which reads the
version's disks as one disk set, for a single disk image's export too. Its
export is the disk's own, in one call, with the used spans as the mask, and
writes the rest as `Holes` says. So by default the guest's deleted files and
the files the map leaves out (the page file, the hibernation file, the
shadow-copy area) are not restored. Only when the map definitely cannot be had
(a disk set fs-inspect cannot interpret: an error whose `nature` is definite) is the disk read whole (`Unused.KEEP`), with
`OpenedItem.fallback` saying why; the repository failing to serve the disks,
or any other error, fails the open. `Holes` and `Unused` are two options
everywhere: the CLI's `export --holes leave|zero --unused omit|keep`, the
browser's `--holes`/`--unused`, and the hypervisor-restore examples'.

**Sinks.** The destination side is its own contract, `export_sink.py`'s
`ExportSink` (`segment_size`/`open`/`begin_segment`/`commit`/`abort`; public
in `sdk.export` for consumers writing their own sink).

- An export is cut into segments. `begin_segment` hands out each segment's
  `SegmentWriter`, and `run_export()` completes it before asking for the next.
- The scheduler writes through an `ExportWriter`: `write_at`/`write_zero`/
  `caps`/`preallocated`, plus `worker_target()` (where a worker process may
  write directly, or `None` when every write stays in the parent) and
  `note_worker_write()` (workers are about to write behind the writer's back).
  The writer is a segment's writer, or the sink itself for a
  `RandomAccessExportSink`: a destination that takes writes at any offset,
  whose one segment is the whole export.
- Every contract is a `Protocol`. `RandomAccessExportSink` and
  `BufferedExportSink` are base classes that inherit them explicitly, so a type
  checker flags an implementation missing a member.
- The caller owns the lifecycle: `run_sink_export()` does open → body → commit
  and aborts on any failure, so one writer can take several sources (a disk's
  fragments, through `OffsetWriter`).
- `export_scheduler.py` only writes through the writer; its
  `_ExportAccounting` counts bytes and applies the `holes` policy.

**In-order destinations.** A destination that takes bytes in order only (a
zip entry, an upload stream) extends `buffered_export_sink.py`'s
`BufferedExportSink`. It holds each segment in a `Slot` of a `SlotPool`
(`segment_buffers.py`): one shared-memory block, or one sparse temporary file
(`storage="spool"`), holding every slot side by side. The exporter's
out-of-order writes, including worker processes', land there, and completed
segments are flushed in order on a background task while the exporter fills
the next. The SDK README's "A destination that takes bytes in order only"
covers its knobs.

**Local files.** `local_file_sink.py`'s `LocalFileSink` is the local-file
implementation (fd primitives in `local_file_io.py` and `positional_io.py`).
One writer thread owns the fd and closes it. A `Destination` says how the file
is staged (`<dst>.part`, in place, or in a staged folder) and whether it
replaces one already there. A `Holes.ZERO` (`--holes zero`) export preallocates the
whole file in `open()` (`posix_fallocate`; `fcntl(F_PREALLOCATE)` on macOS)
where the platform and file system allow, so a full disk fails before any data
is decoded and the zero-fill is skipped.

**Entry points.** `api/export.py::run_export()` exports a content into a
sink. An item is exported by `api/export_item.py`'s `export_item()`: it opens
the item (`UnitProvider.open_for_export`, a disk image read as the caller's
`DiskReadOptions` say), runs `run_export()` and, into a `LocalFileSink`,
writes the item's metadata; the CLI's `export`, the browser and the examples
export a single item through it. A folder export is `api/export_tree.py`'s
`plan_tree_export()` / `preflight_tree()` / `run_tree_export()`, which opens
each item the same way and runs `run_export()` once per file. Both take
`ExportOptions` (holes, progress, tuning, metadata; a folder export's per-item
progress comes from its `on_item_start` callback) and `DiskReadOptions`; the CLI's
`export --workers`/`--concurrent-reads` fill the `ExportTuning`.

An export also writes each item's own metadata where its provider has some
(`UnitProvider.restore_metadata`; `DiskViews` calls fs-inspect's
`Fs.restore_metadata`): a file's right after its content, once it has its
final name (what was read of it for its content is still cached), a
folder's once every item is written, the plan's folders taken in reverse so
each comes after the folders below it (only for a provider whose
`restores_metadata` is set and only with facets to write), the output
folder's only when the run made it. It writes the facets
`ExportOptions.metadata` names, by default every one but `MetadataFacet.ACL`
and `MetadataFacet.OWNER`: a guest's ACL names accounts such as SYSTEM or
Everyone that mean the same on this machine, so a guest's Windows system
folder written with its ACL can deny the current user access to their own
export, and an owner can only be given away with privilege. The CLI's
`export --acl` writes both. Metadata never fails an export: a facet the
destination does not take, or metadata that cannot be read at all, is an
`ExportWarning` (`TreeExport.warnings`, `ItemExport.warnings`); what the
destination has no such thing for is rolled up to one warning per facet.
Files with one `UnitProvider.link_key` (a guest volume's names of one
fs-inspect node) are written once and hard linked, or written again where the
link cannot be made.

**When workers run.** Even when `ExportTuning.workers` asks for worker
processes, the export decodes and writes in-process when:

- the writer has no `worker_target` (the multiprocess path needs a destination
  every worker can open itself), or
- a window touches too few bucket groups (`_MIN_WORKER_GROUPS`), since
  starting a worker pool costs more than it saves.

An export of several parts (segments, a disk's fragments) shares one pool
(`ExportContext.share_workers()`), started under the same rule by the first
window that touches enough bucket groups.

### Verify

`synology-apm-repo-cli verify` runs `units/verify_reachable.py::verify_reachable()`,
which `Repository.verify()`/`Catalog.verify()` call. It walks Catalog →
Workload → Version top-down and checks only data reachable from a live,
browsable version: a stale `db/file_map` row nothing reachable references is
never visited. It resolves each version to its composition extents
(`units/verify_extents.py`) and hands them to `dedup/verify_walk.py`'s
`ReachabilitySweep`, which checks every record and bucket they reach. The
check primitives live in `dedup/verify_checks.py`.

Both levels check every reachable composition record and bucket structurally,
with no row or bucket cap. They differ only in the per-chunk check:

- `VerifyLevel.QUICK` reads no chunk content at all. There is no sampled
  middle tier.
- `VerifyLevel.FULL` routes every live (non-`COMPACTED`) physical chunk in a
  touched bucket through `chunk_walk.read_verified_blocks()`: ciphertext CRC,
  then decrypt, decompress and fingerprint, in merged reads. It checks the
  whole bucket, not only the chunks that caused it to be touched, so it costs
  about as much as a full export of every live version.

Buckets are *discovered* by walking Catalog/Workload/Version serially, then
*checked* concurrently once all are claimed: `VerifyTuning.max_concurrent_reads`
(16) at a time (`verify --concurrent-reads`), or at FULL in worker processes
when the store can be reopened in one. FULL checks run in-process are also
capped by `max_concurrent_decodes` (4, `--concurrent-decodes`). A bucket's
integrity problem is a `Finding`, so it never cancels its siblings; only a
`StorageBackendError` ends the run.

A run takes one `VerifyOptions` (`level`, `scope`, `tuning`).
`VerifyScope` says what it checks. `REPOSITORY` (the default) is the
walk above, the only part `level` applies to. `GUEST` (`verify --guest`, the
guest checks instead of the repository's) is `units/verify_guest.py::verify_guests()`:
for each live disk version it opens `DiskViews`, and
`units/content/guestfs/_verify.py::verify_guest()` runs fs-inspect's own checks.
`DiskSet.verify` covers the disks' partition tables and volume managers, and
`Volume.verify` each distinct readable volume's metadata; `GUEST_DATA`
(`--data`) adds every file's content (fs-inspect's `VerifyOptions(data=True)`)
and implies `GUEST`. Each fs-inspect finding becomes a `Finding` whose stage
says where it is: `Stage.DISK` (a disk, its partition table, a volume manager),
`Stage.VOLUME` (a volume, its file system's metadata) or `Stage.GUEST_FILE` (a
file or folder in a volume). A damaged structure is
`MISMATCH` or `CORRUPTION`, one another copy restores is `RECOVERED`, one not
checked is `UNVERIFIED`. A disk or volume that cannot be read, findings dropped
past fs-inspect's limit, structures not covered and the error a verification
stopped at are findings too. `RECOVERED` and `UNVERIFIED`, like
`REPAIRED_VIA_PARITY`, are not problems (`VerifySummary.problem_count`), and
are shown all the same. `verify --json` carries the run's `scope` (its parts'
names); a run without `REPOSITORY` names no level in its headline. Progress
ends with a tick at `done == total` once every disk version is checked.

### Validation by context

Validation strength depends on the context, because `mapCrc` covers a
chunk-map array that can be hundreds of MB. Checking it on every open would
make interactive browsing unusable.

| context | headCrc | mapCrc | bucket header/SizeStore CRC | ChunkCrcStore trailer self-consistency + `expected_bucket_size()` | per-chunk ciphertext CRC | per-chunk fingerprint |
|---|---|---|---|---|---|---|
| interactive read (`read()`, TUI preview, tree expansion) | checked | not checked | checked | not checked | not checked | not checked |
| `export_range()`: every export path, including the CLI's `export` and the TUI export screen | checked | not checked | checked | not checked | not checked | not checked |
| `verify` at `VerifyLevel.QUICK` | checked | checked | checked | checked | not checked | not checked |
| `verify` at `VerifyLevel.FULL` | checked | checked | checked | checked | every live chunk in a touched bucket | every live chunk in a touched bucket |

- Export has no `verify_map_crc` option: checking the chunk map is `verify`'s
  job.
- `BucketReader.open()` always checks the header and SizeStore CRC.
- The ChunkCrcStore trailer's `crcOfChunkCrc` self-consistency
  (`BucketReader.ensure_chunk_crc_store()`) and `expected_bucket_size()`'s
  check of the real on-disk size (`dedup/verify_checks.py::check_bucket_structure()`)
  run only in verify.
- Per-chunk ciphertext CRC and fingerprint checks are a `Pool`'s
  `VerifyPolicy`, fixed when the pool is built: `NO_VERIFY` everywhere except
  `VerifyLevel.FULL`, whose private pool
  (`DedupRepo.new_pool(verify=FULL_VERIFY)`) reads with `FULL_VERIFY`.

---

## Catalog Layer: `catalog/`, cheap enumeration

One module per entity, mirroring the Repository Layer's `api/` split:

| module | holds |
|---|---|
| `catalog/connection.py` | `Connection`, `connections()` |
| `catalog/workload.py` | `Workload`, `TargetType`, `workloads()`/`workload_by_id()`, display-name derivation |
| `catalog/version.py` | `Version`/`VersionMeta`, `versions()`, meta-availability checks, `open_target_db()` |

`connections()`/`workloads()`/`versions()` are plain SQLite queries returning
frozen dataclasses, with no behavior. The layer never reads dedup bytes. Its
decrypt work is in `catalog/version.py`: `parse_version_spec()` for each
`version_spec` value, and `open_target_db()` for `copy_meta_file`'s
`target.db` (`aHlT`-enveloped in an encrypted repository). The Unit Layer's
Device and FS providers share `open_target_db()` rather than each resolving
and peeling the file.

---

## Content Layer: `units/content/`, what a version's bytes mean

Concrete `ContentSource` implementations. They are split from the Unit
Layer's tree navigation because they are a different concern:

- byte-stitching: `pcps_disk.py`'s `VirtualDiskContentSource`, which
  reassembles PC/PS disk fragments (see "PC/PS disks" below);
- decoding and rendering with an external library or a synthetic file format:
  the `guestfs/` package (guest file systems, below), and the `saas_*.py`
  modules' EML/ICS/CSV assembly and Teams-chat HTML rendering.

`ContentSource` itself stays in `units/base.py`, a pure structural
`Protocol` with no external-library dependency. Only its implementations live
here.

### The read contract

Every read goes through `ContentSource.read_into(offset, buf)`. It writes
`buf[:n]` and returns `n`, which is short only at EOF. It writes zeros over a
`ZERO`/`HOLE` range rather than leaving the caller's bytes there.

An implementation subclasses `dedup_file.py`'s `ReadIntoContent`. It lives
below the Unit Layer so the Dedup Layer's `DedupFile` can share it, and it
builds on `read_into()`:

- `read()`: one fresh buffer, within `MAX_SINGLE_READ_SIZE`;
- `views()`: two reused buffers, the next block read while the caller holds
  one, so a view is valid only until the next step;
- `stream()`: a buffer of its own per block;
- `read_ranges()`: several buffers filled in one vectored read, each read one
  `read_into()`, at most `queue_depth()` at once;
- `export_range()`: the `data_ranges()` read a window at a time, each window
  one `read_ranges()`.

Content addressed at random (`DedupFile`, `ByteRangeView`,
`VirtualDiskContentSource`, `UsedRangesContent`, `GuestFile`) subclasses
`RandomAccessContent`, so `isinstance` tells it apart: its `data_ranges()`
names the ranges that hold data, and its `read_ranges()` plans the reads
together (dedup-backed content fetches each bucket the reads need once).

A read made once (an export, a `cat`) reads `ContentSource.once()` of the
content `UnitProvider.unit(node)` opened (`open_for_export` does it for an
export). It is the one read-once API, and every implementer states its own:
dedup-backed content reads its chunks through
`Pool.place_chunks(admit=Admit.PASS)`, so neither the pool's chunk cache nor a
disk cache keeps them (what they already hold still serves the read);
composite content delegates to its parts; an artifact assembled in memory
(`LazyArtifact`) serves the bytes it has built, or else builds its own,
reading its objects with `Admit.PASS`; content that keeps nothing in a
cache returns itself. Every other read (a preview, the TUI's hex view) keeps
what it reads. `Admit` (`CACHE` or `PASS`, `asynccache.py`) is the one name
for that choice below content too: `ObjectStore.read`,
`BucketReader.read_chunk_blocks`, `Pool.place_chunks`,
`AsyncKeyedCache.resolve_each` and `DedupFile` each take it, `CACHE` by
default. A verify's sweeps read with `Admit.PASS` directly
(`chunk_walk.read_verified_blocks()`, fs-inspect's verify read context).

### Guest file systems: `guestfs/`

`guestfs/` reads a VM or PC/PS version's guest file systems through the
`fs_inspect` binding (fs-inspect, `synology-fs-inspect`).

- A version's disks are opened only once its `BrowseView` root is listed.
- Each disk goes to fs-inspect as a `RandomAccessContent`, `data_ranges()`
  and `read_ranges()` included: each batch of reads fs-inspect hands the disk
  (`read_batch`) is one `read_ranges()`.
- All of a version's disks open as one disk set, so volumes spanning disks
  (LVM, md, LDM, ZFS) assemble.
- Every fs-inspect call runs on the binding's own thread pool, never on the
  event loop.
- A volume's root node carries the volume's catalog key, and the volume
  opens to browse once, on first use, by that key alone (`DiskSet.browse`,
  no catalog read). A node below it
  carries fs-inspect's node id. Only listing a folder reads its listing: an
  entry found by name is looked up in its folder and read alone, and a file
  opens by its node, so resolving a ref reads no listing.
- A listing, a lookup by name and a walk all ask fs-inspect for the same
  thing (`LISTED`: each entry's entry stat and link target), and one row
  builder turns its answer into a node, so a node is the same however it was
  reached. On NTFS the entry stat can lag the record (fs-inspect's
  `DirOptions.entry_stat`), so a size or time shown, `find`'s size filter and
  `du` can too; an export reads every file's content by its record.
- A folder's listing is cached by its size in bytes (`FolderCache`). A
  small file opened from a held listing is read with its siblings, in one
  batch, once a second file of its folder is read (fs-inspect's
  `ReadAhead`).
- **Read once.** A guest file read once ("The read contract") has no chunks
  of its own: `GuestFile.once()` reads the same opened file through a handle
  whose read context is `Admit.PASS` (fs-inspect's `File.with_read_context`;
  a data verify passes the same context), and the disk's source
  (`guestfs/_source.py`, the one place that reads the context) serves a read
  carrying it through the disk content's `once()`. Opening the file, and its
  volume's metadata, are read and kept as any other read. A file takes what
  its folder's read-ahead holds when opened; a batch that would read it is
  started only by its content's first read, never by its `once()`.
- A walk below a volume is fs-inspect's walker (`Fs.walker`), which reads each
  folder's entries together, in the order they lie on the volume; its entries
  are grouped back into folders (`volumes_tree.py`).

---

## Unit Layer: `units/` (minus `content/`), the restorable unit

### Providers

`UnitProvider` (`units/unit_provider.py`) is one workload version's browsable
tree:

- `root()` is sync; `children()` and `unit()` are async; `walk()` returns a
  `TreeWalk`, an async iterator.
- `children()` returns a `Page`: the nodes, and the folder's `notes`.
- `walk()` is the one way through a subtree: each folder as one `DirBatch` (all its
  entries, its notes, or why it could not be listed), a folder before its contents
  (`WalkOrder.PRE_ORDER`) or after them (`POST_ORDER`; `TreeWalkOptions`).
  `TreeWalk.skip(folder)` keeps it out of a folder it has not gone into yet. By
  default it lists folder by folder through `children()`; below a guest volume it is
  fs-inspect's own walk (`DiskViews` overrides `_walk_tree`), which a skip stops at
  the folder (`Walker.skip`). A folder export, the CLI's `tree` and `find`/`du`
  (`units/tree_query.py`) walk through it.
- It is an abstract base class. A provider implements `root`, `children` and
  `_open`, and inherits `unit`, which is `@final`: mypy rejects an override,
  and so does the class at definition time.

Device (VM/PC/PS), guest volumes (`units/volumes.py`'s `DiskViews`), FS and
SaaS (Mail/Drive/Contact/Calendar/Site/Teams/raw) providers all implement this
shape.

### Nodes

A `Node` has one `name`, as the backup has it.

- A human ref matches the `name`; a canonical ref matches the node's own last
  segment (`ref`, derived from its parent's with `.child()`).
- A frontend shows a name through `presentation.visible`, which escapes
  control and bidi characters.
- `file_name` is set only for a name the SDK synthesizes for export (a mail's
  `.eml`).
- The typed fields `mtime`, `access`, `leaf_kind`, `incomplete` and `role` are
  what callers act on.
- `of` says what the node is beyond its kind, one variant at a time: a guest
  volume (`VolumeFacts`: its fs-inspect key, state, file system, label,
  disks and container) or a guest link (`Link`).
- `columns` (`ItemColumns`: a mail's sender, a contact's email, an event's
  start/end/recurrence) is what a frontend lays out as list columns.
- `details` is further display data (`DetailValue`s), shown key by key in
  verbose mode. No frontend reads a particular key; a field a frontend needs
  becomes a typed one instead.
- `handle` is what the provider needs to find the node's children or content
  again (a tree key, a disk's fragments). No other caller reads it.
- Every field after `is_leaf` is keyword-only.

A provider building a `RestorableUnit` from a listed `Node` uses
`RestorableUnit.from_node(node, content)`, so every field carries over.

### Whether a node can be read

A node's metadata alone says whether it can be read. `Node.access` is
`Readable`, or `Unavailable` with the reason:

- a `Lack`: a cloud-only or encrypted guest file, or a leaf with no content
  (a link, a device, an item stored without its data, data the backup refers
  to but could not find);
- an `Unreadable`, for a guest volume that cannot be read.

`UnitProvider.unit()` refuses an unavailable node with `NotRestorableError`
before it calls the provider's `_open`, so no provider reads one. A folder
export skips it while planning; the TUI neither previews it nor exports it.

The SDK states codes, never sentences. Every frontend takes its English from
`presentation.wording` (`unavailable_text`, `incomplete_text`, `note_text`,
`volume_lines`), and so do the SDK's own error messages.

### Listing a page at a time

- `children_page()` returns a `ChildPage`: at most `size` children from
  `offset` (`CHILDREN_PAGE_SIZE` by default). Every page but the last is full,
  so `next_offset`/`previous_offset` turn it by its own size, and `whole` says
  it holds every child.
- `iter_pages()` and `all_children()` walk every page.
- A goto uses `find_path_with_pages()`. Its `PagedPath` holds the target's
  ancestor chain and, for each ancestor, only the page holding the next step.
  A frontend can show the target the way browsing to it would, without
  listing any folder whole.

### Degradation, not failure

When a provider cannot identify what it is looking at, it degrades; it never
makes the whole version unbrowsable. Three mechanisms cover the cases:

| what is missing | mechanism |
|---|---|
| no SaaS sub-type matches at all | a different provider, `RawObjectProvider` (`units/dispatch.py::saas_provider_for()`) |
| something a folder's listing leaves out: a disk whose volumes cannot be listed, no file system on a version's disks, PC/PS objects that never resolved, a SaaS object-name index the raw fallback cannot open | one of the folder's `Page.notes` (a `FolderNote` variant), never a node |
| real content that is only partly resolved: a Teams chat with no derivable name, a PC/PS disk with missing fragments | `Node.incomplete` says what |

The CLI and TUI show notes after a folder's entries. A folder export reports
both notes and incomplete items as incomplete.

### Versions and their views

Every version is read through one `VersionViews` (`units/version_views.py`),
opened by `Catalog.open_version` or `Repository.open_version`.

- `views` names the views the version reads differently in.
- `provider(view)` is the provider reading it in one view. It is opened on
  first use, owned by the `VersionViews` and closed with it.
- `VersionViews.of` picks one of two classes by the version's shape:
  `DiskVersionViews` or `ItemVersionViews`.

`NodeRef.view` (`units/views.py`) carries the view:

| version | views |
|---|---|
| VM, PC, PS (a version of disks) | `BrowseView` (its volumes) and `BackupView` (its backup items) |
| SaaS | reads the same in `BrowseView` and `BackupView`, and also has an `ObjectIndexView` |
| any other | reads the same in both; a `BackupView` ref reads in `BrowseView` |

**Browse view of a version of disks.** It is a `DiskViews`
(`units/volumes.py`).

- The root lists the volumes by place (fs-inspect's `Catalog.volumes`: each
  disk's in order, then each container's: LVM, md, LDM, ZFS). Listing them,
  resolving a ref and verifying read no guest system's configuration.
- A disk whose volumes cannot be listed gets a `DiskUnreadable` note.
- Each volume lists its folders and entries (`units/volumes_tree.py`).
- A volume's `VolumeFacts` names its disk images (`disks`, as `BackupView`
  refs) and its container. A volume that cannot be read is a leaf that keeps
  its facts, its place and the reason (`state`, an `Unreadable`).
- `VersionViews.guest()` says what the disks hold as a machine (`GuestInfo`),
  read once per version and only when asked (the TUI's mount annotations, the
  hypervisor-restore examples). It is the only read of the guest systems'
  configuration (a Windows SYSTEM hive, an fstab): the guest systems
  (`systems`, fs-inspect's guest search), the firmware (UEFI when a disk
  holds an EFI system partition, else BIOS), the partition scheme of each
  disk holding data (a partition table or a recognized file system;
  `DiskLayout`) and where the systems mount each volume (`mounts`, by
  volume key; `unknown` when the search failed). It is `None` when the disks
  cannot be interpreted; the repository failing to serve them raises. The CLI
  never asks for it.
- A folder's `kind` is `None`; an entry's is `FILE`, `SYMLINK` or `SPECIAL`
  (devices, FIFOs, sockets: listed, never read).

**Backup view.** `DiskViews.backup` is the `BackupView`, a `DeviceProvider`:
the backup items themselves, disk images and a VM's configuration files.
Switching views reads nothing again. `VersionViews.other` (a `ViewSwitch`;
`None` for a version that reads the same in every view) maps a place to the
other view (`counterpart`).

**Names.** Names come from fs-inspect and are the same on any host.

- A volume's `name` comes from the disks alone: its label, logical volume or
  partition (`fedora`, `root`, `Recovery`, `Partition 3`), never a guest's
  mount, so a human ref does not depend on guest configuration. Its canonical
  segment is its catalog `key`, stable across hosts and unique in the
  version.
- An entry's `name` is its fs-inspect id: its stored name escaped, lossless
  and unique in its folder, a repeat numbered `\#2`. The id is also its
  segment.
- An export names each file once per folder by `names.host_names` (its
  `file_name` or `name`, made a file name on the host and numbered when
  taken). Nothing else applies host naming.

**Locating a ref.** A ref resolves with one named lookup per segment
(`SupportsNamedChildren`), not by listing every level.
`VersionViews.locate(view, ref)` says where a ref lands:

- `Located`: the views and the node, read by `views.provider_for(node.ref)`;
- `Elsewhere`: the ref names nothing in its view but something in the other.
  It carries an `OtherViewMatch` (`DiskImageMatch`, `BackupItemMatch` or
  `VolumePathMatch`) with the `found` ref to go to, worded by
  `presentation.wording.other_view_message`;
- `Missing`.

`locate` reads through the providers the `VersionViews` already holds. An
error while reading them is raised, never taken for `Missing`.

### PC/PS disks

One PC/PS physical disk lands as *several* independently registered fragment
objects, not one composition per disk: Windows `agent-backup` clients split a
disk by partition or volume at backup time. `units/device.py` reconciles this
with VM's one-composition-per-disk model.

- `units/device_pcps.py` parses and groups fragment names (the
  `D(diskUuid)`/`S(diskIndex)` regex, `_pcps_disk_key()`).
- `units/device_handles.py` holds the `Node.handle` types both modules build
  their nodes with; `device.py`'s `children()`/`unit()` dispatch on the
  handle's class.
- `DeviceProvider.disks()` lists a version's disk images in order
  (`DiskSlot`), the one source of a disk's place. `device_pcps.py` names a
  PC/PS image `Disk {n}` by that place, from 1; an unsplit image keeps its
  file name.
- The Content Layer's `VirtualDiskContentSource` reassembles a disk's
  fragments into one `ContentSource` spanning the whole disk. Nothing above
  `units/device.py` needs a PC/PS branch: the CLI `export` command and the TUI
  export screen see the same `size`/`read`/`stream`/`export_range` shape a
  VM's disk image has.
- Listing a PC/PS version's disks is as cheap as the VM path's
  `_object_nodes()`/`_open_object()` split. Grouping reads only `file_meta`'s
  `path`/`file_size` columns; every fragment's `locate_file()` and composition
  I/O waits until `unit()` opens it.

### SaaS providers

`SaasWorkloadProvider` + `SaasWorkloadConfig` (`units/saas/provider.py`) is the
shared base for Mail/Drive/Contact/Calendar/Site. Each of those modules is a
`SaasWorkloadConfig` constant plus a `content()` function (the provider builds
the leaf's `RestorableUnit` around it), not a provider class of its own.

`site.py` and `calendar.py` also build a `tree_strategy.CategorizedGroupTree`
on top of their inner tree. That one shared wrapper splits a tree's top level
into named categories: Document Library/List for Site, My/Other Calendars for
Calendar.

`TeamsChatProvider` is not built on that base, because it finds its service
databases differently. The object-name index names an *index object*, read
once to find the per-channel message-database object ids: one more level of
indirection, not a lookup of one fixed table name. It still builds its channel
listing as a `TreeStrategy` (a flat, in-memory tree over the resolved
channel/chat index, with no I/O of its own) and wraps it in the same
`CategorizedGroupTree` for the Standard/Private/Shared channel split.

Every application-level provider, `RawObjectProvider` included, resolves its
content only through the connector's object-name index
(`units/saas/object_name_index.py::resolve_object_name_index`). A version
whose object-name index cannot be resolved has nothing to show.

---

## Repository Layer: `api/`, the facade

### `Session`, `Repository`, `Catalog`

Three sibling modules, each substantial on its own; `api/__init__.py`
re-exports every public name from all three, so a caller never sees the
split.

| class | module | covers |
|---|---|---|
| `Session` | `api/session.py` | discovery, key material, repository and store lifetime |
| `Repository` | `api/repository.py` | one opened bucket or vault |
| `Catalog` | `api/catalog.py` | one connection within it: its workload, version and provider operations |

**The names follow the storage shape** (`FORMAT-SPEC.md`: Repository root).
The two backends differ physically:

- A vault's several `db/connection_config` rows share one physical dedup pool
  (one `Pool`/`Composition`/`db`, opened once).
- An object-storage bucket's sibling `<repo-id>` directories are each an
  independent dedup pool.

`Repository` opens one `DedupRepo` for a vault, or lazily one per sibling
repo-id for object storage, and hides the difference.
`Repository.catalogs() -> list[Catalog]` is the one way to enumerate what is
inside, for either backend. A `Catalog` is one `connection_config` row for a
vault, or one repo-id's data for object storage.

**`Catalog`** holds the browsing operations: `workloads()`, `versions()`,
`version_by_uid()` (a `VersionLocation`), `open_version()` (a
`VersionViews`), `verify()`, `locate()`, `connection`, `info`,
`display_name` and `catalog_id`.

**`Repository`** keeps only what is bucket- or vault-wide:

- `is_encrypted`/`key_status`/`key_verification`/`set_key()`: one shared key
  tree either way. `set_key()` returns a `SetKeyResult`, the verification
  outcome plus any catalog-reopen failures.
- `catalogs()`/`catalog_by_id()`, `file_map_tree()`, `open_version()` (by
  ref), `release()` (a `VersionViews` or the `file_map_tree()`) and
  `invalidate_caches()`.
- `verify()`, aggregated across every *distinct* opened `DedupRepo`: a
  vault's several catalogs share one, so the same check does not run once per
  sibling.
- `locate()`/`resolve()`, thin dispatchers. A human ref picks the `Catalog` by
  its first segment and delegates the rest to `Catalog.locate()`. `locate()`
  returns the `Frame` union: `RootFrame`/`CatalogFrame`/`WorkloadFrame` above a
  version, a `VersionFrame` (the `VersionViews` opened for it and where
  `VersionViews.locate` landed) for a ref into one, and a `RawFrame` for a raw
  ref. `resolve()` returns only what reached a node, a `Located` or
  `RawFrame` whose `unit()` turns a leaf into its `RestorableUnit`, and raises
  `NotFoundError` otherwise.

`Repository` has no public `close()`. The `Session` that handed it out closes
it, and `Session.close_repo()` releases one early, with its store once no
sibling shares it.

### Encryption and key gating

`is_encrypted` answers with no catalog opened and no I/O at the point a caller
reads it. It needs only the bucket-level layout, so `Session.discover()`/
`Session.open()` resolve it once, before constructing each `Repository`. With
a key, the key's verification decides. Without one, `dedup/keys.py`'s
`probe_encrypted()` reads `db/vault_encryption_key`'s latest row (VAULT) or
the `@ActiveProtectKey/userKey/` listing (OBJECT_STORE).

`Repository.catalogs()` never gates on the key: `connection_config` and
`workload_config` are plaintext, so catalog names show before any key prompt.
`Catalog.workloads()`/`versions()`/`verify()` and `Repository.verify()` raise
`KeyRequiredError`/`KeyMismatchError` before any catalog I/O while
`is_encrypted is True` and the key is not verified. Without a verified key no
`version_spec` decrypts, no row passes the browsable-status filter, and a
locked repository would look like one with no backups. `is_encrypted is None`
(the probe could not tell) is not gated.

### `NodeRef`

`NodeRef` is the round-trippable address shared by CLI arguments, TUI
breadcrumbs and error messages. It has a `human` form
(`#Test-Workload-02/CORP-PC-001/...`) and a `canonical` form
(`#@cat:1/wl:2/ver:<uid>/...`); both parse back to the same `Node`.

- Its `view` (`BrowseView`, `BackupView`, or a SaaS version's
  `ObjectIndexView`) is part of its identity but not of its text.
  `NodeRef.parse` therefore takes the view with no default: the CLI's
  `--no-browse`/`--object-db-id` and the view the TUI shows supply it.
- The `cat:` segment is a `CatalogId` (a plain string): a vault's
  `str(connection_config_id)`, already unique within it, or an object-storage
  catalog's repo-id. Each sibling's `connection_config` table starts at 1, so
  a bare `connection_config_id` cannot tell two siblings apart.
- `Catalog.open_version()`/`workloads()`/`versions()` are always reached
  through a `Catalog` from `Repository.catalogs()` or
  `Repository.catalog_by_id()`. Nothing above the Repository Layer scans
  across catalogs itself.
- A `RAW` ref's grammar has no catalog segment, so it cannot tell
  object-storage siblings apart. `file_map_tree()`, a diagnostic-only fallback,
  resolves straight from `db/file_map` on the first catalog when catalog
  metadata is missing or unhelpful. It is shown only in verbose mode (the
  CLI's `--verbose`, the TUI's `d`).

### The SDK's public surface

The public surface is the top-level `synology_apm_repo.sdk` package, which
re-exports this facade plus the value types (a version's views and where a ref
lands in them included), node helpers, a subtree's walk and its queries
(`find`, `du`), the disk-read options (`DiskReadOptions`, `Unused`), ids,
errors, the `ObjectStore` contract (with `TracingStore`, and `Admit`, which
its `read` takes) and the disk
cache (`DiskCache`, `DEFAULT_DISK_CACHE_BYTES`), and five public
modules. Each module is the only place its names are exported:

| module | exports |
|---|---|
| `sdk.export` | the export-sink contract, `run_export` and its `ExportOptions`/`Holes`/`ExportTuning`/`MetadataFacet`/`ExportContext`, `export_item` (an item with its metadata), the built-in sinks (`LocalFileSink`, `BufferedExportSink`), turning stored names into file names (`NameRule`, `Namer`, `host_names`), folder export, and the `preload_resource_tracker()` start-up hook |
| `sdk.presentation` | rendering every frontend shares, `Progress` and the verify-report grouping included |
| `sdk.presentation.wording` | the English for what the SDK states as variants (`unavailable_text`, `note_text`, `incomplete_text`, `other_view_message`, `disk_usage_text`, ...) |
| `sdk.profiles` | saved connection profiles, their form fields and their errors |
| `sdk.diagnostics` | format-level inspection (the CLI's `dump`) |

Everything else, `api/` included, is internal. The CLI, the TUI and
`examples/` use only the package and these five modules, so whatever one
frontend needs is public for any other. `scripts/check_sdk_import_boundary.py`
(run by `make test`) enforces it.

---

## Async-native, by design

The whole SDK, CLI and TUI are async-native end to end.

### Threads: one blocking call at a time

`asyncio.to_thread()` takes exactly one blocking call off the event loop:

- `LocalFsStore`'s syscalls (`pread`, `fstat`, `iterdir`). CPython has no
  async-native local-file I/O.
- `SmbStore`'s calls into `smbprotocol`'s synchronous `smbclient` module, on
  its own bounded pool (see "Backends").
- `BucketReader._read_run`'s batch chunk decode/decrypt: one hop per merged
  run, not per chunk. For a store offering `storage.base.SyncReadable`
  (`LocalFsStore`), the run's read happens on that same thread instead of a
  hop of its own. A single chunk takes the same path, as a run of one.

Threads never parallelize CPU-bound Python work: decrypt, hash and the
per-chunk decode loop hold the GIL, so more threads only contend for it. The
exception is ZSTD decompression: its batch call (`decompress_many`) releases
the GIL and runs on zstd's own threads (`format/compression.py`'s
`_ZSTD_BATCH_THREADS`), in every process that decodes.

### Processes: real multi-core parallelism

Heavy CPU-bound work gets multiple cores from a
`concurrent.futures.ProcessPoolExecutor`. There are two call sites:

- verify FULL's per-bucket decode
  (`dedup/verify_walk.py::ReachabilitySweep.check_all_buckets`);
- export's bucket-group decode, when its caller asks for workers
  (`dedup/export_workers.py`, the multiprocess counterpart of
  `dedup/chunk_walk.py::exec_chunks`, dispatched per window from
  `dedup/export_scheduler.py`).

Pool sizes:

- Verify's pool is sized by `concurrency.default_worker_count()`
  (`clamp(os.cpu_count() // 2, 1, 8)`). The `// 2` biases toward a machine's
  faster cores: on a chip with performance and efficiency cores, a batch waits
  for its slowest task.
- Export's is `ExportTuning.workers`, 0 by default. Export then decodes
  in-process, `ExportTuning.max_concurrent_reads` (4) bucket groups at once,
  which hides a remote store's latency at about half the memory of four
  workers (each worker holds its own decode buffers and reads its groups one
  at a time). Workers pay off when one process cannot keep up: a destination
  faster than one process decodes (about 1 GB/s of encrypted data on an Apple
  M2), or a destination each worker writes through its own `worker_target`
  handle (`examples/hypervisor-restore/restore_to_nutanix_ahv.py`'s iSCSI
  sessions).

Neither pool runs when the repository's `ObjectStore` cannot be rebuilt in a
fresh process (`storage.store_descriptor.describe_store()` returns `None`);
the single-process path runs instead, as for export's other in-process cases
("When workers run" above).

`concurrency.dispatch_to_pool()` is the bounded, load-balanced dispatch both
call sites use: a free worker picks up the next item from the executor's
queue, which measurably beats a static partition. Each worker runs its tasks
through `concurrency.run_in_worker_loop()`: one persistent event loop for the
worker's lifetime. `asyncio.run()` would create a loop per call and orphan any
loop-bound resource (an `S3Store`/`AzureStore` client) when that loop closed.
`concurrency.close_worker_loop()` releases the loop, from an `atexit` hook
each worker's initializer registers.

### Native async I/O

`S3Store`/`AzureStore` are the one place async I/O is truly non-blocking:
network I/O through `aioboto3`/`azure.storage.blob.aio`, both on `aiohttp`.

### SQLite: `aiosqlite`, closed by its owner

SQLite is always accessed through `aiosqlite`, not `sqlite3` wrapped in
`to_thread()`. It dedicates one background thread to a connection's whole
lifetime, which avoids the cross-thread-close hazard `check_same_thread=False`
alone does not guard against.

That thread is not a daemon thread, so one leaked connection makes
`threading._shutdown()` block forever and the interpreter never exits.
Whatever opens a connection therefore owns closing it, on every path
including error paths:

- `Repository` tracks every provider it hands out.
- `SaasWorkloadProvider.close()` closes the SQLite sources it opened.
- `ObjectDb.from_bytes()` closes its `SqliteSource` when introspection fails.
- `Repository`, `DedupRepo`, `SaasStream` and `SaasStreamCache` refuse to open
  a connection once closed.
- Cleanup that hops to a thread goes through `_util/closing.py`'s
  `run_to_completion`: a cancelled `to_thread()` job still queued in the
  executor never runs.

A cache that reuses many connections also bounds how many stay open at once.
`units.saas.stream.SaasStreamCache` is an LRU cache that closes an evicted
stream immediately. It is hand-rolled because `AsyncKeyedCache` has no hook
for closing on eviction.

### Cancellation and construction

- Cancellation is native `asyncio.CancelledError`/`Task.cancel()`, not a
  `threading.Event` passed through every long-running call.
- `Table.__init__` cannot be `async def`, so schema introspection
  (`storage/table.py`) uses an async factory classmethod, `Table.create(...)`,
  the standard idiom for a constructor that needs an `await`.

---

## Presentation: users see backups, not a dedup repository

CLI and TUI users are support engineers or end users, not format researchers.
Internal identifiers (`connection_config_id`, `stream_id`, `object_id`, bucket
numbers) **never appear in the default view**, only in verbose mode
(`--verbose`, the TUI's `d` key). The one exception: the TUI always shows an
error's full detail (see `ApmRepoError.safe_message` below).

The user-visible hierarchy is always:

```
backup source → workload → version (named by backup time) → item
```

SaaS's stream/snapshot/ObjectDB/service-DB machinery is a provider
implementation detail and never becomes a browsable level. The same holds for
error messages and progress text. What a folder leaves out is a `Page` note
(see "Degradation, not failure"), worded by `presentation.wording.note_text`
("2 registered objects of this version are not in the current data and not
listed") and shown after the folder's entries. A technical cause, where there
is one (why the raw fallback could not read its index), stays in the folder
node's `details`, shown only in verbose mode.

---

## Cross-cutting shared mechanisms

Reach for these before writing a new one.

- **`concurrency.py` / `storage.store_descriptor` / `dedup.pool_descriptor`**:
  multi-core parallelism for CPU-bound decode work.
  - `concurrency.py` owns worker sizing, dispatch and lifecycle:
    `default_worker_count()`, `new_process_pool()`, `dispatch_to_pool()`,
    `run_in_worker_loop()`/`close_worker_loop()`, `common_descriptor()` (can
    these share one pool), `shutdown_pool()`, and `raise_worker_failure()`,
    which turns a dead worker into `WorkerProcessError`.
  - `storage.store_descriptor` says whether a repository's `ObjectStore` can be
    rebuilt in a fresh process (`describe_store()`/`rebuild_store()`; `None`
    means no, fall back).
  - `dedup.pool_descriptor` rebuilds an equivalent `Pool` from one of those
    descriptors (`PoolDescriptor`/`build_worker_pool()`), with
    `BoundProcessPool` (an executor whose workers are bound to one descriptor)
    and `WorkerContext` (a worker's warm store/pool pair).

  The call sites are `dedup/verify_bucket_check.py` (verify FULL's workers,
  dispatched from `dedup/verify_walk.py`) and `dedup/export_workers.py`
  (export's, dispatched from `dedup/export_scheduler.py`). A new call site
  uses these modules rather than its own `ProcessPoolExecutor`.
  `concurrency.preload_resource_tracker()` avoids a crash when a
  `ProcessPoolExecutor` is built under Textual's stderr capture (its
  docstring explains why); `browser/app.py::main()` calls it before `.run()`.
- **`InstrumentedStore`** (`storage/recording.py`): an `ObjectStore` wrapper
  that forwards the four read methods (and `close()`) and hands each completed
  or failed call to its subclass as a typed call event. `TracingStore` (the
  CLI's `--trace`) is one subclass; the test suite's fixture recorder
  (`tests/support/recording/fixture_store.py`'s `RecordingStore`, see
  `tests/CLAUDE.md`) is the other.
- **`CacheLimits` / `CacheManager`** (`cachemanager.py`): every cache a
  `DedupRepo` owns has an explicit bound declared in `CacheLimits`. A cache
  with no count bound says what bounds it (a closed key set, for its db
  sources); a per-stream cache, or a record's page index, is bounded by
  construction.
  `DedupRepo.caches` registers its caches by name and
  `Repository.invalidate_caches()` drops them (the TUI's `r`; see "Limits").
  Per-operation caches (a verify run's, an export's) are private instances
  sized from the same `CacheLimits`, so a bulk walk never evicts the
  repository's interactive entries.
- **`peel()` / `SqliteSource`** (`storage/sqlite_source.py`): every
  envelope-to-SQLite path (repository `db/<name>`, `copy_meta_file`'s
  `target.db`, `version.db.zst`, SaaS service databases, ...) has at most two
  envelope layers (`aHlT` AES-CTR, then optionally a zstd frame), detected by
  magic bytes. A module that sniffs magic bytes itself instead of calling
  `peel()` or `MetaFile.open()` has drifted from this convention.
- **`MetaFile`** (`storage/meta_file.py`): a `copy_meta_file` entry read
  by range rather than as a database (a VM's non-dedup object). `open()`
  reads the first 64 bytes once; an `aHlT` envelope's header is checked
  there, its plaintext starts at byte 64, and each read decrypts only its
  own range, the AES-CTR counter computed from the offset.
- **`Table`/`Column`** (`storage/table.py`): schema-tolerant SQLite table
  access. Declare required and optional columns; a missing optional column
  reads as `None` instead of raising `sqlite3.OperationalError`. Every
  workload database's schema drifts across connector versions, and this is
  the one place that is handled.
- **`identifiers.py`**: same-shaped ids from different namespaces
  (`connection_id` vs `connection_config_id`, `version_id` vs `version_uid`,
  ...) are `NewType`s, so mypy catches a mixed-up id instead of it reading the
  wrong row at run time. `target.db`'s own `version_uuid` (minted on the
  appliance) is a separate namespace, easy to confuse with `VersionUid` (the
  server-minted Copy-version UUID); it is not a `NewType` because nothing else
  in the SDK references it.
- **`presentation/`**: anything the CLI and TUI must render identically
  (progress/ETA, byte sizes, how an unfinished export is described in
  `export_report.py`, how a `Repository.verify()` result is grouped and ordered
  in `verify_report.py`) lives here, once. The CLI and TUI disagreeing on
  anything in this package is a bug. `NodeRef`'s human-form rendering and
  `disambiguate()` are shared the same way but live in `units/node_ref.py`,
  since they are address logic, not display formatting.
- **`ApmRepoError.safe_message`** (`errors.py`): the message without the
  `ref=` tag `str(exc)` appends, so one exception can render with full detail
  or without it. Only the CLI's `cli/errors.py::friendly_message()` picks
  between the two, on `--verbose`. The TUI always renders `str(exc)`, `ref=`
  tag included, whatever `d` says: the one exception to the Presentation rule.

---

## Limits

- **Read-only and offline.** Nothing writes to a repository or talks to an
  ActiveProtect service.
- **Storage is assumed immutable while a repository is open.** Caches are
  never revalidated; `Repository.invalidate_caches()` drops them on request.
- **Export may decode a bucket twice.** A bucket referenced (through dedup) at
  two far-apart points of one file can land in two different
  `plan_chunks_windowed` windows and be opened and decoded twice. The
  duplication comes from separate references, not a splittable run, so no
  windowing change removes it.
