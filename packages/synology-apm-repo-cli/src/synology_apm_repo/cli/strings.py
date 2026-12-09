"""App, option and argument help text, shared so it can't drift between commands.
Command help stays in each command's docstring, which Typer shows as
``--help``.
"""

from __future__ import annotations

from synology_apm_repo.sdk import VerifyTuning
from synology_apm_repo.sdk.export import ExportTuning

_EXPORT_DEFAULTS = ExportTuning()
_VERIFY_DEFAULTS = VerifyTuning()

# -- root app / global flags (main.py) -----------------------------------

APP_HELP = "Offline browser/exporter for Synology APV/Object-Storage dedup repositories."
VERBOSE_HELP = "Show internal identifiers."
JSON_HELP = "Structured JSON output on stdout."
PROGRESS_HELP = (
    "Progress display on stderr: auto (default, live bar on a real terminal, "
    "periodic text line otherwise), always (force the live bar), or never (fully silent)."
)
TRACE_HELP = "Log every storage call (path/offset/length/elapsed) to stderr as it happens."
QUIET_HELP = (
    "Suppress warnings, status lines and success confirmations (errors and each command's "
    "primary report are unaffected)."
)
NO_INPUT_HELP = (
    "Never prompt: secrets (profile add) are read one per line from stdin, and profile remove requires --force."
)
VERSION_HELP = "Show the installed version and exit."
DISK_CACHE_DIR_HELP = (
    "With --profile: keep backup data read from the remote store in this directory, so a later read of it, by this "
    "command or a later one, does not download it again. It is kept as the repository stores it, encrypted if the "
    "repository is; the least recently used goes once it passes --disk-cache-mib, and data unused for 30 days is "
    "deleted. Commands running at once share it. Default: synology-apm-repo/disk-cache-python in the user's cache "
    "folder (%LOCALAPPDATA% on Windows, ~/Library/Caches on macOS, $XDG_CACHE_HOME or ~/.cache elsewhere)."
)
DISK_CACHE_MIB_HELP = (
    "Most disk space the disk cache may take, in MiB. The limit is this command's: a command run with a smaller "
    "value trims the shared cache down to it."
)
NO_DISK_CACHE_HELP = "With --profile: keep no backup data on local disk."
CACHE_HELP = "Show or clear the disk cache of remote stores' backup data."
CACHE_PROFILE_HELP = "Only this saved profile's store; default: every store's."

# -- shared across multiple commands --------------------------------------

KEY_HELP = 'Key string ("<userKeyID>@<base64(userKey)>") for an encrypted repository.'
REPO_PATH_HELP = (
    "Path to a repository root (or a directory containing exactly one). With --profile, "
    "omit this argument — the profile's bucket/container/share root is scanned instead."
)
SHOW_REF_HELP = "Also print each item's canonical NodeRef."

# -- per-command ----------------------------------------------------------

REF_HELP_SINGLE_ITEM = (
    "A <path>#<fragment> ref naming exactly one item. With --profile, <path> is a "
    "store-relative sub-path instead of a filesystem path. A name containing a literal "
    "'/' needs percent-encoding within its segment — see `synology-apm-repo-cli ls --help`."
)  # cat
REF_HELP_EXPORT = (
    "A <path>#<fragment> ref naming one item, or a folder (its items are exported into the --output "
    "directory). With --profile, <path> is a store-relative sub-path instead of a filesystem path. A name "
    "containing a literal '/' needs percent-encoding within its segment — see `synology-apm-repo-cli ls --help`."
)
REF_HELP_LS = "<path>, optionally followed by #<name>/<name>/... — see the description above for what each part means."
REF_HELP_TREE = (
    r"A <path>\[#<fragment>] ref. With --profile, <path> is a store-relative sub-path instead of a filesystem path. "
    "A name containing a literal '/' needs percent-encoding within its segment — see "
    "`synology-apm-repo-cli ls --help`."
)

CAT_OFFSET_HELP = "Byte offset to start reading from."
CAT_LENGTH_HELP = "Number of bytes to read (default: to the end)."

EXPORT_OUTPUT_HELP = "Destination file path; a directory when REF is a folder."
EXPORT_HOLES_HELP = (
    "How the ranges holding no data are written. leave (default): left as holes where the destination "
    "can have them, else written as zeros; zero: written as zeros."
)
EXPORT_UNUSED_HELP = (
    "For a disk image: whether the blocks no guest file system uses (deleted files' old contents, and the "
    "page file, hibernation file and shadow-copy area) are restored. omit (default): not read, written as "
    "--holes says; keep: restored as the backup holds them."
)
EXPORT_ACL_HELP = (
    "Also write each guest file's and folder's ACL and owner (default: its times, permissions, extended "
    "attributes and named streams only). The guest's permissions then apply on this machine and may deny "
    "the current user access to the export."
)
EXPORT_KEEP_PARTIAL_HELP = "Keep the .part file after a cancelled or failed export instead of deleting it."
EXPORT_FORCE_HELP = "Overwrite the destination file if it already exists (default: refuse)."
EXPORT_WORKERS_HELP = (
    f"Worker processes decoding the backup data (default {_EXPORT_DEFAULTS.workers}; 0 decodes in this "
    "process, --concurrent-reads at a time). Workers speed up a fast destination on a local repository; each one "
    "adds memory, and a folder export starts them again for every file."
)

EXPORT_CONCURRENT_READS_HELP = (
    f"Backup data reads in flight at once in this process (default {_EXPORT_DEFAULTS.max_concurrent_reads}). "
    "More hide a remote repository's latency; each one holds up to about 40 MiB while it is decoded and "
    "written. Worker processes read one at a time each."
)

VERIFY_LEVEL_HELP = (
    "quick (default): every reachable composition record and bucket is checked structurally; "
    "no chunk content is read or checked. full: every live chunk in every touched bucket also "
    "gets decoded and checked — as thorough, and as slow, as a full export of the whole "
    "repository."
)

VERIFY_GUEST_HELP = (
    "Check the file systems inside every VM/PC/PS version instead of the repository's own data: "
    "each version's partition tables, volume managers and volume metadata, with the file systems' "
    "own checks."
)

VERIFY_DATA_HELP = "Also read and check every file's content in those file systems; implies --guest."

VERIFY_CONCURRENT_READS_HELP = (
    f"Buckets checked at once (default {_VERIFY_DEFAULTS.max_concurrent_reads}). More hide a remote "
    "repository's latency; past what the storage itself serves, more only add latency and load on it. "
    "At --level full, worker processes check the buckets instead, one each, unless --trace keeps the "
    "check in this process, where --concurrent-decodes also caps it."
)

VERIFY_CONCURRENT_DECODES_HELP = (
    "At --level full with --trace, which keeps the check in this process: buckets decoded at once "
    f"(default {_VERIFY_DEFAULTS.max_concurrent_decodes}), each holding about 4 MiB plus one read."
)

TREE_DEPTH_HELP = "Maximum levels to descend."
FIND_NAME_HELP = (
    "Only entries whose whole name matches this glob, case as written: * any run, ? any one character, "
    "[...] one of a set, [!...] or [^...] one not in it, \\ the next character as itself."
)
FIND_TYPE_HELP = (
    "Only entries of this type: file (a leaf with content), dir, symlink, or other (devices, FIFOs, sockets, "
    "volumes that cannot be read)."
)
FIND_SIZE_HELP = (
    "Only regular files of a size in MIN..MAX bytes (either end may be left out: 1024.., ..4096); "
    "a file of unknown size never matches."
)
FIND_SIZE_INVALID = "expected MIN..MAX in bytes, either end optional, MIN at most MAX; got {value!r}"
FIND_MAX_DEPTH_HELP = "Only this many levels below REF (1: its own entries)."
NOT_A_FOLDER = "{ref} is not a folder inside a version"

OBJECT_DB_ID_HELP = (
    "List a SaaS version raw, as the objects of this ObjectDB by id — "
    "'<streamUuid>_<offset>_<length>', from an online SnapshotDB or a prior --verbose browse."
)
NO_BROWSE_HELP = (
    "Read REF in the backup's own items (disk images, VM configuration) instead of the volumes "
    "of a version of disks. Versions of other workload types (FS, M365, ...) read the same either way."
)
NO_BROWSE_CONFLICT = "the argument '--no-browse' cannot be used with '--object-db-id <OBJECT_DB_ID>'"
#: What to pass or drop instead, after ``other_view_message`` for a ref that lands ``Elsewhere``.
DISK_IMAGE_IN_BROWSE_HINT = "add --no-browse to read the image itself"
BACKUP_ITEM_IN_BROWSE_HINT = "add --no-browse to read the backup's items, or list {version} for its volumes"
VOLUME_PATH_IN_BACKUP_HINT = "drop --no-browse"

# -- dump bucket|composition|chunkmap -------------------------------------

DUMP_BUCKET_PATH_HELP = (
    "Path to a .buk file. With --profile, this is a store-relative sub-path instead of a filesystem path."
)
DUMP_BUCKET_CHUNK_HELP = "Also show one chunk's SizeStore entry/locator by index."
DUMP_COMPOSITION_PATH_HELP = (
    "Path to a composition sub-file (e.g. c0). With --profile, this is a store-relative "
    "sub-path instead of a filesystem path."
)
DUMP_OFFSET_WALK_HELP = "Byte offset to start walking records from."
DUMP_LIMIT_RECORDS_HELP = "Maximum number of records to walk/print."
DUMP_VERIFY_MAP_HELP = "Also read and CRC-check each record's full chunk-map array (expensive)."
DUMP_CHUNKMAP_OFFSET_HELP = "The record's head_off (from `dump composition`)."
DUMP_LIMIT_ENTRIES_HELP = "Maximum number of chunk-map entries to print."
DUMP_CHUNKMAP_VERIFY_MAP_HELP = "CRC-check the full chunk-map array before printing."

# -- profile add|list|show|remove -----------------------------------------

PROFILE_OPTION_HELP = (
    "Open a saved connection profile (see `synology-apm-repo-cli profile add`) instead of a local filesystem path."
)
PROFILE_NAME_HELP = "Profile name."
PROFILE_BACKEND_HELP = "Backend this profile connects to."
PROFILE_BUCKET_HELP = "S3 bucket name."
PROFILE_CONTAINER_HELP = "Azure container name."
PROFILE_ENDPOINT_HELP = "S3 endpoint URL (omit to use AWS's default endpoint)."
PROFILE_REGION_HELP = "S3 region (omit to use the client's default)."
PROFILE_ACCOUNT_URL_HELP = (
    "Azure storage account URL, e.g. https://<account>.blob.core.windows.net (Azurite: http://<host>:10000/<account>)."
)
PROFILE_VERIFY_HELP = (
    "Scan the bucket/container/share for repositories before saving, failing without saving if none are found "
    "(default: on)."
)
PROFILE_VERIFY_TLS_HELP = (
    "Verify the server's TLS certificate (S3/Azure only, ignored for --backend smb; default: on). "
    "Turn off only for a known endpoint with a self-signed/internal cert, e.g. an internal test S3 server."
)
PROFILE_FORCE_HELP = "Overwrite an existing profile of the same name (default: refuse)."
PROFILE_REMOVE_FORCE_HELP = "Skip the confirmation prompt."
PROFILE_SERVER_HELP = "SMB server hostname or IP address."
PROFILE_SHARE_HELP = "SMB share name."
PROFILE_PORT_HELP = "SMB server port."
PROFILE_USERNAME_HELP = 'SMB username, optionally "DOMAIN\\username" (omit for an anonymous/guest session).'
