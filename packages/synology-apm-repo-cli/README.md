# synology-apm-repo-cli

Command-line browser and exporter for Synology APV/Object-Storage
dedup backup repositories, built on `synology-apm-repo-sdk`. Offline,
read-only.

## Install

Run directly without installing:

```bash
uvx synology-apm-repo-cli --help
```

Or install with pip:

```bash
pip install synology-apm-repo-cli
```

Installs the `synology-apm-repo-cli` command.

## Usage

```bash
synology-apm-repo-cli ls "/path/to/repository#Test-Workload-01/my-vm/2026-08-07 09:00"
synology-apm-repo-cli tree "/path/to/repository#Test-Workload-01/my-vm/2026-08-07 09:00"
synology-apm-repo-cli cat "/path/to/repository#Test-Workload-01/my-vm/2026-08-07 09:00/Partition 3/Users/alice/report.pdf" > report.pdf
synology-apm-repo-cli export "/path/to/repository#Test-Workload-01/my-vm/2026-08-07 09:00/Partition 3/Users/alice" -o ./alice
synology-apm-repo-cli find "/path/to/repository#Test-Workload-01/my-vm/2026-08-07 09:00/Partition 3/Users" --name "*.pdf"
synology-apm-repo-cli du "/path/to/repository#Test-Workload-01/my-vm/2026-08-07 09:00/Partition 3/Users/alice"
synology-apm-repo-cli ls --no-browse "/path/to/repository#Test-Workload-01/my-vm/2026-08-07 09:00"
synology-apm-repo-cli verify /path/to/repository --level full
synology-apm-repo-cli verify /path/to/repository --data
```

A VM, PC or PS version opens on the files inside its disk images: its volumes,
listed directly in their place on the disks and named from them (its label, logical
volume or partition: `fedora`, `Macintosh HD`, `Recovery`, `Partition 3`). A ref may also
name a volume by its key, its canonical ref segment. `--verbose` adds the disk
images and container (an LVM volume group, ...) each volume is on. `--no-browse`
shows the backup itself instead: its disk images (`Disk 1`, ...) and a VM's
configuration files. A disk image is exported as only the blocks its guest
file systems use (`export --unused omit`, the default), alone or inside a
folder export: the guest's deleted files, and the page file, hibernation file
and shadow-copy area, are not restored. `--unused keep` exports every block as
backed up. Apart from that, `--holes` says how every export writes the ranges
holding no data: `leave` (the default) leaves them as holes where the
destination can have them, `zero` writes zeros there.

An exported file or folder gets the guest's times, permissions, extended
attributes and named streams. `export --acl` also writes its ACL and owner:
the guest's permissions then apply on this machine and may deny the current
user access to the export, its output folder included.

`ls`/`tree`/`find`/`du`/`cat`/`export`'s argument is a single
`<path>#<segment>/<segment>/...` ref; `doctor`/`key`/`verify` take a plain
repository path instead, and `dump`/`profile`/`cache` are sub-command groups of
their own — run `synology-apm-repo-cli <command> --help` for that command's
own options. Commands: `doctor`, `ls`, `tree`, `find`, `du`, `cat`, `export`,
`key`, `verify`, `dump`, `profile`, `cache`.

A command other than `dump` that reads a saved profile's remote store
(`--profile`) keeps what it downloads of the backup on local disk, as the
repository stores it (encrypted if the repository is), so a later command, or
the browser running at the same time, does not download it again. It goes in `synology-apm-repo/disk-cache-python`
in the user's cache folder (`--disk-cache-dir` or
`SYNOLOGY_APM_REPO_DISK_CACHE_DIR` names another), takes at most 10 GiB
(`--disk-cache-mib`), drops the least recently used past that and anything
unused for 30 days. `--no-disk-cache` turns it off; `cache info` shows it and
`cache clear` deletes it.

Output piped or redirected on Windows uses the system code page; a
character it can't represent, such as an emoji in a name, prints as a
`\U...` escape (`--json` stays valid JSON). Set `PYTHONUTF8=1` for UTF-8
output instead.

## Exit status

| Status | Meaning |
|---|---|
| 0 | Success. `verify` found nothing unresolved (findings repaired via parity, guest structures recovered from another copy, or things not verified alone still exit 0); `export` wrote everything it could, even an item the backup holds only partly (reported as `incomplete`). |
| 1 | Error, including a folder export that skipped an item or left out what a folder's listing could not list. |
| 2 | Usage error (a bad option or argument). |
| 3 | `verify` ran to completion and found at least one unresolved problem. |
| 130 | Cancelled with Ctrl-C. |

## Requirements

Python 3.12+.

## License

Apache-2.0.
