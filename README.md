# apm-repo-sdk-python

[![CI](https://github.com/synology-apm/apm-repo-sdk-python/actions/workflows/ci.yml/badge.svg)](https://github.com/synology-apm/apm-repo-sdk-python/actions/workflows/ci.yml)
[![Documentation](https://img.shields.io/badge/docs-GitHub%20Pages-blue)](https://synology-apm.github.io/apm-repo-sdk-python/)
[![PyPI - synology-apm-repo-sdk](https://img.shields.io/pypi/v/synology-apm-repo-sdk?label=synology-apm-repo-sdk)](https://pypi.org/project/synology-apm-repo-sdk/)
[![PyPI - synology-apm-repo-cli](https://img.shields.io/pypi/v/synology-apm-repo-cli?label=synology-apm-repo-cli)](https://pypi.org/project/synology-apm-repo-cli/)
[![PyPI - synology-apm-repo-browser](https://img.shields.io/pypi/v/synology-apm-repo-browser?label=synology-apm-repo-browser)](https://pypi.org/project/synology-apm-repo-browser/)

An offline, read-only reader for Synology ActiveProtect's dedup backup
repository format (APV/Object-Storage). It never talks to a running
ActiveProtect service; it decodes the on-disk bytes of a copied-out
repository. Use it to browse a repository, verify it, or extract files, mail
items and disk images from it. See [`ARCHITECTURE.md`](ARCHITECTURE.md) for
the design.

| Distribution | What it is |
|---|---|
| `synology-apm-repo-cli` | A command-line browser, exporter and verifier. |
| `synology-apm-repo-browser` | An interactive terminal UI (Textual) for the same tasks. |
| `synology-apm-repo-sdk` | The async, fully typed Python library both are built on. |

## Requirements

- Python 3.12 or later. `uv` and `uvx` provision it for you; a plain
  `pip install` needs it on your own interpreter.
- One installer: [`uv`](https://docs.astral.sh/uv/getting-started/installation/)
  (for `uvx`, `uv tool` and `uv add`) or
  [`pip`](https://pip.pypa.io/en/stable/installation/) (usually bundled with
  Python).

## CLI

Run it without installing, or install it with pip:

```bash
uvx synology-apm-repo-cli --help
pip install synology-apm-repo-cli
```

List a backup version:

```bash
synology-apm-repo-cli ls "/path/to/repository#Test-Workload-01/my-vm/2026-08-07 09:00"
```

A VM, PC or PS version opens on the files in its volumes; add `--no-browse`
to see its disk images instead. The commands are `ls`, `tree`, `find`, `du`,
`cat`, `export`, `doctor`, `key`, `verify`, `dump` and `profile`.
[`packages/synology-apm-repo-cli/README.md`](packages/synology-apm-repo-cli/README.md)
has examples, the ref syntax and the exit status.

## Browser (TUI)

Run it without installing, or install it with pip:

```bash
uvx synology-apm-repo-browser
pip install synology-apm-repo-browser
```

It opens a connect dialog. Point it at a local repository path or a remote
S3/Azure/SMB store, and enter a decryption key if the repository is
encrypted. Then browse connections → workloads → versions → files. Press `?`
for every key, `q` to quit.
[`packages/synology-apm-repo-browser/README.md`](packages/synology-apm-repo-browser/README.md)
lists its keys and flags.

## SDK

```bash
uv add synology-apm-repo-sdk        # inside a uv project
pip install synology-apm-repo-sdk   # any other environment
```

[`packages/synology-apm-repo-sdk/README.md`](packages/synology-apm-repo-sdk/README.md)
has a usage example. The full API reference is generated from the source with
Sphinx and published at
**https://synology-apm.github.io/apm-repo-sdk-python/**. To preview it
locally, run `make docs` and open `docs/_build/html/index.html`.

## Accessing repository data

Point the CLI or browser at a copied-out repository: a directory containing
`@ActiveProtectVault`.

If that repository is on a Synology NAS, reading its files over SMB (mounted,
or connected to directly) can fail with a permissions error even though the
share itself is accessible. The ACL on `@ActiveProtectVault` denies the
access. To fix it, enable "include inherited permissions" on
`@ActiveProtectVault`, applied to the folder, its sub-folders and its files.

## Building from source

```bash
git clone https://github.com/synology-apm/apm-repo-sdk-python.git
cd apm-repo-sdk-python

uv sync --all-packages
make test

# Run your local changes without installing
uv run synology-apm-repo-cli --help
uv run synology-apm-repo-browser
```

[`CONTRIBUTING.md`](CONTRIBUTING.md) covers the pre-commit gate, CI and the
commit convention.

## Documentation index

| Document | Covers |
|----------|--------|
| [`ARCHITECTURE.md`](ARCHITECTURE.md) | The design: layers (Codec/Storage/Dedup/Catalog/Content/Unit/Repository), packaging, async model, presentation rules, limits |
| [`FORMAT-SPEC.md`](FORMAT-SPEC.md) | The on-disk repository format this project decodes |
| [`CONTRIBUTING.md`](CONTRIBUTING.md) | Commit convention, sample data, debugging a backend's logging, the pre-commit gate and CI, releases |
| [`CLAUDE.md`](CLAUDE.md) | Development guide: code conventions, the post-change checklist, and the map of developer documents |
| [`tests/CLAUDE.md`](tests/CLAUDE.md) | Testing conventions: synthetic vs replayed tests, fixture recording and replay |
| [`packages/synology-apm-repo-sdk/README.md`](packages/synology-apm-repo-sdk/README.md) | SDK install and usage example |
| [`packages/synology-apm-repo-cli/README.md`](packages/synology-apm-repo-cli/README.md) | CLI install, commands and exit status |
| [`packages/synology-apm-repo-browser/README.md`](packages/synology-apm-repo-browser/README.md) | Browser (TUI) install, keys and flags |
| [API Reference](https://synology-apm.github.io/apm-repo-sdk-python/) | Every public SDK class, method and type (Sphinx, on GitHub Pages) |
| [`examples/hypervisor-restore/`](examples/hypervisor-restore/README.md) | Restoring a VM, PC or PS version's disks into a new VMware vSphere, Proxmox VE, Nutanix AHV or QEMU VM |
| [`examples/export_disk_to_zip.py`](examples/export_disk_to_zip.py) | Exporting a VM, PC or PS version's disks into one zip file, compressed on the fly, through a `BufferedExportSink` |

## License

Apache License 2.0; see [`LICENSE`](LICENSE).
