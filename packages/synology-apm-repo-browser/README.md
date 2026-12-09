# synology-apm-repo-browser

Textual TUI browser and exporter for Synology APV/Object-Storage
dedup backup repositories, built on `synology-apm-repo-sdk`. Offline,
read-only.

## Install

Run directly without installing:

```bash
uvx synology-apm-repo-browser --help
```

Or install with pip:

```bash
pip install synology-apm-repo-browser
```

Installs the `synology-apm-repo-browser` command. Install
`synology-apm-repo-cli` separately (`pip install synology-apm-repo-cli`) if
you also want the CLI.

## Usage

```bash
synology-apm-repo-browser
```

Launches straight into a connect dialog — point it at a local repository
path or a remote S3/Azure/SMB store, enter a decryption key if the repository
is encrypted, then browse connections → workloads → versions → files.
Press `c` to reconnect to a different repository, `d` to toggle verbose
mode, `?` for a full list of keys, `q` to quit.
Press `e` on a file to export it, or on a folder to export everything
below it into a destination directory (existing files are never overwritten);
`s` on a folder sums up its size.
A VM, PC or PS version opens on the files in its volumes; press `b` to switch
to its backup items (disk images, VM configuration files) and back.

Flags: `-h`/`--help`, `--version`, `--holes leave|zero` (how every export
writes the ranges holding no data: left as holes where the destination can
have them, the default, or written as zeros) and `--unused omit|keep`
(whether a disk image's blocks no guest file system uses are restored; by
default they are not). Both hold for the whole session.

## Requirements

Python 3.12+.

## License

Apache-2.0.
