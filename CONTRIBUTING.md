# Contributing

How to commit, what must pass before a commit, what CI runs, how sample data
is handled and how a release is cut. [`CLAUDE.md`](CLAUDE.md) holds the code
conventions, and [`README.md`](README.md)'s "Building from source" sets up
the environment.

## Commit convention

```
feat:     new feature
fix:      bug fix
perf:     performance, same behaviour
refactor: restructuring, same behaviour
docs:     documentation
test:     tests
build:    build, lint and check tooling
chore:    configuration, dependency bumps
```

An optional scope names the distribution (`fix(sdk):`, `refactor(browser):`).
`!` marks a breaking change to the SDK's public surface (`refactor(sdk)!:`).
The body says what was verified, not only what changed.

To commit only some files while others are already staged (for example by a
parallel session), run `git commit -- <paths>`: a bare `git commit` commits
the whole index. If a commit took more than intended,
`git reset --soft HEAD~1` restores the index so you can redo it.

## Before every commit

```
make test
```

It runs, cheapest first so a lint or boundary slip fails early:

1. the format check and lint;
2. the version-consistency check, the SDK import-boundary check, the SDK
   layer-direction and import-cycle check, and the browser layer check;
3. mypy for three platforms, in parallel;
4. pytest, with the 95% coverage gate.

The whole suite runs every time and needs no real external state. The
`Makefile` lists every target.

The targets run their tools through `uv run`, which syncs the environment
unless `UV_NO_SYNC` is set and keeps packages installed outside `uv.lock`.
`make docs` first runs `uv sync --group docs`, which removes such packages.
With `UV_NO_SYNC=1`, `make docs` skips that sync and fails if the `docs`
group is not installed.

### Test and coverage rules

- Pytest fails a test on any warning it raises (`ResourceWarning` excepted;
  see `pyproject.toml`).
- Every `except Exception` carries a `# noqa: BLE001` beside its reason.
- Coverage counts branches, not just lines. The 95% gate applies across the
  SDK, CLI and TUI alike, with no package-level carve-out.
- `pyproject.toml`'s `exclude_also` excludes lines that exist only for the
  type checker or as a broken-invariant guard: `assert_never(...)`,
  `raise AssertionError`/`NotImplementedError`, `if TYPE_CHECKING:`,
  `if __name__ == "__main__":`.
- Anything else excluded carries its own `# pragma: no cover`, scoped to the
  line, with its reason in the pragma's inline comment. It must be one of:
  - real process or terminal I/O, such as `cli/main.py`'s and
    `browser/app.py`'s `main()`, which call `sys.exit` or open a real
    terminal and so cannot run under `CliRunner`/`App.run_test()`;
  - a defensive branch for a state its caller already rules out;
  - a real coverage.py false negative, confirmed with `sys.settrace`
    (bypassing coverage.py) before reaching for the pragma.

> **Note:** `fail_under = 95` is an aggregate backstop, not a definition of
> "tested enough". coverage.py reports only files it saw executed, so a
> module no test imports is absent from the report, and a small untested
> command or backend can pass if the rest of the codebase absorbs the drop.
> Each package README's "Adding a new..." recipe requires a test for a new
> screen, command or backend; that requirement closes the gap.

If a change touches a code path `tests/integration/` replays recorded bytes
against, say so in the pull request: the fixture may need re-recording. See
[`tests/CLAUDE.md`](tests/CLAUDE.md)'s "Detects call-sequence drift, not
semantic drift" for why `make test` alone does not catch this.

### CI

`.github/workflows/ci.yml` runs on every pull request and every push to
`main`:

| job | runs |
|---|---|
| `lint` | `make lint`, once |
| `pytest` | `make test-cov` on every supported OS and Python version, in parallel |
| `coverage` | `make coverage-gate`: the 95% gate on each OS alone (its Python versions combined), the same gate a local `make test` enforces on one platform |
| `audit` | `make audit`: known advisories, and every locked package from PyPI or the workspace |
| `unused-deps` | `make deptry`: unused or transitive-only dependencies |
| `test` | passes only when every job above passed; the required status check |

`docs.yml` builds the Sphinx API docs (`make docs`) on every pull request and
push to `main`, and on a push to `main` deploys them to GitHub Pages.

Before pushing a change to a workflow file, run `make github-act-simulation`
(needs `act` and Docker) to exercise it locally.

## Sample data

Every committed fixture is synthetic or anonymized; see `tests/CLAUDE.md`'s
"`RecordingStore` / `ReplayStore` — this project's answer to cassette testing"
and its "Anonymized fields and sample constants".

`tests/fixtures/*.json.gz` fixtures are committed gzip-compressed. For a
readable `git diff`/`git log -p` of a re-recorded fixture instead of a binary
diff, run once:

```
git config diff.gzjson.textconv "gzip -dc"
git config diff.gzjson.cachetextconv true
```

If a sample ever contains anything that looks like real customer data rather
than test-account data, treat it as an incident: do not commit it into
fixtures or docs, and flag it.

## Debugging a backend

Neither entry point lets a dependency's logging reach the terminal.
`cli/main.py::main()` and `browser/app.py::main()` each call
`synology_apm_repo.sdk.presentation`'s `configure_logging()` first,
which puts a `NullHandler` on the root logger. Without it, `logging` falls
back to its last-resort handler and writes every WARNING and above to stderr.
`smbprotocol` alone emits one per pooled connection on each session teardown,
which in the TUI lands on the screen and in the shell after it exits.

Set `SYNOLOGY_APM_REPO_LOG` to a file path to write all of it there instead,
at `DEBUG`. This is the only way to see a dependency's own view of a failing
remote backend:

```
SYNOLOGY_APM_REPO_LOG=./apm-repo.log synology-apm-repo-cli ls "/path/to/repository#..."
```

The file is UTF-8 whatever the machine's locale, so a log naming a non-ASCII
share or path stays readable on another platform. Expect it to be large:
`smbprotocol` logs every SMB message at `DEBUG`.

The SDK itself configures and filters no logging. A library should not
reconfigure logging for the whole process; an embedder's own configuration
decides where a dependency's records go.

## Release / publish channel

Pushing a `v*` tag starts `.github/workflows/release.yml`:

1. It reuses the tagged commit's CI run if that run passed (waiting while it
   runs), stops if it failed, and runs `ci.yml` itself only when there is no
   run to reuse. Known advisories are checked again either way.
2. It builds and checks the packages, then publishes them to public PyPI.
3. Once all three are on PyPI, it creates the GitHub release with their
   `.sha256` files.

Each package publishes through its own trusted-publishing environment
(`pypi-synology-apm-repo-sdk`, `-cli`, `-browser`). A PyPI project needs
trusted publishing configured for that environment name once, by hand,
before its first `publish-*` job can succeed. GitHub Pages likewise needs a
one-time setup: Settings > Pages, "Source: GitHub Actions".
