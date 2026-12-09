# CLAUDE.md — apm-repo-sdk-python Development Guide

> Read this file in full at the start of every new Claude Code session.

This guide is for anyone changing the code. It holds the rules that cut
across the packages and a map of where every other topic is documented.

---

## Project Background

An offline, read-only reader for Synology ActiveProtect's dedup backup
repository format (APV/Object-Storage), delivered as three distributions
in one uv workspace: `synology-apm-repo-sdk`, `-cli`, `-browser`. See
[`ARCHITECTURE.md`](ARCHITECTURE.md)'s "What this project is" for the
audience, scope and each distribution's role.

---

## Key Documents

[`README.md`](README.md)'s Documentation index lists `ARCHITECTURE.md`,
`FORMAT-SPEC.md`, `CONTRIBUTING.md` and `tests/CLAUDE.md`. The documents
below are for development only:

| Document | Description | Priority |
|---|---|---|
| [`packages/synology-apm-repo-sdk/src/synology_apm_repo/sdk/README.md`](packages/synology-apm-repo-sdk/src/synology_apm_repo/sdk/README.md) | SDK-specific conventions and "adding a new backend / provider" recipes not already covered by `ARCHITECTURE.md`. | required when touching the SDK |
| [`packages/synology-apm-repo-cli/src/synology_apm_repo/cli/README.md`](packages/synology-apm-repo-cli/src/synology_apm_repo/cli/README.md) | CLI-specific command conventions and "adding a new command" recipe. | required when touching the CLI |
| [`packages/synology-apm-repo-browser/src/synology_apm_repo/browser/README.md`](packages/synology-apm-repo-browser/src/synology_apm_repo/browser/README.md) | TUI-specific screen/worker conventions and "adding a new screen" recipe. | required when touching the TUI |
| [`scripts/check_version_consistency.py`](scripts/check_version_consistency.py) | Checks the three packages' `project.version` fields and their cross-package dependency pins stay in lockstep. Run by `make test`, not invoked directly in normal workflow. | consult when a version bump or dependency pin edit isn't caught by `make test` |
| [`scripts/check_sdk_import_boundary.py`](scripts/check_sdk_import_boundary.py) | Verifies the CLI/browser packages and `examples/` import the SDK only through its public modules, and that neither frontend (nor `examples/`) imports the other. Run by `make test`, not invoked directly in normal workflow. | consult when a new SDK-facing import isn't caught by `make test` |
| [`scripts/check_sdk_layers.py`](scripts/check_sdk_layers.py) | Verifies SDK-internal imports only point downward through `ARCHITECTURE.md`'s layers (leaf packages import no layered package) and form no import cycle (for cycles only, `TYPE_CHECKING` imports are excluded). Run by `make test`, not invoked directly in normal workflow. | consult when a new cross-layer import or cycle isn't caught by `make test` |
| [`scripts/check_lock_sources.py`](scripts/check_lock_sources.py) | Verifies every package in `uv.lock` comes from PyPI or the workspace. Run by `make audit` (CI's `audit` job), not invoked directly in normal workflow. | consult when a new dependency source is rejected |
| [`scripts/check_browser_layers.py`](scripts/check_browser_layers.py) | Verifies each browser layer below `screens/` imports only what it builds on (the browser README's "MVU" section), `TYPE_CHECKING` imports included. Run by `make test`, not invoked directly in normal workflow. | consult when a new cross-layer browser import isn't caught by `make test` |
| [`scripts/check_actions_versions.py`](scripts/check_actions_versions.py) | Checks that every `uses:` in `.github/workflows/` is pinned to a commit SHA with a tag comment, and flags a pin behind its highest upstream version tag; `--write` rewrites those pins. Run by `make bump-external-versions`. | consult when changing an action pin (see `.github/CLAUDE.md`) |
| [`.github/CLAUDE.md`](.github/CLAUDE.md) | GitHub Actions conventions: action-pin verification, what `make github-act-simulation` covers (build/test jobs, not deploy/publish), the PyPI trusted-publishing setup `release.yml` needs. | required when touching `.github/workflows/` |
| `docs/` | Sphinx build of `synology-apm-repo-sdk`'s API reference from its own Google-style docstrings (`make docs`). See the SDK README's "Docstring Conventions" before adding an SDK module or docstring. | required when adding an SDK module |

New details belong in the closest document, not here:

- implementation rationale in source docstrings and comments;
- layer conventions in `ARCHITECTURE.md` or the relevant package README;
- investigation results in commit messages.

Each package README covers only what `ARCHITECTURE.md` does not. A
convention that applies to more than one package belongs in
`ARCHITECTURE.md`, not in each README.

---

## The One Rule That Matters Most

**Upper layers only touch the narrow contract of the layer directly below
them, and dependencies only point downward.** See `ARCHITECTURE.md` for the
full layer breakdown. New modules are placed and reasoned about using
`ARCHITECTURE.md`'s layer names (Codec/Storage/Dedup/Catalog/Content/Unit/
Repository); layering rationale lives in `ARCHITECTURE.md`, and a source
comment at a specific boundary crossing explains only *why that one
crossing exists*.

---

## Cross-Cutting Design Principles

### Language

Code, docstrings, comments, CLI help strings and user-visible output are
English.

### Async-native, everywhere

The whole SDK/CLI/TUI is `async def` end to end. Use `asyncio.to_thread()`
only to get a *single* blocking call off the event loop — see
`ARCHITECTURE.md`'s "Async-native, by design" section for that boundary.
Concurrency added for throughput rather than responsiveness needs measuring
first.

### Pythonic conventions

Every model/data class is `@dataclass(frozen=True, slots=True)` — `Connection`,
`Workload`, `Version`, `RepoLayout`, `Node`, `RestorableUnit`, `DataExtent`,
and so on; a plain `@dataclass` without `frozen=True` is usually one of
these instead. Computed/derived attributes are exposed via `@property`.

Code outside the SDK (the CLI, the TUI, `examples/`, any third party)
imports it only through the public modules listed in `ARCHITECTURE.md`'s
"The SDK's public surface". The CLI and TUI are the SDK's reference
consumers, so a name they need is exported there rather than reached through
an internal module. Tests are white-box and exempt.
`scripts/check_sdk_import_boundary.py` enforces it.

`__all__` marks an aggregation point: a module that gathers names imported
from elsewhere into one surface. These modules have one: `sdk/__init__.py`,
`sdk/api/__init__.py`, `sdk/export.py`, `sdk/presentation/__init__.py`,
`sdk/storage/__init__.py`, `sdk/profiles/__init__.py`,
`sdk/dedup/pool/__init__.py`, `sdk/units/content/guestfs/__init__.py`,
`sdk/units/saas/tree_strategy/__init__.py`,
`browser/screens/_shared/__init__.py` and
`browser/content_preview/__init__.py`. It is also the one case mypy's
`no_implicit_reexport` requires it for. A module's own names are public
without `__all__`. A single pass-through name in a module that aggregates
nothing else uses `from x import Y as Y` instead (`api/repository.py`'s
`KeyStatus`).

A wrapper earns its place by transforming something; code with nothing to
transform calls the underlying function directly.

Read an optional nested-JSON field with `raw.get(key) or default`
(`units/content/saas_calendar.py`/`saas_contact.py`'s `client_metadata`), or
`_util/jsonparse.py`'s `json_object()` for a JSON object. A key can be
present with a JSON `null` or an empty string, which `.get(key, default)`'s
default does not cover.

### Docstring/comment discipline

A docstring or comment states a contract — what a reader needs before
touching the code — not a walkthrough of how it gets there, its history,
a rejected alternative, or a race/lifecycle explanation the code's own
structure already shows. Keep it short: one concern per docstring, no
pasted examples, no inline verification citations (state the one number
that matters, not how it was produced). When the same fact matters at
several call sites, state it once at each, trimmed to what that site
needs — never a shared essay one has to chase through another docstring.

SDK docstrings are Google-style (Napoleon), document the public surface
only, and must pass `make docs`'s nitpick build (`-n -W`: any warning
fails it, locally and in CI); see the SDK README's "Docstring Conventions"
for the full rules.

### Presentation: users see backups, not a dedup repository

The default CLI/TUI view shows only user-facing backup concepts; internal
identifiers surface in `--verbose`/TUI's `d` verbose mode. See
`ARCHITECTURE.md`'s Presentation section before adding any new user-facing
display.

### Measure, don't assume — and disclose honestly

When a claim is checkable against real data, check it. When something wasn't
fully verified or a fix only covers part of the problem, say so explicitly —
in commit messages and in anything reported back about a task's completion.

---

## Testing Standards

See [`tests/CLAUDE.md`](tests/CLAUDE.md).

---

## Post-change Checklist (required before every commit)

- **Adding something new**: check the relevant package README's "Adding a
  new..." recipe first — each covers its own test/doc sync steps.
- **Any change that resolves an investigation, fixes a bug, or makes a design
  decision worth remembering**: write it into the commit message — root
  cause, real numbers, what was verified. If it changes the *stable* shape of
  the system, also update `ARCHITECTURE.md` or the relevant source
  docstring.
- **Any change**: `make test` — see `CONTRIBUTING.md`'s "Before every
  commit" for exactly what that runs and when a `tests/integration/`
  fixture needs re-recording.
- **Editing `ARCHITECTURE.md` or any other guideline doc**: verify each
  concrete claim you touch (a described default behavior, a cited count, an
  inline "quoted" section heading) against the actual current code/heading —
  these docs are prose, not code, so nothing but a careful read catches
  drift the way ruff/mypy/pytest catch it in source.

---

Commit conventions, the pre-commit gate and CI are in
[`CONTRIBUTING.md`](CONTRIBUTING.md).

