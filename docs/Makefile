SPHINXBUILD   ?= sphinx-build
SOURCEDIR     = .
BUILDDIR      = _build
APIDOCDIR     = api
PACKAGE_SRC   = ../packages/synology-apm-repo-sdk/src/synology_apm_repo
PACKAGE       = $(PACKAGE_SRC)/sdk

.PHONY: help clean sync apidoc html

help:
	@echo "Usage: make <target>"
	@echo ""
	@echo "  apidoc   generate RST stubs from source (writes to $(APIDOCDIR)/)"
	@echo "  html     build HTML docs (runs apidoc first)"
	@echo "  clean    remove $(BUILDDIR)/ and $(APIDOCDIR)/"

clean:
	rm -rf $(BUILDDIR) $(APIDOCDIR)

# `uv run` only auto-syncs the default (dev) dependency group — sphinx/furo live in
# the non-default "docs" group, so without this, uv run silently falls back to
# whatever sphinx-build happens to be first on PATH instead of failing loudly.
# A true UV_NO_SYNC (uv's spellings: 1, true, yes, on, ...) skips the sync, which
# would remove packages installed outside uv.lock, and only checks the group is installed.
sync:
	@case "$$(printf '%s' "$$UV_NO_SYNC" | tr '[:upper:]' '[:lower:]')" in \
	1|y|yes|t|true|on) \
		echo "UV_NO_SYNC is set: checking the docs group is installed, not syncing"; \
		uv sync --group docs --frozen --inexact --check >/dev/null 2>&1 || { \
			echo "error: UV_NO_SYNC is set and the project environment lacks the \"docs\" dependency group." >&2; \
			echo "Install it with 'uv sync --group docs --inexact' (keeps packages outside uv.lock), or unset UV_NO_SYNC." >&2; \
			exit 1; }; \
		;; \
	*) \
		echo "uv sync --group docs"; \
		uv sync --group docs; \
		;; \
	esac

# Excluded modules get no page: every class in profiles/errors.py is
# re-exported, and so documented, on the profiles package's own page.
APIDOC_EXCLUDE = $(PACKAGE)/profiles/errors.py

apidoc: sync
	uv run sphinx-apidoc --implicit-namespaces --separate --module-first --no-toc -f -q -o $(APIDOCDIR) $(PACKAGE_SRC) $(APIDOC_EXCLUDE)

html: clean apidoc
	uv run $(SPHINXBUILD) -b html $(SOURCEDIR) $(BUILDDIR)/html $(O)
	@echo ""
	@echo "Build finished. Open $(BUILDDIR)/html/index.html to view."
