# Plan: the e2e suite must test the frontend source, not an old bundle

## Finding (2026-12-08)

- The GUI's frontend bundles are committed: `scistack-gui/scistack_gui/static/assets/index-*.js`
  (standalone, last rebuilt 9dfaff95 for v0.4.28) and `scistack-gui/extension/dist/webview/index.js`
  (last rebuilt 51fe0caf, 2026-12-03).
- 0b147b8a changed `DataView/DataViewPopup.tsx` and `dataView.ts` but rebuilt neither bundle.
  Neither contains `data-inherited`. CI's gui-e2e job (`.github/workflows/ci.yml`, "The bundles are
  committed, so no frontend build here") and publish.yml both run against the old UI.
- No test compares a bundle with its source. `test_client_build.py` checks only the webview's
  runtime report.
- Both gui-e2e failures came from code and tests getting out of step when several sessions' work
  was committed together. 7f0c3d1d fixed stale test stubs. Today's J1 fix was left uncommitted.

## Change

1. **One owner of "which source built this bundle":** `scistack-gui/scripts/frontend_source_hash.py`
   hashes the git-tracked files under `frontend/src` plus `package.json` and the lockfile.
2. **Build step:** after `vite build`, write the hash to `static/BUILD_SOURCE` (and the same for
   `extension/dist/webview/BUILD_SOURCE`).
3. **Test (scistack-gui/tests, not e2e, so it runs in every shard):** the stamped hash must equal the
   current source hash. On failure, name the changed files and the rebuild command.
4. **Logging:** the server logs the bundle's stamp at startup, so a server.log shows which UI was
   served.
5. **Rebuild both bundles now** and commit them with the stamp.
6. **Optional:** the e2e helpers import `status.GLYPHS` instead of using `✓`/`∅` literals.
   The cells could also carry a `data-state` attribute.

## Process

- Before pushing: `pytest scistack-gui/tests/e2e` (about 45 s locally).
