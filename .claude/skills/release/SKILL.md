---
name: release
description: Cut a new SciStack release - check main, pick the next vX.Y.Z, make sure the committed GUI bundles are fresh, push the tag, and watch publish.yml until PyPI and the VS Code Marketplace have the version. Use only when the user asks to cut, tag, publish or ship a release, or when /implement-plan hands one off because the user stepped away.
argument-hint: "[vX.Y.Z | patch | minor | major]  (default: patch)"
---

# Cut a SciStack release

A release is one git tag. `docs/claude/release-process.md` owns the description
of the pipeline (what the tag triggers, secrets, partial failure). Read it
first. This skill is only the checklist for doing it; where the two disagree,
the doc and `.github/workflows/publish.yml` win, and this file should be fixed.

Pushing the tag publishes 12 packages to PyPI. A PyPI version can never be
uploaded again, so every check below happens **before** the tag is pushed.
Being asked to cut the release is the approval to push `main` and the tag,
and to commit other sessions' work found in the tree (see step 1).

## 1. Preflight

```
git fetch origin --tags
git status --short
git rev-parse --abbrev-ref HEAD
git log --oneline origin/main..HEAD
git log --oneline HEAD..origin/main
```

- The branch is `main` and it is not behind `origin/main`. If it is behind,
  stop and ask.
- **Other sessions' work is always included** (user, 2026-12-20: several
  Claude sessions work on `main` at once, and that is the point). Uncommitted
  tracked changes, staged changes, and the untracked files that belong to
  them (new modules, tests, plans) go into the release. Don't ask.
  - Commit them in their own commit(s), separate from yours, with a message
    that says what each change does (read the diff; the session's plan in
    `.claude/` usually names it).
  - They get the same checks as your own work: step 3 if they touch the
    frontend, and step 4's targeted tests for every file they change. A
    change that fails its tests, or that is visibly half-done (an import of
    a module that doesn't exist, a TODO in the middle of an edit), stops the
    release: report it rather than ship it or drop it.
  - Leave out scratch files: `.DS_Store`, logs and pasted output (`tmp.md`),
    the user's data files (`*.xlsx`, `*.duckdb`).

## 2. Pick the version

```
git tag --sort=-v:refname | head -1      # the last release
```

- With no argument, or `patch`: bump the last number. `minor` and `major`
  bump and zero the rest. An explicit `vX.Y.Z` is used as given.
- The tag must match `^v\d+\.\d+\.\d+$` (no `rc`, `.dev`, or suffix: both
  publish jobs refuse them) and be higher than the last release.
- It must not exist yet: `git ls-remote --tags origin vX.Y.Z` prints nothing.
- If `git log <last tag>..HEAD` is empty there is nothing to release. Say so
  and stop.

Keep `git log --oneline <last tag>..HEAD` for the final report.

## 3. The committed GUI bundles are fresh

`publish.yml` ships `scistack_gui/static/` as committed. It does not rebuild
it. `scistack-gui/tests/test_bundle_freshness.py` is the check (it needs
`node`; a skip is not a pass):

```
/workspace/.venv-linux/bin/python -m pytest scistack-gui/tests/test_bundle_freshness.py -q
```

If it fails, rebuild both targets and commit only the bundles:

```
(cd scistack-gui/frontend && npm run build)
(cd scistack-gui/extension && npm run build:webview)
git add scistack-gui/scistack_gui/static scistack-gui/extension/dist/webview
git commit -m "build(gui): rebuild the standalone and webview bundles"
```

A bundle must be built from committed source. If the working tree has
uncommitted frontend edits, build in a clean `git worktree` of `HEAD`
(symlink `frontend/node_modules` and `extension/node_modules` into it), commit
there, and bring that commit onto `main`. Then run the freshness test again.

## 4. Targeted tests

The full suite runs only as the gate of `publish.yml`, after the tag is
pushed. A red gate publishes nothing but costs a fix and another full run, so
run the tests that cover what changed since the last release:

```
git diff --stat <last tag>..HEAD
```

- **Always, first:** `/workspace/.venv-linux/bin/python tools/guard_tests.py`,
  the tests that scan the whole source tree. Choosing by changed module never
  picks them: v0.4.72 failed CI on `test_live_view_guard.py`, and the guard was
  right (a cleared variable counted as having data). Run them even when the
  user says not to wait for the tests.
- Run the test files for the packages and modules that changed. Never a whole
  suite (CLAUDE.md NOTE 1).
- If the frontend or a GUI endpoint changed, also run
  `/workspace/.venv-linux/bin/python -m pytest scistack-gui/tests/e2e -q` (about 2 minutes).
- If what decides a node's colour or chip changed (scidb `provenance/status.py`,
  the GUI's `graph_service.py` or `run_state.py`), run the browser journeys too:
  v0.4.71 failed CI on one that no unit test stood in for.
- If the user says not to wait for the tests, first name the unfinished files
  that cover this release's own changes, then do as they say.
- If the extension changed: `cd scistack-gui/extension && npm test`.

Any failure stops the release. Report it with the output.

## 5. Push and tag

```
git push origin main
git tag vX.Y.Z
git push origin vX.Y.Z
```

Tags are lightweight, on the `HEAD` that was just pushed. Move a pushed tag only
when its run published nothing to PyPI: the `publish` job was skipped or never
started. Otherwise never move or delete it.

## 6. Watch the run

The tag starts two workflows: "Publish to PyPI + VS Code Marketplace"
(`ci` → `publish` → `publish-vscode`) and "Build Docs". The publish run is
about 50 jobs and takes 45 to 50 minutes.

With `gh` logged in: `gh run list --limit 5`, then `gh run watch <id>`.

Without it, the public REST API needs no auth (limit: 60 requests an hour, so
check every 8 to 10 minutes, not in a tight loop):

```
curl -s "https://api.github.com/repos/<owner>/<repo>/actions/runs?per_page=5"
curl -s "https://api.github.com/repos/<owner>/<repo>/actions/runs/<id>/jobs?per_page=100"
```

Take `<owner>/<repo>` from `git remote get-url origin`. Pick the runs whose
`head_branch` is the tag. From the jobs, report the ones whose `conclusion`
is not `success` or `skipped`.

## 7. If something is red

| What failed | What to do |
| --- | --- |
| A `ci` job | Nothing was published. Read the failing job's log, fix on `main` with a regression test, and push `main`. Confirm the run's `publish` job was skipped, then move the same tag: `git tag -f vX.Y.Z && git push --force origin refs/tags/vX.Y.Z`. Cut the next patch version only if the tag can't be moved. |
| `publish`, "with attestations" step only | Not a failure: the fallback step publishes without attestations and the run carries a warning. Mention it. |
| `publish` | Some packages may already be on PyPI. Re-run the failed job from the Actions UI (uploads skip what exists). No new tag. |
| `publish-vscode` | PyPI is done. Re-run only that job from the Actions UI; an expired `VSCE_PAT` is the usual cause. No new tag: it would republish all 12 packages. |
| "Build Docs" | Independent of the packages. Fix the docs on `main`; the release stands. |

Re-running a job needs the Actions UI or an authenticated `gh run rerun
<id> --failed`. If neither is available, ask the user to do it.

## 8. Confirm and report

```
curl -s -o /dev/null -w "%{http_code}\n" https://pypi.org/pypi/scistack-gui/X.Y.Z/json   # 200
```

Report in a few lines: the version, the commits it contains (from step 2),
each workflow's result, anything that ran in fallback or was re-run, and
anything left for the user (a job to re-run, uncommitted work that was left
out).
