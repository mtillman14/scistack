---
name: next-work
description: Suggest what SciStack's next work should be - collect evidence (debug log, fix-heavy files, open plan decisions, README goals, skipped tests), run a Haiku swarm over 8 angles (feature completeness, performance, security, bugs and intent mismatches, maintainability, fit of the solution, tests/logging, docs/new users), verify and rank the ideas, and save a shortlist to .claude/next-work-YYYY-MM-DD.md. Use when the user asks what to work on next ("what next", "what should we work on next", "next work", "roadmap").
argument-hint: "[goals, time budget or focus area]  (optional)"
---

# Suggest the next work

`docs/claude/haiku-swarm.md` owns how the swarm runs. This skill owns only the
evidence pack, the angles, and the shortlist. It suggests; it doesn't plan or
implement. The user picks an item, and that item goes to `/design` (a feature)
or a normal plan (a fix).

## 1. Intake (one question, optional)

Ask once: "Any current goals, time budget, or area to focus on?" An answer
shifts the ranking (step 5). No answer is fine: don't wait on it if the user
already said to go ahead.

## 2. Evidence pack

Collect this **before** any agent runs; an idea without evidence is dropped.
Note each item as a path or command plus one line on what it shows.

- **Log:** errors, warnings and slow timings in `/workspace/scistack-debug.log`
  (grep `ERROR`, `WARN`, `Traceback`, and timing lines).
- **Log date check:** before any log line becomes evidence, check that the
  log was written by code that includes the latest fixes to what it shows:
  1. Note the log's first and last timestamps (`head -1`, `tail -1`). They are
     the user's local time, with no zone; compare with `git log --date=local`.
  2. List recent fixes that touch what the log measures:
     `git log --since=30.days --date=local --format='%h %ad %s' -i -E --grep='perf|slow|pile|lock|faster|query|statement|log'`.
  3. For each fix newer than the log's start, look for a log line that the fix
     added (`git show <hash> | grep -A2 '^+.*logger\.'`; messages often span lines) and check whether the log
     contains it. A missing line means the log predates the fix, even if
     the timestamps suggest otherwise (the user may run an older install).
  4. If the log predates a fix, say so at the top of the output. Hold back the
     ideas that rest only on what the fix changed, and list "a fresh log on
     current main" as the first step instead. Don't drop them silently: put
     them under "Ideas considered" with the reason.
- **Churn:** files with the most `fix:` commits in the last 60 days:
  `git log --since=60.days --grep='^fix' --name-only --format= | sort | uniq -c | sort -rn | head -20`
- **Open plans:** live plans are `.claude/plan-*.md` (not `.claude/archive/`).
  Don't read them all: grep for open decisions, unfinished stages and
  "Not in this plan" sections, and list the matching files.
- **Hot spots and backlog:** `docs/claude/grugbrain-principles.md`.
- **Stated goals:** `README.md` and the package READMEs. These define what
  SciStack is meant to be; "bugs" include code that works but doesn't serve them.
- **Known gaps:** skipped and xfail tests, TODO/FIXME comments.
- **Last run:** the newest `.claude/next-work-*.md`, if any, so ideas already
  suggested are marked as repeats rather than presented as new.

## 3. Swarm

Run it as `docs/claude/haiku-swarm.md` says. This skill adds:

**Pack:** the evidence pack from step 2, and the user's intake answer verbatim.

**Angles (8):**

1. **Feature completeness:** what's missing that users of a scientific workflow
   tool need most, judged against the stated goals?
2. **Performance:** the slowest paths (log timings) and the most-used ones.
3. **Security:** first decide whether there is a real threat for a local
   desktop tool (the GUI server's port and origin checks, the VS Code webview,
   file paths, executing user code by design). "None" is a fine answer.
4. **Bugs and intent mismatches:** wrong behaviour, and behaviour that works but
   doesn't do what the user intended (READMEs, `docs/claude`, plans).
5. **Maintainability:** concepts with two owners (NOTE 4), hot spots, fix-heavy files.
6. **Fit of the solution:** is the chosen approach right for the task? Garbage
   in, garbage out: data model, storage, and algorithm choices that make
   everything downstream harder.
7. **Tests and logging:** behaviour that can't be seen in `scistack-debug.log`
   or isn't covered by a targeted test (NOTE 2).
8. **Docs and new users:** what a new user, or a new Claude session, can't learn
   from the READMEs and `docs/claude`.

**Reply fields added:** `Value: H/M/L` and `Effort: S/M/L`, each with a
few-word reason.

**Judging, in addition to the doc:** if a live plan already covers an idea,
record it as "already planned in <file>", not as a new item.

**Round 2:** send only the top ~8 kept candidates, each to the angles it
touches, asking for a sharper effort estimate and the main risks. No round 3
unless round 2 changed the top of the ranking.

## 4. Rank

- Value first, then effort (high value + small effort on top).
- The intake answer moves matching items up; say so where it did.
- H/M/L only, no numeric weights: Haiku estimates don't carry that precision.

## 5. Output

Save to `.claude/next-work-YYYY-MM-DD.md` (today's date):

1. **Shortlist** of 5–7 items. Each: what it is, why now, the evidence (paths,
   log lines, commits), value, effort, and the next step (`/design` or a plan).
2. **Already planned:** items that live plans cover, with the file.
3. **Ideas considered:** every idea, its angle, kept or dropped, the reason.
4. **Evidence pack** as collected, and how many rounds ran.

Write the file and reply in plain words: say "you didn't give goals or a focus
area", not "no intake answer".

In the reply, give the shortlist only and the file path. Ask which item to take
on. Don't start it.
