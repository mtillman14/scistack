#!/usr/bin/env bash
# PostToolUse (Write|Edit): after a plan file is written, remind Claude to run /plan-check.
f=$(jq -r '.tool_input.file_path // .tool_response.filePath // empty')
case "$f" in
  /workspace/.claude/plan-*.md|*/scratchpad/plan-for-review.md|*/.claude/plans/*-drafts/plan-for-review.md) ;;
  *) exit 0 ;;
esac
jq -n --arg f "$f" '{hookSpecificOutput:{hookEventName:"PostToolUse",
  additionalContext:("A plan file was written: " + $f + ". Before presenting this plan to the user, invoke the plan-check skill on it. Skip this if you are already running plan-check on it, or if you are implementing an approved plan (/implement-plan) and only updating its text.")}}'
