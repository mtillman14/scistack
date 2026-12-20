#!/usr/bin/env bash
# UserPromptSubmit: when the prompt asks to implement an approved plan or to
# release/tag, remind Claude to invoke the matching skill. Phrasings come from
# the Dec 2026 session logs.
p=$(jq -r '.prompt // empty' | tr '[:upper:]' '[:lower:]')
msgs=()
if printf '%s' "$p" | grep -qE "implement (all|the rest of the|this|the|this whole) (stages|plan)|implement all stages|start (on )?the( [a-z ]+)? plan|approved.{0,40}implement|plan.{0,40}approved|proceed with implementing|finish the plan"; then
  msgs+=("The user is asking to implement an approved plan: invoke the implement-plan skill before writing code.")
fi
if printf '%s' "$p" | grep -qE "release tag|new release|cut a (new )?release|(move|moving) (the )?(tag |v[0-9])|tag v[0-9]|and tag (it|this)|create a release|publish (a |the )?release|(commit|push),? and tag"; then
  msgs+=("The user is asking to tag/publish a release (or move a tag): invoke the release skill for that part.")
fi
if printf '%s' "$p" | grep -qE "new feature|let'?s design|design (a|the|this) feature|we('| a)re going to (implement|build|add)"; then
  msgs+=("The user is describing a new feature to build: invoke the design skill (intake first; don't launch the swarm until they confirm).")
fi
if printf '%s' "$p" | grep -qE "what (should|do|can) (we|i) (work on|do|build|tackle) next|what('s| is)? next|next work|roadmap"; then
  msgs+=("The user is asking what to work on next: invoke the next-work skill.")
fi
[ ${#msgs[@]} -eq 0 ] && exit 0
jq -n --arg c "${msgs[*]}" '{hookSpecificOutput:{hookEventName:"UserPromptSubmit",additionalContext:$c}}'
