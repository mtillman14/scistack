# The Haiku swarm

This doc owns how a swarm runs. The skills that use it (`/design`,
`/next-work`) own only their **angles**, what goes in their **pack**, and their
**output**. Change the mechanics here, never in a skill.

A swarm is a few rounds of small, cheap Haiku agents that each propose ideas
from one angle. The main model (Opus/Fable) is the only judge. The user judges
anything that depends on their vision.

## Why it runs this way

- **The judging happens between rounds.** The main model can't see a subagent's
  output until it finishes, so it can't stop one that is going wrong. Each agent
  gets a small task and a fixed reply format so it finishes quickly; bad ideas
  are dropped after they come back.
- **Agents get paths, not conclusions.** An agent handed a hypothesis tends to
  return it confirmed. Give the pack (files to read, with one line on why each
  matters) and the user's words verbatim; never your preferred answer.
- **Haiku invents facts about code.** Every claim is verified before the idea
  is kept.

## A round

Launch every agent of the round in **one message** so they run in parallel:

- `subagent_type: "Explore"` (read-only: agents never edit) and `model: "haiku"`.
- One agent per angle. At most 9 agents a round (the session's workflow size
  guideline is under 10).

Each prompt contains: the user's words verbatim, the pack, the agent's single
angle, any ideas already kept (from round 2 on), and this reply format, plus
any fields the skill adds:

```
Up to 3 ideas. For each:
- Idea: one sentence.
- Why: one sentence tied to the user's goal or a CLAUDE.md note.
- Evidence: the files, log lines or commits it rests on (ones you actually opened).
Stay on your angle. If you have no good idea, say "none" — that is a fine answer.
```

## Judging

For each returned idea:

1. **Verify its evidence**: the function exists, the owner is who the agent
   says, the log line or commit is real. Unverifiable → dropped.
2. **Lean toward cutting.** Many idea generators invent features; grug says no
   to features (`grugbrain-principles.md`). Keep an idea only if it serves the
   user's stated goal or a CLAUDE.md rule.
3. Merge duplicates across angles.
4. Record **every** idea as kept or dropped, with its angle and a one-line
   reason. This record is the swarm's log: the user checks the judging with it
   and can rescue a dropped idea.
5. Two kept ideas that conflict on something only the user can decide become a
   numbered decision (D1…), with a recommendation. Don't settle it silently.

## Rounds

- At most **3 rounds** in total.
- Round 2 and 3 re-send only what the skill says (by default: angles that came
  back thin or fully dropped, and conflicting ideas to the angles they touch).
- Stop when a round adds nothing kept. Say in the output how many rounds ran.
