---
description: Hand over a task you are stopping in the middle of (session ends, limit reached, other AI continues)
argument-hint: TASK-xxx [next AI, default any]
---

Write the hand-off for the task you are working on. Arguments: $ARGUMENTS

1. Find the task (from the arguments, or the one with Owner = claude and status IN_PROGRESS in `tasks/`).
2. Add to section 7 a block `### Handoff YYYY-MM-DD HH:MM — claude → <next AI>` with: done in this session; files
   changed; checks run and their results (not checked → write "NOT CHECKED", never embellish); next step; warnings
   (traps, unsure assumptions, things not to touch).
3. Set the status: IN_PROGRESS if work remains (clear Owner so another AI can take it), BLOCKED if stuck (question in
   section 8), REVIEW if everything is done. Update the index line.
4. Reply in Vietnamese with the task path and the next step.
