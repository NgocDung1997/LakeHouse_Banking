---
description: Implement a READY task step by step — same as "Thực hiện TASK-xxx"
argument-hint: TASK-xxx
---

Implement the task as the **implementer**, exactly as `../AGENTS.md` §0.1 "Thực hiện TASK-xxx" says.
Arguments: $ARGUMENTS

1. Re-read the rules (`../AGENTS.md` §0 steps 1–3), then the task and its "Read first" files.
2. Only a task in **READY** (or **IN_PROGRESS** with Owner = claude, to continue) may be started; otherwise stop and
   tell the user. Another Owner on an IN_PROGRESS task → stop (one owner at a time).
3. Set Owner = claude and status **IN_PROGRESS** (header + index). Do the steps in order; after each step add a row to
   section 7 (what, how verified, errors). Edit only repos listed in "Allowed repos to edit". Never edit sections 1–6.
4. A failure the task does not cover, or a plan that looks wrong → status **BLOCKED**, question in section 8, stop.
5. All steps done → the repo's same-turn doc rules (changelog row etc.), status **REVIEW**, clear Owner, and reply
   with the 4-section report of `../AGENTS.md` §2. Stopping before the end → run `/handoff` instead.
