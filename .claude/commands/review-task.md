---
description: Review a task in REVIEW and set DONE (and commit) or send it back — same as "Review TASK-xxx"
argument-hint: TASK-xxx
---

Review the task, exactly as `../AGENTS.md` §0.1 "Review TASK-xxx" says. Arguments: $ARGUMENTS

1. Use the `reviewer` subagent on `tasks/<TASK-xxx>_*.md`; it writes section 9 and returns a verdict.
2. Verdict `approve` → status **DONE** (header + index), then commit the task's files as `../AGENTS.md` §2
   "Git safety" says (only that task's files, no `.env`, message `TASK-xxx: <title>`; no push).
3. Verdict `changes_requested` → status **IN_PROGRESS**, missing points in section 8.
4. Reply in Vietnamese with the verdict, the main problems and the commit id (if any).
