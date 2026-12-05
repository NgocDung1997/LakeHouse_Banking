# tasks/ — hand-offs between AI assistants (LakeHouse_Banking)

A **task** is work that one AI plans and another AI (or a later session) implements, e.g. Claude writes the
step-by-step plan, Gemini implements it. Tasks are working documents, not documentation: facts that stay true go to
`docs/` or `README.md` when the task is done.

## Workflow

The user drives it with four commands (meaning defined once in `../../AGENTS.md` §0.1): **"Viết task cho <AI> trong <repo>"** → DRAFT, **"Duyệt TASK-xxx"** → READY, **"Thực hiện TASK-xxx"** → IN_PROGRESS … REVIEW / BLOCKED, **"Review TASK-xxx"** → DONE.
In Claude Code the same commands exist as `/new-task`, `/approve-task`, `/do-task`, `/review-task`, plus `/handoff`
(files in `../.claude/commands/`); other AIs use the phrases.

```
DRAFT ──(user approves)──► READY ──(implementer starts)──► IN_PROGRESS ──► REVIEW ──(user / planner checks)──► DONE
                                                              │
                                                              └──► BLOCKED (question for the user / planner)
```

1. **Planner** (e.g. Claude) creates `TASK-<nnn>_<short-name>.md` from the template below with status `DRAFT`, adds a
   line to the index, and asks the user to approve. Approved → `READY`.
2. **Implementer** (e.g. Gemini) reads `../AGENTS.md`, `CLAUDE.md`, then the task; sets `IN_PROGRESS`, follows the
   steps in order and fills **Implementation log** after each step. It never rewrites sections 1–6; if the plan is
   wrong or a step fails in a way the task does not cover, it sets `BLOCKED`, writes the question in section 8 and stops.
3. Finished → `REVIEW`; the planner or the user checks the acceptance criteria, writes section 9 → `DONE` (or back
   to `IN_PROGRESS`). After `DONE` the reviewer commits only this task's files (`../../AGENTS.md` §2 "Git safety").
4. A `DONE` task stays here as history. The implementer adds the change-log row (`docs/changelog.md`) and any doc
   updates the repo rules require in the same turn as the work.

Rules: **one owner at a time** — the implementer writes its name in `Owner` when it starts and clears it when it
stops; a task with another `Owner` is not touched, and only one AI writes in this repo at a time. An AI that stops
before the end writes a **Handoff** block in section 7. One task = one coherent change; number tasks in order (next free number in the index); dates `YYYY-MM-DD`;
never put passwords / keys in a task; tasks may be written in Vietnamese or English (code and repo docs stay English).

## Index (next free: TASK-001)

| Task | Title | Planner → Implementer | Status | Updated |
|---|---|---|---|---|

## Template

```markdown
# TASK-<nnn>: <title>
- Project: LakeHouse_Banking · Planner: <AI / user> · Implementer: <AI> · Owner: <AI working now, empty if none> · Status: DRAFT
- Created: YYYY-MM-DD · Updated: YYYY-MM-DD · Related: ADR-xxx, KI-xxx, TASK-xxx

## 1. Goal
What must be true when the task is done (1–3 sentences).

## 2. Read first
Files the implementer must read before starting (rules, code, docs).

## 3. Scope
- Allowed repos to edit: <this repo>[, <other repo>]   (anything else → BLOCKED, see ../../AGENTS.md §2)
- In scope: ...
- Out of scope (do NOT do): ...

## 4. Decisions already taken
Decisions the user approved; the implementer must not change them.

## 5. Steps
1. <step> — files: ... — verify: <command / query and the expected result>
2. ...

## 6. Acceptance criteria
- [ ] ...
- [ ] Docs updated as the repo rules require (changelog row, data dictionary, known issues, credentials Excel).

## 7. Implementation log (filled by the implementer)
On REVIEW, end with the 4-section report of ../../AGENTS.md §2 (done & files, test results, errors met, self-chosen decisions / to approve).

| Date | Step | Result (what was done, how it was verified, errors met) |
|---|---|---|

<!-- Stopping before the end (session over, other AI continues)? Add one block per hand-off:
### Handoff YYYY-MM-DD HH:MM — <AI> → <next AI>
- Done: ...
- Files changed: ...
- Checks run + results (not checked → "NOT CHECKED"): ...
- Next step: ...
- Warnings (traps, unsure assumptions, do not touch): ...
-->

## 8. Questions / blockers

## 9. Review (filled by the reviewer)
- Date: YYYY-MM-DD · Reviewer: <AI / user> · Verdict: approve | changes_requested · Commit: <id or ->
- Criteria: one line per section 6 item — met / not met + evidence (command, query, file:line)
- Problems (most severe first, with the fix): ...
```
