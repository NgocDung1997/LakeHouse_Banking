---
description: Write a new hand-off task in tasks/ (status DRAFT) — same as "Viết task cho <AI> trong <repo>"
argument-hint: <implementer AI> <what was approved / what to do>
---

Create a task as the **planner**, exactly as `../AGENTS.md` §0.1 "Viết task cho <AI> trong <repo>" says.
Arguments: $ARGUMENTS

1. Read `tasks/README.md` (template, index, next free number) and the code / docs the work touches.
2. Create `tasks/TASK-<next>_<short-name>.md` from the template: sections 1–6 filled from what the user approved,
   "Allowed repos to edit" in section 3, Planner = claude, Implementer = the AI named in the arguments (default:
   ask), Owner empty, status **DRAFT**.
3. Add the index line and raise "next free". If the approved idea is an architecture / tool / data-rule / layout
   decision, also write the ADR (`../AGENTS.md` §4).
4. Implement nothing. Reply in Vietnamese with the task path and the open questions.
