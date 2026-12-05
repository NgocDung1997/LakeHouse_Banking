---
name: sync-project-status
description: >-
  Refresh and summarize the latest workspace rules, repository status, recent commits,
  uncommitted changes, and active AI tasks across LakeHouseProject without modifying
  any files. Use when the user asks to sync/update project status, reload rules, or
  get up to speed on the current state of the project.
---

# Sync Project Status (`sync-project-status`)

Read-only workflow to bring the agent up to date with the latest rules, git state,
recent changes, and open tasks across `LakeHouseProject`. Do **not** modify any files
or read any secrets (`.env`, `secrets/`, `_private/`, `*.pem`, `*.key`).

## Steps

1. **Read workspace-wide rules:**
   - Read `E:\Study\LakeHouseProject\AGENTS.md` completely.
   - Check §6 **Rule change log** for all entries newer than the last reload (or last 7 days in a new session).
2. **Read sub-project rules and status:**
   - Read `CLAUDE.md` of the current repository (`LakeHouse_Banking/CLAUDE.md`).
   - Also read `Airflow_Banking/CLAUDE.md` and `Crawler_Banking/CLAUDE.md` when a full workspace picture is helpful.
   - Read the latest entries at the bottom of `docs/changelog.md` and check `tasks/README.md` for any open tasks (`DRAFT`, `READY`, `IN_PROGRESS`, `REVIEW`, `BLOCKED`) and their `Owner`.
3. **Check live git state (read-only):**
   - For each relevant repo, run:
     - `git -C <repo> branch --show-current`
     - `git -C <repo> log -n 5 --oneline`
     - `git -C <repo> status --short`
   - Never stage, commit, push, or touch files.
4. **Report to the user in Vietnamese** (following `../AGENTS.md` §0):
   - **Rule mới / thay đổi** — one line per recent rule change from `../AGENTS.md` §6 and repo `CLAUDE.md`.
   - **Rule quan trọng nhất** — at most 7 lines covering the rules that most affect upcoming work.
   - **Trạng thái dự án** — branch, latest commit, uncommitted changes summary, active tasks (`Owner` + status), and high-level stack/data status per repo.
   - **Câu hỏi / điểm cần chú ý** — any contradiction, open blocker, or another AI's active `Owner` lock.
