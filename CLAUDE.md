# CLAUDE.md — LakeHouse_Banking

Read this first in every new session. It holds the working rules and where the project stands.
**This is the project rule file for every AI** (Claude, Gemini, Codex...). Workspace-wide rules (language, ideas first,
drive C, `_tmp`, credentials Excel, secrets, document folders outside the repo) are in
**[../AGENTS.md](../AGENTS.md)** — read it first; on "Đọc lại tài liệu và nắm được rule mới" follow its §0.
`AGENTS.md` / `GEMINI.md` in this repo are pointer files only.

**Standard repo layout, one role per document** (user decision 2026-11-28, ADR-017 — same layout in all three
sub-projects, see ../AGENTS.md §5). Root holds only `README.md` + `CLAUDE.md` (+ AI pointer files `AGENTS.md` /
`GEMINI.md`); every other document is one of the fixed files in `docs/` (or a step-by-step guide in `docs/guides/`).
Never copy content from one document to another; link instead. Do not create other `.md` files (no `how_to_run.md`,
per-folder READMEs): add a section to the right file. Hand-offs between AI assistants go to `tasks/` (§1 "Tasks").

| File | Holds (and only this) |
|---|---|
| [README.md](README.md) | Architecture, services / ports, project structure, **every command** (stack, jobs per layer, verification queries), roadmap. No row counts |
| [docs/data_dictionary.md](docs/data_dictionary.md) | Tables, columns, allowed values, layer design, rule tables, quirks; **§1.3 = the only live row-count table** |
| [docs/known_issues.md](docs/known_issues.md) | Part A: errors + fix (`KI-xxx`), data issues (`DI-xxx`), quick fixes. Part B: measured performance work (`TU-xxx`) |
| [docs/changelog.md](docs/changelog.md) | **The one change log** of the repo (data, code, infrastructure, docs), newest row at the bottom |
| [tasks/](tasks/README.md) | Task hand-offs between AI assistants (not documentation) |
| CLAUDE.md (this file) | Working rules for AI + a SHORT status (no counts, no history) |

Outside the repo: the credentials Excel `E:\Study\LakeHouseProject\_private\LakeHouse_Banking_Credentials.xlsx`
(mandatory, ../AGENTS.md §2) and a Vietnamese Word overview `E:\Study\LakeHouseProject\02_final\reports\LakeHouse_Banking_Overview.docx`
(**does not exist at the moment**; build it only when the user asks — the current overview is the Markdown summary
`E:\Study\LakeHouseProject\02_final\reports\Tong_hop_du_an_LakeHouse_Banking.md`). Read the repo docs when needed instead of re-deriving.

**Known issues rule:** `docs/known_issues.md` Part A is the reader-facing log of errors and data problems already met.
Whenever a new error or data problem is solved (or worked around), add a `KI-xxx` (technical) or `DI-xxx` (data, incl.
the partial-reload command used) entry and its quick-list line in the same turn. Look there first when something
breaks. It is documentation only: no script reads it. **Never add** (user rule): git / Git Bash issues,
port-already-in-use clashes, files open / locked by another program (e.g. the credentials Excel); the user handles
those by hand. Keep each entry in the short "You see / Why / Fix" format for beginners, in its **category** (Setup &
configuration, Coding, SQL & tables, Resources, Validate, Data issues); add a category only if none fits.

**Tuning rule:** `docs/known_issues.md` Part B records performance work. Whenever a job is optimized (or a big-data case
needs it), measure **before and after the same way** (same data, dates, resources; re-run dates already loaded: jobs
have no test mode; 2–3 runs) and add a `TU-xxx` entry with "Before → After" times and the data volume. Never claim a
gain that was not measured. Untested ideas go to "Ideas for later" without timings. Baseline 2026-11-25: ~10–11 s per
bronze job, of which ~6.5 s is fixed spark-submit start-up.

**Data dictionary + change log rule:** whenever data changes (table/column added or changed, allowed values, seed logic
in `init-data/`, new silver/gold model, partitioning, load strategy), update `docs/data_dictionary.md` in the same turn (and
§1.3 row counts if a load changed them). Every change of data, code, infrastructure or docs gets one row in the change
log (`docs/changelog.md`) in the same turn (what + how verified).

**Tasks rule:** a task written by one AI for another (e.g. Claude plans step by step, Gemini implements) is a file in
`tasks/`, following the workflow and template in [tasks/README.md](tasks/README.md). An AI that implements a task
updates its status there; it never rewrites the plan part without asking the user.

**End-of-day documentation update rule** (for Claude AND any other AI working on this repo): see section 4 — when the
user says "update tài liệu" / "cập nhật tài liệu" / "update docs", follow the checklist there exactly.

---

## 1. Working rules

### Communication
- Reply to the user in **Vietnamese**.
- Everything written into the project is **English**: code comments, docstrings, log/print messages, `.md` files, commit messages.
  Exception: Vietnamese **sample data** in `init-data/` (customer names, cities) stays as is.

### Ideas first, build after approval
- When the user asks for an idea / proposal / plan ("đưa ra ý tưởng", "đưa ra phương án", "nói idea của bạn"...),
  **only propose** (options, trade-offs, recommendation, open questions) and **do not change any file or the stack**
  until the user explicitly approves ("chốt", "duyệt", "làm đi"). Then implement exactly what was approved.
- Direct instructions in the same message ("sửa ...", "tách ...") are done right away; only the idea part waits.

### Drive C, temporary files, AI task documents, credentials Excel
- Workspace rules in **[../AGENTS.md](../AGENTS.md) §2–§3** (single source; do not copy them here): no files on drive C,
  temp files in `E:\Study\LakeHouseProject\_tmp\`, task documents for another AI in this repo's `tasks/`, credentials Excel
  `E:\Study\LakeHouseProject\_private\LakeHouse_Banking_Credentials.xlsx` updated in the same turn as any service /
  port / user / password / database / bucket / key change.
- Project-specific: if the user edited `.env` / `docker-compose.yml` by hand, re-sync the Excel file when asked.

### Naming & layout of jobs
- Job files are named **`<layer>__<domain>__<table>.<ext>`** (double underscore) for both layers:
  - Bronze: `jobs/bronze/<domain>/bronze__<domain>__<table>.py` (e.g. `bronze__crm__customer.py`, `bronze__t24__account.py`); generators write there directly with the same names.
  - Silver: `jobs/silver/<namespace>/silver__<namespace>__<table>.yaml` (e.g. `silver__base__dim_party.yaml`, `silver__pii__dim_contact.yaml`), where `job_code` in YAML = file name without `.yaml`. Exceptions: `silver__base__dim_date.py`, `silver__base__dim_dpd_classification.py`.
  - Gold: `jobs/gold/<namespace>/gold__<namespace>__<table>.yaml` (namespaces `common`, `c360`, `credit`), run by `jobs/gold/run_gold.py`. Exception: `gold__credit__dim_ews_rule.py` (CSV rule loader).
- `jobs/tuning/` = tuning lab (user request 2026-12-05, ADR-019): fake data generators + one benchmark per case +
  `iceberg_maintenance.py` + `cleanup_perf.py`. Fake data ONLY in the perf area (Postgres schema `perf`, Iceberg
  `*.perf`, SFTP `/home/dungnn/perf`); results go to docs/known_issues.md Part B (TU-xxx), no separate `.md`.
- `jobs/auto/` (next to `jobs/bronze/`) holds the CSV-driven tooling: `param/` (approach B), `generate/` with one
  sub-folder per generator — `generate_bronze_job/` (bronze job files) and `generate_sql/` (reserved, empty).

### Secrets & git
- `.env` holds real credentials and is git-ignored — **never commit it**, never hard-code its values anywhere
  (no fallback passwords in code). `.env.example` is the committed template with placeholders; keep its keys in sync with `.env`.
- Before any commit, check `git status` that `.env` is not staged.
- Do **not** commit or push unless the user asks. Never `git push --force` to `main`.
- Line endings are LF (`.gitattributes`); files are mounted into Linux containers where `\r` breaks parsing.

### Changes to the stack
- After changing `.env` or `docker-compose.yml`: `docker compose up -d --force-recreate`.
- After changing a Dockerfile: `docker compose build spark-master-dungafk` then `docker compose build jupyter-dungafk` (Jupyter is based on the Spark image).
- Destructive actions (`docker compose down -v`, dropping DB roles/tables, deleting folders) need the user's explicit OK first.
- Bind mounts to a path that does not exist make Docker create an empty **directory** there — make sure files exist before mounting them.
- Verify after every change (run the job, query Trino, check container status) and report results honestly.

---

## 2. Project facts / gotchas learned

- All containers are named `*-dungafk`; network `lakehouse-net-dungafk`. Old `*-cole` containers on the machine belong to another project — ignore them.
  The `*-cole` stack publishes the same host ports (4040, 4041, 5432, 7077, 8080, 8081, 8085, 8181, 8888, 9000, 9001):
  both stacks cannot run together — the user stops `*-cole` before working here. Never stop / change `*-cole`
  containers without asking. After a start that failed with `port is already allocated`, postgres/minio may show
  `Up (healthy)` with **no network and no host ports** (iceberg-rest then loops on `Connection refused`): fix with
  `docker compose up -d --force-recreate --no-deps postgres-dungafk minio-dungafk` + `docker restart iceberg-rest-bronze-dungafk`.
  Trino host port is **8086** (moved from 8085 on 2026-11-24 because trino-cole uses 8085).
- Postgres reads `POSTGRES_USER/PASSWORD/DB` **only on first init of the empty `postgres_data` volume**; changing `.env` later does nothing until the volume is recreated. Same for `init-data/` seed scripts (re-running them by hand duplicates rows).
- Postgres usernames must **not** start with `pg_` (reserved; initdb fails).
- `spark-submit` does not read `SPARK_MASTER_URL`; the master comes from `spark.master` in `conf/spark-defaults.conf`. Without it jobs silently run `local[*]`. Check http://localhost:8080 → Completed Applications.
- Python in the Spark images is **3.8** — no `X | None` type syntax; use `typing.Optional`.
- Jobs run from `spark-client-dungafk` (driver runs there, client mode); Python apps cannot use `--deploy-mode cluster` on standalone.
- `conf/spark-defaults.conf` is the single Spark config, mounted into every Spark container (nothing baked into images).
- **One Iceberg catalog per layer** (user decision 2026-11-25): Spark and Trino catalog `bronze` → tables
  `bronze.<domain>.<table>` (no `lakehouse` catalog any more). Each layer = its own REST service
  (`iceberg-rest-bronze-dungafk`, warehouse `s3://lakehouse/bronze/`), its own registry database
  (`ICEBERG_BRONZE_CATALOG_DB` = `iceberg_catalog_bronze`), `spark.sql.catalog.bronze.*` in spark-defaults and
  `conf/trino/catalog/bronze.properties`. Silver (2026-11-26) the same way: `iceberg-rest-silver-dungafk` (host port 8182), `ICEBERG_SILVER_CATALOG_DB` =
  `iceberg_catalog_silver`, `s3://lakehouse/silver/`, `conf/trino/catalog/silver.properties`. Gold (2026-11-27) the same way:
  `iceberg-rest-gold-dungafk` (host port 8183), `ICEBERG_GOLD_CATALOG_DB` = `iceberg_catalog_gold`, `s3://lakehouse/gold/`, `conf/trino/catalog/gold.properties`
  (the init script creates a database for every `ICEBERG_<LAYER>_CATALOG_DB`). The tabulario REST image serves ONE catalog
  (name fixed `rest_backend`), hence one service per layer. Old database `iceberg_catalog` was dropped 2026-11-25 (user OK).
  The 5 bronze tables were moved with `register_table` (history kept; files stay under `s3://lakehouse/bronze_<domain>/`).
  Only the REST service talks to the registry database (JDBC); Spark and Trino go through REST. Wiping the Postgres volume also loses Iceberg table metadata. Never edit these tables by hand.
- The `.sh` scripts in `init-data/postgres/` get env vars from `.env` (env_file); `.sql` scripts cannot read env vars.
- Trino has **no authentication** (removed 2026-11-24 at the user's request): plain HTTP on host port 8086, any user
  name, no password. Re-enabling password auth would need HTTPS (Trino refuses passwords over HTTP), a password file
  and `internal-communication.shared-secret`.
- `docker compose up -d --force-recreate <service>` also recreates the services it `depends_on` (e.g. trino → iceberg-rest,
  postgres, minio). Data survives (named volumes), but those containers restart. Even a plain `up -d spark-client-dungafk`
  restarted spark-master; the worker re-registered by itself after ~30 s (check http://localhost:8080 → Workers).
- Postgres password can be changed without data loss via `ALTER ROLE`; user/DB name changes need an empty volume.
  Inside the postgres container, local/127.0.0.1 connections are `trust` (image default) — test passwords from outside.
- If writing the credentials Excel fails with PermissionError, the user has it open in Excel — ask them to close it.
- JupyterLab has no token.
- JDBC reads use `preferTimestampNTZ=true`: Postgres TIMESTAMP has no zone; without it Spark shifts values by the
  session time zone (+7h) and late-evening rows land on the next date.
- From Git Bash, `docker exec ... spark-submit /home/...` needs `MSYS_NO_PATHCONV=1` (path rewriting).
- `spark.sql.iceberg.check-ordering=false` (spark-defaults.conf): Iceberg writes match columns by name. Needed because
  mergeSchema appends new columns at the end of a table (KI-017). Do not remove it.
- Changing `.env` makes the next `docker compose up -d <service>` recreate Postgres / MinIO too (all use env_file):
  then restart `iceberg-rest-*` and `spark-worker-dungafk` (stale connections, app stuck WAITING) — KI-034.
- Iceberg tables with `write.spark.accept-any-schema=true` break `MERGE INTO` on Spark 3.5 (UNRESOLVED_COLUMN,
  KI-033): silver tables are created without it.
- Iceberg MERGE is copy-on-write: every file with a matched row is rewritten, so the load patterns feed MERGE only
  new / changed rows (re-run = 0 rows written).
- `.env` currently has `SPARK_WORKER_MEM_LIMIT` commented out (matches the commented `mem_limit` in docker-compose);
  `.env.example` still lists it.
- **MySQL LOS source (`mysql-dungafk`, port 3306, database `los_db`)**: `mysql:8.4.13` LTS (digest-pinned), static seeds in `init-data/mysql/`. `bronze_tables.csv` has `source_system` (`postgres` | `mysql` | `sftp`); `Jdbc(source_system=...)` switches JDBC driver, URL (`tinyInt1isBit=false`, `useCursorFetch=true`), Python driver (`PyMySQL` vs `psycopg2`), and identifier quoting (`"col"` in Postgres vs `` `col` `` in MySQL — MySQL treats `"col"` as a string literal). `_source` = `<source_system>.<schema_or_db>.<table>`.
- **SFTP flat-file source (`192.168.196.185`, domains `card` & `ref`)**: key-based SSH auth (`secrets/sftp_id_ed25519` git-ignored, mounted read-only at `/home/spark/secrets` in `spark-client-dungafk` & `jupyter-dungafk`, configured via `SFTP_HOST/PORT/USER/KEY_PATH` in `.env`). `jobs/common/sftp.py` (`class Sftp`, `SFTP_SPECS`) reads CSV and Excel `.xlsx` (`paramiko` + `openpyxl` in `docker/jupyter/Dockerfile`) directly to Spark DataFrame → Iceberg Bronze. Sample files for `2026-11-23` live in `init-data/sftp/`.

---

## 3. Current status (update this section at the end of each work session)

**Last updated:** 2026-12-05 evening (git state after commit `036aa39`, open item for the backdate lab; earlier the same day: tuning lab `jobs/tuning/`, TU-003..TU-008: parallel JDBC read, big SFTP CSV via MinIO, SCD merge-on-read, c360 from cashflow, Iceberg maintenance job, `txn_ts` index; SQL cases TU-009..TU-016: gold `lookups`, dims cut to the load date, SCD write order, metadata `MAX(sk)`; nested-join cases TU-017..TU-022 measured, rules only; uncommitted)

### 3.1 Where things stand
- Stack (Phase 1) running: MinIO, Postgres 15, MySQL 8.4.13 (`mysql-dungafk` :3306), Spark 3.5.0 (master / worker / client), Jupyter, Trino 481, one
  Iceberg REST catalog per layer (`bronze` :8181, `silver` :8182, `gold` :8183). Data quality, CDC: not started. Airflow (`Airflow_Banking`): running.
- Data: sources Postgres (`crm`, `t24`, `payment`), MySQL `los_db` (`los`), SFTP `192.168.196.185` (`card`, `ref`,
  SSH key auth) → bronze 14 tables → silver 14 tables (`base`, `pii`) → gold 9 tables (`common`, `c360`, `credit`,
  decisions G1–G8). Row counts per table: **docs/data_dictionary.md §1.3** (do not copy them here).
- MinIO `landing` bucket + `crawler_landing` user are owned here and used by Crawler_Banking (done 2026-11-28).
- Git: branch `gold_layer`, last commit `036aa39` (2026-12-05, by the user: docs restructure, tuning lab and TU-001 …
  TU-022 changes, `.claude/` of ADR-018, DQ rule of ADR-020). Working tree clean after that commit. Live changes made
  by the tuning work: index on `payment.merchant_transaction(txn_ts)`, 4 SCD tables merge-on-read, 7 SCD tables
  `WRITE ORDERED BY` key. Fake data still present (perf area).
- Word overview outside the repo: not built (on demand only, see the top of this file).

### 3.2 Code rules (the file list is in README §3, do not repeat it here)
- `jobs/common/` holds the shared code (user request "functions used often go to common"); its comments are
  deliberately detailed (user request). `jdbc.py` (`Jdbc`) is **the only place for database access**.
  `load_patterns.py` decides how rows are written:
  - `overwrite_partition` for bronze is NOT an upsert: bronze has no keys and a snapshot must drop deleted rows;
  - the MERGE patterns (`scd1/2/3`, `merge_upsert`) skip the MERGE when 0 rows are new or changed (no empty Iceberg
    commit, TU-001);
  - `merge_upsert` is kept but unused since 2026-11-26;
  - SCD tables are created `WRITE ORDERED BY` their keys; new surrogate keys start from the `files` metadata bound.
- SQL style (measured, TU-011 / TU-013 / TU-016): never filter `cob_dt` through a function (use `=` or a range); in
  gold use `source.lookups` + `{lookup.<name>}` instead of joining a `MAX(cob_dt)` CTE; in silver facts filter SCD2
  dims to `DATE '{cob_dt}' BETWEEN valid_from AND valid_to` before the join. Joins (TU-018 … TU-020): no `OR` in a
  join condition (split into `UNION ALL` of equi-joins), `NOT EXISTS` / anti join instead of `NOT IN`, `LAG()`
  instead of a self-join to the previous date over a date range.
- `yaml_job.py` is shared by `run_silver.py` and `run_gold.py`. Each runner keeps its own `render()`, write modes and
  layer rules.
- Bronze jobs are **generated** from `jobs/auto/bronze_tables.csv` + `bronze_columns.csv` and the templates. Never edit
  them: change the CSV / template and run `generate_jobs.py`.
  - Approach B `auto/param/ingest_table.py` is the user's preference.
  - `auto/validate/` checks the CSVs; a new check gets a new KI entry.
  - `run_domain.py` and `ingest_table.py` keep their own `parse_args()`.
- Silver and gold jobs = one YAML per table, run by the generic runners. Exceptions are the rule / calendar loaders
  (`silver__base__dim_date.py`, `silver__base__dim_dpd_classification.py`, `gold__credit__dim_ews_rule.py`).
  - YAML `job_parents` is read by Airflow_Banking to order the DAGs: keep it correct.
  - Gold reads silver / gold only (no `bronze.`, no `{pii.*}`).
- Jobs put `jobs/` on `sys.path`; driver-only code (no Python UDFs). Run generators / run_domain with `python3`
  inside `spark-client-dungafk` (Python 3.8).

### 3.3 Data rules decided by the user (keep them)
- Dates: `--cob-dt`, or `--from-dt/--to-dt` (in order). **No date = FULL LOAD**: bronze snapshot → T-1
  (`default_cob_dt`); bronze incremental → whole source, `cob_dt` = date of `event_col`, `_load_type = full`, only the
  partitions present are replaced; silver → every bronze `cob_dt` (SCD2 dims from their latest version). `--where`
  on an incremental job needs a date. First run of an incremental job = `init` (whole table).
- Bronze: Iceberg only, partition `cob_dt`, snapshot for master tables (customer, account, core_account), incremental
  by event date (transaction, merchant_transaction). Incremental `source_filter` = required one-day window with
  `{cob_dt}` / `{next_dt}`. Technical columns: `cob_dt`, `_load_type`, `_source`, `_batch_id` — **no `_row_hash`, no
  `_ingested_at`** (dropped 2026-11-26 with Spark; Trino DROP COLUMN fails, KI-036), no `_source_filter`.
- `_batch_id` = `<table>_<run start UTC yyyymmddThhmmss>` on every bronze / silver table (no cob_dt / load type in
  it); `run_stamp()` makes it. Silver de-duplicates on `__batch_id DESC`.
- Silver `cob_dt` = bronze `cob_dt` of the source row; for a join, the `cob_dt` of the MAIN bronze table. On every
  silver table except dim_date; on dims = date of the load that last wrote the row, never in the change hash
  (`DIM_NOT_HASHED`). Keep `_updated_at` + `_batch_id` on every silver table (trace the job run).
- Silver `_row_hash` only on SCD1/2/3 tables (`dim_party`, `dim_account`, `pii.dim_party_identity`, `pii.dim_contact` — NOT on `fact_account_balance`, `fact_transaction`, `fact_merchant_transaction`, `dim_date`). Namespaces by
  model (`base`, `pii`); PII only in `pii`, encrypted. Surrogate keys = BIGINT auto-increment (MAX + ROW_NUMBER),
  dim_date = yyyymmdd. `fact_account_balance`, `fact_transaction` and `fact_merchant_transaction` use `overwrite_partitions`
  on `cob_dt`. Group B only as simple `fact_merchant_transaction` (CDC later).
- **No test mode** (`--test` removed): every job writes the real tables; verify by re-running dates already loaded
  (idempotent: silver re-run writes 0 rows) and comparing counts in Trino. Do not add it back.
- **DuckDB = demo only** (user decision 2026-12-05, ADR-021): `jobs/demo/` + seed `init-data/demo_duckdb/` +
  service `duckdb-demo-dungafk` (profile `demo`, Python 3.12, DuckDB 1.4.2). Real bronze stays on Spark; do not move
  real tables to DuckDB. Demo tables `bronze.demo.*` are not partitioned and are not in data_dictionary §1.3.
- **No data validation in the load jobs** (no row counts, no duplicate-key checks). Data quality is a **separate step**
  (user decision 2026-12-05, ADR-020, not built yet): own metadata-driven framework — rules in a `dq:` section of the
  silver / gold YAML and `dq_rules.csv` for bronze, one runner `run_dq.py`, severity `error` | `warn`; run audit from
  the Iceberg snapshot summary (no extra `count()`); results in Postgres schema `dq` via `Jdbc`. Phase 1 = bronze +
  silver, **warn only** (no blocking); phase 2 = Airflow `dq_check` blocks on `error`, freshness, volume, gold
  reconciliation; phase 3 = Iceberg write-audit-publish. No Soda / Great Expectations.
- When the user asks to save cost: change code, run ONE job to prove it, let the user run the rest.

### 3.4 Open items
- `jobs/tuning/backdate_tuning.py` (back-dated runs over one month, cases BD-1 … BD-7) is committed but its
  results are **not written yet**: no TU-023+ entry in docs/known_issues.md. Its raw output was only in temp logs
  (BD-5 / BD-6 runs 2–3 show 0.2 s: most likely nothing left to write, not a real gain). Finish and re-measure
  before claiming any gain (tuning rule).
- Fake tuning data still on disk (~3 GB Postgres `perf`, Iceberg `*.perf`, 300 MB on SFTP): delete with
  `jobs/tuning/cleanup_perf.py --yes` only with the user's OK.
- `iceberg_maintenance.py` is not scheduled and was not run on real tables (expire_snapshots removes time travel):
  needs the user's OK; Airflow does not pass `spark.cores.max=4` to heavy jobs yet (TU-003 needs it).
- Worker has no memory limit (`.env`: `SPARK_WORKER_MEM=8g`, `SPARK_WORKER_CORES=10`; `.env.example` keeps 2g / 2 cores
  + `SPARK_WORKER_MEM_LIMIT=3g`).
- Source events only exist for 2026-11-16..21, so a daily run for a later date loads no new events.
- The 4 silver dims were updated by Trino (cob_dt backfill): delete files exist until compaction
  (`CALL silver.system.rewrite_data_files(...)`), so `total-records` in a job log can show more rows than the table has.
- `init-data/postgres/00_create_iceberg_catalog_db.sh` not yet tested on an empty volume.
- Sample emails in `01_seed_customer.sql` use `@gmail.com`; consider `@example.com` if the repo is public.

User / machine context:
- Host machine has **32 GB RAM** — budget new containers (Kafka, Debezium, Airflow...) against that.
- Orchestrator = **Airflow** in the sibling repo `E:\Study\LakeHouseProject\Airflow_Banking` (bronze + silver DAGs,
  flags in `etl_control`; each job = one task called with `docker exec spark-client-dungafk spark-submit`). Changing
  a job path, a job name or `job_parents` here needs its generator re-run there.

Next (roadmap): data-quality framework phase 1 (ADR-020: bronze + silver, warn only) → Debezium CDC on
`core_account` / `merchant_transaction` → Airflow DAGs for gold.

---

## 4. End-of-day documentation update ("update tài liệu")

Applies to Claude and to any other AI working on this repo. **Trigger:** the user says "update tài liệu",
"cập nhật tài liệu", "update docs". The same-turn rules at the top (known issues, data dictionary + change log, tuning,
credentials Excel) apply during the day; at the end of the day you check they were followed and fill the gaps.

### 4.1 Scope rules
- Documentation only: no code, config, table or stack change. A bug found while writing → report it, do not fix it here.
- Do **not** commit. Do not touch task documents for other AIs (`tasks/`) except their status line.
- Repo docs in **English**; the Word overview in **Vietnamese**. Never write passwords / keys into any document.
- One role per file (table at the top): put each fact in its one home and link to it from elsewhere.

### 4.2 Step 1 — collect what changed
1. `git status`, `git diff --stat`, `git log --oneline` since "Last updated" in §3.
2. The user's requests and decisions of the day (ask if a decision is unclear).
3. If data changed: query Trino (row counts per table / partition) — never write a number that was not queried.

### 4.3 Step 2 — update, in this order

| # | File | When | What |
|---|---|---|---|
| 1 | `docs/changelog.md` | Always | One change-log row per change of the day (what + how verified); check the same-turn rows exist |
| 2 | `docs/data_dictionary.md` | Data / layer design changed | Layer section (bronze §4 / silver §5 / gold §6), quirks §7, **§1.3 row counts** (queried) |
| 3 | `README.md` | Architecture, services, tree, roadmap, commands, options, run order changed | README tree = real `jobs/` tree; every command runnable as written |
| 4 | `docs/known_issues.md` | An error was solved / a job was optimized and measured | Part A `KI-xxx` / `DI-xxx` ("You see / Why / Fix", right category, next free ID); Part B `TU-xxx` with measured before → after. Never git / port-clash / locked-file issues |
| 5 | `CLAUDE.md` §1–§3 | Always | "Last updated"; §3.1 short state + git (last commit, uncommitted list); §3.2 code layout; §3.3 new user rules; §3.4 open items. No counts, no history |
| 6 | Credentials Excel | Services, ports, users, passwords, DBs, buckets, keys changed | Accounts / Services + Change Log (rules of §1); PermissionError → ask the user to close the file |

The Word overview (`LakeHouse_Banking_Overview.docx`) is **not** part of the daily update — rebuild it only when the
user asks (python-docx + matplotlib, scripts in `E:\Study\LakeHouseProject\_tmp\`, check the PDF rendering).
`jobs/common/*.py` docstrings: fix only when they no longer match the code (comments only).

### 4.4 Step 3 — checks before reporting
- `grep` the docs for names that no longer exist (old files, options, domains, functions); only change-log rows
  (`docs/changelog.md`) may still contain them.
- Every path and command in the docs exists / works (`--help`, no Spark run needed).
- Numbers in data_dictionary §1.3 = numbers just queried; no other doc repeats them.
- "Next free ID" in docs/known_issues.md, "Last updated" here and the new change-log rows carry today's date.
- Delete the temporary files in `E:\Study\LakeHouseProject\_tmp\` by explicit names.

### 4.5 Step 4 — report to the user (Vietnamese)
Every file updated (one line each), files checked but unchanged (why), numbers verified, anything not done.
