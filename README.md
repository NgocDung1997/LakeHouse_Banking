# LakeHouse_Banking

End-to-end banking lakehouse platform for transaction analytics, running locally on Docker Compose.

**Status:**
- The core stack is up: MinIO, Postgres, MySQL, Spark, Iceberg REST, Trino, Jupyter.
- Spark jobs ingest banking source data into the **bronze** layer (Iceberg on MinIO, partitioned by business date
  `cob_dt`). Sources: Postgres (`crm`, `t24`, `payment`), MySQL (`los`) and SFTP flat files (`card`, `ref`).
- The **silver** layer models them: dimensions with SCD1/2/3 history, facts, encrypted PII.
- The **gold** layer builds marts: credit portfolio & EWS, Customer 360, daily transaction aggregates.
- Bronze and silver are scheduled by Airflow in the sibling repository
  [Airflow_Banking](../Airflow_Banking).
- Not built yet: data-quality checks, CDC (Debezium), Airflow DAGs for gold.

### Documents (each fact in one place)

| File | Holds (and only this) |
|---|---|
| `README.md` (this file) | Architecture, services, project structure, **every command** |
| [docs/data_dictionary.md](docs/data_dictionary.md) | Tables, columns, rules, data quirks, the only live row-count table (§1.3) |
| [docs/known_issues.md](docs/known_issues.md) | Errors already met and their fix (`KI-xxx`), data issues (`DI-xxx`), performance work (`TU-xxx`) |
| [docs/changelog.md](docs/changelog.md) | The one change log of the repo (data, code, infrastructure, docs) |
| [tasks/](tasks/README.md) | Task hand-offs between AI assistants |
| [CLAUDE.md](CLAUDE.md) | Working rules for AI assistants and the current status |

**Contents:**
1. [Data layers & tech stack](#1-data-layers--tech-stack)
2. [Architecture, services & ports](#2-architecture-services--ports)
3. [Project structure](#3-project-structure)
4. [Source systems](#4-source-systems)
5. [Start / stop the stack](#5-start--stop-the-stack)
6. [Bronze: sources → Iceberg](#6-bronze-sources--iceberg-jobsbronze)
7. [Silver: bronze → silver](#7-silver-bronze--silver-jobssilver)
8. [Gold: silver → gold](#8-gold-silver--gold-jobsgold)
9. [Verify the data](#9-verify-the-data)
10. [Logs, credentials, re-seed](#10-logs-credentials-re-seed)
11. [Configuration notes, limitations, roadmap](#11-configuration-notes-limitations-roadmap)

---

## 1. Data layers & tech stack

Solid lines = built, dashed = planned. Table-level flow and relationships: [data_dictionary.md](docs/data_dictionary.md).

```mermaid
flowchart LR
    subgraph SRC["1 · Source"]
        pg[("PostgreSQL 15<br/>banking tables<br/>wal_level=logical")]
        my[("MySQL 8.4<br/>LOS (los_db)")]
        sftp[("SFTP<br/>card / ref files")]
    end

    subgraph ING["2 · Ingestion"]
        direction TB
        jdbc["Spark 3.5 + JDBC<br/>batch full load"]
        cdc["Debezium + Kafka<br/>CDC (planned)"]
    end

    subgraph LH["3 · Lakehouse — MinIO (S3) + Apache Iceberg"]
        direction LR
        brz["Bronze<br/>raw copy"]
        slv["Silver<br/>dims (SCD) + facts<br/>PII encrypted"]
        gld["Gold<br/>credit · c360 · common marts"]
        brz -->|Spark SQL| slv -->|Spark SQL| gld
    end

    cat["Iceberg REST catalog per layer<br/>bronze.&lt;domain&gt;.&lt;table&gt; · silver.&lt;base|pii&gt;.&lt;table&gt; · gold.&lt;common|c360|credit&gt;.&lt;table&gt;<br/>(registry per layer in Postgres)"]

    subgraph SRV["4 · Query & analysis"]
        direction TB
        trino["Trino 481<br/>SQL, no auth"]
        jup["JupyterLab<br/>PySpark notebooks"]
    end

    orch["Airflow (Airflow_Banking)<br/>bronze + silver DAGs"]

    pg --> jdbc --> brz
    my --> jdbc
    sftp -->|paramiko| brz
    pg -.-> cdc -.-> slv
    cat --- LH
    LH --> trino
    LH --> jup
    orch --> ING
    orch --> LH

    classDef planned stroke-dasharray: 5 5
    class cdc planned
```

| Concern | Tool | Version | Status |
|---|---|---|---|
| Source databases | PostgreSQL 15 (alpine) + MySQL 8.4 LTS (`los_db`) | 15 / 8.4.13 | Built |
| Object storage | MinIO (S3-compatible) | 2025.5.24 | Built |
| Table format | Apache Iceberg (format v2, Parquet + Snappy) | 1.4.3 (Spark runtime) | Built |
| Catalog | One Iceberg REST catalog per layer (`bronze`, `silver`, `gold`) in Spark and Trino; JDBC registry per layer in Postgres (`iceberg_catalog_bronze` / `_silver` / `_gold`) | tabulario 1.6.0 | Built |
| Processing / ingestion | Apache Spark standalone (PySpark, Python 3.8) | 3.5.0 | Built |
| SQL query engine | Trino (no authentication, plain HTTP) | 481 | Built |
| Notebooks | JupyterLab | 4.3.8 | Built |
| Orchestration | Apache Airflow (separate repository `Airflow_Banking`) | 3.3.2 | Built (bronze, silver) |
| Change data capture | Debezium + Kafka | — | Planned |
| Runtime | Docker Compose (network `lakehouse-net-dungafk`) | — | Built |

## 2. Architecture, services & ports

```
                         ┌──────────────────────── lakehouse-net-dungafk ────────────────────────┐
                         │                                                                        │
  Postgres 15 / MySQL    │   Spark 3.5.0 standalone                     MinIO (S3)                │
  / SFTP (sources)  ── JDBC / SFTP ─► master + worker ── Iceberg (S3FileIO) ► bucket "lakehouse"  │
                         │      ▲                 ── s3a:// files ─────►  bucket "lab" (notebooks)│
                         │      │                          │                    ▲                  │
                         │  spark-client (spark-submit)    ▼                    │                  │
                         │  jupyter (notebooks)      Iceberg REST catalogs ─────┘                  │
                         │                           bronze / silver / gold (registry in Postgres) │
                         │                                 ▲                                       │
                         │                           Trino (SQL on Iceberg)                        │
                         └────────────────────────────────────────────────────────────────────────┘
```

| Container | Image | Role | Host port(s) |
|---|---|---|---|
| `minio-dungafk` | `bitnamilegacy/minio:2025.5.24` | S3-compatible object storage | 9000 (API), 9001 (console) |
| `minio-init-dungafk` | `bitnamilegacy/minio-client:2025.5.21` | One-shot: creates buckets `lakehouse` and `lab`, then exits (`Exited (0)` is normal) | — |
| `postgres-dungafk` | `postgres:15-alpine` | `POSTGRES_DB` = banking source data (`wal_level=logical`, ready for CDC); `ICEBERG_<LAYER>_CATALOG_DB` = Iceberg catalog registries | 5432 |
| `mysql-dungafk` | `mysql:8.4.13` (LTS, digest-pinned) | LOS source database `los_db` | 3306 |
| `spark-master-dungafk` | `lakehouse-spark:3.5.0` (custom) | Spark standalone master | 8080 (UI), 7077 |
| `spark-worker-dungafk` | `lakehouse-spark:3.5.0` (custom) | Spark worker | 8081 |
| `spark-client-dungafk` | `lakehouse-jupyter:3.5.0-jlab4.3.8` (custom) | Idle container used to run `spark-submit` | 4040 (app UI) |
| `jupyter-dungafk` | `lakehouse-jupyter:3.5.0-jlab4.3.8` (custom) | JupyterLab with a "PySpark (Lakehouse)" kernel | 8888, 4041 |
| `iceberg-rest-bronze-dungafk` | `tabulario/iceberg-rest:1.6.0` | Catalog `bronze`, warehouse `s3://lakehouse/bronze/` | 8181 |
| `iceberg-rest-silver-dungafk` | `tabulario/iceberg-rest:1.6.0` | Catalog `silver`, warehouse `s3://lakehouse/silver/` | 8182 |
| `iceberg-rest-gold-dungafk` | `tabulario/iceberg-rest:1.6.0` | Catalog `gold`, warehouse `s3://lakehouse/gold/` | 8183 |
| `trino-dungafk` | `trinodb/trino:481` | SQL over the catalogs `bronze`, `silver`, `gold` (no authentication) | 8086 (HTTP) |
| `duckdb-demo-dungafk` | `lakehouse-duckdb-demo:1.4.2` (custom) | DEMO only, profile `demo`: one-shot DuckDB runs (section 13); not started with the stack | — |

Custom images:
- **`lakehouse-spark:3.5.0`**: `apache/spark:3.5.0` (Java 11, Scala 2.12, Python 3.8) plus:
  - Iceberg 1.4.3 (`iceberg-spark-runtime`, `iceberg-aws-bundle`);
  - `hadoop-aws` 3.3.4 and the AWS SDK bundle;
  - JDBC drivers for Postgres, MySQL (Connector/J 8.4.0) and Oracle.
- **`lakehouse-jupyter:3.5.0-jlab4.3.8`**: `lakehouse-spark:3.5.0` plus:
  - JupyterLab 4.3.8;
  - pandas, pyarrow, boto3, psycopg2, PyMySQL 1.1.1, oracledb, paramiko, openpyxl.

  The startup script creates a `spark` session automatically in the PySpark kernel.

**Web UIs and logins** (all logins are also in `E:\Study\LakeHouseProject\_private\LakeHouse_Banking_Credentials.xlsx`, outside
the repo):

| Service | URL | Notes |
|---|---|---|
| Spark Master / Worker UI | http://localhost:8080 / http://localhost:8081 | Check the worker and core count |
| Spark App UI | http://localhost:4040 (spark-client), http://localhost:4041 (Jupyter) | Only while a job / notebook runs Spark |
| MinIO Console / S3 API | http://localhost:9001 / http://localhost:9000 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| JupyterLab | http://localhost:8888 | No token |
| Iceberg REST | http://localhost:8181 / 8182 / 8183 | `/v1/config` = health check |
| Trino Web UI / JDBC | http://localhost:8086, `jdbc:trino://localhost:8086/bronze` (or `/silver`, `/gold`) | Any user name, empty password, no SSL |
| Postgres | `localhost:5432` | `POSTGRES_DB` / `POSTGRES_USER` / `POSTGRES_PASSWORD` |
| MySQL (LOS) | `localhost:3306`, database `los_db` | `MYSQL_USER` / `MYSQL_PASSWORD`; DBeaver: set `allowPublicKeyRetrieval=true` if asked |

## 3. Project structure

```
LakeHouse_Banking/
├── README.md / CLAUDE.md          # overview + every command / rules for AI (AGENTS.md, GEMINI.md = pointers)
├── docs/                          # data_dictionary.md, known_issues.md, changelog.md
├── tasks/                         # task hand-offs between AI assistants (README.md = workflow + template)
├── .claude/                       # Claude Code: settings.json (secret deny rules), agents/, commands/ (ADR-018)
├── docker-compose.yml             # Whole stack
├── .env / .env.example            # Credentials, endpoints, resource limits (.env git-ignored, never commit)
├── conf/
│   ├── spark-defaults.conf        # Mounted into every Spark container (Iceberg catalogs, S3A, resources)
│   ├── minio/                     # MinIO policies
│   └── trino/                     # Trino config + catalog/bronze, silver, gold .properties (Iceberg REST)
├── docker/
│   ├── spark/                     # Dockerfile (Spark + Iceberg / S3 / JDBC JARs)
│   ├── jupyter/                   # Dockerfile, PySpark kernel, IPython startup script
│   └── duckdb/                    # Dockerfile of the DuckDB demo image (section 13, profile `demo`)
├── init-data/
│   ├── postgres/                  # Source schemas + seed data (runs on the first Postgres start)
│   ├── mysql/                     # LOS schema + seed data (runs on the first MySQL start)
│   ├── sftp/                      # Sample SFTP files (card.csv, card_txn_20261123.csv, reference_master_20261123.xlsx)
│   └── demo_duckdb/               # Small CSV seed for the DuckDB demo (section 13): atm_terminal, atm_withdrawal, fx_rate
├── secrets/                       # SSH private key for SFTP (git-ignored, mounted at /home/spark/secrets:ro)
├── jobs/                          # Mounted at /home/spark/jobs in spark-client-dungafk and jupyter-dungafk
│   ├── common/
│   │   ├── dates.py               # default_cob_dt (T-1), date_range, cob_dates, is_full_load, fill_window, run_stamp
│   │   ├── parsers.py             # CLI: parse_job_args, date options, parse_where
│   │   ├── jdbc.py                # class Jdbc: Postgres / MySQL read + connect, Iceberg table creation, apply_schema
│   │   ├── sftp.py                # class Sftp: SFTP key auth + CSV / XLSX reader (card, ref)
│   │   ├── load_patterns.py       # overwrite_partition (bronze), overwrite_where, append, merge_upsert,
│   │   │                          # scd1, scd2, scd3 (MERGE skipped when nothing changed)
│   │   ├── pii.py                 # PII as Spark SQL: encrypt / decrypt (AES-GCM), keyed_hash, mask_*
│   │   └── yaml_job.py            # Shared by run_silver.py / run_gold.py: --job/--config, YAML loading, checks, date loop
│   ├── bronze/                    # One job per table bronze__<domain>__<table>.py (generated from CSV)
│   │   ├── bronze_columns.py      # add_technical_columns() (cob_dt, _load_type, _source, _batch_id)
│   │   └── crm/ t24/ payment/ los/ card/ ref/
│   ├── silver/
│   │   ├── run_silver.py          # Generic runner: --job silver__<ns>__<table> [--cob-dt | --from-dt/--to-dt]
│   │   ├── reference/             # dpd_classification.csv (debt classification rules, data_dictionary §5.4)
│   │   ├── base/                  # dim_date.py, dim_dpd_classification.py + YAML configs
│   │   └── pii/                   # dim_party_identity (SCD1), dim_contact (SCD3): encrypted
│   ├── gold/
│   │   ├── run_gold.py            # Generic runner: --job gold__<ns>__<table> (reads silver / gold only, never bronze)
│   │   ├── reference/             # ews_rules.csv (Early Warning Signal rules, data_dictionary §6.2)
│   │   └── common/ c360/ credit/  # YAML marts + credit/gold__credit__dim_ews_rule.py
│   ├── tuning/                    # Tuning lab (section 12): fake big data + before / after benchmarks TC-1..TC-6, SQL-1..SQL-8, NJ-1..NJ-6
│   │   ├── fake_data/             # fake_postgres.py (schema perf), fake_sftp_card_txn.py, fake_silver.py (Spark)
│   │   ├── tc1_… tc6_*.py         # one benchmark per case (TU-003..TU-008 in docs/known_issues.md Part B)
│   │   ├── sql_tuning.py          # SQL-1..SQL-8 + nested joins NJ-1..NJ-6: prepare / prepare-nj + bench --case (TU-009..TU-022)
│   │   ├── perf_common.py, bronze_bench.py   # shared helpers (perf names, timer, bronze write path)
│   │   ├── iceberg_maintenance.py # compaction / expire snapshots / orphan files (TU-007), usable on real tables
│   │   └── cleanup_perf.py        # deletes ALL fake data (perf schema, *.perf namespaces, SFTP perf folder)
│   ├── demo/                      # DuckDB demo (section 13): duckdb_ingest.py, duckdb_reconcile.py, lag_anomaly.py
│   └── auto/                      # CSV-driven bronze tooling (section 6.2)
│       ├── bronze_tables.csv      # Job list: source / target domain + table, load_type, event_col, filter, active, source_system
│       ├── bronze_columns.csv     # Columns to load per table (→ StructType SCHEMA)
│       ├── job_config.py          # Loads the two CSV files (after validation)
│       ├── validate/              # validate_config.py + rules.py (file checks) + source_checks.py (source checks)
│       ├── run_domain.py          # Runs all active tables of one domain, one Spark app each, logs errors
│       ├── param/ingest_table.py  # Approach B: one parameterised job (--domain --table)
│       └── generate/generate_bronze_job/   # Approach A: generate_jobs.py + templates/ (generate_sql/ reserved, empty)
├── logs/                          # Job logs, mounted at /home/spark/logs in spark-client (git-ignored)
└── notebooks/                     # Mounted into Jupyter at /opt/notebooks
```

Job files are named `<layer>__<domain>__<table>.<ext>`; YAML `job_code` = file name without `.yaml`.

## 4. Source systems

| System | Where | Domains → tables | Notes |
|---|---|---|---|
| PostgreSQL 15 (`postgres-dungafk`) | database `POSTGRES_DB`, seeded by `init-data/postgres/` | `crm.customer`; `t24.account`, `t24.transaction`, `t24.core_account`; `payment.merchant_transaction` | `core_account` / `merchant_transaction` are the planned CDC sources |
| MySQL 8.4 (`mysql-dungafk`) | database `los_db`, seeded by `init-data/mysql/` | `los`: `loan_product`, `loan_application`, `loan_contract`, `repayment` | Loan origination system |
| SFTP (external host) | `/home/dungnn/card`, `/home/dungnn/ref`, SSH key auth (`secrets/`) | `card`: `card`, `card_txn` (CSV); `ref`: `branch`, `product`, `gl_mapping` (Excel) | Sample files in `init-data/sftp/` |

Columns, allowed values, row counts and data quirks: [data_dictionary.md](docs/data_dictionary.md).

## 5. Start / stop the stack

Run every command from `E:\Study\LakeHouseProject\LakeHouse_Banking` (PowerShell). Usernames / passwords are in `.env`.

```powershell
# First time only: create .env from the template, then set real credentials in it
Copy-Item .env.example .env

# Build images (first time, or after changing a Dockerfile / startup script)
docker compose build spark-master-dungafk      # lakehouse-spark:3.5.0, build this FIRST
docker compose build jupyter-dungafk           # lakehouse-jupyter (also used by spark-client)

# Start the whole stack
docker compose up -d

# Recreate containers after changing .env or docker-compose.yml
docker compose up -d --force-recreate

# Status
docker ps --format "table {{.Names}}\t{{.Status}}"

# Stop (keep data)
docker compose down

# Stop and DELETE all data (MinIO + Postgres + MySQL + Iceberg catalogs): ask first
docker compose down -v
```

> From **Git Bash**, prefix `docker exec ... /home/...` commands with `MSYS_NO_PATHCONV=1`, otherwise Git Bash
> rewrites `/home/...` into a Windows path.

Common rules for every layer:
- Jobs run inside `spark-client-dungafk`.
- Dates are optional: `--cob-dt`, or `--from-dt/--to-dt`. No date = **full load**.
- Re-running a date is idempotent: it replaces that date.
- There is **no test mode**: every run writes the real tables.

## 6. Bronze: sources → Iceberg (`jobs/bronze/`)

One job per table; each run loads business date `cob_dt` into partition `cob_dt` of `bronze.<domain>.<table>`.
Load strategy, technical columns and type mapping: [docs/data_dictionary.md §4](docs/data_dictionary.md#4-bronze-layer).

| Job (under `/home/spark/jobs/bronze/`) | Source | Load type |
|---|---|---|
| `crm/bronze__crm__customer.py` | Postgres `crm.customer` | snapshot |
| `t24/bronze__t24__account.py`, `bronze__t24__core_account.py` | Postgres `t24.*` | snapshot |
| `t24/bronze__t24__transaction.py` | Postgres `t24.transaction` | incremental by `transaction_date` |
| `payment/bronze__payment__merchant_transaction.py` | Postgres `payment.merchant_transaction` | incremental by `txn_ts` |
| `los/bronze__los__loan_product.py`, `loan_application`, `loan_contract` | MySQL `los_db.*` | snapshot |
| `los/bronze__los__repayment.py` | MySQL `los_db.repayment` | incremental by `payment_date` |
| `card/bronze__card__card.py`, `bronze__card__card_txn.py` | SFTP CSV | see data_dictionary |
| `ref/bronze__ref__branch.py`, `product`, `gl_mapping` | SFTP Excel | see data_dictionary |

### 6.1 Options and examples

| Option | Jobs | Meaning |
|---|---|---|
| *(none)* | all | **Full load**: snapshot jobs load T-1 (yesterday, UTC+7); incremental jobs reload the whole source table (`_load_type = full`, `cob_dt` = date of `EVENT_COL`; only the partitions present are replaced) |
| `--cob-dt YYYY-MM-DD` | all | Load one business date |
| `--from-dt D1 --to-dt D2` | incremental only | Backfill a date range (inclusive), one partition per date |
| `--where "<predicate>"` | all | **Partial reload**: read only the matching source rows and replace exactly those rows in the `cob_dt` partition (one atomic commit). Needs a date on incremental jobs |

- **Snapshot jobs have no `--from-dt/--to-dt`.** A snapshot always copies the table as it is **now**, so a loop over
  past dates would only repeat today's state under old dates.
- **First run of an incremental job = init.** The bronze table does not exist yet, so the whole source table is
  loaded and each row goes to the partition of its `EVENT_COL` date (`_load_type = init`).
- **`SOURCE_FILTER` and `--where`:**
  - write them without `WHERE`;
  - keep them simple and portable (comparisons, `IN`, `BETWEEN`, `IS NULL`, `AND` / `OR` / `NOT`);
  - `--where` is also evaluated by Spark on the bronze table, so its columns must be loaded columns;
  - `;`, `--` and `/* */` are refused.

```powershell
# One snapshot table for a given date (without --cob-dt: T-1)
docker exec -it spark-client-dungafk spark-submit /home/spark/jobs/bronze/crm/bronze__crm__customer.py --cob-dt 2026-11-23

# Backfill the seeded transaction days
docker exec -it spark-client-dungafk spark-submit /home/spark/jobs/bronze/t24/bronze__t24__transaction.py --from-dt 2026-11-16 --to-dt 2026-11-20

# Partial reload: re-read and replace only some rows of one business date
docker exec -it spark-client-dungafk spark-submit /home/spark/jobs/bronze/t24/bronze__t24__transaction.py --cob-dt 2026-11-20 --where "transaction_id IN (1, 2, 3)"

# SFTP jobs (card, ref)
docker exec spark-client-dungafk spark-submit /home/spark/jobs/bronze/card/bronze__card__card_txn.py --cob-dt 2026-11-23
docker exec spark-client-dungafk spark-submit /home/spark/jobs/bronze/ref/bronze__ref__branch.py --cob-dt 2026-11-23

# Help
docker exec -it spark-client-dungafk spark-submit /home/spark/jobs/bronze/crm/bronze__crm__customer.py --help

# Hide INFO logs for readability
docker exec spark-client-dungafk spark-submit /home/spark/jobs/bronze/crm/bronze__crm__customer.py --cob-dt 2026-11-23 2>&1 | Where-Object { $_ -notmatch ' INFO |^\s+at ' }
```

### 6.2 CSV-driven jobs (`jobs/auto/`)

The bronze jobs are defined by **two CSV files** in `jobs/auto/` (edit them in Excel or a text editor). The job files
in `jobs/bronze/<domain>/` are **generated** from them: they start with an `AUTO-GENERATED` line, so **do not edit
them by hand**.
- To add or change a table: edit the CSV, run the generator, then document the table in `docs/data_dictionary.md`.
- To change the job code itself: edit the template in `jobs/auto/generate/generate_bronze_job/templates/` and
  regenerate.
- A truly hand-written job (no `AUTO-GENERATED` line, name not in the CSV) can also live there; the generator never
  deletes it.

**`bronze_tables.csv`** (one row per job / bronze table):

| Column | Meaning |
|---|---|
| `source_domain` | Postgres schema / MySQL database / SFTP folder of the source table (e.g. `t24`, `los_db`) |
| `source_table` | Source table name |
| `target_domain` | Bronze namespace `bronze.<target_domain>` and job folder; `--domain` of the tools means this name |
| `target_table` | Bronze table name (may differ from the source; unique per target domain); `--table` means this name |
| `load_type` | `snapshot` or `incremental` |
| `event_col` | Incremental only: date / timestamp column of the event (gives `cob_dt` in the init load) |
| `source_filter` | Predicate without `WHERE`. **Incremental: required**, the one-date window with `{cob_dt}` / `{next_dt}` on `event_col`, e.g. `transaction_date >= DATE '{cob_dt}' AND transaction_date < DATE '{next_dt}'`. Snapshot: optional fixed filter. Quote the cell if it contains a comma |
| `active` | 1 = run, 0 = skip |
| `source_system` | `postgres`, `mysql` or `sftp`: picks the reader (JDBC driver, URL, quoting) |

**`bronze_columns.csv`** (one row per column to load, in load order; becomes the job's StructType `SCHEMA`):

| Column | Meaning |
|---|---|
| `target_domain`, `target_table` | The job (must exist in `bronze_tables.csv`) |
| `column_name` | Source column |
| `data_type` | `string`, `int`, `bigint`, `smallint`, `double`, `float`, `boolean`, `date`, `timestamp`, `timestamp_ntz`, `decimal(p,s)` (quote decimals: `"decimal(15,2)"`) |

A job with **no rows** in `bronze_columns.csv` loads all source columns with their source types.

**Validation.** `validate_config.py` checks both files and the sources. It reports `ERROR` (must be fixed), `FIXED`
(an exact duplicate column row was removed) and `WARNING`. Every message starts with an ID explained in
[known_issues.md → Validate](docs/known_issues.md#validate).
`generate_jobs.py`, `run_domain.py` and `ingest_table.py` run the same checks first and stop on an ERROR.

```powershell
docker exec spark-client-dungafk python3 /home/spark/jobs/auto/validate/validate_config.py            # all checks
docker exec spark-client-dungafk python3 /home/spark/jobs/auto/validate/validate_config.py --offline  # files only
```

**Approach A: generate one file per table.**
- Writes `jobs/bronze/<domain>/bronze__<domain>__<table>.py` for every active CSV row.
- Deletes the generated files of tables no longer in the CSV or set to `active=0` (only files with the
  `AUTO-GENERATED` line).

```powershell
docker exec spark-client-dungafk python3 /home/spark/jobs/auto/generate/generate_bronze_job/generate_jobs.py
```

**Approach B: one parameterised job** (same options plus `--domain/--table`):

```powershell
docker exec -it spark-client-dungafk spark-submit /home/spark/jobs/auto/param/ingest_table.py --domain crm --table customer --cob-dt 2026-11-23
docker exec -it spark-client-dungafk spark-submit /home/spark/jobs/auto/param/ingest_table.py --domain t24 --table transaction --from-dt 2026-11-16 --to-dt 2026-11-20
```

**Run a whole domain.**
- Runs the active tables one after another, one Spark application per table.
- A failed table does not stop the next ones.
- Exit code: 1 if any table failed, 2 for a bad CSV or an unknown domain.

```powershell
docker exec spark-client-dungafk python3 /home/spark/jobs/auto/run_domain.py --domain t24 --cob-dt 2026-11-23
# backfill: incremental tables get the range, snapshot tables are SKIPPED
docker exec spark-client-dungafk python3 /home/spark/jobs/auto/run_domain.py --domain t24 --from-dt 2026-11-16 --to-dt 2026-11-20
# approach A files instead of approach B
docker exec spark-client-dungafk python3 /home/spark/jobs/auto/run_domain.py --domain crm --mode generated --cob-dt 2026-11-23
docker exec spark-client-dungafk python3 /home/spark/jobs/auto/run_domain.py --domain los --cob-dt 2026-11-23
```

Logs (host folder `logs/`, git-ignored):

| File | Content |
|---|---|
| `logs/bronze/errors.log` | One tab-separated line per failed table, all runs appended: time (UTC), run_id, mode, domain, table, dates, exit code, root-cause error, path of the run log |
| `logs/bronze/runs/<domain>_<run_id>.log` | Full output of one `run_domain.py` run, including the Spark logs of every table |

## 7. Silver: bronze → silver (`jobs/silver/`)

Silver tables are **YAML configs** `jobs/silver/<namespace>/silver__<namespace>__<table>.yaml` (namespaces `base`,
`pii`), run by the generic runner `jobs/silver/run_silver.py`. Exceptions are the Python scripts `dim_date` (static
calendar) and `dim_dpd_classification` (rule CSV loader). Table design: [docs/data_dictionary.md §5](docs/data_dictionary.md#5-silver-layer).

| Option | Meaning |
|---|---|
| `--job <job_code>` or `--config <path>` | Required (one of the two) |
| *(no date)* | **Full load**: every `cob_dt` of `source.main_table`, oldest first (SCD2 dims: from the latest version on) |
| `--cob-dt YYYY-MM-DD` | One business date |
| `--from-dt D1 --to-dt D2` | Every date of the range, **in order** (dates without rows in `main_table` are skipped) |

**Run order:**
- dims → pii → facts (facts look up the dimension keys);
- SCD2 dims are loaded date by date in order: a date older than the last one loaded is refused.

Each run prints one line per date with the Iceberg commit (`added-records`, `deleted-records`, `total-records`). A
re-run with unchanged data writes nothing for `scd1/2/3` (`no new or changed rows`), and replaces the partition for
`overwrite_partitions`.

```powershell
# once: static calendar and debt-classification rules (Python scripts)
docker exec spark-client-dungafk spark-submit /home/spark/jobs/silver/base/silver__base__dim_date.py
docker exec spark-client-dungafk spark-submit /home/spark/jobs/silver/base/silver__base__dim_dpd_classification.py

# daily for one business date: dims → pii → facts
docker exec spark-client-dungafk spark-submit /home/spark/jobs/silver/run_silver.py --job silver__base__dim_party --cob-dt 2026-11-23
docker exec spark-client-dungafk spark-submit /home/spark/jobs/silver/run_silver.py --job silver__base__dim_account --cob-dt 2026-11-23
docker exec spark-client-dungafk spark-submit /home/spark/jobs/silver/run_silver.py --job silver__base__dim_loan_product --cob-dt 2026-11-23
docker exec spark-client-dungafk spark-submit /home/spark/jobs/silver/run_silver.py --job silver__base__dim_loan_contract --cob-dt 2026-11-23
docker exec spark-client-dungafk spark-submit /home/spark/jobs/silver/run_silver.py --job silver__pii__dim_party_identity --cob-dt 2026-11-23
docker exec spark-client-dungafk spark-submit /home/spark/jobs/silver/run_silver.py --job silver__pii__dim_contact --cob-dt 2026-11-23
docker exec spark-client-dungafk spark-submit /home/spark/jobs/silver/run_silver.py --job silver__base__fact_account_balance --cob-dt 2026-11-23
docker exec spark-client-dungafk spark-submit /home/spark/jobs/silver/run_silver.py --job silver__base__fact_transaction --cob-dt 2026-11-23
docker exec spark-client-dungafk spark-submit /home/spark/jobs/silver/run_silver.py --job silver__base__fact_merchant_transaction --cob-dt 2026-11-23
docker exec spark-client-dungafk spark-submit /home/spark/jobs/silver/run_silver.py --job silver__base__fact_loan_balance --cob-dt 2026-11-23
docker exec spark-client-dungafk spark-submit /home/spark/jobs/silver/run_silver.py --job silver__base__fact_loan_application --cob-dt 2026-11-23
docker exec spark-client-dungafk spark-submit /home/spark/jobs/silver/run_silver.py --job silver__base__fact_repayment --from-dt 2026-07-01 --to-dt 2026-11-23

# backfill the seeded transaction days / full load
docker exec spark-client-dungafk spark-submit /home/spark/jobs/silver/run_silver.py --job silver__base__fact_transaction --from-dt 2026-11-16 --to-dt 2026-11-20
docker exec spark-client-dungafk spark-submit /home/spark/jobs/silver/run_silver.py --job silver__base__dim_party
```

**Add a silver table:**
1. Copy an existing YAML in `jobs/silver/<namespace>/` and name it `silver__<namespace>__<table>.yaml`.
2. Fill in the three blocks:
   - `job_description`: `job_code` = file name, `job_parents` (Airflow reads them), `job_param: [cob_dt]`.
   - `source`: `type: spark`, `main_table`, optional `pipeline` steps `step1`, `step2`, … and a final `sql` returning
     `cob_dt`. Placeholders: `{cob_dt}`, `{next_dt}`, `{pii.<fn>(<col>)}`.
   - `target`: `type: iceberg`, `target_table`, `write_mode` (`overwrite_partitions` | `append` | `scd1` | `scd2` |
     `scd3`) and its options.
3. Run it with `run_silver.py --job ... --cob-dt <date>`, then document the table in `docs/data_dictionary.md`.

**Read encrypted PII** (Spark only; Trino has no key). In a Jupyter notebook:

```python
import sys; sys.path.insert(0, "/home/spark/jobs")
from common import pii
spark.sql(f"""SELECT customer_id, {pii.decrypt('full_name_enc')} AS full_name,
                     {pii.decrypt('date_of_birth_enc', 'DATE')} AS date_of_birth
              FROM silver.pii.dim_party_identity""").show()
```

- Find a customer by phone without decrypting: compare `phone_hash` with `pii.keyed_hash("'0901234567'")`.
- Never print SQL built with `pii.*`: it contains the key.

## 8. Gold: silver → gold (`jobs/gold/`)

Gold tables live in catalog **`gold`** (namespaces `common`, `c360`, `credit`). They are YAML configs
`jobs/gold/<namespace>/gold__<namespace>__<table>.yaml`, run by `jobs/gold/run_gold.py`:
- reads `silver.*` and `gold.*` only, never `bronze.*`;
- `overwrite_partitions` only.

Design and reconciliation: [docs/data_dictionary.md §6](docs/data_dictionary.md#6-gold-layer).

**Run order:** `dim_ews_rule` first, then the YAML jobs. Monthly reports need the daily silver snapshots of that month.

```powershell
# 1. EWS rules CSV → gold.credit.dim_ews_rule (full rebuild)
docker exec spark-client-dungafk spark-submit /home/spark/jobs/gold/credit/gold__credit__dim_ews_rule.py

# 2. Credit marts (daily + monthly)
docker exec spark-client-dungafk spark-submit /home/spark/jobs/gold/run_gold.py --job gold__credit__credit_portfolio_snapshot
docker exec spark-client-dungafk spark-submit /home/spark/jobs/gold/run_gold.py --job gold__credit__credit_ews_snapshot --cob-dt 2026-11-23
docker exec spark-client-dungafk spark-submit /home/spark/jobs/gold/run_gold.py --job gold__credit__rpt_debt_group_transition --cob-dt 2026-11-23
docker exec spark-client-dungafk spark-submit /home/spark/jobs/gold/run_gold.py --job gold__credit__rpt_loan_origination_funnel --cob-dt 2026-11-23

# 3. Customer 360 & common daily aggregates
docker exec spark-client-dungafk spark-submit /home/spark/jobs/gold/run_gold.py --job gold__c360__c360_customer_snapshot
docker exec spark-client-dungafk spark-submit /home/spark/jobs/gold/run_gold.py --job gold__common__agg_party_cashflow_daily --from-dt 2026-11-16 --to-dt 2026-11-20
docker exec spark-client-dungafk spark-submit /home/spark/jobs/gold/run_gold.py --job gold__common__agg_transaction_daily --from-dt 2026-11-16 --to-dt 2026-11-20
docker exec spark-client-dungafk spark-submit /home/spark/jobs/gold/run_gold.py --job gold__common__agg_merchant_revenue_daily --cob-dt 2026-11-21
```

**Add a gold table:**
1. Create `jobs/gold/<namespace>/gold__<namespace>__<table>.yaml` with:
   - `source.main_table` (`silver.*` or `gold.*`);
   - `source.period`: `daily` or `monthly`;
   - `target.write_mode: overwrite_partitions`;
   - `target.partition_by`: `[cob_dt]` for daily, `[snapshot_month]` for monthly.
2. Run it with `run_gold.py --job ...`, reconcile against silver in Trino, and document it in `docs/data_dictionary.md`.

**Rule tables kept as CSV data.** How to change them is in the data dictionary:
- debt classification: [§5.4](docs/data_dictionary.md#54-debt-classification-dim_dpd_classification--fact_loan_balance);
- EWS rules: [§6.2](docs/data_dictionary.md#62-ews-rules-goldcreditdim_ews_rule).

## 9. Verify the data

Files on MinIO: Console http://localhost:9001 → bucket `lakehouse` → `<layer>/<namespace>/<table>/data/...` (the 5
bronze tables created before 2026-11-25 are under `bronze_<domain>/<table>/...`).

**Trino** (no password; `--user` is only a label):

```powershell
docker exec -it trino-dungafk trino --catalog bronze --user lab
```

```sql
SHOW SCHEMAS FROM bronze;                    -- crm, t24, payment, los, card, ref
SELECT cob_dt, count(*) FROM bronze.t24.transaction GROUP BY 1 ORDER BY 1;          -- rows per business date
SELECT * FROM bronze.t24."transaction$partitions";                                   -- partitions
SELECT committed_at, operation FROM bronze.t24."transaction$snapshots" ORDER BY 1;  -- Iceberg commits
SELECT * FROM silver.base.dim_party WHERE is_current;                                -- current SCD2 versions
SELECT account_sk, account_status, valid_from, valid_to, is_current FROM silver.base.dim_account
WHERE account_num = '190012393455' ORDER BY valid_from;                               -- history of one account
SELECT cob_dt, channel, sum(signed_amount) FROM silver.base.fact_transaction GROUP BY 1, 2 ORDER BY 1, 2;
SELECT customer_id, phone_masked, email_masked FROM silver.pii.dim_contact;           -- PII stays encrypted in Trino
```

**Postgres (source):**

```powershell
docker exec -it postgres-dungafk sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

```sql
\dn                                  -- schemas: crm, t24, payment (public is empty)
SELECT count(*) FROM t24.transaction;
```

**MySQL (LOS source).** DBeaver: `localhost:3306`, database `los_db`, user `MYSQL_USER`. CLI:

```powershell
docker exec -it mysql-dungafk sh -c 'mysql -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" los_db'
```

```sql
SHOW TABLES;
SELECT payment_date, COUNT(*) FROM repayment GROUP BY 1 ORDER BY 1 DESC LIMIT 10;
```

**SFTP (card, ref).**
- SSH key auth with `secrets/sftp_id_ed25519` (git-ignored, mounted read-only at `/home/spark/secrets`).
- Settings `SFTP_HOST`, `SFTP_PORT`, `SFTP_USER`, `SFTP_KEY_PATH` in `.env`.

**Iceberg catalog registry** (database `ICEBERG_<LAYER>_CATALOG_DB`). Look at it, never edit it:

```powershell
docker exec -it postgres-dungafk sh -c 'psql -U "$POSTGRES_USER" -d "$ICEBERG_BRONZE_CATALOG_DB"'
```

```sql
SELECT table_namespace, table_name, metadata_location FROM iceberg_tables ORDER BY 1, 2;
```

## 10. Logs, credentials, re-seed

**Logs and debugging** (errors already met: [known_issues.md](docs/known_issues.md)):

```powershell
docker logs --tail 50 spark-worker-dungafk
docker logs --tail 50 spark-master-dungafk
docker logs --tail 50 iceberg-rest-bronze-dungafk
docker logs --tail 50 trino-dungafk
docker exec -it spark-client-dungafk bash          # shell in a container
Get-Content logs\bronze\errors.log | Select-Object -Last 20
```

**Change credentials.** After any change, update `E:\Study\LakeHouseProject\_private\LakeHouse_Banking_Credentials.xlsx`.

| Account | Steps |
|---|---|
| **MinIO** | Edit `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` in `.env` → `docker compose up -d --force-recreate` |
| **Postgres password** | Edit `POSTGRES_PASSWORD` in `.env`, then `docker exec postgres-dungafk psql -U <POSTGRES_USER> -d postgres -c "ALTER ROLE <POSTGRES_USER> WITH PASSWORD '<new>'"` → `docker compose up -d --force-recreate` |
| **Postgres user / database name** | Only applied on an empty volume: `docker compose down -v` + `up -d` (wipes all data). User names must not start with `pg_` |
| **Trino** | Nothing to change: no authentication (local lab only) |

**Re-seed the sources.** `init-data/` scripts run **only when the volume is empty**; running them again by hand
duplicates rows.

```powershell
# Postgres, only when the tables do not exist / are empty
docker exec postgres-dungafk sh -c 'for f in /docker-entrypoint-initdb.d/*.sql; do echo "== $f"; psql -v ON_ERROR_STOP=1 -q -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f "$f" || exit 1; done'
```

- **MySQL from scratch** (after the user's OK): `docker compose down`, then
  `docker volume rm lakehouse_banking_mysql_data`, then `docker compose up -d mysql-dungafk`.
- **Everything from scratch:** `docker compose down -v`, then `docker compose up -d`. This wipes all data.

## 11. Configuration notes, limitations, roadmap

- All values in `.env` are **local-lab defaults**, not for real environments.
- Spark resources per application (`conf/spark-defaults.conf`): 1 executor × 1 core, 768m + 256m overhead, so a
  notebook and a `spark-submit` can run side by side. Pass `--conf spark.cores.max=N` for more parallelism.
- S3A reads the MinIO credentials from `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` (set by docker-compose from
  `.env`). Iceberg S3FileIO needs `AWS_REGION`, even for MinIO.
- PII in silver is encrypted with `PII_ENCRYPTION_KEY` and hashed with `PII_HASH_KEY` (`.env`). Losing the encryption
  key makes `silver.pii.*` unreadable; the key is also kept in the credentials Excel.
- The Iceberg catalog registry of each layer has its own Postgres database (`ICEBERG_<LAYER>_CATALOG_DB`), created by
  `init-data/postgres/00_create_iceberg_catalog_db.sh`. Never edit these tables by hand.
- The Spark worker has no container memory limit (`.env`: `SPARK_WORKER_MEM=8g`, `SPARK_WORKER_CORES=10`); fine only
  if the machine has the resources.
- JupyterLab runs without a token and Trino without authentication: local use only.

**Roadmap:**
- [x] Stack: MinIO, Postgres, MySQL, Spark, Iceberg REST, Trino, Jupyter
- [x] Bronze: Postgres / MySQL / SFTP → Iceberg (snapshot / incremental / full load, CSV-driven jobs)
- [x] Silver: YAML configs + `run_silver.py` (SCD1/2/3 dims, facts, encrypted PII)
- [x] Gold phase 1: YAML marts + `run_gold.py` (credit, Customer 360, daily aggregates)
- [x] Airflow scheduling of bronze and silver (`Airflow_Banking`)
- [ ] Airflow DAGs for gold
- [ ] Data-quality checks (bronze / silver / gold)
- [ ] CDC with Debezium on `core_account` / `merchant_transaction`

---

## 12. Tuning lab (`jobs/tuning/`)

Fake big data and before / after benchmarks of the performance cases. Results (times, data volume, what changed):
**docs/known_issues.md Part B, TU-003 … TU-022**. Everything writes ONLY to the perf area — Postgres schema `perf`,
Iceberg namespaces `bronze.perf` / `silver.perf` / `gold.perf`, SFTP folder `/home/dungnn/perf`, MinIO
`lakehouse/_staging/sftp/perf` — so real tables and row counts never change. Each script's docstring explains its case.

| Case | Script | Fake data it needs |
|---|---|---|
| TC-1 parallel JDBC read (TU-003) | `tc1_jdbc_parallel_read.py` | `fake_postgres.py create` (perf.transaction 2M rows/day × 5 days) |
| TC-2 big SFTP CSV (TU-004) | `tc2_sftp_big_csv.py` | `fake_sftp_card_txn.py` (2M rows, ~300 MB) |
| TC-3 SCD2 merge-on-read (TU-005) | `tc3_scd2_merge_on_read.py prepare` then `bench` | perf.account 2M (built by `prepare`) |
| TC-4 c360 from cashflow (TU-006) | `tc4_c360_from_cashflow.py` | `fake_silver.py` (200k customers, 1M txn/day × 35 days) |
| TC-5 small files (TU-007) | `tc5_small_files.py prepare` / `bench`, `iceberg_maintenance.py` | built by `prepare` (7,200 small files) |
| TC-6 index on txn_ts (TU-008) | `tc6_source_index.py` | `fake_postgres.py create` (perf.merchant_transaction 5M rows) |
| SQL-1 … SQL-8 (TU-009 … TU-016) | `sql_tuning.py prepare` then `bench --case sql1` … `sql8` | TC-3 `prepare` + `fake_silver.py`; `prepare` adds the sorted / bucketed / history tables |
| NJ-1 … NJ-6 nested joins (TU-017 … TU-022) | `sql_tuning.py bench --case nj1` … `nj6` (NJ-6: `prepare-nj` first, 4 cores) | same as SQL cases; `prepare-nj` adds `silver.perf.fact_txn_skew` |

```powershell
# 1. fake data (plain Python for Postgres / SFTP, Spark for silver)
docker exec spark-client-dungafk python3 /home/spark/jobs/tuning/fake_data/fake_postgres.py create
docker exec spark-client-dungafk python3 /home/spark/jobs/tuning/fake_data/fake_postgres.py sizes
docker exec spark-client-dungafk python3 /home/spark/jobs/tuning/fake_data/fake_sftp_card_txn.py
docker exec spark-client-dungafk spark-submit --conf spark.cores.max=4 /home/spark/jobs/tuning/fake_data/fake_silver.py

# 2. benchmarks: --variant before | after, 3 runs each, prints every run + the median
docker exec spark-client-dungafk spark-submit --conf spark.cores.max=4 /home/spark/jobs/tuning/tc1_jdbc_parallel_read.py --variant after --full
docker exec spark-client-dungafk spark-submit /home/spark/jobs/tuning/tc2_sftp_big_csv.py --variant after
docker exec spark-client-dungafk spark-submit /home/spark/jobs/tuning/tc3_scd2_merge_on_read.py prepare
docker exec spark-client-dungafk spark-submit /home/spark/jobs/tuning/tc3_scd2_merge_on_read.py bench --variant after
docker exec spark-client-dungafk spark-submit /home/spark/jobs/tuning/tc4_c360_from_cashflow.py --variant after
docker exec spark-client-dungafk spark-submit /home/spark/jobs/tuning/tc4_c360_from_cashflow.py --variant compare
docker exec spark-client-dungafk spark-submit /home/spark/jobs/tuning/tc5_small_files.py prepare
docker exec spark-client-dungafk spark-submit /home/spark/jobs/tuning/tc5_small_files.py bench --variant before
docker exec spark-client-dungafk spark-submit /home/spark/jobs/tuning/tc6_source_index.py --variant after
docker exec spark-client-dungafk spark-submit /home/spark/jobs/tuning/sql_tuning.py prepare
docker exec spark-client-dungafk spark-submit /home/spark/jobs/tuning/sql_tuning.py bench --case sql3
docker exec spark-client-dungafk spark-submit /home/spark/jobs/tuning/sql_tuning.py prepare-nj
docker exec spark-client-dungafk spark-submit --conf spark.cores.max=4 /home/spark/jobs/tuning/sql_tuning.py bench --case nj6

# 3. Iceberg maintenance (also for real tables — only with the user's OK: expire_snapshots removes time travel)
docker exec spark-client-dungafk spark-submit /home/spark/jobs/tuning/iceberg_maintenance.py --namespace silver.base --skip-expire --skip-orphans

# 4. delete ALL fake data (destructive, user's OK first)
docker exec spark-client-dungafk spark-submit /home/spark/jobs/tuning/cleanup_perf.py --yes
```

Heavy jobs: a table listed in `PARALLEL_READS` (`jobs/common/jdbc.py`, today `t24.transaction`) is read with range
queries only when the job has more than one core and the read has ≥ 5M rows, e.g.
`spark-submit --conf spark.cores.max=4 /home/spark/jobs/bronze/t24/bronze__t24__transaction.py`.

---

## 13. DuckDB demo (`jobs/demo/`, ADR-021)

DEMO only: shows what DuckDB is good at next to Spark, on a small seed. The 14 real bronze tables stay on Spark.
The service `duckdb-demo-dungafk` has the compose profile `demo`, so `docker compose up -d` never starts it; it runs
one command and is removed (`run --rm`). It reads `.env` (MinIO keys, catalog URIs) and the bronze / silver / gold
Iceberg REST catalogs, exactly like Spark and Trino.

| Case | Script | What it shows |
|---|---|---|
| Ingest a small file | `duckdb_ingest.py [--table t] [--cob-dt D]` | CSV seed `init-data/demo_duckdb/` (3 tables × 2 dates) → `bronze.demo.atm_terminal`, `atm_withdrawal`, `fx_rate`. Not partitioned; re-run of a date = DELETE + INSERT in one DuckDB transaction (idempotent), but **two** Iceberg snapshots (KI-045) |
| ④ Reconcile after Spark | `duckdb_reconcile.py --cob-dt D` | Read only: `bronze.t24.transaction` → `silver.base.fact_transaction` → `gold.common.agg_transaction_daily` (rows, duplicate `transaction_id`, total amount); OK / DIFF per check, exit 1 on a difference |
| ⑤ Try SQL locally first | `lag_anomaly.py --engine duckdb` then `--engine spark` | One LAG / LEAD query (same card again within 10 min at another ATM / bigger amount) on the CSV seed with DuckDB, then the same text on Spark over `bronze.demo.atm_withdrawal`; only `epoch` ↔ `unix_timestamp` changes. The seed plants one case (card `…7777`, 2026-11-23) |

```powershell
docker compose --profile demo build duckdb-demo-dungafk
docker compose --profile demo run --rm duckdb-demo-dungafk python jobs/demo/duckdb_ingest.py
docker compose --profile demo run --rm duckdb-demo-dungafk python jobs/demo/duckdb_reconcile.py --cob-dt 2026-11-23
docker compose --profile demo run --rm duckdb-demo-dungafk python jobs/demo/lag_anomaly.py --engine duckdb
docker exec spark-client-dungafk spark-submit /home/spark/jobs/demo/lag_anomaly.py --engine spark
# check from Trino: SELECT cob_dt, count(*) FROM bronze.demo.atm_withdrawal GROUP BY 1
```

Results 2026-12-05: ingest 6 dates × 0.2 s (Trino: 8 / 8, 25 / 28, 5 / 5 rows; re-run keeps 53 rows, one `_batch_id`);
reconcile 2026-11-20 = 7/7 OK (2,000 rows, 49,981,578,505.71 on all three layers), 2026-11-23 = DIFF "bronze has rows"
(no source events after 11-21), exit 1; LAG / LEAD: DuckDB on the CSV and Spark on the Iceberg table print the same
2 rows. Spark → DuckDB names met in this demo: `unix_timestamp(ts)` → `epoch(ts)`; `CAST(x AS STRING)` in both
(Spark rejects `VARCHAR` without a length, KI-044); Spark `date_sub(d, 1)` → `d - INTERVAL 1 DAY`;
reading files: `spark.read.csv` → `read_csv(...)` with explicit `columns`. Remove the demo tables:
`docker exec trino-dungafk trino --execute "DROP TABLE bronze.demo.atm_terminal"` (same for the other two) — only
with the user's OK.
