# Known issues & tuning — LakeHouse_Banking

Everything already learned the hard way, in one file:

- **Part A, Known issues:** errors met in this project (`KI-xxx`) and data problems (`DI-xxx`), each with a fix.
- **Part B, Tuning:** performance work (`TU-xxx`) with measured before → after times.

**Something broke?** Find your error message in the quick list below, then open the entry. Not there? Try the
[quick fixes](#quick-fixes) table.

# Part A — Known issues

## Quick list

Issues are grouped by **category**. Find your error message, then open the entry.

| Category | What belongs here |
|---|---|
| [Setup & configuration](#setup) | Installing and running the stack: Docker containers, Spark / Iceberg / MinIO settings. |
| [Coding (Python / PySpark)](#coding) | Writing or debugging job code. |
| [SQL & tables (Spark SQL / Iceberg)](#sql) | Filters, queries, table schemas. |
| [Resources (memory / CPU / disk limits)](#resources) | Something runs out of memory, CPU or disk. |
| [Validate (job configuration)](#validate) | Errors reported by `validate_config.py` for `bronze_tables.csv` / `bronze_columns.csv`. |
| [Data issues](#data-issues) | Wrong / late / corrected source data (`DI-xxx`). |

**Setup & configuration**

| ID | You see… | What to do |
|---|---|---|
| [KI-003](#ki-003) | Job runs but is not on the Spark UI | Nothing — already fixed in the config |
| [KI-009](#ki-009) | Spark UI shows **0 workers** | Wait 30 s, then check the worker log |
| [KI-011](#ki-011) | `Unable to load region` | Nothing — already fixed in the config |
| [KI-014](#ki-014) | Other containers restart too | Normal — wait, then check the workers |
| [KI-035](#ki-035) | `Container ... is paused, unpause the container before exec` | `docker unpause`, then restart the worker and catalogs |
| [KI-034](#ki-034) | `Failed to get table ... terminating connection due to administrator command` / job stays `WAITING` | Restart the Iceberg REST containers and the Spark worker |
| [KI-040](#ki-040) | An old, empty folder (e.g. `init-sql/`) comes back after Docker starts | Recreate the containers that still mount the old path |
| [KI-043](#ki-043) | `UnsupportedFileSystemException: No FileSystem for scheme "s3"` (e.g. `remove_orphan_files`) | Nothing — `fs.s3.impl` is set in `spark-defaults.conf` |

**Coding (Python / PySpark)**

| ID | You see… | What to do |
|---|---|---|
| [KI-002](#ki-002) | Timestamps 7 hours too late | Nothing — already fixed in the jobs |
| [KI-004](#ki-004) | `An error occurred while calling o55.load` | Read the **next** line of the error |
| [KI-012](#ki-012) | `SyntaxError` / `TypeError` on `str \| None` | Write `Optional[str]` (Python 3.8) |
| [KI-041](#ki-041) | `PathIOException: Cannot get relative path for URI:file:///tmp/...` when copying a local file to `s3a://` | Use `FileUtil.copy` instead of `copyFromLocalFile` |

**SQL & tables (Spark SQL / Iceberg)**

| ID | You see… | What to do |
|---|---|---|
| [KI-001](#ki-001) | `INTERNAL_ERROR ... assertion failed` | Nothing — already fixed in the jobs |
| [KI-017](#ki-017) | `... is out of order` when writing | Nothing — already fixed in the config |
| [KI-036](#ki-036) | Trino `DROP COLUMN`: `Invalid last column ID: 16 < 17` | Drop the column with Spark SQL |
| [KI-033](#ki-033) | MERGE INTO: `UNRESOLVED_COLUMN` for a column that exists | Remove `write.spark.accept-any-schema` from the table |
| [KI-037](#ki-037) | `ALTER TABLE ... RENAME TO`: `Namespace does not exist: bronze.t24` | Omit the catalog prefix after `RENAME TO` (`RENAME TO t24.<table>`) |
| [KI-039](#ki-039) | Vietnamese text from MySQL looks garbled (`Vay mua Ã´ tÃ´`) | Put `SET NAMES utf8mb4;` at the top of MySQL `.sql` seed files |
| [KI-044](#ki-044) | Spark: `DATATYPE_MISSING_SIZE ... "VARCHAR" requires a length` | Write `CAST(x AS STRING)` (works in Spark and DuckDB) |
| [KI-045](#ki-045) | A date written by DuckDB is empty for a moment (two snapshots: `delete`, then `append`) | Known DuckDB limit: demo only, real bronze stays on Spark |

**Resources (memory / CPU / disk limits)**

| ID | You see… | What to do |
|---|---|---|
| [KI-010](#ki-010) | Executors get killed | Give the worker container more memory |
| [KI-042](#ki-042) | Big SFTP file: `OutOfMemoryError: Java heap space` or `Serialized task ... exceeds max allowed: spark.rpc.message.maxSize` | Nothing — big CSV files now go through MinIO (TU-004) |

**Validate (job configuration)** — messages of `jobs/auto/validate/validate_config.py`, they start with the ID

| ID | You see… | What to do |
|---|---|---|
| [KI-018](#ki-018) | `data_type 'varchar' is not allowed` | Use an allowed type, e.g. `string` |
| [KI-019](#ki-019) | `load_type 'Snapshot' is not valid` | Write `snapshot` or `incremental` |
| [KI-020](#ki-020) | `source_domain ... / source table ... does not exist` | Fix the name, or create the table first |
| [KI-021](#ki-021) | `incremental job needs an event_col` / `event_col ... is not a column` | Fill / fix `event_col` |
| [KI-022](#ki-022) | `duplicate of line N ... — removed` | Nothing — the duplicate row was removed |
| [KI-023](#ki-023) | `... is 'int' here but 'string' on line N` | Keep one of the two rows |
| [KI-024](#ki-024) | `column 'x' does not exist in source table` | Fix or remove the column row |
| [KI-025](#ki-025) | `event_col ... must be a date or timestamp column` | Choose a date / timestamp column |
| [KI-026](#ki-026) | `source_filter ...` error | Fix the WHERE predicate |
| [KI-027](#ki-027) | `target table ... is already defined on line N` | Remove or rename one row |
| [KI-028](#ki-028) | `columns for ..., which is not a target table` | Add the table, or fix its name |
| [KI-029](#ki-029) | `header must be ...` / `wrong number of fields` | Fix the header / quote the cell |
| [KI-030](#ki-030) | `... must be lower-case letters ...` / `active must be 1 or 0` | Fix the value |
| [KI-031](#ki-031) | `incremental job needs a source_filter for one date` / `must use {cob_dt}` | Write the date window with `{cob_dt}` |
| [KI-032](#ki-032) | `event_col ... is not in the columns of ...` | Add the event_col to `bronze_columns.csv` |
| [KI-038](#ki-038) | `source_system '...' is not valid` | Use `postgres` or `mysql` |


<a id="quick-fixes"></a>
## Quick fixes (short, no entry of their own)

| Symptom | Cause | Fix |
|---|---|---|
| `not a directory: Are you trying to mount a directory onto a file` | The file to mount did not exist, so Docker created a **directory** with that name | Delete that directory, put the real file at that path, `docker compose up -d` |
| `failed to read dockerfile: open Dockerfile: no such file` | `Dockerfile` missing in `docker/spark` or `docker/jupyter` | Add the Dockerfile |
| `relation "crm.customer" does not exist` | `init-data/` scripts only run when the Postgres volume is **empty on first start** | Re-seed (README §10) |
| `initdb: superuser name "pg_..." is disallowed` | Postgres reserves the `pg_` prefix | Pick a user name not starting with `pg_` |
| Iceberg REST keeps restarting, `password authentication failed` | `.env` Postgres credentials changed, but the volume still has the old ones | Change the password with `ALTER ROLE` (README §10) or restore the old value |
| Trino (DBeaver): `Authentication failed` / SSL error | Old connection still set to port 8443, SSL or a password | `jdbc:trino://localhost:8086/bronze`, any user, empty password, no SSL properties |

---

<a id="setup"></a>
## Setup & configuration

Installing and running the stack: Docker containers, Spark / Iceberg / MinIO settings.

<a id="ki-003"></a>
### KI-003 · Job runs, but not on the Spark cluster

- **You see:** the job finishes, but http://localhost:8080 → *Completed Applications* is empty.
- **Why:** without a master, `spark-submit` silently runs on one machine (`local[*]`).
- **Fix:** `spark.master spark://spark-master-dungafk:7077` in `conf/spark-defaults.conf`. Already set.

<a id="ki-009"></a>
### KI-009 · Spark UI shows 0 workers

- **You see:** http://localhost:8080 lists no worker.
- **Why:** the master was just restarted (the worker reconnects by itself after ~30 s), or `SPARK_MASTER_URL` in
  `.env` has a wrong host (`UnknownHostException` in the worker log).
- **Fix:** wait 30 s. Still 0? Run `docker logs spark-worker-dungafk`, fix `.env` if needed, then
  `docker compose up -d --force-recreate`.

<a id="ki-011"></a>
### KI-011 · Iceberg cannot reach MinIO: no region

- **You see:** `SdkClientException: Unable to load region`.
- **Why:** the AWS SDK used by Iceberg needs a region, even for MinIO.
- **Fix:** `AWS_REGION` (docker-compose) and `spark.sql.catalog.bronze.s3.region` (spark-defaults). Already set.

<a id="ki-014"></a>
### KI-014 · Restarting one container restarts others

- **You see:** after `docker compose up -d <service>`, other containers restart too (e.g. Trino restarts Postgres
  and MinIO; spark-client restarts spark-master).
- **Why:** Docker Compose also restarts the services listed in `depends_on`. Data is safe (it is in volumes).
- **Fix:** nothing to fix — wait until http://localhost:8080 shows the worker again before running a Spark job.

<a id="ki-043"></a>
### KI-043 · `No FileSystem for scheme "s3"` in an Iceberg procedure

- **You see:** `org.apache.hadoop.fs.UnsupportedFileSystemException: No FileSystem for scheme "s3"` from
  `CALL <catalog>.system.remove_orphan_files(...)`.
- **Why:** Iceberg reads and writes through its own S3FileIO, but some procedures list files through Hadoop, and
  Hadoop knows only `s3a://`; the table locations are `s3://lakehouse/...`.
- **Fix:** `spark.hadoop.fs.s3.impl org.apache.hadoop.fs.s3a.S3AFileSystem` in `conf/spark-defaults.conf` (done
  2026-12-05; the file is read by every `spark-submit`, no container restart needed).

<a id="ki-040"></a>
### KI-040 · An old, empty folder comes back after a rename (`init-sql/`)

- **You see:** after renaming a mounted folder (here `init-sql/` → `init-data/`) and restarting Docker, the old folder
  appears again in the repo, with empty sub-folders (`init-sql/postgres`, `init-sql/mysql`).
- **Why:** a container keeps the mounts it was **created** with. `docker-compose.yml` already points to `init-data/`,
  but `postgres-dungafk` / `mysql-dungafk` were never recreated, so they still mount `init-sql/...`. When a bind-mount
  path does not exist, Docker creates it as an empty directory.
- **Fix:** `docker compose up -d --force-recreate --no-deps postgres-dungafk mysql-dungafk`, then
  `docker restart iceberg-rest-bronze-dungafk iceberg-rest-silver-dungafk iceberg-rest-gold-dungafk spark-worker-dungafk`
  (KI-034), then delete the empty old folder. Check with
  `docker inspect postgres-dungafk --format "{{range .Mounts}}{{.Source}} {{end}}"`. Data is safe (named volumes;
  the init scripts only run on an empty volume).

<a id="ki-035"></a>
### KI-035 · Containers are "Paused"

- **You see:** `Error response from daemon: Container spark-client-dungafk is paused, unpause the container before exec`;
  `docker ps` shows `(Paused)`, after unpausing some show `(unhealthy)` and http://localhost:8080 shows 0 workers.
- **Why:** Docker Desktop paused the containers (e.g. Resource Saver after a long idle time, or the PC went to sleep).
- **Fix:** `docker unpause $(docker ps --filter status=paused -q)`, then
  `docker restart spark-worker-dungafk iceberg-rest-bronze-dungafk iceberg-rest-silver-dungafk`; wait ~30 s until
  the worker is back on http://localhost:8080 and the health checks are `healthy`.

<a id="ki-034"></a>
### KI-034 · After editing .env, jobs fail on the catalog or never start

- **You see:** `ServiceFailureException: Server error: UncheckedSQLException: Failed to get table crm.customer`
  (REST log: `terminating connection due to administrator command`), or the job hangs and http://localhost:8080
  shows the app `WAITING` with **0 workers**.
- **Why:** every service reads `.env` (`env_file`), so after `.env` changes the next `docker compose up -d <service>`
  also **recreates** Postgres / MinIO. Containers that were not recreated (Iceberg REST, Spark worker) keep dead
  connections.
- **Fix:** `docker restart iceberg-rest-bronze-dungafk iceberg-rest-silver-dungafk spark-worker-dungafk`, wait until
  the worker is back on http://localhost:8080, run the job again.

---

<a id="coding"></a>
## Coding (Python / PySpark)

Writing or debugging job code.

<a id="ki-041"></a>
### KI-041 · Copying a local temp file to MinIO fails (`Cannot get relative path`)

- **You see:** `org.apache.hadoop.fs.PathIOException: Cannot get relative path for URI:file:///tmp/tmpxxxx.csv:
  Input/output error` from `copyFromLocalFile` with an `s3a://` destination.
- **Why:** S3A's own `copyFromLocalFile` works out the destination from the path relative to the source folder and
  fails for a single temp file.
- **Fix:** stream the file with `org.apache.hadoop.fs.FileUtil.copy(srcFs, src, dstFs, dst, deleteSource, overwrite,
  conf)` (done in `Sftp._read_csv_with_spark`, `jobs/common/sftp.py`).

<a id="ki-002"></a>
### KI-002 · Timestamps are 7 hours too late

- **You see:** times in bronze are +7h compared to Postgres; evening rows land on the next `cob_dt`.
- **Why:** Postgres `TIMESTAMP` has no time zone and Spark converts it with the session zone (UTC+7).
- **Fix:** JDBC option `preferTimestampNTZ=true` (keeps the value as is). Already in every bronze job.

<a id="ki-004"></a>
### KI-004 · The error message says nothing useful

- **You see:** `✘ An error occurred while calling o55.load.`
- **Why:** this is only the first line of a Java error; the real reason is on the next line.
- **Fix:** read the line after it, e.g. `PSQLException: ERROR: relation "t24.x" does not exist`.
  `run_domain.py` does this for you in `logs/bronze/errors.log`.

<a id="ki-012"></a>
### KI-012 · Python syntax error inside the Spark containers

- **You see:** `SyntaxError` or `TypeError` on a type hint like `str | None` or `list[str]`.
- **Why:** the Spark images run Python **3.8**, which does not know this syntax.
- **Fix:** use `Optional[str]`, `List[str]`, `Tuple[...]` from `typing`.

---

<a id="sql"></a>
## SQL & tables (Spark SQL / Iceberg)

Filters, queries, table schemas.

<a id="ki-001"></a>
### KI-001 · Spark crashes on a filter with `coalesce`

- **You see:** `[INTERNAL_ERROR] ... Caused by: java.lang.AssertionError: assertion failed`
- **Why:** a Spark 3.5 bug when a filter with `coalesce(...)` is pushed down to an Iceberg table.
- **Fix:** write `(<condition>) IS NOT TRUE` instead of `NOT coalesce(<condition>, false)` — same result.
  Already done in `overwrite_partition()` (`jobs/common/load_patterns.py`), used by every bronze job.

<a id="ki-044"></a>
### KI-044 · Spark refuses `VARCHAR` in a query written for DuckDB

- **You see:** `ParseException: [DATATYPE_MISSING_SIZE] DataType "VARCHAR" requires a length parameter`
  (`jobs/demo/lag_anomaly.py --engine spark`, 2026-12-05).
- **Why:** in Spark SQL `VARCHAR` needs a length; DuckDB accepts plain `VARCHAR`.
- **Fix:** use `CAST(x AS STRING)`: both engines accept it. Other names that differ: `unix_timestamp(ts)` (Spark) =
  `epoch(ts)` (DuckDB) — see README §13.

<a id="ki-045"></a>
### KI-045 · DuckDB DELETE + INSERT on Iceberg is two commits, not one

- **You see:** `bronze.demo.<table>$history` shows a `delete` snapshot and then an `append` snapshot ~40 ms apart for
  every re-loaded date, both made current; snapshot `summary` has no `added-records` (2026-12-05, DuckDB 1.4.2).
- **Why:** DuckDB-Iceberg commits the delete and the insert of one transaction as two snapshots; a reader in between
  sees the date empty. DuckDB also writes no record counts in the snapshot summary.
- **Fix:** none needed for the demo (ADR-021). This is why real bronze stays on Spark (atomic
  `overwrite_partition`), and why the run audit of ADR-020 (record counts from the snapshot summary) only works on
  Spark-written tables.

<a id="ki-017"></a>
### KI-017 · "Column is out of order" when writing to Iceberg

- **You see:** `Cannot write incompatible dataset ... * <new column> is out of order, before _row_hash`
- **Why:** a new column is always added at the **end** of an Iceberg table, while the job puts it in another place;
  Iceberg checks the column order by default.
- **Fix:** `spark.sql.iceberg.check-ordering false` in `conf/spark-defaults.conf` (match columns by name).
  Already set — do not remove it.

<a id="ki-036"></a>
### KI-036 · Trino cannot drop a column

- **You see:** `ALTER TABLE ... DROP COLUMN x` in Trino fails with
  `Failed to drop column: Invalid last column ID: 16 < 17 (previous last column ID)`.
- **Why:** the table already had a column dropped before (here `_source_filter`, dropped with Spark); Trino computes
  the new "last column ID" lower than the one stored in the Iceberg metadata and refuses the change.
- **Fix:** run the same statement in Spark SQL (`spark.sql("ALTER TABLE bronze.crm.customer DROP COLUMN x")`) —
  Spark keeps the stored ID. Trino reads the table normally afterwards.

<a id="ki-033"></a>
### KI-033 · MERGE INTO cannot find a column that exists

- **You see:** ``[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column ... with name `t`.`customer_id` cannot be resolved.
  Did you mean one of the following? [`t`.`customer_id`, ...]`` on a `MERGE INTO` (Spark 3.5).
- **Why:** the target table has the property `write.spark.accept-any-schema=true` (used by bronze); Spark 3.5 then
  cannot resolve the target columns of a MERGE.
- **Fix:** silver tables are created without it (`jobs/common/jdbc.py`, `SILVER_TABLE_PROPERTIES`). For an existing
  table: `ALTER TABLE <table> UNSET TBLPROPERTIES ('write.spark.accept-any-schema')`. New columns in silver are added
  with `ALTER TABLE ... ADD COLUMN`.

<a id="ki-037"></a>
### KI-037 · `ALTER TABLE ... RENAME TO` says namespace does not exist

- **You see:** `ALTER TABLE bronze.core_banking.account RENAME TO bronze.t24.account` fails in Spark SQL with
  `NoSuchNamespaceException: Namespace does not exist: bronze.t24`.
- **Why:** in Spark SQL `ALTER TABLE <catalog>.<ns1>.<table> RENAME TO <ns2>.<table>`, the target name must NOT repeat
  the catalog prefix — otherwise Spark looks for a nested namespace `bronze.t24` inside catalog `bronze`.
- **Fix:** omit the catalog prefix after `RENAME TO`, e.g.
  `ALTER TABLE bronze.core_banking.account RENAME TO t24.account`.

<a id="ki-039"></a>
### KI-039 · Vietnamese text from MySQL seed files is double-encoded (`Vay mua Ã´ tÃ´`)

- **You see:** `product_name` in MySQL / Trino shows mojibake like `Vay mua Ã´ tÃ´` (`C383C2B4` instead of `C3B4`).
- **Why:** the MySQL Docker entrypoint runs `/docker-entrypoint-initdb.d/*.sql` with a `latin1` client connection
  unless the script declares `SET NAMES utf8mb4;`, so UTF-8 bytes get double-encoded on insert.
- **Fix:** add `SET NAMES utf8mb4;` at the top of MySQL seed files (`init-data/mysql/01_seed_loan_product.sql`). For an
  already-seeded DB, update the rows with `mysql --default-character-set=utf8mb4` and re-run the bronze snapshot job.

---

<a id="resources"></a>
## Resources (memory / CPU / disk limits)

Something runs out of memory, CPU or disk.

<a id="ki-042"></a>
### KI-042 · A big SFTP file kills the driver

- **You see:** on a big CSV (hundreds of MB): `java.lang.OutOfMemoryError: Java heap space` in the driver, or with
  more driver memory `Serialized task 0:0 was 188724210 bytes, which exceeds max allowed: spark.rpc.message.maxSize`.
- **Why:** the old `Sftp.read()` parsed the file on the driver and built the DataFrame from a Python list: all rows
  pass through the driver JVM and are packed into the tasks.
- **Fix:** nothing to do — since TU-004, CSV files of ≥ 32 MB are copied to MinIO and read by the executors
  (`spark.read.csv`). Excel files still use the driver path: keep them small or convert them to CSV.

<a id="ki-010"></a>
### KI-010 · Executors get killed (out of memory)

- **You see:** Spark tasks fail with executor lost / killed under load.
- **Why:** the worker promises more memory (`SPARK_WORKER_MEM`) than its container is allowed to use.
- **Fix:** keep `SPARK_WORKER_MEM_LIMIT` about 1 GB above `SPARK_WORKER_MEM` in `.env`
  (the limit is currently switched off in `docker-compose.yml`).

---

<a id="validate"></a>
## Validate (job configuration)

Checks run by `jobs/auto/validate/validate_config.py` on `jobs/auto/bronze_tables.csv` and `bronze_columns.csv`.
`generate_jobs.py`, `run_domain.py` and `ingest_table.py` run the same checks first and stop on an ERROR.
Run them alone with `docker exec spark-client-dungafk python3 /home/spark/jobs/auto/validate/validate_config.py`
(`--offline` = skip the Postgres checks).

<a id="ki-018"></a>
### KI-018 · Wrong data_type

- **You see:** `ERROR [KI-018] bronze_columns.csv line 3: data_type 'varchar' is not allowed — did you mean 'string'?`
- **Why:** only Spark type names are allowed: `string`, `int`, `bigint`, `smallint`, `double`, `float`, `boolean`,
  `date`, `timestamp`, `timestamp_ntz`, `decimal(p,s)` (p ≤ 38). Database names like `varchar`, `integer`, `numeric` are refused.
- **Fix:** write the suggested type. Upper / lower case does not matter (`DATE` = `date`).

<a id="ki-019"></a>
### KI-019 · Wrong load_type

- **You see:** `ERROR [KI-019] ... load_type 'Snapshot' is not valid — use snapshot or incremental`
- **Why:** `load_type` must be exactly `snapshot` or `incremental` (lower case).
- **Fix:** correct the value in `bronze_tables.csv`.

<a id="ki-020"></a>
### KI-020 · Source domain or table does not exist

- **You see:** `ERROR [KI-020] ... source_domain 'sales' does not exist in Postgres` or `source table crm.no_table does not exist`
  (or `cannot connect to check the sources`).
- **Why:** `source_domain` is the Postgres schema and `source_table` a table in it; both must exist.
- **Fix:** fix the spelling, or create the table in Postgres first. Not connected? Run inside `spark-client-dungafk`,
  or use `--offline` to skip this check.

<a id="ki-021"></a>
### KI-021 · event_col missing or wrong

- **You see:** `incremental job needs an event_col`, `snapshot job must not have an event_col`, or
  `event_col 'txn_date' is not a column of t24.transaction`.
- **Why:** an incremental job loads the rows whose `event_col` falls on `cob_dt`, so it needs a real column of the
  source table; a snapshot job copies the whole table and has no `event_col`.
- **Fix:** fill in / correct `event_col`, or empty it for a snapshot job.

<a id="ki-022"></a>
### KI-022 · Duplicate column row (removed automatically)

- **You see:** `FIXED [KI-022] bronze_columns.csv line 4: duplicate of line 2 (crm.customer.customer_id int) — removed`
- **Why:** the same column with the same type is listed twice for one target_domain + target_table.
- **Fix:** nothing — `validate_config.py` and `generate_jobs.py` delete the extra line from the file
  (`run_domain.py` / `ingest_table.py` only ignore it).

<a id="ki-023"></a>
### KI-023 · Same column, different data types

- **You see:** `ERROR [KI-023] ... crm.customer.city is 'int' here but 'string' on line 5 — keep one of them`
- **Why:** one column of one table (same target_domain + target_table) is listed twice with different types.
- **Fix:** delete the row with the wrong type.

<a id="ki-024"></a>
### KI-024 · Column does not exist in the source table

- **You see:** `ERROR [KI-024] ... column 'nope' does not exist in source table crm.customer`
- **Why:** every `column_name` in `bronze_columns.csv` must be a column of the job's source table.
- **Fix:** correct the spelling or remove the row.

<a id="ki-025"></a>
### KI-025 · event_col is not a date / timestamp

- **You see:** `ERROR [KI-025] ... event_col 'amount' is 'numeric'; it must be a date or timestamp column`
- **Why:** the job filters `event_col >= cob_dt AND event_col < cob_dt + 1`, which only makes sense on a date / time.
- **Fix:** choose the date / timestamp column of the event.

<a id="ki-026"></a>
### KI-026 · source_filter is not valid

- **You see:** `source_filter: WHERE predicate must not contain [';']`, or
  `source_filter does not run in Postgres: column "stat" does not exist`.
- **Why:** the filter is added to the source query as `WHERE (<source_filter>)`; it must be a valid Postgres
  predicate on the source table, without `WHERE`, `;` or comments.
- **Fix:** correct the predicate (e.g. `status <> 'CLOSED'`); quote the cell if it contains a comma.

<a id="ki-027"></a>
### KI-027 · Target table defined twice

- **You see:** `ERROR [KI-027] ... target table crm.customer is already defined on line 2`
- **Why:** each target_domain + target_table is one bronze table, so it can only have one row.
- **Fix:** remove the extra row or give it another `target_table`.

<a id="ki-028"></a>
### KI-028 · Columns for an unknown table

- **You see:** `ERROR [KI-028] ... columns for crm.ghost2, which is not a target table in bronze_tables.csv`
- **Why:** rows in `bronze_columns.csv` must belong to a job of `bronze_tables.csv` (same target_domain + target_table).
- **Fix:** add the job to `bronze_tables.csv`, or fix the names in `bronze_columns.csv`.

<a id="ki-029"></a>
### KI-029 · CSV format: header or number of fields

- **You see:** `header must be ...` or `wrong number of fields — quote cells that contain a comma`.
- **Why:** the header must match exactly; a value with a comma (e.g. `decimal(15,2)`, `status IN ('A', 'B')`)
  splits the row unless it is quoted.
- **Fix:** restore the header; write `"decimal(15,2)"` with quotes (Excel does this when saving as CSV).

<a id="ki-030"></a>
### KI-030 · Invalid name or active value

- **You see:** `... must be lower-case letters, digits and _` or `active must be 1 or 0`.
- **Why:** domains, tables and columns become Iceberg / folder / file names; `active` is a switch.
- **Fix:** use lower-case names like `t24`, and `1` / `0` for `active`.

<a id="ki-031"></a>
### KI-031 · Incremental job without a date window

- **You see:** `incremental job needs a source_filter for one date`, `incremental source_filter must use {cob_dt}`,
  `... must filter on event_col`, `unknown placeholder(s)`, or `{cob_dt} / {next_dt} are only for incremental jobs`.
- **Why:** an incremental job loads ONE business date per run; `source_filter` is that window. `{cob_dt}` and
  `{next_dt}` (= cob_dt + 1 day) are filled in for every date loaded (without a date the job reloads the whole table). Snapshot jobs copy the whole table, so they
  have no window.
- **Fix:** e.g. `transaction_date >= DATE '{cob_dt}' AND transaction_date < DATE '{next_dt}'` (on the job's `event_col`).
  Only `{cob_dt}` and `{next_dt}` exist.

<a id="ki-032"></a>
### KI-032 · event_col is not loaded

- **You see:** `event_col 'transaction_date' is not in the columns of t24.t_cols in bronze_columns.csv — add it`
- **Why:** the first run of an incremental job (init) puts each row in the partition of the date of its `event_col`,
  so that column must be one of the loaded columns.
- **Fix:** add the `event_col` row to `bronze_columns.csv` (or list no columns at all = load every column).

<a id="ki-038"></a>
### KI-038 · Wrong source_system

- **You see:** `ERROR [KI-038] bronze_tables.csv line N: source_system 'oracle' is not valid — use postgres or mysql`
- **Why:** `source_system` picks the JDBC driver, URL format, identifier quoting and connection settings in `jobs/common/jdbc.py`; only `postgres` and `mysql` are supported.
- **Fix:** write `postgres` or `mysql` in the `source_system` column of `bronze_tables.csv`.

---

## Data issues

None yet. Use `DI-xxx` entries for source data problems (late corrections, wrong values, missing rows) and write down
the partial reload (`--where`) that fixed them.

---

## Add a new entry

1. Take the next free ID: **KI-046** (technical) or **DI-001** (data). IDs are never reused or renumbered
   (removed: KI-005, KI-006, KI-007, KI-008, KI-013, KI-015, KI-016), so references elsewhere stay valid.
2. Pick its category (Setup & configuration, Coding, SQL & tables, Resources, Validate — or Data issues) and add one line to
   that category's table in the Quick list. Put the entry in the matching section. If none fits, add a new category
   (section + Quick-list table + line in the category table).
3. Copy the block below.

Do not add: issues about git or Git Bash, a port already used by another program, or a file (e.g. Excel)
that is open / locked by someone else — those are obvious and handled by hand.

```markdown
<a id="ki-0xx"></a>
### KI-0xx · <short title in plain words>

- **You see:** <the error message or what looks wrong>
- **Why:** <one sentence>
- **Fix:** <what to do, or "Already fixed in <file>">
```

For a data issue, also write down the reload:

```markdown
<a id="di-0xx"></a>
### DI-0xx · <short title>

- **You see:** e.g. bronze amounts differ from the core report for cob_dt 2026-11-20
- **Why:** e.g. the core system corrected `status` after close of business
- **Fix:** the exact command, e.g.
  `spark-submit /home/spark/jobs/bronze/t24/bronze__t24__transaction.py --cob-dt 2026-11-20 --where "transaction_id IN (8001, 8002)"`
  → batch `transaction_20261120_...`
```

---

<a id="tuning"></a>
# Part B — Tuning

Performance work on the lakehouse jobs: **what was slow, what was changed, and how much faster it got.**
Every optimization is written down with its **time before → time after**, measured the same way, so the gain is real.

Data is still small (the biggest bronze table has 50,000 rows), so start-up time dominates. The
[baseline](#baseline) below is the starting point to compare with when data grows.

## Contents

- [How to measure](#how-to-measure)
- [Baseline (current timings)](#baseline)
- [Optimization log](#optimization-log) — applied optimizations, before → after
- [Ideas for later](#ideas-for-later) — not applied yet, no timings
- [Add an entry](#add-an-entry)

---

<a id="how-to-measure"></a>
## How to measure

Always compare **before** and **after** with the same data, the same dates and the same Spark resources.
Jobs write to the real tables (no test mode): measure on dates already loaded — a re-run replaces the same partition with the same data, so the result does not change.

```powershell
# Wall time of one job (PowerShell)
Measure-Command { docker exec spark-client-dungafk spark-submit /home/spark/jobs/bronze/t24/bronze__t24__transaction.py --cob-dt 2026-11-20 }
```

- Run each measurement **2–3 times** and keep the typical value (the first run can be slower).
- For details per step, open the Spark UI while the job runs (http://localhost:4040 → *Stages*), or
  http://localhost:8080 → *Completed Applications* → the app → *Duration*.
- Write down the data volume (rows, size on MinIO) next to the time.

---

<a id="baseline"></a>
## Baseline

Measured **2026-11-25**, hand-written bronze jobs, wall time of `spark-submit` from the host, 1 worker
(`SPARK_WORKER_CORES=10`, `SPARK_WORKER_MEM=8g`), each app limited to 1 executor × 1 core (`spark.cores.max=1`).

| Job | Data loaded | Time |
|---|---|---|
| Empty `spark-submit` (start + stop Spark only) | — | **~6.5 s** |
| `crm/bronze__crm__customer.py` (snapshot) | 20 rows | 10.6 s |
| `t24/bronze__t24__account.py` (snapshot) | 200 rows | 10.0 s |
| `t24/bronze__t24__core_account.py` (snapshot) | 7 rows | 10.4 s |
| `t24/bronze__t24__transaction.py`, 1 day | 2,000 rows | 10.2 s |
| `t24/bronze__t24__transaction.py`, 5 days (`--from-dt/--to-dt`) | 10,000 rows | 12.7 s |
| `payment/bronze__payment__merchant_transaction.py`, 1 day | 10 rows | 10.7 s |

What this shows:

- About **6.5 s of every job is fixed start-up cost** (JVM, registering the app, starting the executor); the real
  work (JDBC read + Iceberg write) is about 4 s per date.
- Each extra date in a backfill costs about **0.6 s** (12.7 s for 5 days vs 10.2 s for 1 day), because the Spark
  start-up is paid only once per run.
- `run_domain.py` runs one Spark app per table, so a domain with 3 tables costs about 3 × 10 s.

---

<a id="optimization-log"></a>
## Optimization log

Add a `TU-xxx` entry every time an optimization is applied (see [Add an entry](#add-an-entry)).

| ID | Job / problem | Data volume | Before | After | Gain |
|---|---|---|---|---|---|
| [TU-001](#tu-001) | SCD re-run with no changes still ran a MERGE (`silver__base__dim_party`, 1 date) | 20 customers, 40 versions | 19.5 s (18.5 / 20.5 / 19.5) | 13.6 s (13.6 / 13.4 / 13.8) | ~6 s per date, no empty commit |
| [TU-002](#tu-002) | SFTP file read one block at a time (`bronze__card__card_txn`, 1 date) | 1.5 MB CSV, 10,000 rows | read 0.37 s | read 0.11 s | ~0.25 s per file |
| [TU-003](#tu-003) | Bronze JDBC read in ONE query / task (`t24.transaction` full load, tuning lab TC-1) | 10M rows (perf.transaction, 5 days) | 30.7 s (1 core) · 29.4 s (4 cores) | 16.5 s (4 cores, 8 range queries) | ~1.8× on ≥ 5M rows; a 2M-row day: no gain |
| [TU-004](#tu-004) | Big SFTP CSV parsed on the driver (`card.card_txn`, tuning lab TC-2) | 2M rows, 300 MB CSV | **fails** (driver OOM at 512 MB; task 188 MB > RPC limit at 2 GB); 51.4 s with driver 2 GB + `rpc.message.maxSize=512` | 33.9 s (1 core, default memory) · 29.8 s (4 cores) | runs at all with default resources; −34 % vs the tuned old path |
| [TU-005](#tu-005) | SCD2 MERGE rewrites the whole dimension (copy-on-write), tuning lab TC-3 | 2M accounts, 1 % changed (40k MERGE rows) | 22.1 s | 15.8 s (merge-on-read) | −29 %; reads 0.20 → 0.34 s until compaction |
| [TU-006](#tu-006) | c360 re-aggregates 30 days of `fact_transaction` for every date (`gold__c360__c360_customer_snapshot`, tuning lab TC-4) | 200k customers, 35M transactions (1M/day) | 123.4 s for 5 dates | 68.1 s for 5 dates | −45 %; identical result |
| [TU-007](#tu-007) | Thousands of small files / snapshots, never compacted (tuning lab TC-5) | 1.8M rows in 7,200 files, 90 partitions | Trino 3.91 s · Spark 38.2 s (full aggregate) | Trino 0.10 s · Spark 1.6 s (90 files) | 20–40× on reads; maintenance 46 s once |
| [TU-008](#tu-008) | No index on `payment.merchant_transaction.txn_ts`: the daily window scans the whole table (tuning lab TC-6) | 6M rows / 30 days, window 200k rows | query 186 ms (Seq Scan) · job 1.94 s | query 22 ms (Index Scan) · job 1.36 s | 8× on the source query; grows with the history kept |
| [TU-009](#tu-009) | SCD2 MERGE on a dimension spread over random files (tuning lab SQL-1) | 2M accounts, 1 % changed | 20.5 s | 17.1 s (`bucket(16, account_num)` + storage-partitioned join) | −17 %; **not applied** (SQL-2 gains more with no partition change) |
| [TU-010](#tu-010) | SCD dimension files not sorted by the key (tuning lab SQL-2) | 2M accounts, 1 % changed; lookup of 10k keys | MERGE 22.3 s · lookup 0.31 s | MERGE 16.3 s · lookup 0.16 s (`WRITE ORDERED BY` key) | −27 % MERGE, 2× lookup; applied to the 7 SCD tables |
| [TU-011](#tu-011) | "Latest date ≤ X" joined to a `MAX(cob_dt)` sub-query: every partition scanned (tuning lab SQL-3) | 6M rows, 100k contracts × 60 dates | 1.28 s | 0.22 s (date computed first, pasted as a literal) | 6×; gold `lookups` (c360, EWS, debt transition) |
| [TU-012](#tu-012) | `MAX(sk)` by scanning the dimension before each SCD load (tuning lab SQL-4) | 2M rows + delete files | 0.33 s | 0.12 s (Iceberg `files` metadata) | ~0.2 s per SCD load; applied in `_max_sk` |
| [TU-013](#tu-013) | SCD2 range join `cob_dt BETWEEN valid_from AND valid_to` on every version (tuning lab SQL-5) | 1M facts × 2M versions (400k accounts × 5) | 2.06 s | 1.45 s (dimension cut to the load date first) | −30 %; applied to 4 silver facts |
| [TU-014](#tu-014) | Small dimension join without a `BROADCAST` hint (tuning lab SQL-6) | 1M facts × 200k parties | 1.27 s | 1.20 s | none: Spark already broadcasts; **not applied** |
| [TU-015](#tu-015) | ROW_NUMBER de-duplication always run in SCD staging (tuning lab SQL-7) | 2M accounts | 15.4 s | 15.0 s (only when keys repeat) | −3 %, costs one more pass; **off** (flag kept) |
| [TU-016](#tu-016) | Functions on the partition column in a filter (tuning lab SQL-8) | 35M rows / 35 dates, October = 31M | Spark `date_format` 6.81 s · `trunc` 2.12 s · `year/month` 1.90 s; Trino 0.25–0.45 s | Spark range on `cob_dt` 1.53 s; Trino range 0.24 s | Spark 1.2–4.5×; Trino prunes anyway; rule only |
| [TU-017](#tu-017) | Pipeline temp view read twice (EWS shape), tuning lab NJ-1 | 100k contracts, 30-day window + previous date | 1.97 s | 1.95 s (`localCheckpoint`) | none; **not applied** |
| [TU-018](#tu-018) | `NOT IN (sub-query)` (tuning lab NJ-2) | 400k current accounts × 1M transactions | 2.12 s (null-aware BroadcastHashJoin) | 1.59 s (`NOT EXISTS`, anti join) | −25 %; rule (no job uses `NOT IN`) |
| [TU-019](#tu-019) | `OR` in a join condition (tuning lab NJ-3) | 1,035 transactions × 2M dimension rows | 100.05 s (CartesianProduct) | 1.68 s (`UNION ALL` of two equi-joins) | ~60×; rule (no job has it) |
| [TU-020](#tu-020) | Self-join to the previous date over a date range (tuning lab NJ-4) | 100k contracts × 31 dates (3M rows) | 3.80 s | 1.78 s (`LAG()`) | 2.1×; rule (jobs compare 2 pruned dates only) |
| [TU-021](#tu-021) | Join then `COUNT(DISTINCT)` vs pre-aggregate the fact (agg_transaction_daily shape, NJ-5) | 1M transactions × 200k customers | 2.50 s | 3.90 s | **slower**; not applied |
| [TU-022](#tu-022) | Skewed `-1` key in a shuffle join (tuning lab NJ-6, 4 cores) | 1M rows, 50 % `-1`, 2M-row dimension, broadcast off | 1.09 s | 0.94 s (AQE skew thresholds) · 1.19 s (`-1` rows split out) | −14 % at best; not applied |

<a id="tu-001"></a>
### TU-001 · Skip the MERGE when nothing is new or changed (SCD1 / SCD2 / SCD3 / merge_upsert)

- **Problem:** a re-run of a dimension for a date already loaded found 0 new / changed rows but still ran the
  MERGE: Spark planned it, scanned the target and Iceberg committed an **empty snapshot** (`dim_party` went from
  8 to 11 snapshots after 3 re-runs).
- **Data:** `silver.base.dim_party` (20 customers, 40 SCD2 versions), `--cob-dt 2026-11-23`, 1 executor × 1 core.
- **Before → After:** 19.5 s → 13.6 s wall time per run (3 runs each); snapshots after 3 more re-runs: 11 → 11
  (no new commit). The gain is per date, so a full load over many unchanged dates saves it on every date.
- **Change:** `_materialize()` returns the row count of the MERGE source (already computed by `localCheckpoint()`);
  when it is 0 the pattern returns without MERGE and the runner prints `no new or changed rows, nothing written`.
  The patterns now return that count (0 = nothing written).
- **Where:** `jobs/common/load_patterns.py` (`_materialize`, `_no_changes`, `merge_upsert`, `scd1`, `scd2`, `scd3`),
  `jobs/silver/run_silver.py` (`write_target`).
- **Measured:** 2026-11-28, `spark-submit /home/spark/jobs/silver/run_silver.py --job silver__base__dim_party --cob-dt 2026-11-23`,
  wall time from the host, 3 runs before and 3 after.

<a id="tu-002"></a>
### TU-002 · Prefetch SFTP files (paramiko)

- **Problem:** paramiko reads a remote file one 32 KB block per network round trip.
- **Data:** `card_txn_20261123.csv` (1,574,146 bytes, 10,000 rows) on the SFTP server, LAN.
- **Before → After:** raw read 0.37 / 0.36 s → 0.11 / 0.13 s (2 runs each, same connection). Whole job
  `bronze__card__card_txn --cob-dt 2026-11-23`: 14.5 / 14.0 / 14.0 s → 11.5 / 11.5 / 13.0 s — this difference is
  larger than the read saving, so most of it is run-to-run noise; count on ~0.25 s per file (more for a full load
  over many files, or on a slower network).
- **Change:** `f.prefetch()` before `f.read()` (requests all blocks at once). More memory is not needed: the
  file was already read whole into memory.
- **Where:** `jobs/common/sftp.py` (`Sftp._read_file_bytes`).
- **Measured:** 2026-11-28, small Python timer in `spark-client-dungafk` + wall time of the job, 3 runs.

Profiling note (same day, no change made): in `bronze__card__card_txn` about 4 s is the executor start-up of the
first Spark action and ~2.8 s the session start; turning 10,000 rows into a DataFrame takes ~0.3 s warm
(`createDataFrame` from a Python list; pandas + Arrow was not faster at this size). The job time is dominated by
fixed Spark start-up, see [Baseline](#baseline).

<a id="tu-003"></a>
### TU-003 · Parallel JDBC read of big source reads (tuning lab TC-1)

- **Problem:** `Jdbc.read()` sends one query; Spark reads it with one task and one connection, whatever the size.
- **Data:** fake `perf.transaction` (same columns as `t24.transaction`), 2M rows per day × 5 days = 10M rows,
  1.3 GB in Postgres; written to `bronze.perf.transaction` with the real bronze write path (`bronze_bench.py`).
- **Before → After** (time inside the app, start-up excluded; median, runs in brackets):

  | Read | 1 query, 1 core | 1 query, 4 cores | range queries, 1 core | range queries, 4 cores |
  |---|---|---|---|---|
  | Full load, 10M rows | 30.7 s (33.4 / 28.1) | 29.4 s (31.9 / 26.9) | — | **16.5 s** (18.8 / 14.2), 8 queries |
  | One day, 2M rows | **8.5 s** (13.5 / 8.5 / 8.3) | 11.7 s (18.4 / 11.7 / 10.5) | 11.5 s (16.1 / 11.3 / 11.5) | 10.2 s (14.8 / 10.2 / 8.6), 4 queries |

  More cores alone do not help (one query = one task); splitting does, but only on big reads. The pre-test
  estimate (60–80 s per 2M-row day) was far too pessimistic: a day of 2M rows is already read in ~8.5 s.
- **Change:** `PARALLEL_READS` (`t24.transaction` → `transaction_id`) + `Jdbc._read_partitions()`: one
  MIN / MAX / COUNT query on the same window; when the job has `spark.cores.max` > 1 AND the read has ≥ 5M rows,
  the read becomes `ceil(rows / 1.25M)` (max 8) range queries (`partitionColumn` / `lowerBound` / `upperBound` /
  `numPartitions`). Otherwise exactly the old single query. Downside: up to 8 connections to the source at once,
  one extra COUNT query; only useful with `--conf spark.cores.max=4` on that job (Airflow does not pass it yet).
- **Where:** `jobs/common/jdbc.py` (`PARALLEL_READS`, `MIN_ROWS_TO_SPLIT`, `Jdbc.read`, `Jdbc._read_partitions`).
- **Measured:** 2026-12-05, `jobs/tuning/tc1_jdbc_parallel_read.py --variant before|after [--full]`, same date
  2026-10-01, 3 runs (day) / 2 runs (full load).

<a id="tu-004"></a>
### TU-004 · Big SFTP CSV files read by the executors, not parsed on the driver (tuning lab TC-2)

- **Problem:** `Sftp.read()` parsed the whole file into a Python list on the driver and called
  `spark.createDataFrame(list)`: the rows go through the driver JVM (512 MB) and are embedded in the tasks.
- **Data:** fake `/home/dungnn/perf/card_txn_20261001.csv`, 2,000,000 rows, 300.6 MB (same columns / format as the
  real `card_txn_*.csv`, `jobs/tuning/fake_data/fake_sftp_card_txn.py`), written to `bronze.perf.card_txn`.
- **Before → After** (time inside the app, median of 3, runs in brackets):
  - before, default resources (driver 512 MB): **`java.lang.OutOfMemoryError: Java heap space`** on the driver
    (stopped after 15 min with 0/2 tasks done);
  - before, `--conf spark.driver.memory=2g`: **fails** — `Serialized task 0:0 was 188724210 bytes, which exceeds
    max allowed: spark.rpc.message.maxSize (134217728 bytes)`;
  - before, driver 2 GB + `spark.rpc.message.maxSize=512`: 51.4 s (56.2 / 51.4 / 49.6);
  - after, default resources (1 core, driver 512 MB): **33.9 s** (37.8 / 33.9 / 33.8);
  - after, `spark.cores.max=4`: 29.8 s (38.9 / 29.8 / 28.9). Most of the time is the SFTP download of 300 MB.
  - Same result: Trino `count` + `checksum` of 8 columns on the partition are identical for both paths.
- **Change:** CSV files of ≥ 32 MB (`SPARK_CSV_MIN_BYTES`) are downloaded to a temp file (`sftp.get`), copied to
  MinIO `s3a://lakehouse/_staging/sftp/<domain>/<table>/<file>` (`FileUtil.copy`, temp file deleted) and read with
  `spark.read.csv` (header skipped, columns by position named from the normalized header, all strings, empty =
  NULL, all-empty rows dropped). Smaller files and Excel keep the old driver path (no behaviour change for today's
  1.5 MB files). Downside: the staged copy stays in MinIO until the next run of the same file overwrites it.
- **Where:** `jobs/common/sftp.py` (`SPARK_CSV_MIN_BYTES`, `STAGING_URI`, `Sftp._csv_header`,
  `Sftp._read_csv_with_spark`, `Sftp.read`).
- **Measured:** 2026-12-05, `jobs/tuning/tc2_sftp_big_csv.py --variant before|after`, cob_dt 2026-10-01, 3 runs.

<a id="tu-005"></a>
### TU-005 · SCD dimensions written merge-on-read (tuning lab TC-3)

- **Problem:** Iceberg tables are copy-on-write by default: a MERGE rewrites every data file holding a matched
  row. 1 % of keys changing per day are spread over all files, so the SCD2 MERGE rewrote the whole dimension.
- **Data:** fake `perf.account` 2M accounts → `bronze.perf.account` snapshots 2026-10-01 and 2026-10-02 (1 % =
  20,000 statuses changed) → `silver.perf.dim_account_cow` / `_mor`, both first loaded with 2026-10-01 (2M rows,
  154 MB, 1 file). Bench = the real `silver__base__dim_account` SQL + `load_patterns.scd2()` for 2026-10-02
  (40,000 MERGE rows: 20k versions closed + 20k inserted); table rolled back before every run; 1 core.
- **Before → After** (median of 3, runs in brackets):
  - MERGE, copy-on-write: 22.1 s (27.4 / 22.1 / 20.9) — table after: 4 files, the 2M rows rewritten;
  - MERGE, merge-on-read: **15.8 s** (20.9 / 15.8 / 15.5) — 1 new data file + 1 position-delete file;
  - read of the current versions (`COUNT(*) WHERE is_current`): 0.20 s → 0.34 s (delete file applied on read).
  The pre-test estimate (2–3 min → 30–50 s) was too high: the SCD2 steps before the MERGE (hash of 2M staged
  rows, join with the current versions) cost the same in both modes.
- **Change:** `SCD_TABLE_PROPERTIES` (`write.merge.mode` / `write.update.mode` / `write.delete.mode` =
  `merge-on-read`) used when scd1 / scd2 / scd3 create their table; the 4 existing SCD tables
  (`silver.base.dim_party`, `silver.base.dim_account`, `silver.pii.dim_party_identity`, `silver.pii.dim_contact`)
  were switched with `ALTER TABLE ... SET TBLPROPERTIES` (2026-12-05). Downside: readers (Spark, Trino) apply the
  delete files until compaction — run `jobs/tuning/iceberg_maintenance.py` on `silver.base` / `silver.pii` (TU-007).
- **Where:** `jobs/common/jdbc.py` (`SCD_TABLE_PROPERTIES`), `jobs/common/load_patterns.py` (`_create_if_missing`,
  `scd1`, `scd2`, `scd3`).
- **Measured:** 2026-12-05, `jobs/tuning/tc3_scd2_merge_on_read.py prepare`, then `bench --variant before|after`.

<a id="tu-006"></a>
### TU-006 · c360 reads the daily cashflow aggregate instead of 30 days of transactions (tuning lab TC-4)

- **Problem:** the `txn` CTE of `gold__c360__c360_customer_snapshot` joined `silver.base.fact_transaction` (30-day
  window) with `dim_party` for every date: each transaction day was read and aggregated 30 times.
- **Data:** `jobs/tuning/fake_data/fake_silver.py`: `silver.perf.dim_party` 200k customers,
  `silver.perf.fact_transaction` 1M rows/day × 35 days = 35M rows (941 MB), account / loan balances for the 5 bench
  dates, `gold.perf.agg_party_cashflow_daily` built by the real gold SQL (20M rows, 2.3 s per date, median —
  a cost its own daily job already pays). c360 for 2026-10-31 .. 11-04 (5 dates, 200k rows each), 1 core.
- **Before → After** (5 dates, median of 3, runs in brackets): 123.4 s (134.7 / 123.4 / 117.8) → **68.1 s**
  (80.8 / 68.1 / 67.2). `--variant compare`: the 1,000,000 rows of both variants are identical (EXCEPT ALL both
  ways = 0). The gain grows with the number of transactions per customer and day (here ~5, so the aggregate is
  still 57 % of the fact; with fewer, larger customers it is much smaller).
- **Change:** the `txn` CTE sums `gold.common.agg_party_cashflow_daily` (`txn_cnt`, `in_amount`, `out_amount`,
  `MAX(cob_dt)`) over the same window; `NULLIF(SUM(..), 0)` keeps the old NULL when a customer had no successful
  IN / OUT transaction (amounts are always > 0). `job_parents`: `silver__base__fact_transaction` →
  `gold__common__agg_party_cashflow_daily` (gold DAGs are not generated in Airflow_Banking yet, nothing to re-run).
  Downside: c360 now needs the cashflow job of the 30 previous days to have run.
- **Where:** `jobs/gold/c360/gold__c360__c360_customer_snapshot.yaml`.
- **Measured:** 2026-12-05, `jobs/tuning/tc4_c360_from_cashflow.py --variant before|after|compare`.

<a id="tu-007"></a>
### TU-007 · Iceberg maintenance: compaction, manifest rewrite, snapshot expiry, orphan files (tuning lab TC-5)

- **Problem:** every overwrite / MERGE / re-run / backfill adds files and a snapshot and nothing ever compacts
  them; readers then spend their time opening files and planning (merge-on-read tables, TU-005, also pile up
  delete files).
- **Data:** `silver.perf.small_files` (`jobs/tuning/tc5_small_files.py prepare`): 90 daily partitions × 20,000
  rows = 1.8M rows, written in 10 appends by 8 unsorted tasks → 7,200 files (~250 rows, 3 KB each), 10 snapshots.
- **Before → After** (median of 3, runs in brackets; Trino = REST API wall time, Spark = inside the app, 1 core):

  | Query | Before (7,200 files) | After (90 files) |
  |---|---|---|
  | Trino Q1 full aggregate by channel | 3.91 s (4.79 / 2.95 / 3.91) | **0.10 s** (0.15 / 0.10 / 0.08) |
  | Trino Q2 one month (30 partitions) | 0.40 s (0.67 / 0.39 / 0.40) | **0.07 s** (0.08 / 0.06 / 0.07) |
  | Spark Q1 full aggregate | 38.2 s (46.8 / 38.2 / 36.8) | **1.6 s** (3.1 / 1.6 / 1.4) |
  | Spark Q2 one month | 12.5 s (13.1 / 12.5 / 12.4) | **0.53 s** (0.75 / 0.53 / 0.52) |

  Maintenance itself: `rewrite_data_files` 42.2 s (7,200 → 90 files, 22.4 → 13.2 MB), `rewrite_manifests` 3.8 s;
  `expire_snapshots` then deleted the 7,200 old files, 120 manifests, 20 manifest lists (6.3 s).
- **Change:** new job `jobs/tuning/iceberg_maintenance.py` (`--tables` or `--namespace`): `rewrite_data_files`
  (target 128 MB, `delete-file-threshold=1` so merge-on-read deletes are applied), `rewrite_manifests`,
  `expire_snapshots` (default: older than 7 days, keep the last 5), `remove_orphan_files` (default: older than
  3 days, minimum 1). Not scheduled yet; on real tables run it only with the user's OK (expiry removes time travel).
  Errors met: KI-043 (`No FileSystem for scheme "s3"`); cut-off times must come from Spark, not from Python (the
  container is UTC, the Spark session +7 h: the first run expired nothing).
- **Where:** `jobs/tuning/iceberg_maintenance.py`, `conf/spark-defaults.conf` (`spark.hadoop.fs.s3.impl`).
- **Measured:** 2026-12-05, `jobs/tuning/tc5_small_files.py bench --variant before`, maintenance, `--variant after`.

<a id="tu-008"></a>
### TU-008 · Index on the incremental event column `txn_ts` (tuning lab TC-6)

- **Problem:** the bronze window `txn_ts >= DATE '{cob_dt}' AND txn_ts < DATE '{next_dt}'` runs in Postgres; with no
  index on `txn_ts` every daily run reads the whole table, and the cost grows with the history kept.
- **Data:** fake `perf.merchant_transaction`, 200k rows per day × 30 days = 6M rows (1.2 GB), rows inserted in time
  order like the real table; window = 2026-10-20 (200,000 rows). Written to `bronze.perf.merchant_transaction`.
- **Before → After** (median of 3, runs in brackets):
  - window query in Postgres (`EXPLAIN ANALYZE`): 186 ms Parallel Seq Scan (219 / 186 / 186) → **22 ms** Index Scan
    (31 / 22 / 20);
  - bronze read + write inside the app: 1.94 s (7.84 / 1.94 / 1.74) → **1.36 s** (6.81 / 1.36 / 1.27).
- **First try, kept as a lesson:** with rows in RANDOM time order (5M rows / 10 days, window 10 %), the index gave
  nothing (Bitmap Heap Scan 345–366 ms vs Seq Scan 335–348 ms; job 3.04 s → 2.86 s): every page holds rows of every
  day, so Postgres reads all pages anyway. An index on a time column helps when rows are stored roughly in time
  order and the window is a small part of the table.
- **Change:** `CREATE INDEX idx_merchant_transaction_txn_ts ON payment.merchant_transaction (txn_ts)` in
  `init-data/postgres/05_merchant_transaction.sql` (new volumes) and run once on the live database (2026-12-05).
  Downside: slightly slower inserts on the source and a little disk.
- **Where:** `init-data/postgres/05_merchant_transaction.sql`; live Postgres `payment` schema.
- **Measured:** 2026-12-05, `jobs/tuning/tc6_source_index.py --variant before|after --cob-dt 2026-10-20`, 3 runs.


<a id="tu-009"></a>
### TU-009 · Bucketed SCD dimension for the MERGE join (tuning lab SQL-1)

- **Problem:** the SCD2 MERGE joins the staged rows to the whole dimension; with files in random key order every
  file can hold a changed key, so the join shuffles both sides.
- **Data:** `silver.perf.dim_account_multi` (2M accounts, 8 files, random order) vs `silver.perf.dim_account_bucket`
  (same rows, `PARTITIONED BY (bucket(16, account_num))`, 16 files), merge-on-read; one SCD2 load with 1 % changed
  (the TC-3 load), table rolled back between runs. 1 core.
- **Before → After:** 20.54 s (20.86 / 20.37 / 20.54) → **17.11 s** (16.29 / 17.18 / 17.11) with the
  storage-partitioned join settings (`spark.sql.sources.v2.bucketing.enabled`,
  `spark.sql.iceberg.planning.preserve-data-grouping`, `spark.sql.requireAllClusterKeysForCoPartition=false`,
  `...pushPartValues.enabled`).
- **Not applied:** TU-010 (sorted files) gains more (−27 % vs −17 %) without changing the partition spec and
  without 16 tiny files per table on today's small dimensions. Re-check when a dimension reaches millions of rows.
- **Measured:** 2026-12-05, `jobs/tuning/sql_tuning.py bench --case sql1`, 3 runs after a warm-up.

<a id="tu-010"></a>
### TU-010 · SCD dimensions written sorted by the natural key (tuning lab SQL-2)

- **Problem:** written in random order, every data file of a dimension covers the whole key range: a MERGE matches
  rows in every file and a key lookup cannot skip any file by its min / max.
- **Data:** `silver.perf.dim_account_multi` (8 files, random) vs `silver.perf.dim_account_sorted` (same 2M rows,
  `WRITE ORDERED BY account_num`, 3 files); SCD2 load with 1 % changed, rolled back between runs; lookup =
  current rows of 10k keys (`account_num BETWEEN ...`). 1 core.
- **Before → After:** MERGE 22.25 s (22.25 / 22.30 / 22.08) → **16.26 s** (15.60 / 16.30 / 16.26); lookup 0.31 s
  (0.31 / 0.32 / 0.31) → **0.16 s** (0.15 / 0.16 / 0.16).
- **Change:** `load_patterns._create_if_missing(..., sort_by=keys)` runs `ALTER TABLE ... WRITE ORDERED BY <keys>`
  when scd1 / scd2 / scd3 create a table; the 7 existing SCD tables (`dim_account`, `dim_party`,
  `dim_loan_contract`, `dim_loan_product`, `fact_loan_application`, `pii.dim_contact`, `pii.dim_party_identity`) were
  altered once on 2026-12-05 (metadata only, no snapshot). Downside: every write adds a range shuffle + sort
  (nothing on today's small tables).
- **Where:** `jobs/common/load_patterns.py`; live silver tables.
- **Measured:** 2026-12-05, `jobs/tuning/sql_tuning.py bench --case sql2`, 3 runs after a warm-up.

<a id="tu-011"></a>
### TU-011 · "Latest date ≤ X" computed first and used as a literal (tuning lab SQL-3)

- **Problem:** `WITH d AS (SELECT MAX(cob_dt) ... WHERE cob_dt <= X) ... JOIN d ON b.cob_dt = d.x` compares the
  partition column with a value known only at run time: Spark reads every partition of the fact and filters
  after the join.
- **Data:** `silver.perf.fact_loan_hist`, 100k contracts × 60 dates (6M rows); X = 2026-10-15. 1 core.
- **Before → After:** 1.28 s (1.39 / 1.28 / 1.27) → **0.22 s** (0.22 / 0.21 / 0.23), same result (100,000 rows,
  same sums).
- **Change:** gold YAML `source.lookups` (`<name>: <SQL returning one value>`); `run_gold.py` runs each lookup once
  per date and replaces `{lookup.<name>}` by `DATE '...'` (or `CAST(NULL AS DATE)` when there is no value). Used
  by `gold__c360__c360_customer_snapshot` (`loan_as_of_dt`), `gold__credit__credit_ews_snapshot` (`prev_cob_dt`)
  and `gold__credit__rpt_debt_group_transition` (`prev_as_of_dt`). Real tables re-run: identical checksums.
- **Where:** `jobs/gold/run_gold.py`; the three YAMLs.
- **Measured:** 2026-12-05, `jobs/tuning/sql_tuning.py bench --case sql3`, 3 runs after a warm-up.

<a id="tu-012"></a>
### TU-012 · Highest surrogate key read from Iceberg metadata (tuning lab SQL-4)

- **Problem:** every SCD load numbers new keys from `SELECT MAX(sk) FROM <dim>`: a full scan of the dimension (and,
  on merge-on-read tables, of its delete files).
- **Data:** `silver.perf.dim_account_mor` after one SCD2 MERGE (2M rows + delete files). 1 core.
- **Before → After:** `MAX(account_sk)` 0.33 s (0.33 / 0.35 / 0.32) → **0.12 s** (0.12 / 0.12 / 0.12) with
  `MAX(readable_metrics.account_sk.upper_bound) FROM <dim>.files`. Also measured, not applied: `MAX(valid_from)`
  0.14 → 0.10 s; "has rows on a date" by `LIMIT 1` vs the `partitions` table 0.08 → 0.08 s (no gain).
- **Change:** `load_patterns._max_sk` reads the upper bound of the data files (`content = 0`); falls back to the
  scan when a file has no bound. The bound is never below the real maximum (rows deleted by a delete file can only
  leave a gap, never a re-used key). Real dims: metadata = scan (200 / 20 / 30).
- **Where:** `jobs/common/load_patterns.py`.
- **Measured:** 2026-12-05, `jobs/tuning/sql_tuning.py bench --case sql4`, 3 runs after a warm-up.

<a id="tu-013"></a>
### TU-013 · SCD2 dimension cut to the load date before the join (tuning lab SQL-5)

- **Problem:** `LEFT JOIN dim a ON a.key = b.key AND b.cob_dt BETWEEN a.valid_from AND a.valid_to` joins every fact
  row to every version of its key, then drops the versions not valid on the date.
- **Data:** `silver.perf.fact_transaction` one day (1M rows) × `silver.perf.dim_account_hist` (400k accounts × 5
  versions = 2M rows). 1 core.
- **Before → After:** 2.06 s (2.18 / 2.03 / 2.06) → **1.45 s** (1.45 / 1.46 / 1.43), same result.
- **Change:** silver jobs load one date at a time, so the dimension is filtered first:
  `LEFT JOIN (SELECT * FROM dim WHERE DATE '{cob_dt}' BETWEEN valid_from AND valid_to) a ON a.key = b.key`.
  Applied to `fact_transaction`, `fact_account_balance`, `fact_loan_balance` (step1) and `fact_repayment`; not to
  `fact_loan_application` (joins on `application_date`, not the load date). Real tables re-run: identical checksums.
- **Where:** the four `jobs/silver/base/silver__base__fact_*.yaml`.
- **Measured:** 2026-12-05, `jobs/tuning/sql_tuning.py bench --case sql5`, 3 runs after a warm-up.

<a id="tu-014"></a>
### TU-014 · `BROADCAST` hint on a small dimension (tuning lab SQL-6) — no gain

- **Data:** 1M facts of one day joined to `silver.perf.dim_party` (200k rows), grouped by customer × channel.
- **Before → After:** 1.27 s (1.46 / 1.27 / 1.25) → 1.20 s (1.20 / 1.22 / 1.16). Both plans are already
  `BroadcastHashJoin`: Spark broadcasts the dimension by itself (under `autoBroadcastJoinThreshold`).
- **Not applied.** Useful only when Spark has no size statistics for a side (e.g. a temp view built from a big
  join) and picks a SortMergeJoin.
- **Measured:** 2026-12-05, `jobs/tuning/sql_tuning.py bench --case sql6`.

<a id="tu-015"></a>
### TU-015 · De-duplicate SCD staging only when keys repeat (tuning lab SQL-7) — not worth it

- **Data:** the TC-3 SCD2 load into `silver.perf.dim_account_mor` (2M accounts), rolled back between runs.
- **Before → After:** 15.36 s (15.36 / 15.36 / 15.89) → 14.98 s (14.98 / 14.90 / 15.23): −3 %, inside the noise;
  the extra `COUNT(*)` vs `COUNT(DISTINCT key)` pass eats most of what the skipped window saves.
- **Kept off:** `load_patterns.DEDUP_ONLY_IF_DUPLICATES = False` (the flag stays for the benchmark).
- **Measured:** 2026-12-05, `jobs/tuning/sql_tuning.py bench --case sql7`.

<a id="tu-016"></a>
### TU-016 · Filter the partition column with a plain range, not a function (tuning lab SQL-8) — rule

- **Data:** `silver.perf.fact_transaction`, 35 dates (2026-10-01..11-04), October = 31 partitions, 31M rows; every
  form returns the same count and sum. 1 core for Spark.
- **Before → After:**
  - Spark: `date_format(cob_dt, 'yyyy-MM') = '2026-10'` 6.81 s, `trunc(cob_dt, 'MM') = ...` 2.12 s,
    `year(cob_dt) = 2026 AND month(cob_dt) = 10` 1.90 s → **range** `cob_dt >= DATE '2026-10-01' AND
    cob_dt < DATE '2026-11-01'` **1.53 s**;
  - Trino: `date_trunc` 0.45 s, `year/month` 0.25 s, `format_datetime` 0.25 s, range 0.24 s — Trino prunes the
    partitions for all of them.
- **Change:** rule only — in Spark jobs filter `cob_dt` with `=` or a range, never wrap it in a function. Checked
  2026-12-05: no job under `jobs/` does it.
- **Measured:** 2026-12-05, `jobs/tuning/sql_tuning.py bench --case sql8`, 3 runs.


<a id="tu-017"></a>
### TU-017 · Materialize a pipeline view that is read twice (tuning lab NJ-1) — no gain

- **Problem tested:** in `gold__credit__credit_ews_snapshot` the view `tmp_ews_metrics` (fact + 30-day history +
  previous date) is read by step2 and again by the final SQL; Spark plans each read from scratch.
- **Data:** `silver.perf.fact_loan_hist` (100k contracts × 60 dates), same 4-step shape as EWS with 5 metrics and an
  inline rule table, as of 2026-10-30. 1 core.
- **Before → After:** 1.97 s (2.07 / 1.80 / 1.97) → 1.95 s (2.37 / 1.95 / 1.80) with `localCheckpoint()` on the
  view; same result. Computing the view once saves about what the checkpoint itself costs (likely reason: Spark
  re-uses the shared sub-plan's shuffle within one query; the plan was not inspected).
- **Not applied.** Re-check only if a pipeline view becomes expensive and is read by several steps.
- **Measured:** 2026-12-05, `jobs/tuning/sql_tuning.py bench --case nj1`, 3 runs after a warm-up.

<a id="tu-018"></a>
### TU-018 · `NOT EXISTS` instead of `NOT IN (sub-query)` (tuning lab NJ-2) — rule

- **Data:** current rows of `silver.perf.dim_account_hist` (400k) without a transaction on 2026-11-04
  (`silver.perf.fact_transaction`, 1M rows); both forms return 33,048. 1 core.
- **Before → After:** 2.12 s (1.80 / 2.12 / 2.58) → **1.59 s** (1.96 / 1.55 / 1.59). Spark 3.5 already turns this
  single-column `NOT IN` into a null-aware BroadcastHashJoin (not a nested-loop join), so the gap is small here;
  `NOT IN` with several columns or a big sub-query falls back to BroadcastNestedLoopJoin.
- **Rule:** write anti joins as `NOT EXISTS` / `LEFT ANTI JOIN`. Note `NOT IN` returns nothing when the sub-query has
  a NULL — the two forms only agree when the column has no NULLs. No job uses `NOT IN` today.
- **Measured:** 2026-12-05, `jobs/tuning/sql_tuning.py bench --case nj2`.

<a id="tu-019"></a>
### TU-019 · No `OR` in a join condition: `UNION ALL` of equi-joins (tuning lab NJ-3) — rule

- **Problem:** `JOIN dim a ON a.account_num = t.account_num OR a.account_sk = t.account_sk` has no single equality
  key, so Spark can only compare every row with every row (CartesianProduct / nested loop).
- **Data:** 1,035 transactions of 2026-11-04 (`pmod(hash(transaction_id), 1000) = 0`) × `silver.perf.dim_account_hist`
  (2M rows); both forms return 5,706 rows with the same sum. 1 core.
- **Before → After:** 100.05 s (99.47 / 100.05 / 100.09) → **1.68 s** (1.77 / 1.68 / 1.64): ~60×, and the gap grows
  with both sides.
- **Rule:** split it into one equi-join per branch: `... ON a.k1 = t.k1 UNION ALL ... ON a.k2 = t.k2 WHERE NOT
  (a.k1 <=> t.k1)` (the second branch skips pairs the first one already returned). No job has an `OR` join today.
- **Measured:** 2026-12-05, `jobs/tuning/sql_tuning.py bench --case nj3` (first run used a sample that was empty on
  this date: re-run with the hash sample).

<a id="tu-020"></a>
### TU-020 · `LAG()` instead of a self-join to the previous date (tuning lab NJ-4) — rule

- **Data:** `silver.perf.fact_loan_hist`, change of days past due vs the previous date for every date of October
  (3M rows, reads 2026-09-30..10-30). Same counts and sums. 1 core.
- **Before → After:** self-join `ON p.contract_id = f.contract_id AND p.cob_dt = date_sub(f.cob_dt, 1)` 3.80 s
  (3.80 / 3.81 / 3.79) → **1.78 s** (1.78 / 1.78 / 1.75) with `LAG(days_past_due) OVER (PARTITION BY contract_id
  ORDER BY cob_dt)`: one scan and one shuffle instead of two.
- **Rule:** over a range of dates use `LAG` / `LEAD`. The current jobs (EWS, debt transition) compare only two dates,
  each pruned to one partition by a `{lookup.*}` literal (TU-011), so they stay as they are. `LAG` takes the
  previous ROW, not the previous calendar day: use it only when every date is present.
- **Measured:** 2026-12-05, `jobs/tuning/sql_tuning.py bench --case nj4`.

<a id="tu-021"></a>
### TU-021 · Pre-aggregate the fact before the dimension join (tuning lab NJ-5) — slower

- **Data:** the `gold__common__agg_transaction_daily` query (`fact_transaction LEFT JOIN dim_party`, group by channel
  / type / status / direction with `COUNT(DISTINCT customer_id)`) on 1M fake transactions × 200k customers; same 48
  result rows. 1 core.
- **Before → After:** 2.50 s (2.50 / 2.61 / 2.44) → 3.90 s (3.93 / 3.90 / 3.88). The pre-aggregation has to keep
  `party_sk` in its key, (1M transactions spread over ~400k accounts / 200k customers per day), so it shrinks the rows little and adds a shuffle; the dimension is
  broadcast anyway.
- **Not applied.** Pre-aggregation pays off only when it shrinks the rows a lot before a shuffle join.
- **Measured:** 2026-12-05, `jobs/tuning/sql_tuning.py bench --case nj5`.

<a id="tu-022"></a>
### TU-022 · Skewed `-1` (unknown member) key in a shuffle join (tuning lab NJ-6) — small gain

- **Data:** `silver.perf.fact_txn_skew` (`sql_tuning.py prepare-nj`): 1M transactions, 500k of them with
  `account_sk = -1`, joined to `silver.perf.dim_account_hist` (2M rows) with broadcast switched off (as for a big
  dimension), 16 shuffle partitions, **4 cores**. All forms return the same counts and sum.
- **Before → After:** as is (AQE defaults) 1.09 s (1.09 / 2.58 / 1.01) → AQE skew join with low thresholds
  (`skewedPartitionThresholdInBytes=4m`, `skewedPartitionFactor=2`, advisory 4m) **0.94 s** (0.97 / 0.94 / 0.92);
  `-1` rows kept out of the join (`UNION ALL`) 1.19 s (1.29 / 1.19 / 1.13).
- **Not applied:** −14 % at this size; real facts are tiny and their dimensions are broadcast. When a fact gets big
  with many unknown keys, lower the AQE skew thresholds first (no SQL change).
- **Measured:** 2026-12-05, `spark-submit --conf spark.cores.max=4 jobs/tuning/sql_tuning.py bench --case nj6`.

---

<a id="ideas-for-later"></a>
## Ideas for later

Not applied and **not measured** — candidates for when data gets big. Measure before and after before keeping one.

| Idea | When it helps | How |
|---|---|---|
| Pass more cores to heavy jobs from Airflow | Big full loads of `t24.transaction` (TU-003 only helps with > 1 core) | `--conf spark.cores.max=4` for chosen jobs in the Airflow_Banking DAG generator |
| Schedule `iceberg_maintenance.py` | Every layer, weekly; after big backfills; merge-on-read SCD tables (TU-005) | Airflow task per catalog: `--namespace bronze.<domain>` / `silver.base` / `gold.common` ... |
| Bigger JDBC fetch size | Many rows over the network | `fetchsize` 5,000 → 10,000–50,000 (more memory per task) |
| Shuffle partitions | Joins / aggregations in silver and gold | `spark.sql.shuffle.partitions` (4 now) sized to data volume |
| Run a domain in one Spark app | Many small tables: saves ~6.5 s start-up per table | One session loops over the tables — trade-off: tables are no longer separate Airflow tasks |
| Executor memory | OOM or heavy spilling to disk | `spark.executor.memory` / `memoryOverhead` (768m + 256m now), within the worker limit |

Applied and measured (moved to the log above): parallel JDBC read (TU-003), more cores per job (TU-003), index
on the event column (TU-008), fewer small files (TU-007), SQL cases SQL-1 … SQL-8 (TU-009 … TU-016), nested-join cases NJ-1 … NJ-6 (TU-017 … TU-022).

---

<a id="add-an-entry"></a>
## Add an entry

1. Measure **before** (see [How to measure](#how-to-measure)), apply the change, measure **after** the same way.
2. Add a line to the table in [Optimization log](#optimization-log) and a block below it:

```markdown
### TU-0xx · <short title>

- **Problem:** <what was slow, e.g. ingest_transaction takes 25 min for one day>
- **Data:** <rows / size, dates, Spark resources used>
- **Before → After:** <25 min → 4 min (about 6× faster)>
- **Change:** <what was changed, e.g. parallel JDBC read on transaction_id, numPartitions=8>
- **Where:** <files / settings>
- **Measured:** <date, command, number of runs>
```

3. If the change has a downside (more memory, more connections to Postgres...), say so in **Change**.
