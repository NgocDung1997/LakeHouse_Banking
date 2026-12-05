"""
run_silver.py — generic runner for YAML-defined silver jobs (jobs/silver/<namespace>/silver__<namespace>__<table>.yaml).

Each silver table is described by ONE YAML file (job_description, source, target). This runner:
    1. loads and validates the YAML (structure, job_code == file name, write_mode and its options) BEFORE starting Spark,
    2. resolves the business dates to run (--cob-dt, --from-dt/--to-dt, or full load from source.main_table),
    3. scd2 with a first date OLDER than the newest version (back-dated correction): rebuilds the history from that
       date on in one MERGE (load_patterns.scd2_replay, every bronze date up to the newest load), instead of failing.
       Otherwise, for each date, skips if source.main_table has no rows on cob_dt, runs optional source.pipeline temp views in
       numeric order (step1, step2, ...), runs source.sql into temp view src_<table>, and writes to target.target_table
       using the configured target.write_mode (overwrite_partitions, append, scd1, scd2, scd3).

Placeholders supported in SQL (never printed after PII replacement — keys are inside the SQL):
    {cob_dt}                     YYYY-MM-DD business date being loaded
    {next_dt}                    cob_dt + 1 day
    {from_dt} / {to_dt}          first / last date of one run, only with source.date_range: true (see below)
    {pii.<function>(<column>)}   Spark SQL expression from jobs/common/pii.py
                                 (encrypt, keyed_hash, mask, mask_phone, mask_email, mask_name)

source.date_range: true (overwrite_partitions only): the SQL reads the dates {from_dt} .. {to_dt} at once instead of
one date per run. A daily run has from_dt = to_dt = cob_dt; --from-dt/--to-dt or a full load runs the SQL once per
block of up to 31 dates that have rows in main_table and replaces those partitions in one commit. 30 dates of 200k
transactions: 43.8 s -> 22.3 s (tuning BD-2, TU-024).

Run (inside spark-client-dungafk):
    spark-submit /home/spark/jobs/silver/run_silver.py --job silver__base__dim_party [--cob-dt YYYY-MM-DD | --from-dt D1 --to-dt D2]
    spark-submit /home/spark/jobs/silver/run_silver.py --config /home/spark/jobs/silver/base/silver__base__dim_party.yaml ...
"""
import os
import re
import sys
from datetime import date, timedelta
from functools import reduce
from typing import Any, Dict, Optional, Tuple

SILVER_DIR = os.path.dirname(os.path.abspath(__file__))   # jobs/silver
JOBS_DIR = os.path.dirname(SILVER_DIR)                    # jobs
sys.path.insert(0, JOBS_DIR)
from common import pii  # noqa: E402
from common.dates import cob_dates, run_stamp  # noqa: E402
from common.load_patterns import (  # noqa: E402
    append, last_commit_summary, overwrite_where, scd1, scd2, scd2_latest_version, scd2_replay, scd3, source_dates,
)
from common.yaml_job import (  # noqa: E402
    PLACEHOLDER_RE, RANGE_PLACEHOLDERS, build_views, check_range_sql, date_chunks, dates_with_rows, has_rows,
    load_job, ordered_steps, parse_args, validate_common,
)

# Allowed target.write_mode values and their (required_options, optional_options)
WRITE_MODES: Dict[str, Tuple[Tuple[str, ...], Tuple[str, ...]]] = {
    "overwrite_partitions": ((), ("partition_by",)),
    "append": ((), ("partition_by",)),
    "scd1": (("keys",), ("sk_col", "hash_cols", "dedup_order")),
    "scd2": (("keys", "sk_col"), ("hash_cols", "dedup_order")),
    "scd3": (("keys", "scd3_cols"), ("sk_col", "compare", "hash_cols", "dedup_order")),
}

ALLOWED_PII_FUNCTIONS = {"encrypt", "keyed_hash", "mask", "mask_phone", "mask_email", "mask_name"}
_PII_PLACEHOLDER_RE = re.compile(r"\{pii\.(\w+)\((\w+)\)\}")
_DATE_PLACEHOLDERS = ("cob_dt", "next_dt")


# ============================================================================ validation (runs before Spark starts)
def validate(cfg: Dict[str, Any], path: str) -> None:
    """Shared checks (common/yaml_job.py) + the silver write modes and their options. Raises ValueError."""
    validate_common(cfg, path, source_keys=("type", "main_table", "date_range", "pipeline", "sql"))
    tgt = cfg["target"]
    write_mode = tgt.get("write_mode")
    if write_mode not in WRITE_MODES:
        raise ValueError(f"unknown target.write_mode {write_mode!r}; allowed: {sorted(WRITE_MODES)}")
    check_range_sql(cfg["source"], write_mode)
    required_opts, optional_opts = WRITE_MODES[write_mode]
    option_keys = set(tgt.keys()) - {"type", "target_table", "write_mode"}
    missing_opts = [opt for opt in required_opts if opt not in option_keys or tgt.get(opt) is None]
    unknown_opts = sorted(option_keys - set(required_opts) - set(optional_opts))
    if missing_opts:
        raise ValueError(f"write_mode {write_mode!r} missing required option(s): {missing_opts}")
    if unknown_opts:
        raise ValueError(f"write_mode {write_mode!r} does not accept option(s): {unknown_opts}")

    for list_opt in ("keys", "scd3_cols", "hash_cols", "partition_by"):
        if list_opt in tgt and tgt[list_opt] is not None and not isinstance(tgt[list_opt], list):
            raise ValueError(f"target.{list_opt} must be a list")
    if "compare" in tgt and tgt["compare"] is not None and not isinstance(tgt["compare"], dict):
        raise ValueError("target.compare must be a mapping")


# ============================================================================ SQL placeholder rendering
def render(sql: str, cob_dt: date, last_dt: Optional[date] = None) -> str:
    """Replace {cob_dt}, {next_dt}, {from_dt} (= cob_dt), {to_dt} (= last_dt, default cob_dt) and
    {pii.<fn>(<col>)} placeholders in `sql`.

    1. Unknown placeholders are checked on the original YAML SQL BEFORE any replacement (so PII keys are never
       scanned or leaked in error messages). Only name-like {name} / {dotted.name} / {pii.fn(col)} count as
       placeholders; other braces (e.g. regex quantifiers like {10} or {3,5}) are kept as plain SQL.
    2. Date placeholders ({cob_dt}, {next_dt}) are substituted via str.replace (never str.format).
    3. PII placeholders are substituted via _PII_PLACEHOLDER_RE (unknown PII functions raise ValueError).
    NEVER print the returned SQL (it contains PII keys).
    """
    # 1. Validate placeholders on the original YAML text (before PII keys enter the SQL)
    unknown = [m.group(0) for m in PLACEHOLDER_RE.finditer(sql)
               if m.group(1) not in _DATE_PLACEHOLDERS + RANGE_PLACEHOLDERS and not m.group(1).startswith("pii.")]
    if unknown:
        raise ValueError(f"unknown placeholder(s) in SQL: {unknown}")

    # 2. Replace date placeholders
    next_dt = cob_dt + timedelta(days=1)
    rendered = (sql.replace("{cob_dt}", cob_dt.isoformat()).replace("{next_dt}", next_dt.isoformat())
                   .replace("{from_dt}", cob_dt.isoformat()).replace("{to_dt}", (last_dt or cob_dt).isoformat()))

    # 3. Replace PII placeholders (no post-replacement scan — keys may contain braces)
    def _replace_pii(match: re.Match) -> str:
        fn_name, col_name = match.group(1), match.group(2)
        if fn_name not in ALLOWED_PII_FUNCTIONS:
            raise ValueError(f"unknown PII function {fn_name!r} in placeholder {match.group(0)!r}; "
                             f"allowed: {sorted(ALLOWED_PII_FUNCTIONS)}")
        return getattr(pii, fn_name)(col_name)

    return _PII_PLACEHOLDER_RE.sub(_replace_pii, rendered)


# ============================================================================ write-mode dispatch
def write_target(spark, write_mode: str, view: str, target: Dict[str, Any], cob_dt: date,
                 batch_id: str) -> Optional[int]:
    """Call the load_patterns function matching target.write_mode. Returns the rows sent to the MERGE for scd1/2/3
    (0 = nothing changed, nothing written), None for overwrite_partitions / append."""
    target_table = target["target_table"]
    if write_mode == "overwrite_partitions":
        partition_by = target.get("partition_by") or ["cob_dt"]
        overwrite_where(spark, view, target_table, f"cob_dt = DATE '{cob_dt}'", batch_id, partition_by=partition_by)
        return None
    if write_mode == "append":
        append(spark, view, target_table, batch_id, partition_by=target.get("partition_by"))
        return None
    if write_mode == "scd1":
        return scd1(spark, view, target_table, target["keys"], batch_id,
             sk_col=target.get("sk_col"), hash_cols=target.get("hash_cols"), dedup_order=target.get("dedup_order"))
    if write_mode == "scd2":
        return scd2(spark, view, target_table, target["keys"], target["sk_col"], cob_dt, batch_id,
             hash_cols=target.get("hash_cols"), dedup_order=target.get("dedup_order"))
    if write_mode == "scd3":
        return scd3(spark, view, target_table, target["keys"], target["scd3_cols"], cob_dt, batch_id,
             sk_col=target.get("sk_col"), compare=target.get("compare"),
             hash_cols=target.get("hash_cols"), dedup_order=target.get("dedup_order"))
    raise ValueError(f"unsupported write_mode: {write_mode!r}")


# ============================================================================ main
def main() -> int:
    # 1–2. Parse CLI and validate YAML BEFORE starting Spark
    args = parse_args("silver", "silver__base__dim_party")
    try:
        cfg, path = load_job(args, SILVER_DIR)
        validate(cfg, path)
    except Exception as exc:
        print(f"✘ {exc}")
        return 2

    job_code = cfg["job_description"]["job_code"]
    src = cfg["source"]
    tgt = cfg["target"]
    main_table = src["main_table"]
    target_table = tgt["target_table"]
    write_mode = tgt["write_mode"]
    table_name = target_table.rsplit(".", 1)[-1]
    view = f"src_{table_name}"
    steps = ordered_steps(src.get("pipeline"))

    # 3–4. Start Spark and build batch_id (one per run)
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName(job_code).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    batch_id = f"{table_name}_{run_stamp()}"
    print(f"▶ {main_table} ({write_mode}) → {target_table}")

    try:
        # 5. Dates to load: CLI dates, or full load from main_table (SCD2 starts from its latest version)
        dates = cob_dates(args)
        if not dates:
            start = scd2_latest_version(spark, target_table) if write_mode == "scd2" else None
            dates = source_dates(spark, main_table, start)

        # 6a. SCD2 back-dated load (first date older than the newest version): rebuild the history from that date
        #     on with ONE MERGE over every bronze date up to the newest load (tuning BD-4, TU-026)
        if write_mode == "scd2" and cob_dates(args):
            latest = scd2_latest_version(spark, target_table)
            if latest and dates[0] < latest:
                last_load = spark.sql(f"SELECT MAX(cob_dt) FROM {target_table}").first()[0]
                upper = max(dates[-1], last_load)
                replay = [d for d in source_dates(spark, main_table, dates[0]) if d <= upper]
                print(f"  ↺ back-dated SCD2: {dates[0]} is older than the newest version ({latest}); replaying "
                      f"{len(replay)} bronze dates {replay[0]} .. {replay[-1]} in one MERGE")
                frames = []
                for d in replay:
                    build_views(spark, steps, src["sql"], view, render, d)
                    frames.append(spark.table(view))
                reduce(lambda x, y: x.unionByName(y), frames).createOrReplaceTempView(view)
                rows = scd2_replay(spark, view, target_table, tgt["keys"], tgt["sk_col"], dates[0], batch_id,
                                   hash_cols=tgt.get("hash_cols"), dedup_order=tgt.get("dedup_order"))
                print(f"  ✔ [{replay[0]} .. {replay[-1]}] "
                      f"{last_commit_summary(spark, target_table) if rows else 'no new or changed rows, nothing written'}")
                return 0

        # 6b. Range job: one SQL run + one commit per block of dates that have rows in main_table
        if src.get("date_range"):
            present = dates_with_rows(spark, main_table, dates)
            for skipped in sorted(set(dates) - set(present)):
                print(f"  – [{skipped}] no rows in {main_table}, skipped")
            for block in date_chunks(present):
                first, last = block[0], block[-1]
                build_views(spark, steps, src["sql"], view, lambda s, d: render(s, first, last), first)
                in_list = ", ".join(f"DATE '{d}'" for d in block)
                overwrite_where(spark, view, target_table, f"cob_dt IN ({in_list})", batch_id,
                                partition_by=tgt.get("partition_by") or ["cob_dt"])
                print(f"  ✔ [{first} .. {last}, {len(block)} dates] {last_commit_summary(spark, target_table)}")
            return 0

        # 6c. Run pipeline steps + final SQL + write_mode for each date
        for cob_dt in dates:
            if not has_rows(spark, main_table, f"cob_dt = DATE '{cob_dt}'"):
                print(f"  – [{cob_dt}] no rows in {main_table}, skipped")
                continue
            build_views(spark, steps, src["sql"], view, render, cob_dt)
            if write_target(spark, write_mode, view, tgt, cob_dt, batch_id) == 0:
                print(f"  ✔ [{cob_dt}] no new or changed rows, nothing written")
            else:
                print(f"  ✔ [{cob_dt}] {last_commit_summary(spark, target_table)}")
        return 0
    except Exception as exc:   # stop at the first failing date (scd2 requires chronological order)
        print(f"  ✘ {exc}")
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
