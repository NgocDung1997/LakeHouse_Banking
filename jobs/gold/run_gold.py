"""
run_gold.py — generic runner for YAML-defined gold jobs (jobs/gold/<namespace>/gold__<namespace>__<table>.yaml).

Each gold table is described by ONE YAML file (job_description, source, target). This runner:
    1. loads and validates the YAML BEFORE starting Spark (structure, job_code == file name, period daily/monthly,
       write_mode == overwrite_partitions, partition_by == [cob_dt] or [snapshot_month], main_table in silver/gold,
       target_table in gold, layer rule G2: gold must never read bronze, placeholders),
    2. resolves the business dates (daily) or months (monthly) to run (--cob-dt, --from-dt/--to-dt, or full load from
       source.main_table),
    3. for each date / month, runs optional source.pipeline temp views in numeric order (step1, step2, ...), runs
       source.sql into temp view src_<table>, and writes to target.target_table using overwrite_where.

Placeholders supported in SQL (never str.format; checked before replacement; {pii.*} is forbidden in gold):
    {cob_dt}          YYYY-MM-DD as-of date (daily: date being loaded; monthly: MAX(cob_dt) of main_table in month)
    {next_dt}         cob_dt + 1 day
    {month_start}     first day of the month of cob_dt
    {month_end}       last day of the month of cob_dt
    {prev_month_end}  last day of the previous month (month_start - 1 day)
    {lookup.<name>}   value of source.lookups.<name>, computed ONCE per date before the SQL runs, as a literal:
                      DATE 'yyyy-mm-dd' / number / CAST(NULL AS DATE) when the lookup returns no value

source.lookups (optional) = <name>: <SQL returning one row, one column>, e.g.
    lookups:
      loan_as_of_dt: SELECT MAX(cob_dt) FROM silver.base.fact_loan_balance WHERE cob_dt <= DATE '{cob_dt}'
    ... WHERE b.cob_dt = {lookup.loan_as_of_dt}
Why (tuning SQL-3, docs/known_issues.md TU-011): `JOIN (SELECT MAX(cob_dt) ...) ON b.cob_dt = d.x` is a join on a
value Spark only knows at run time, so it scans EVERY partition of the fact; a literal lets Iceberg prune to one
partition (6M rows / 60 dates: 1.28 s -> 0.22 s).

Run (inside spark-client-dungafk):
    spark-submit /home/spark/jobs/gold/run_gold.py --job gold__credit__credit_ews_snapshot [--cob-dt YYYY-MM-DD | --from-dt D1 --to-dt D2]
    spark-submit /home/spark/jobs/gold/run_gold.py --config /home/spark/jobs/gold/credit/gold__credit__credit_ews_snapshot.yaml ...
"""
import calendar
import os
import re
import sys
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any, Dict, Optional, Tuple

GOLD_DIR = os.path.dirname(os.path.abspath(__file__))   # jobs/gold
JOBS_DIR = os.path.dirname(GOLD_DIR)                    # jobs
sys.path.insert(0, JOBS_DIR)
from common.dates import cob_dates, run_stamp  # noqa: E402
from common.load_patterns import last_commit_summary, overwrite_where, source_dates  # noqa: E402
from common.yaml_job import (  # noqa: E402
    PLACEHOLDER_RE, build_views, has_rows, load_job, ordered_steps, parse_args, validate_common,
)

ALLOWED_PERIODS = ("daily", "monthly")
ALLOWED_PLACEHOLDERS = ("cob_dt", "next_dt", "month_start", "month_end", "prev_month_end")
LOOKUP_PREFIX = "lookup."
_BRONZE_REF_RE = re.compile(r"\bbronze\.", re.IGNORECASE)


# ============================================================================ validation (runs before Spark starts)
def _check_sql_rules(sql: str, where: str) -> None:
    """Enforce layer rule G2 (no bronze references) and allowed placeholders on a SQL snippet."""
    if _BRONZE_REF_RE.search(sql):
        raise ValueError(f"gold must not read bronze (found 'bronze.' in {where})")
    for match in PLACEHOLDER_RE.finditer(sql):
        name = match.group(1)
        if name.startswith("pii."):
            raise ValueError(f"PII placeholder {match.group(0)!r} is not allowed in gold ({where})")
        if name.startswith(LOOKUP_PREFIX):
            continue   # checked against source.lookups in validate()
        if name not in ALLOWED_PLACEHOLDERS:
            raise ValueError(f"unknown placeholder {match.group(0)!r} in {where}; "
                             f"allowed: {list(ALLOWED_PLACEHOLDERS)} + {{lookup.<name>}}")


def validate(cfg: Dict[str, Any], path: str) -> None:
    """Shared checks (common/yaml_job.py) + the gold rules: main_table in silver / gold, period daily / monthly,
    target in gold, write_mode overwrite_partitions, partition_by matching the period. Raises ValueError."""
    validate_common(cfg, path, source_keys=("type", "main_table", "period", "lookups", "pipeline", "sql"),
                    check_sql=_check_sql_rules)
    src, tgt = cfg["source"], cfg["target"]
    _validate_lookups(src)
    main_table = src["main_table"]
    if len(main_table.split(".")) != 3:
        raise ValueError(f"source.main_table must be '<catalog>.<namespace>.<table>', got {main_table!r}")
    if not (main_table.startswith("silver.") or main_table.startswith("gold.")):
        raise ValueError(f"gold must not read bronze: source.main_table must start with 'silver.' or 'gold.' "
                         f"(got {main_table!r})")
    period = src.get("period")
    if period not in ALLOWED_PERIODS:
        raise ValueError(f"source.period must be one of {list(ALLOWED_PERIODS)}, got {period!r}")

    extra_tgt = sorted(set(tgt.keys()) - {"type", "target_table", "write_mode", "partition_by"})
    if extra_tgt:
        raise ValueError(f"unknown key(s) in target: {extra_tgt}")
    if not tgt["target_table"].startswith("gold."):
        raise ValueError(f"target.target_table must be 'gold.<namespace>.<table>', got {tgt['target_table']!r}")
    if tgt.get("write_mode") != "overwrite_partitions":
        raise ValueError(f"target.write_mode must be 'overwrite_partitions' in gold phase 1, got {tgt.get('write_mode')!r}")
    expected_part = ["cob_dt"] if period == "daily" else ["snapshot_month"]
    if tgt.get("partition_by") != expected_part:
        raise ValueError(f"target.partition_by must be {expected_part} for period {period!r}, got {tgt.get('partition_by')!r}")


def _validate_lookups(src: Dict[str, Any]) -> None:
    """source.lookups = {name: SQL}; every {lookup.<name>} used in pipeline / sql must be declared there, and a
    lookup SQL may use the date placeholders but not another lookup."""
    lookups = src.get("lookups") or {}
    if not isinstance(lookups, dict):
        raise ValueError("source.lookups must be a mapping <name>: <SQL>")
    for name, sql in lookups.items():
        if not re.fullmatch(r"[A-Za-z_]\w*", str(name)) or not isinstance(sql, str) or not sql.strip():
            raise ValueError(f"source.lookups.{name}: name must be an identifier and the value a SQL string")
        _check_sql_rules(sql, f"source.lookups.{name}")
        if LOOKUP_PREFIX in "".join(m.group(1) for m in PLACEHOLDER_RE.finditer(sql)):
            raise ValueError(f"source.lookups.{name} must not use another {{lookup.*}}")
    sqls = [src.get("sql") or ""] + [s.get("sql") or "" for _, s in ordered_steps(src.get("pipeline"))]
    for sql in sqls:
        for m in PLACEHOLDER_RE.finditer(sql):
            name = m.group(1)
            if name.startswith(LOOKUP_PREFIX) and name[len(LOOKUP_PREFIX):] not in lookups:
                raise ValueError(f"{m.group(0)} is used but source.lookups has no {name[len(LOOKUP_PREFIX):]!r}")


# ============================================================================ SQL placeholder rendering
def month_bounds(d: date) -> Tuple[date, date, date]:
    """Return (month_start, month_end, prev_month_end) for date `d`."""
    m_start = d.replace(day=1)
    m_end = date(d.year, d.month, calendar.monthrange(d.year, d.month)[1])
    prev_m_end = m_start - timedelta(days=1)
    return m_start, m_end, prev_m_end


def render(sql: str, cob_dt: date, lookup_values: Optional[Dict[str, str]] = None) -> str:
    """Replace {cob_dt}, {next_dt}, {month_start}, {month_end}, {prev_month_end} and {lookup.<name>} (literals
    from lookup_literals()) via str.replace."""
    _check_sql_rules(sql, "SQL")
    next_dt = cob_dt + timedelta(days=1)
    m_start, m_end, prev_m_end = month_bounds(cob_dt)
    rendered = (
        sql.replace("{cob_dt}", cob_dt.isoformat())
           .replace("{next_dt}", next_dt.isoformat())
           .replace("{month_start}", m_start.isoformat())
           .replace("{month_end}", m_end.isoformat())
           .replace("{prev_month_end}", prev_m_end.isoformat())
    )
    for name, literal in (lookup_values or {}).items():
        rendered = rendered.replace("{" + LOOKUP_PREFIX + name + "}", literal)
    return rendered


def _literal(value: Any) -> str:
    """SQL literal of a lookup result: DATE '...' / number / CAST(NULL AS DATE)."""
    if value is None:
        return "CAST(NULL AS DATE)"
    if isinstance(value, date) and not isinstance(value, datetime):
        return f"DATE '{value.isoformat()}'"
    if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool):
        return str(value)
    raise ValueError(f"lookup value {value!r} ({type(value).__name__}) is not supported: only DATE or a number")


def lookup_literals(spark, src: Dict[str, Any], cob_dt: date) -> Dict[str, str]:
    """Run every source.lookups SQL for cob_dt (one small query each) and return {name: SQL literal}."""
    values = {}
    for name, sql in (src.get("lookups") or {}).items():
        row = spark.sql(render(sql, cob_dt)).first()
        values[name] = _literal(row[0] if row is not None else None)
    return values


def build_date(spark, steps, src: Dict[str, Any], view: str, cob_dt: date) -> None:
    """Lookups first, then the pipeline steps and the final SQL (common.yaml_job.build_views) for one date."""
    values = lookup_literals(spark, src, cob_dt)
    build_views(spark, steps, src["sql"], view, lambda s, d: render(s, d, values), cob_dt)


# ============================================================================ main
def main() -> int:
    # 1–2. Parse CLI and validate YAML BEFORE starting Spark
    args = parse_args("gold", "gold__credit__credit_ews_snapshot")
    try:
        cfg, path = load_job(args, GOLD_DIR)
        validate(cfg, path)
    except Exception as exc:
        print(f"✘ {exc}")
        return 2

    job_code = cfg["job_description"]["job_code"]
    src = cfg["source"]
    tgt = cfg["target"]
    main_table = src["main_table"]
    period = src["period"]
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
    print(f"▶ {main_table} ({write_mode}, {period}) → {target_table}")

    try:
        cli_dates = cob_dates(args)
        if period == "daily":
            dates = cli_dates if cli_dates else source_dates(spark, main_table)
            for cob_dt in dates:
                if not has_rows(spark, main_table, f"cob_dt = DATE '{cob_dt}'"):
                    print(f"  – [{cob_dt}] no rows in {main_table}, skipped")
                    continue
                build_date(spark, steps, src, view, cob_dt)
                overwrite_where(spark, view, target_table, f"cob_dt = DATE '{cob_dt}'", batch_id,
                                partition_by=["cob_dt"])
                print(f"  ✔ [{cob_dt}] {last_commit_summary(spark, target_table)}")
        else:
            # monthly: resolve unique month starts from CLI dates or all dates in main_table
            base_dates = cli_dates if cli_dates else source_dates(spark, main_table)
            months = sorted({d.replace(day=1) for d in base_dates})
            for m_start in months:
                _, m_end, _ = month_bounds(m_start)
                row = spark.sql(
                    f"SELECT MAX(cob_dt) AS max_dt FROM {main_table} "
                    f"WHERE cob_dt BETWEEN DATE '{m_start}' AND DATE '{m_end}'"
                ).first()
                as_of_dt = row["max_dt"] if row is not None else None
                if as_of_dt is None:
                    print(f"  – [{m_start}] no rows in {main_table} for {m_start}..{m_end}, skipped")
                    continue
                build_date(spark, steps, src, view, as_of_dt)
                overwrite_where(spark, view, target_table, f"snapshot_month = DATE '{m_start}'", batch_id,
                                partition_by=["snapshot_month"])
                print(f"  ✔ [{m_start} as-of {as_of_dt}] {last_commit_summary(spark, target_table)}")
        return 0
    except Exception as exc:
        print(f"  ✘ {exc}")
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
