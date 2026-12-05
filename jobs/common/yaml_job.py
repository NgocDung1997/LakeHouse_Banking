"""
yaml_job.py — shared code of the YAML job runners (jobs/silver/run_silver.py, jobs/gold/run_gold.py).

A YAML job file has three sections:

    job_description:   job_code (= file name without .yaml), job_name, job_parents (list), job_param: [cob_dt]
    source:            type: spark, main_table, optional pipeline (step1, step2, ... = temp views), final sql
    target:            type: iceberg, target_table <catalog>.<namespace>.<table>, write_mode + its options

This module holds what both runners do the same way:
    parse_args()           --job / --config + the standard date options (--cob-dt, --from-dt/--to-dt)
    load_job()             find the YAML under the layer folder (or take --config) and read it
    ordered_steps()        pipeline steps in numeric order (step1, step2, ..., step10)
    validate_common()      checks shared by every layer (sections, job_description, source, pipeline, target type)
    has_rows()             does the main table have rows for a date / period?
    build_views()          run the pipeline steps + final SQL for one date into temp views

Each runner keeps its OWN rules on top: the placeholders it allows (render), the write modes, the layer rules
(gold: never read bronze, no PII). Validation runs before Spark starts and raises ValueError with a clear message.
"""
import argparse
import glob
import os
import re
from datetime import date
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import yaml

from common.parsers import add_date_options, check_date_options

_STEP_KEY_RE = re.compile(r"^step(\d+)$")
# {name}, {dotted.name} or {pii.function(column)} — braces with anything else (e.g. {10}, {3,5}) are plain SQL
PLACEHOLDER_RE = re.compile(r"\{([A-Za-z_][\w.]*(?:\(\w+\))?)\}")

Step = Tuple[str, Dict[str, Any]]


# ============================================================================ CLI & config loading
def parse_args(layer: str, example_job: str) -> argparse.Namespace:
    """--job or --config (one of them, required) + the standard date options. layer: "silver" / "gold"."""
    parser = argparse.ArgumentParser(description=f"Run a YAML-defined {layer} job (Spark SQL → Iceberg)")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--job", help=f"job_code of the YAML file under jobs/{layer}/, e.g. {example_job}")
    group.add_argument("--config", help=f"explicit path to a {layer} job YAML file")
    add_date_options(parser, allow_range=True)
    args = parser.parse_args()
    check_date_options(parser, args)
    return args


def find_job_config(layer_dir: str, job_code: str) -> str:
    """Locate <layer_dir>/**/<job_code>.yaml. Raises ValueError if it is missing or found twice."""
    matches = sorted(glob.glob(os.path.join(layer_dir, "**", f"{job_code}.yaml"), recursive=True))
    if not matches:
        raise ValueError(f"job config not found for --job {job_code!r} under {layer_dir}")
    if len(matches) > 1:
        raise ValueError(f"multiple job configs match --job {job_code!r}: {matches}")
    return matches[0]


def load_job(args: argparse.Namespace, layer_dir: str) -> Tuple[Dict[str, Any], str]:
    """Read the YAML file chosen by --job (searched under layer_dir) or --config; returns (config, path)."""
    path = args.config if args.config else find_job_config(layer_dir, args.job)
    if not os.path.isfile(path):
        raise ValueError(f"config file does not exist: {path}")
    with open(path, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    if not isinstance(cfg, dict):
        raise ValueError(f"YAML root must be a mapping: {path}")
    return cfg, path


# ============================================================================ validation (before Spark starts)
def ordered_steps(pipeline: Optional[Dict[str, Any]]) -> List[Step]:
    """Pipeline steps sorted by their number (step1, step2, ..., step10); [] when there is no pipeline."""
    if not pipeline:
        return []
    indexed: List[Tuple[int, str, Dict[str, Any]]] = []
    for key, step in pipeline.items():
        match = _STEP_KEY_RE.match(str(key))
        if not match:
            raise ValueError(f"source.pipeline key {key!r} must be named step1, step2, ...")
        indexed.append((int(match.group(1)), str(key), step))
    indexed.sort(key=lambda item: item[0])
    return [(key, step) for _, key, step in indexed]


def validate_common(cfg: Dict[str, Any], path: str, source_keys: Sequence[str],
                    check_sql: Optional[Callable[[str, str], None]] = None) -> None:
    """Checks shared by every layer. Raises ValueError on the first problem.

    Args:
        source_keys: keys allowed in `source` (silver: type, main_table, pipeline, sql; gold adds period).
        check_sql:   optional function(sql, where) run on every pipeline step SQL and on source.sql
                     (gold: layer rules + allowed placeholders).
    """
    # 1. top-level sections
    required_top = {"job_description", "source", "target"}
    missing_top = sorted(required_top - set(cfg.keys()))
    extra_top = sorted(set(cfg.keys()) - required_top)
    if missing_top:
        raise ValueError(f"missing top-level section(s): {missing_top}")
    if extra_top:
        raise ValueError(f"unknown top-level section(s): {extra_top}")

    # 2. job_description
    desc = cfg["job_description"]
    if not isinstance(desc, dict):
        raise ValueError("job_description must be a mapping")
    for field in ("job_code", "job_name", "job_parents", "job_param"):
        if field not in desc:
            raise ValueError(f"job_description missing required field {field!r}")
    file_stem = os.path.splitext(os.path.basename(path))[0]
    if desc["job_code"] != file_stem:
        raise ValueError(f"job_description.job_code ({desc['job_code']!r}) must match file name ({file_stem!r})")
    if not isinstance(desc["job_parents"], list):
        raise ValueError("job_description.job_parents must be a list")
    if desc["job_param"] != ["cob_dt"]:
        raise ValueError(f"job_description.job_param must be ['cob_dt'], got {desc['job_param']!r}")

    # 3. source
    src = cfg["source"]
    if not isinstance(src, dict):
        raise ValueError("source must be a mapping")
    extra_src = sorted(set(src.keys()) - set(source_keys))
    if extra_src:
        raise ValueError(f"unknown key(s) in source: {extra_src}")
    if src.get("type") != "spark":
        raise ValueError(f"source.type must be 'spark', got {src.get('type')!r}")
    if not isinstance(src.get("main_table"), str) or not src["main_table"].strip():
        raise ValueError("source.main_table is required (e.g. 'bronze.crm.customer')")
    if not isinstance(src.get("sql"), str) or not src["sql"].strip():
        raise ValueError("source.sql is required")

    # 4. pipeline steps
    if src.get("pipeline") is not None:
        if not isinstance(src["pipeline"], dict):
            raise ValueError("source.pipeline must be a mapping of step1, step2, ...")
        seen_names = set()
        for key, step in ordered_steps(src["pipeline"]):
            if not isinstance(step, dict):
                raise ValueError(f"source.pipeline.{key} must be a mapping")
            extra_step = sorted(set(step.keys()) - {"type", "name", "sql"})
            if extra_step:
                raise ValueError(f"unknown key(s) in source.pipeline.{key}: {extra_step}")
            if step.get("type") != "tempview":
                raise ValueError(f"source.pipeline.{key}.type must be 'tempview', got {step.get('type')!r}")
            name = step.get("name")
            if not isinstance(name, str) or not name.strip():
                raise ValueError(f"source.pipeline.{key}.name is required")
            if name in seen_names:
                raise ValueError(f"duplicate temp view name {name!r} in source.pipeline")
            seen_names.add(name)
            if not isinstance(step.get("sql"), str) or not step["sql"].strip():
                raise ValueError(f"source.pipeline.{key}.sql is required")
            if check_sql:
                check_sql(step["sql"], f"source.pipeline.{key}.sql")
    if check_sql:
        check_sql(src["sql"], "source.sql")

    # 5. target: type and table name (write modes are checked by each runner)
    tgt = cfg["target"]
    if not isinstance(tgt, dict):
        raise ValueError("target must be a mapping")
    if tgt.get("type") != "iceberg":
        raise ValueError(f"target.type must be 'iceberg', got {tgt.get('type')!r}")
    target_table = tgt.get("target_table")
    if not isinstance(target_table, str) or len(target_table.split(".")) != 3:
        raise ValueError(f"target.target_table must be '<catalog>.<namespace>.<table>', got {target_table!r}")


# ============================================================================ Spark helpers (date loop)
# Range jobs (source.date_range: true): the SQL reads {from_dt} .. {to_dt} at once; at most this many dates per run
# of the SQL (bounds the memory of a long back-dated load or a full load). Tuning BD-2 / BD-3 (TU-024 / TU-025).
RANGE_PLACEHOLDERS = ("from_dt", "to_dt")
RANGE_CHUNK_DATES = 31


def dates_with_rows(spark, table: str, dates: List[date]) -> List[date]:
    """The dates of `dates` that have rows in `table` (one query instead of one has_rows() per date), oldest first."""
    if not dates:
        return []
    in_list = ", ".join(f"DATE '{d}'" for d in dates)
    return [r[0] for r in spark.sql(f"SELECT DISTINCT cob_dt FROM {table} WHERE cob_dt IN ({in_list}) "
                                    f"ORDER BY 1").collect()]


def date_chunks(dates: List[date], size: int = RANGE_CHUNK_DATES) -> List[List[date]]:
    """Split the sorted dates into lists of at most `size` dates (each list = one run of a range SQL)."""
    return [dates[i:i + size] for i in range(0, len(dates), size)]


def check_range_sql(src: Dict[str, Any], write_mode: str) -> None:
    """source.date_range: true → overwrite_partitions only, and the SQL uses {from_dt} / {to_dt}, never
    {cob_dt} / {next_dt} (one run covers many dates). Without it, {from_dt} / {to_dt} are not allowed."""
    sqls = [src.get("sql") or ""] + [s.get("sql") or "" for _, s in ordered_steps(src.get("pipeline"))]
    names = {m.group(1) for sql in sqls for m in PLACEHOLDER_RE.finditer(sql)}
    if "date_range" in src and not isinstance(src["date_range"], bool):
        raise ValueError("source.date_range must be true or false")
    if src.get("date_range"):
        if write_mode != "overwrite_partitions":
            raise ValueError("source.date_range needs target.write_mode overwrite_partitions")
        if not names & set(RANGE_PLACEHOLDERS):
            raise ValueError("source.date_range: the SQL must filter on {from_dt} / {to_dt}")
        if names & {"cob_dt", "next_dt"}:
            raise ValueError("source.date_range: use {from_dt} / {to_dt}, not {cob_dt} / {next_dt}")
    elif names & set(RANGE_PLACEHOLDERS):
        raise ValueError("{from_dt} / {to_dt} need source.date_range: true")


def has_rows(spark, table: str, where: str) -> bool:
    """True if `table` has at least one row matching `where` (e.g. "cob_dt = DATE '2026-11-23'")."""
    return spark.sql(f"SELECT 1 FROM {table} WHERE {where} LIMIT 1").first() is not None


def build_views(spark, steps: List[Step], sql: str, view: str, render: Callable[[str, date], str],
                cob_dt: date) -> None:
    """Run the pipeline steps (each into its temp view) and the final SQL (into `view`) for one date.
    render() fills the placeholders; its result is never printed (silver SQL may contain PII keys)."""
    for _, step in steps:
        spark.sql(render(step["sql"], cob_dt)).createOrReplaceTempView(step["name"])
    spark.sql(render(sql, cob_dt)).createOrReplaceTempView(view)
