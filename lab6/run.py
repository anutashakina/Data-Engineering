import argparse
from contextlib import nullcontext
import os
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

from src.skill_counts import ROOT
from . import lake
from .evidence import compare_hw3, read_versions, write_json
from .processing import calculate_stacks, clean, gold_version
from .report import write_report


LAB = Path(__file__).resolve().parent


def spark_session(threads):
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    temp = Path("spark-temp").resolve()
    temp.mkdir()
    os.environ["TEMP"] = os.environ["TMP"] = str(temp)
    return (
        SparkSession.builder.appName("lab6-iceberg-vacancies").master(f"local[{threads}]")
        .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", str(threads * 4))
        .config("spark.local.dir", str(temp))
        .config("spark.sql.warehouse.dir", Path("spark-warehouse").resolve().as_uri())
        .getOrCreate()
    )


def check_archive(archive, expected):
    # Read the relocated catalog and both snapshots from a fresh extraction.
    with TemporaryDirectory(dir=archive.parent) as temp:
        shutil.unpack_archive(archive, temp)
        work = Path.cwd()
        try:
            os.chdir(temp)
            catalog = lake.open_catalog()
            silver = catalog.load_table(lake.TABLES[1])
            gold = catalog.load_table(lake.TABLES[2])
            old = gold.snapshot_by_name("hw3")
            try:
                return {
                    "silver_rows": silver.scan().to_arrow().num_rows,
                    "hw3_rows": gold.scan(snapshot_id=old.snapshot_id).to_arrow().num_rows,
                    "current_rows": gold.scan().to_arrow().num_rows,
                    "snapshot_ids_match": old.snapshot_id == expected["hw3"]
                    and gold.current_snapshot().snapshot_id == expected["current"],
                }
            finally:
                catalog.engine.dispose()
        finally:
            os.chdir(work)


def run(spark, args, catalog, output):
    evidence = Path.cwd()
    as_of = spark.sql("SELECT current_date()").first()[0]
    shutil.copyfile(LAB / "cbr_rates.csv", "cbr_rates.csv")
    for name in ("bronze", "silver", "gold"):
        catalog.create_namespace_if_not_exists(name)
    bronze, bronze_count = lake.bronze(catalog, args.csv)
    source = lake.spark_bronze(spark, bronze)
    spark_rows = source.count()
    if spark_rows != bronze_count or any(col_type != "string" for _, col_type in source.dtypes):
        raise RuntimeError("Bronze не совпадает с CSV по числу строк или типам колонок")
    print(f"Bronze: {bronze_count} строк", flush=True)

    silver_df, checks = clean(source, as_of)
    silver_arrow = silver_df.toArrow()
    silver = lake.silver(catalog, silver_arrow)
    silver_persisted = silver.scan().to_arrow()
    part_rows = silver.inspect.partitions().to_pylist()
    if silver_persisted.num_rows != silver_arrow.num_rows or sum(row["record_count"] for row in part_rows) != silver_arrow.num_rows:
        raise RuntimeError("Silver не совпадает с результатом PySpark по числу строк")
    print(f"Silver: {silver_arrow.num_rows} строк, {len(part_rows)} партиций", flush=True)
    write_json(evidence / "silver_partitions.json", part_rows)

    stacks = calculate_stacks(spark.createDataFrame(silver_persisted)).cache()
    try:
        hw3 = gold_version(stacks, 30).toArrow()
        gold = catalog.create_table(lake.TABLES[2], hw3.schema)
        gold.append(hw3)
        comparison = compare_hw3(stacks, args.reference, evidence)
        gold.manage_snapshots().create_tag(gold.current_snapshot().snapshot_id, "hw3").commit()
        gold.overwrite(gold_version(stacks, 10).toArrow())
    finally:
        stacks.unpersist()
    versions = read_versions(catalog.load_table(lake.TABLES[2]), evidence)
    print(f"Gold: hw3={versions['hw3']}, текущий снапшот={versions['current']}", flush=True)

    archive = output / "silver-gold.zip"
    lake.archive_tables(catalog, archive)
    restored = check_archive(archive, versions)
    if not restored["snapshot_ids_match"] or restored["silver_rows"] != silver_arrow.num_rows or (
        restored["hw3_rows"] != hw3.num_rows or restored["current_rows"] != hw3.num_rows
    ):
        raise RuntimeError("Каталог из архива не прошёл проверку после распаковки")

    results = {
        "bronze_rows": bronze_count, "bronze_columns": len(source.columns),
        "silver_rows": silver_arrow.num_rows, "silver_months": len(part_rows),
        "silver_salaries": len(silver_persisted["salary_net_rub"]) - silver_persisted["salary_net_rub"].null_count,
        "quality": checks, "comparison": comparison,
        "snapshots": versions, "archive_check": restored,
    }
    print("Spark ML: обучение и проверка по месяцам", flush=True)
    from .classifier import evaluate

    results["ml"] = evaluate(source, as_of)
    write_report(output, results, evidence)
    print(f"Готово: {output / 'report.md'}", flush=True)


def main():
    parser = argparse.ArgumentParser(description="Lab 6: PySpark, Iceberg, SQLite и Spark ML.")
    parser.add_argument("--csv", type=Path, default=ROOT / "data/vacancies.csv")
    parser.add_argument("--reference", type=Path, default=ROOT / "results/rustfs")
    parser.add_argument("--output", type=Path, default=LAB / "results")
    parser.add_argument("--work-dir", type=Path, help="Сохранить рабочий каталог для отладки")
    parser.add_argument("--threads", type=int, default=min(4, os.cpu_count() or 1))
    args = parser.parse_args()
    args.csv = args.csv.resolve(strict=True)
    args.reference = args.reference.resolve(strict=True)
    output = args.output.resolve()
    if args.threads < 1:
        parser.error("--threads должен быть положительным")
    if args.work_dir is not None:
        args.work_dir = args.work_dir.resolve()
        args.work_dir.mkdir(parents=True)
    output.mkdir(parents=True, exist_ok=True)
    original = Path.cwd()
    workspace = nullcontext(args.work_dir) if args.work_dir is not None else TemporaryDirectory(dir=LAB)
    with workspace as work_dir:
        try:
            os.chdir(work_dir)
            spark = spark_session(args.threads)
            try:
                spark.sparkContext.setLogLevel("WARN")
                catalog = lake.open_catalog()
                try:
                    run(spark, args, catalog, output)
                finally:
                    catalog.engine.dispose()
            finally:
                spark.stop()
        finally:
            os.chdir(original)


if __name__ == "__main__":
    main()
