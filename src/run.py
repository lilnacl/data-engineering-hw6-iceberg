import argparse
import csv
import hashlib
import importlib.metadata
import json
import os
import platform
import subprocess
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pacsv
from pyspark.sql import SparkSession, functions as F

from .processing import aggregate_stacks, prepare_silver
from .reference import compare_reference, exchange_rates, hw3_reference, top10
from .storage import BUCKET, ROOT, catalog, create_table, dump, from_spark, s3_client, start_rustfs, to_spark


def session():
    if not os.environ.get("JAVA_HOME"):
        candidates = list((ROOT / ".work/java").glob("*/Contents/Home"))
        if candidates:
            os.environ["JAVA_HOME"] = str(candidates[0])
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark = (SparkSession.builder.master("local[4]").appName("hw6-iceberg-go")
             .config("spark.driver.memory", "3g").config("spark.ui.enabled", "false")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def bronze_layer(cat, source: Path, prefix: str):
    with source.open(encoding="utf-8-sig", newline="") as handle:
        columns = next(csv.reader(handle))
    schema = pa.schema([(name, pa.string()) for name in columns])
    table = create_table(cat, "bronze.vacancies", schema, prefix)
    reader = pacsv.open_csv(source,
        read_options=pacsv.ReadOptions(block_size=8 * 1024 * 1024, encoding="utf-8-sig"),
        parse_options=pacsv.ParseOptions(newlines_in_values=True),
        convert_options=pacsv.ConvertOptions(column_types={name: pa.string() for name in columns},
                                             strings_can_be_null=True))
    table.append(reader, snapshot_properties={"layer": "bronze", "source": source.name})
    rows = table.scan().count()
    sha = hashlib.file_digest(source.open("rb"), "sha256").hexdigest()
    expected = json.loads((ROOT / "baseline/source.json").read_text())
    if sha != expected["sha256_s3_get"]:
        raise AssertionError("Исходный файл отличается от использованного в ДЗ3")
    info = {"rows": rows, "columns": len(columns), "all_string": all(f.field_type.__class__.__name__ == "StringType" for f in table.schema().fields),
            "source_bytes": source.stat().st_size, "sha256": sha, "location": table.location(),
            "snapshot_id": table.current_snapshot().snapshot_id}
    if rows != 229388 or not info["all_string"]:
        raise AssertionError(info)
    dump(ROOT / "evidence/bronze.json", info)
    print("BRONZE", json.dumps(info, ensure_ascii=False), flush=True)
    return table


def version_comparison(old, new):
    joined = old.alias("old").join(new.alias("new"), ["skills", "k"], "full")
    flags = joined.select("skills", "k",
        F.col("old.vacancies").alias("old_vacancies"), F.col("new.vacancies").alias("new_vacancies"),
        F.col("old.salary_n").alias("old_salary_n"), F.col("new.salary_n").alias("new_salary_n"),
        F.col("old.median_salary").alias("old_median"), F.col("new.median_salary").alias("new_median"))
    summary = flags.groupBy("k").agg(F.count("*").alias("stacks"),
        F.count("old_median").alias("medians_at_30"), F.count("new_median").alias("medians_at_10"),
        F.sum(F.when(F.col("old_median").isNull() & F.col("new_median").isNotNull(), 1).otherwise(0)).alias("newly_available"),
        F.sum(F.when(~F.col("old_vacancies").eqNullSafe(F.col("new_vacancies")), 1).otherwise(0)).alias("frequency_differences"),
        F.sum(F.when(~F.col("old_salary_n").eqNullSafe(F.col("new_salary_n")), 1).otherwise(0)).alias("salary_n_differences"),
        F.sum(F.when(F.col("old_median").isNotNull() & ~F.col("old_median").eqNullSafe(F.col("new_median")), 1).otherwise(0)).alias("existing_median_differences"),
    ).orderBy("k")
    return [r.asDict() for r in summary.collect()], [r.asDict(recursive=True) for r in
        flags.filter(F.col("old_median").isNull() & F.col("new_median").isNotNull())
        .orderBy("k", F.desc("new_vacancies"), "skills").limit(12).collect()]


def run(source: Path, rustfs: Path, as_of: date):
    started = time.perf_counter()
    (ROOT / "evidence").mkdir(exist_ok=True)
    prefix = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    database = ROOT / "catalog/catalog.db"
    if database.exists():
        raise FileExistsError("Каталог уже существует. Для нового независимого запуска укажите новую папку проекта.")
    start_rustfs(rustfs)
    client = s3_client()
    if BUCKET not in [b["Name"] for b in client.list_buckets()["Buckets"]]:
        client.create_bucket(Bucket=BUCKET)
    cat = catalog(database)
    bronze = bronze_layer(cat, source, prefix)
    spark = session()
    try:
        raw = to_spark(spark, bronze, ROOT / ".work/bronze.parquet")
        # Диапазон справочника покрывает публикации исходного файла, включая декабрь 2023.
        rates = exchange_rates(spark, date(2023, 1, 10), date(2024, 12, 31))
        silver, checks = prepare_silver(raw, rates, as_of)
        silver = silver.cache()
        silver_rows = silver.count()
        dump(ROOT / "results/quality_checks.json", {"as_of": str(as_of), "checks": checks})
        arrow = from_spark(silver, ROOT / ".work/silver")
        silver_table = create_table(cat, "silver.vacancies", arrow.schema, prefix, monthly=True)
        silver_table.append(arrow, snapshot_properties={"layer": "silver"})
        dump(ROOT / "evidence/silver_partitions.json", silver_table.inspect.partitions().to_pylist())
        summary = silver.agg(F.count("*").alias("vacancies"), F.count("salary_net_rub").alias("with_salary"),
            F.count("salary_hw3").alias("with_salary_hw3"), F.median("salary_net_rub").alias("median_salary"),
            F.min("published_at").alias("first_date"), F.max("published_at").alias("last_date"),
            F.sum(F.when(F.size("skills") == 0, 1).otherwise(0)).alias("without_skills")).first().asDict()
        dump(ROOT / "results/silver_summary.json", summary)
        dump(ROOT / "results/salary_anomalies.json", [row.asDict(recursive=True) for row in
            silver.filter(F.col("salary_net_rub").isNull() &
                          (F.col("salary_from").isNotNull() | F.col("salary_to").isNotNull()))
            .select("vacancy_id", "name", "salary_from", "salary_to", "currency", "gross", "salary_net_rub").collect()])
        print("SILVER", json.dumps(summary, default=str), flush=True)
        # Продолжаем расчёт с чтения сохранённого Silver из Iceberg/S3.
        silver.unpersist()
        silver = to_spark(spark, silver_table, ROOT / ".work/silver_read.parquet").cache()
        assert silver.count() == silver_rows
        legacy = aggregate_stacks(silver, 0, "salary_hw3").cache()
        gold30 = aggregate_stacks(silver, 30).cache()
        compare_reference(spark, legacy, gold30, hw3_reference(source))
        dump(ROOT / "results/gold30_top10.json", top10(gold30))
        arrow = from_spark(gold30, ROOT / ".work/gold30")
        gold = create_table(cat, "gold.stacks", arrow.schema, prefix)
        gold.append(arrow, snapshot_properties={"salary-threshold": "30", "version": "hw3"})
        gold.manage_snapshots().create_tag(gold.current_snapshot().snapshot_id, "hw3").commit()
        # Меняется только порог: сохраняем точные медианы всех стеков, затем применяем 10.
        gold10 = aggregate_stacks(silver, 10).cache()
        gold.overwrite(from_spark(gold10, ROOT / ".work/gold10"),
                       snapshot_properties={"salary-threshold": "10", "version": "threshold10"})
        gold = cat.load_table("gold.stacks")
        snapshots = gold.inspect.snapshots().to_pylist()
        dump(ROOT / "evidence/gold_snapshots.json", snapshots)
        dump(ROOT / "evidence/gold_history.json", gold.inspect.history().to_pylist())
        dump(ROOT / "evidence/gold_refs.json", gold.inspect.refs().to_pylist())
        # Читаем именно по имени Iceberg, а не сохранённую локальную копию.
        old = to_spark(spark, gold, ROOT / ".work/hw3_read.parquet", ref="hw3")
        new = to_spark(spark, gold, ROOT / ".work/current_read.parquet")
        comparisons, examples = version_comparison(old, new)
        if any(r["frequency_differences"] or r["salary_n_differences"] or r["existing_median_differences"] for r in comparisons):
            raise AssertionError("Изменение порога затронуло частоты или прежние медианы")
        dump(ROOT / "results/version_comparison.json", {"summary": comparisons, "examples": examples})
        dump(ROOT / "results/gold10_top10.json", top10(new))
        dump(ROOT / "results/hw3_tag_top10.json", top10(old))
        objects = []
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix + "/"):
            objects.extend({"key": o["Key"], "bytes": o["Size"], "etag": o["ETag"]} for o in page.get("Contents", []))
        dump(ROOT / "evidence/s3_objects.json", {"bucket": BUCKET, "prefix": prefix, "objects": objects})
        schemas = {name: {"schema": str(table.schema()), "partition_spec": str(table.spec()),
                         "metadata_location": table.metadata_location, "location": table.location()}
                   for name, table in [("bronze", bronze), ("silver", silver_table), ("gold", gold)]}
        dump(ROOT / "evidence/tables.json", schemas)
        dump(ROOT / "evidence/environment.json", {"python": sys.version, "platform": platform.platform(),
             "versions": {name: importlib.metadata.version(name) for name in ["pyspark", "pyiceberg", "pyarrow", "duckdb", "boto3"]},
             "spark_master": spark.sparkContext.master, "java": spark.sparkContext._jvm.java.lang.System.getProperty("java.version"),
             "as_of": str(as_of)})
        dump(ROOT / "evidence/run.json", {"prefix": prefix, "seconds": time.perf_counter() - started,
             "bronze_rows": bronze.scan().count(), "silver_rows": silver_rows,
             "gold_rows": new.count(), "hw3_snapshot": gold.snapshot_by_name("hw3").snapshot_id,
             "current_snapshot": gold.current_snapshot().snapshot_id, "s3_objects": len(objects),
             "s3_bytes": sum(o["bytes"] for o in objects), "versions": comparisons})
        print("SNAPSHOTS", json.dumps(snapshots, default=str), flush=True)
        print("COMPARISON", json.dumps(comparisons), flush=True)
        print("DONE", prefix, flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--rustfs", type=Path, required=True)
    parser.add_argument("--as-of", type=date.fromisoformat, default=date.today())
    args = parser.parse_args()
    log_path = ROOT / "evidence/run.log"
    log_path.parent.mkdir(exist_ok=True)
    # Сохраняем исходный stdout/stderr Python и Java, без рисованных скриншотов.
    if not os.environ.get("HW6_LOGGING"):
        with log_path.open("w") as log:
            result = subprocess.run([sys.executable, "-u", "-m", "src.run", *sys.argv[1:]],
                env=os.environ | {"HW6_LOGGING": "1"}, stdout=log, stderr=subprocess.STDOUT)
        print(log_path.read_text()[-16000:])
        sys.exit(result.returncode)
    run(args.source, args.rustfs, args.as_of)
