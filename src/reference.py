import json
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb
from pyspark.sql import functions as F

from .storage import ROOT, dump


def exchange_rates(spark, first: date, last: date):
    # XML содержит дату начала действия курса и номинал (например, 100 KZT).
    rows = []
    sources = []
    for currency, code in {"USD": "R01235", "EUR": "R01239", "KZT": "R01335"}.items():
        path = ROOT / "data/fx" / f"{currency}.xml"
        root = ET.parse(path).getroot()
        values = sorted((datetime.strptime(r.attrib["Date"], "%d.%m.%Y").date(),
                         float(r.findtext("Value").replace(",", ".")) / int(r.findtext("Nominal")))
                        for r in root.findall("Record"))
        if not values or first < values[0][0] or last > date(2024, 12, 31):
            raise ValueError(f"XML курса {currency} не покрывает период {first}–{last}")
        current = first
        index = 0
        while current <= last:
            while index + 1 < len(values) and values[index + 1][0] <= current:
                index += 1
            rows.append((currency, current, values[index][1]))
            current += timedelta(days=1)
        sources.append({"currency": currency, "records": len(values), "file": str(path.relative_to(ROOT)),
                        "url": f"https://www.cbr.ru/scripts/XML_dynamic.asp?date_req1=01/01/2023&date_req2=31/12/2024&VAL_NM_RQ={code}"})
    current = first
    while current <= last:
        rows.append(("RUR", current, 1.0))
        current += timedelta(days=1)
    dump(ROOT / "evidence/fx_sources.json", sources)
    return spark.createDataFrame(rows, "currency string, published_at date, rub_rate double")


def hw3_reference(source: Path):
    # Это независимое воспроизведение исходного SQL ДЗ3 на том же файле.
    # Оно нужно только для сверки; все слои текущего задания рассчитывает PySpark.
    con = duckdb.connect()
    con.execute("SET threads=4")
    # ДЗ3 использует синтаксис lambda x -> ..., сохранённый в исходном SQL.
    con.execute("SET lambda_syntax='ENABLE_SINGLE_ARROW'")
    sql = (ROOT / "baseline/variant.sql").read_text().replace(
        "'s3://hh-lake/raw/it_vacancies_2024.csv'", "?")
    statements = con.extract_statements(sql)
    for index, statement in enumerate(statements):
        con.execute(statement, [str(source.resolve())] if index == 0 else None)
    con.execute((ROOT / "baseline/combinations.sql").read_text())
    reference = con.sql("""
        SELECT t.stack AS skills, count(*)::BIGINT AS vacancies,
               count(v.salary)::BIGINT AS salary_n, median(v.salary) AS median_salary,
               len(t.stack)::INTEGER AS k
        FROM stacks t JOIN selected v USING(vacancy_id) GROUP BY t.stack
        ORDER BY t.stack
    """).to_arrow_table()
    con.close()
    return reference


def top10(frame):
    return {str(k): [row.asDict(recursive=True) for row in
            frame.filter(F.col("k") == k).orderBy(F.desc("vacancies"), "skills").limit(10).collect()]
            for k in (1, 2, 3)}


def compare_reference(spark, legacy, gold, reference):
    # Arrow -> локальный Parquet -> Spark: исключаем зависимость сравнения от pandas.
    import pyarrow.parquet as pq
    path = ROOT / ".work/hw3_reference.parquet"
    pq.write_table(reference, path)
    old = spark.read.parquet(str(path)).cache()
    joined = legacy.alias("spark").join(old.alias("hw3"), ["skills", "k"], "full")
    differences = joined.agg(
        F.sum(F.when(~F.col("spark.vacancies").eqNullSafe(F.col("hw3.vacancies")), 1).otherwise(0)).alias("frequencies"),
        F.sum(F.when(~F.col("spark.salary_n").eqNullSafe(F.col("hw3.salary_n")), 1).otherwise(0)).alias("salary_counts"),
        F.sum(F.when(~F.col("spark.median_salary").eqNullSafe(F.col("hw3.median_salary")), 1).otherwise(0)).alias("medians"),
    ).first().asDict()
    if any(differences.values()):
        raise AssertionError(f"PySpark не воспроизвёл старые правила ДЗ3: {differences}")
    expected = json.loads((ROOT / "baseline/frequencies.json").read_text())
    current_top = top10(legacy)
    top_equal = {str(k): [{"skills": r["skills"], "count": r["vacancies"]}
                         for r in current_top[str(k)]] == expected[str(k)]["top10"] for k in (1, 2, 3)}
    if not all(top_equal.values()):
        raise AssertionError("Топ-10 не совпал с сохранёнными результатами ДЗ3")
    # В сохранённом ДЗ3 были медианы сочетаний с >=10 зарплат. Сверяем и их.
    effects = json.loads((ROOT / "baseline/salary_effects.json").read_text())
    legacy_rows = {tuple(r["skills"]): r.asDict() for r in legacy.collect()}
    effect_differences = sum(legacy_rows[tuple(r["stack"])]["median_salary"] != r["median_salary"]
                             for r in effects)
    if effect_differences:
        raise AssertionError("Медианы не совпали с сохранённым зарплатным анализом ДЗ3")
    changes = gold.alias("new").join(legacy.alias("old"), ["skills", "k"]).agg(
        F.sum(F.when(F.col("new.salary_n") != F.col("old.salary_n"), 1).otherwise(0)).alias("salary_n_changed"),
        F.sum(F.when(~F.col("new.median_salary").eqNullSafe(
            F.when(F.col("old.salary_n") >= 30, F.col("old.median_salary"))), 1).otherwise(0)).alias("median_changed_at_30"),
    ).first().asDict()
    dump(ROOT / "results/hw3_top10.json", top10(old))
    dump(ROOT / "results/hw3_comparison.json", {
        "legacy_rule_differences": differences, "top10_frequency_matches": top_equal,
        "saved_salary_effects_checked": len(effects), "saved_salary_effects_differences": effect_differences,
        "new_salary_rules_changes": changes,
        "explanation": "ДЗ3: только RUR, gross=false; зарплатные эффекты с порогом 10. ДЗ6: все доступные валюты, курс ЦБ на дату публикации, gross=true умножается на 0.87; первая версия медиан с порогом 30."
    })
    old.unpersist()
