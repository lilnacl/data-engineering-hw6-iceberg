from datetime import date

from pyspark.sql import DataFrame, functions as F


GO_PATTERN = r"(^|[^a-zа-яё0-9])(go|golang)([^a-zа-яё0-9]|$)"


def prepare_silver(raw: DataFrame, rates: DataFrame, as_of: date):
    skills = F.filter(F.split(F.coalesce(F.col("key_skills"), F.lit("")), ";"),
                      lambda skill: F.trim(skill) != "")
    skills = F.transform(skills, lambda skill:
                         F.when(F.lower(F.trim(skill)) == "golang", F.lit("go"))
                         .otherwise(F.lower(F.trim(skill))))
    df = raw.withColumn("skills", F.array_sort(F.array_distinct(skills)))
    df = df.filter((F.col("role") == "Программист, разработчик") &
                   (F.lower("name").rlike(GO_PATTERN) | F.array_contains("skills", "go")))
    converted = {"vacancy_id": "bigint", "published_at": "date", "snapshot_date": "date",
                 "salary_from": "double", "salary_to": "double", "gross": "boolean"}
    if "employer_id" in df.columns:
        converted["employer_id"] = "bigint"
    for column, dtype in converted.items():
        df = df.withColumn(f"_{column}", F.col(column))
        df = df.withColumn(column, F.expr(f"try_cast(`{column}` as {dtype})"))
    df = df.join(F.broadcast(rates), ["currency", "published_at"], "left")
    lower, upper = F.col("salary_from"), F.col("salary_to")
    salary = (F.when((lower > 0) & (upper > 0), (lower + upper) / 2)
              .when(lower > 0, lower).when(upper > 0, upper))
    net = salary * F.col("rub_rate") * F.when(F.col("gross"), 0.87).when(~F.col("gross"), 1.0)
    has_salary = ((F.trim(F.coalesce(F.col("_salary_from"), F.lit(""))) != "") |
                  (F.trim(F.coalesce(F.col("_salary_to"), F.lit(""))) != ""))

    # Без идентификатора, названия или даты нельзя связать стеки с вакансией и месяцем.
    required_bad = (F.col("vacancy_id").isNull() | F.col("published_at").isNull() |
                    (F.trim(F.coalesce(F.col("name"), F.lit(""))) == ""))
    # Непустая строка, превратившаяся в NULL, означает ошибку формата, а не отсутствие данных.
    types_bad = F.lit(False)
    for column in converted:
        types_bad = types_bad | ((F.trim(F.coalesce(F.col(f"_{column}"), F.lit(""))) != "") &
                                 F.col(column).isNull())
    # Будущая дата публикации искажает временные срезы и месячные партиции.
    future_bad = F.col("published_at") > F.lit(as_of)
    # Отрицательная/перевёрнутая вилка и сумма вне диапазона ловят опечатки и неверный масштаб.
    salary_bad = ((lower <= 0) | (upper <= 0) | ((lower > 0) & (upper > 0) & (lower > upper)) |
                  (net < 10000) | (net > 2000000))
    salary_bad = F.coalesce(salary_bad, F.lit(False))
    # Для указанной зарплаты нужны валюта, курс и признак gross; иначе сумму на руки не определить.
    conversion_bad = has_salary & (F.col("rub_rate").isNull() | F.col("gross").isNull())
    # Пустые элементы и повторы создали бы ложные навыки и повторный подсчёт одной вакансии.
    skills_bad = (F.exists("skills", lambda skill: skill.isNull() | (F.trim(skill) == "")) |
                  (F.size("skills") != F.size(F.array_distinct("skills"))))
    rules = [
        ("required_fields", required_bad, "Нужны vacancy_id, название и корректная дата публикации.", "строка исключается"),
        ("types", types_bad, "Непустое значение должно преобразовываться в ожидаемый тип.", "неверное значение становится NULL"),
        ("future_date", future_bad, "Дата публикации не должна быть позже даты проверки.", "строка исключается"),
        ("salary", salary_bad, "Положительная упорядоченная вилка; сумма на руки 10000–2000000 руб.", "зарплата становится NULL"),
        ("salary_conversion", conversion_bad, "Указанная зарплата должна иметь курс валюты и признак gross.", "зарплата становится NULL"),
        ("skills", skills_bad, "В массиве навыков нет пустых элементов и повторов.", "выполнение останавливается"),
    ]
    totals = df.agg(*[F.sum(F.when(condition, 1).otherwise(0)).alias(name)
                      for name, condition, _, _ in rules]).first().asDict()
    checks = [{"check": name, "violations": totals[name] or 0, "reason": reason, "action": action}
              for name, _, reason, action in rules]
    # Дубли vacancy_id умножили бы строки при соединении навыков в пары и тройки.
    duplicates = df.groupBy("vacancy_id").count().filter("count > 1").count()
    checks.append({"check": "unique_id", "violations": duplicates,
                   "reason": "Один vacancy_id должен соответствовать одной вакансии.",
                   "action": "выполнение останавливается"})
    if duplicates or totals["skills"]:
        raise ValueError(f"Нарушена уникальность вакансий или навыков: {checks}")
    df = df.withColumn("salary_hw3", F.when((F.col("currency") == "RUR") &
                                           (F.col("_gross") == "false"), salary))
    df = df.withColumn("salary_net_rub", F.when(~salary_bad & ~conversion_bad, F.round(net, 2)))
    df = df.filter(~required_bad & ~F.coalesce(future_bad, F.lit(False)))
    return df.drop(*[f"_{column}" for column in converted]), checks


def aggregate_stacks(silver: DataFrame, threshold: int, salary_column: str = "salary_net_rub"):
    skills = silver.select("vacancy_id", F.explode("skills").alias("skill"),
                           F.col(salary_column).alias("salary"))
    singles = skills.select("vacancy_id", F.array("skill").alias("skills"), "salary")
    pairs = (skills.alias("a").join(skills.alias("b"),
             (F.col("a.vacancy_id") == F.col("b.vacancy_id")) & (F.col("a.skill") < F.col("b.skill")))
             .select(F.col("a.vacancy_id").alias("vacancy_id"),
                     F.array("a.skill", "b.skill").alias("skills"), F.col("a.salary").alias("salary")))
    triples = (pairs.alias("p").join(skills.alias("c"),
               (F.col("p.vacancy_id") == F.col("c.vacancy_id")) &
               (F.element_at(F.col("p.skills"), 2) < F.col("c.skill")))
               .select(F.col("p.vacancy_id").alias("vacancy_id"),
                       F.concat(F.col("p.skills"), F.array("c.skill")).alias("skills"),
                       F.col("p.salary").alias("salary")))
    # Навыки уникальны и упорядочены, поэтому одна вакансия даёт каждому стеку одно вхождение.
    stacks = singles.unionByName(pairs).unionByName(triples)
    stats = stacks.groupBy("skills").agg(F.count("*").alias("vacancies"),
                                        F.count("salary").alias("salary_n"),
                                        F.median("salary").alias("median_salary"))
    # Порог относится к числу раскрытых зарплат, а не к общему числу вакансий.
    return stats.withColumn("k", F.size("skills")).withColumn(
        "median_salary", F.when(F.col("salary_n") >= threshold, F.col("median_salary")))
