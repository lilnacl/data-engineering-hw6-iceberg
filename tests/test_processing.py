from datetime import date

import pytest
from pyspark.sql import types as T


FIELDS = ["vacancy_id", "name", "role", "key_skills", "published_at",
          "snapshot_date", "salary_from", "salary_to", "currency", "gross"]


def raw(spark, rows):
    defaults = dict(vacancy_id="1", name="Go developer",
                    role="Программист, разработчик", key_skills="Go; SQL",
                    published_at="2024-01-02", snapshot_date="2024-08-25",
                    salary_from=None, salary_to=None, currency=None, gross=None)
    return spark.createDataFrame(
        [defaults | row for row in rows],
        T.StructType([T.StructField(name, T.StringType()) for name in FIELDS]),
    )


def rates(spark):
    return spark.createDataFrame(
        [("RUR", date(2024, 1, 2), 1.0), ("USD", date(2024, 1, 2), 90.0)],
        "currency string, published_at date, rub_rate double",
    )


def prepare(spark, rows):
    from src.processing import prepare_silver
    return prepare_silver(raw(spark, rows), rates(spark), date(2026, 12, 8))


def test_variant_word_boundaries_and_skill_normalization(spark):
    frame, _ = prepare(spark, [
        {"key_skills": " Golang ; SQL; sql ; ; GO "},
        {"vacancy_id": "2", "name": "Google Sheets", "key_skills": "Django"},
        {"vacancy_id": "3", "name": "Java", "key_skills": "Golang;Git"},
        {"vacancy_id": "4", "name": "Go", "role": "Аналитик"},
        {"vacancy_id": "5", "key_skills": None},
    ])
    selected = {row.vacancy_id: row.skills for row in frame.collect()}
    assert selected == {1: ["go", "sql"], 3: ["git", "go"], 5: []}


@pytest.mark.parametrize("values,expected", [
    ({"salary_from": "100000", "salary_to": "200000", "currency": "RUR", "gross": "false"}, 150000.0),
    ({"salary_from": "100000", "currency": "RUR", "gross": "true"}, 87000.0),
    ({"salary_to": "200000", "currency": "RUR", "gross": "false"}, 200000.0),
    ({"salary_from": "2000", "currency": "USD", "gross": "true"}, 156600.0),
    ({}, None),
])
def test_net_salary_with_bounds_and_exchange_rate(spark, values, expected):
    frame, _ = prepare(spark, [values])
    assert frame.first().salary_net_rub == expected


def test_bad_salary_does_not_remove_vacancy_and_quality_has_reasons(spark):
    frame, checks = prepare(spark, [
        {"salary_from": "200000", "salary_to": "100000", "currency": "RUR", "gross": "false"},
        {"vacancy_id": "2", "salary_from": "wrong", "currency": "RUR", "gross": "false"},
        {"vacancy_id": "3", "published_at": "2099-01-01"},
        {"vacancy_id": "4", "name": "", "key_skills": "Go"},
    ])
    rows = frame.collect()
    assert {r.vacancy_id for r in rows} == {1, 2}
    assert all(r.salary_net_rub is None for r in rows)
    by_name = {r["check"]: r for r in checks}
    assert len(by_name) >= 4
    assert by_name["future_date"]["violations"] == 1
    assert by_name["required_fields"]["violations"] == 1
    assert by_name["types"]["violations"] == 1
    assert by_name["salary"]["violations"] == 1
    assert all(r["reason"] for r in checks)


def test_exact_median_counts_and_threshold_change(spark):
    from src.processing import aggregate_stacks
    rows = [(i, ["go", "sql", "git"], float(10000 + i * 1000)) for i in range(10)]
    rows.append((11, ["go", "sql", "git"], None))
    frame = spark.createDataFrame(rows, "vacancy_id long, skills array<string>, salary_net_rub double")
    old = aggregate_stacks(frame, 30).collect()
    new = aggregate_stacks(frame, 10).collect()
    assert len(old) == len(new) == 7
    assert {row.k for row in new} == {1, 2, 3}
    assert all(row.vacancies == 11 and row.salary_n == 10 for row in new)
    assert all(row.median_salary is None for row in old)
    assert all(row.median_salary == 14500.0 for row in new)


def test_stack_threshold_uses_salary_count(spark):
    from src.processing import aggregate_stacks
    frame = spark.createDataFrame(
        [(i, ["go"], 100000.0 if i < 9 else None) for i in range(30)],
        "vacancy_id long, skills array<string>, salary_net_rub double",
    )
    row = aggregate_stacks(frame, 10).first()
    assert row.vacancies == 30
    assert row.salary_n == 9
    assert row.median_salary is None
