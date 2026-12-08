import csv


def test_original_multistatement_sql_runs_with_local_csv(tmp_path):
    from src.reference import hw3_reference
    source = tmp_path / "sample.csv"
    fields = ["vacancy_id", "name", "role", "key_skills", "currency", "gross",
              "salary_from", "salary_to", "area"]
    with source.open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(fields)
        writer.writerow([1, "Go developer", "Программист, разработчик", "Golang;SQL", "RUR", "false", 100000, 200000, "Москва"])
        writer.writerow([2, "Go developer", "Программист, разработчик", "Go", "RUR", "true", 100000, "", "Москва"])
    rows = {tuple(r["skills"]): r for r in hw3_reference(source).to_pylist()}
    assert rows[("go",)]["vacancies"] == 2
    assert rows[("go",)]["salary_n"] == 1
    assert rows[("go",)]["median_salary"] == 150000.0
    assert rows[("go", "sql")]["vacancies"] == 1
