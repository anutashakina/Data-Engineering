import csv
import json
from datetime import datetime, timezone
from pathlib import Path

from .processing import top_stacks


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")


def write_csv(path, rows):
    if not rows:
        return
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys())
        writer.writeheader()
        for row in rows:
            writer.writerow({key: json.dumps(value, ensure_ascii=False) if isinstance(value, list) else value
                             for key, value in row.items()})


def compare_hw3(stacks, reference, output):
    counts = {}
    with (reference / "salary_comparisons.csv").open(encoding="utf-8", newline="") as stream:
        salary_rows = list(csv.DictReader(stream))
    for size in (1, 2, 3):
        with (reference / f"skills_{size}.csv").open(encoding="utf-8", newline="") as stream:
            counts.update({tuple(json.loads(row["skills"])): int(row["vacancies"]) for row in csv.DictReader(stream)})
    before = {}
    for size in (1, 2, 3):
        candidates = ((stack, count) for stack, count in counts.items() if len(stack) == size)
        before.update({(size, rank): stack for rank, (stack, _) in enumerate(
            sorted(candidates, key=lambda row: (-row[1], row[0]))[:10], 1,
        )})
    actual = {tuple(row.skills): row.asDict() for row in stacks.collect()}
    salary_checks = {}
    for row in salary_rows:
        for key, prefix in (("skills", ""), ("baseline", "baseline_")):
            salary_checks[tuple(json.loads(row[key]))] = (
                int(row[prefix + "salary_count"]), float(row[prefix + "median_net_rub"]),
            )
    confirmed = sum(
        stack in actual and actual[stack]["hw3_salary_count"] == count and actual[stack]["hw3_median"] == median
        for stack, (count, median) in salary_checks.items()
    )
    rows = []
    for row in top_stacks(stacks).collect():
        old_stack = before.get((row.size, row.rank))
        rows.append({
            "size": row.size, "rank": row.rank, "skills": row.skills, "vacancies": row.vacancies,
            "hw3_rank_skills": list(old_stack) if old_stack else None,
            "hw3_vacancies": counts.get(tuple(row.skills)),
            "hw3_salary_count": row.hw3_salary_count,
            "hw3_median_at_30": row.hw3_median if row.hw3_salary_count >= 30 else None,
            "salary_count": row.salary_count,
            "median_at_30": row.median if row.salary_count >= 30 else None,
        })
    differences = sum(counts.get(stack) != actual.get(stack, {}).get("vacancies") for stack in counts.keys() | actual.keys())
    write_csv(output / "top10_hw3.csv", rows)
    return {
        "top_rows": len(rows),
        "matching_ranks_and_counts": sum(
            row["skills"] == row["hw3_rank_skills"] and row["vacancies"] == row["hw3_vacancies"] for row in rows
        ),
        "frequency_differences": differences,
        "published_salary_stacks": len(salary_checks),
        "confirmed_published_salary_stacks": confirmed,
        "top_medians_changed": sum(row["hw3_median_at_30"] != row["median_at_30"] for row in rows),
    }


def read_versions(table, output):
    previous = table.snapshot_by_name("hw3")
    current = table.current_snapshot()
    snapshots = table.inspect.snapshots().to_pylist()
    history = table.inspect.history().to_pylist()
    write_json(output / "snapshots.json", {
        "refs": {"hw3": previous.snapshot_id, "main": current.snapshot_id},
        "snapshots": snapshots, "history": history,
    })
    previous_rows = table.scan(snapshot_id=previous.snapshot_id).to_arrow().to_pylist()
    current_rows = table.scan().to_arrow().to_pylist()
    old = {tuple(row["skills"]): row for row in previous_rows}
    new = {tuple(row["skills"]): row for row in current_rows}
    if old.keys() != new.keys():
        raise RuntimeError("При смене порога изменился состав стеков")
    changes = []
    stats = []
    for size in (1, 2, 3):
        keys = sorted(stack for stack in old if len(stack) == size)
        before = after = 0
        for stack in keys:
            a, b = old[stack], new[stack]
            old_median, new_median = a["median_net_rub"], b["median_net_rub"]
            n = b["salary_count"]
            if (a["vacancies"], a["salary_count"]) != (b["vacancies"], n):
                raise RuntimeError(f"Изменилась частота стека {stack}")
            if (old_median is not None) != (n >= 30) or (new_median is not None) != (n >= 10):
                raise RuntimeError(f"Неверный порог медианы для {stack}")
            if old_median is not None and old_median != new_median:
                raise RuntimeError(f"Изменилась уже опубликованная медиана для {stack}")
            before += old_median is not None
            after += new_median is not None
            if old_median != new_median:
                changes.append({"size": size, "skills": list(stack), "salary_count": n,
                                "median_hw3": old_median, "median_current": new_median})
        stats.append({"size": size, "stacks": len(keys), "median_hw3": before,
                      "median_current": after, "new_medians": after - before})
    write_csv(output / "snapshot_changes.csv", changes)
    for label, rows in (("hw3", previous_rows), ("current", current_rows)):
        top = []
        for size in (1, 2, 3):
            ranked = sorted((row for row in rows if row["size"] == size),
                            key=lambda row: (-row["vacancies"], row["skills"]))[:10]
            top.extend({"rank": rank, **row} for rank, row in enumerate(ranked, 1))
        write_csv(output / f"snapshot_top10_{label}.csv", top)
    return {
        "hw3": previous.snapshot_id, "current": current.snapshot_id, "versions": stats,
        "snapshot_log": [
            {"id": s.snapshot_id, "parent": s.parent_snapshot_id,
             "time_utc": datetime.fromtimestamp(s.timestamp_ms / 1000, tz=timezone.utc).isoformat()}
            for s in table.snapshots()
        ],
    }
