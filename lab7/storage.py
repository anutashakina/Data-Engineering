import csv
import hashlib
import os
from pathlib import Path
from zipfile import ZipFile

import pyarrow as pa
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

from lab6.lake import open_catalog

LAB = Path(__file__).resolve().parent
ROOT = LAB.parent
DB = ROOT / "lab6/.local/lab7"
RESULT = LAB / "results"
FIELDS = ["vacancy_id", "grade", "work_format", "model", "answered_at"]


def catalog():
    if not (DB / "catalog.db").exists():
        with ZipFile(ROOT / "lab6/results/silver-gold.zip") as archive:
            archive.extractall(DB)
    # Iceberg stores relative paths in the lab6 manifests.
    os.chdir(DB)
    return open_catalog()


def prepare(db, out):
    rows = db.load_table("silver.vacancies").scan(
        selected_fields=("source", "vacancy_id", "publication_date", "name")
    ).to_arrow().to_pylist()
    rows.sort(key=lambda r: (r["publication_date"], int(r["vacancy_id"])), reverse=True)
    by_key = {(r["source"], r["vacancy_id"]): r for r in rows}
    if len(by_key) != len(rows):
        raise ValueError("Повтор ключа в Silver")

    # Silver from lab6 lacks description. Restore only this field without normalizing it.
    csv.field_size_limit(2**31 - 1)
    with (ROOT / "data/vacancies.csv").open(encoding="utf-8-sig", newline="") as stream:
        for raw in csv.DictReader(stream):
            row = by_key.get((raw["source"], raw["vacancy_id"]))
            if row is not None:
                if "description" in row or row["name"] != raw["name"]:
                    raise ValueError(f"Неоднозначное соответствие {raw['vacancy_id']}")
                row["description"] = raw["description"]
    seen = set()
    batch = []
    selection = []
    for row in rows:
        desc = row["description"]
        if desc not in seen:
            seen.add(desc)
            if len(batch) < 150:
                batch.append(dict(vacancy_id=int(row["vacancy_id"]), name=row["name"], description=desc))
                selection.append((row["publication_date"], row["vacancy_id"],
                                  hashlib.sha256(desc.encode("utf-8")).hexdigest()))
    if len({r["vacancy_id"] for r in batch}) != 150:
        raise ValueError("Нужно 150 уникальных ID")
    with (out / "selection.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["publication_date", "vacancy_id", "description_sha256"])
        writer.writerows(selection)
    stats = f"silver={len(rows)} distinct_descriptions={len(seen)} selected={len(batch)}"
    (out / "selection.log").write_text(stats + "\n", encoding="utf-8")
    print(stats, flush=True)
    return batch


def create_answers(db, table):
    schema = Schema(*(NestedField(i, field, LongType() if i == 1 else StringType())
                      for i, field in enumerate(FIELDS, 1)))
    db.create_table(table, schema)


def append(table, rows):
    table.append(pa.Table.from_pylist(rows, schema=table.schema().as_arrow()))


def verify(table, ids, path):
    rows = table.refresh().scan().to_arrow().to_pylist()
    actual = {r["vacancy_id"] for r in rows}
    missing, extra = set(ids) - actual, actual - set(ids)
    print(f"rows={len(rows)} duplicates={len(rows)-len(actual)} missing={sorted(missing)} extra={sorted(extra)}")
    if missing or extra or len(rows) != len(actual) or len(actual) != len(ids):
        raise ValueError("Нарушена целостность ответов")
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(sorted(rows, key=lambda r: r["answered_at"]))
    return dict(rows=len(rows), duplicates=len(rows)-len(actual), missing=len(missing), extra=len(extra))
