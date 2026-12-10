import csv
from itertools import islice
from pathlib import Path
import sqlite3
from zipfile import ZIP_DEFLATED, ZipFile

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.transforms import MonthTransform
from pyiceberg.types import NestedField, StringType


TABLES = ("bronze.vacancies", "silver.vacancies", "gold.skill_stacks")


def open_catalog():
    return load_catalog(
        "lab6", type="sql", uri="sqlite:///catalog.db", warehouse="warehouse",
        **{"py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO"},
    )


def bronze(catalog, source):
    csv.field_size_limit(2**31 - 1)
    with source.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        names = next(reader)
        schema = Schema(*(NestedField(i, name, StringType()) for i, name in enumerate(names, 1)))
        table = catalog.create_table(TABLES[0], schema, properties={"write.parquet.compression-codec": "zstd"})
        arrow_schema = table.schema().as_arrow()
        count = 0
        with table.transaction() as transaction:
            while rows := list(islice(reader, 10000)):
                if any(len(row) != len(names) for row in rows):
                    raise ValueError(f"Неверное число полей рядом со строкой {reader.line_num}")
                columns = list(zip(*rows))
                transaction.append(pa.Table.from_arrays(
                    [pa.array(column, type=field.type) for column, field in zip(columns, arrow_schema)],
                    schema=arrow_schema,
                ))
                count += len(rows)
    return catalog.load_table(TABLES[0]), count


def spark_bronze(spark, table):
    # Iceberg selects the live files. Bronze uses append only and has no row deletes.
    files = [Path(task.file.file_path).resolve().as_uri() for task in table.scan().plan_files()]
    return spark.read.parquet(*files)


def silver(catalog, rows):
    table = catalog.create_table(TABLES[1], rows.schema)
    with table.update_spec() as spec:
        spec.add_field("publication_date", MonthTransform(), "publication_month")
    table.append(rows)
    return table


def archive_tables(catalog, archive_path):
    # Metadata and manifests refer to warehouse/ paths relative to catalog.db.
    copy = Path("submission-catalog.db")
    source = sqlite3.connect("catalog.db")
    target = sqlite3.connect(copy)
    try:
        source.backup(target)
    finally:
        target.close()
        source.close()
    try:
        with sqlite3.connect(copy) as db:
            db.execute("DELETE FROM iceberg_tables WHERE table_namespace = ?", ("bronze",))
            db.execute("DELETE FROM iceberg_namespace_properties WHERE namespace = ?", ("bronze",))
    finally:
        db.close()
    with ZipFile(archive_path, "w", compression=ZIP_DEFLATED) as archive:
        archive.write(copy, "catalog.db")
        for name in TABLES[1:]:
            folder = Path(catalog.load_table(name).location())
            for path in sorted(folder.rglob("*")):
                if path.is_file():
                    archive.write(path, path.as_posix())
    copy.unlink()
