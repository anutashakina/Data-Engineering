import csv
import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock, patch

from .backend import MODEL, classify
from .run import wait_for_partition
from .services import now
from .storage import FIELDS, append, create_answers, open_catalog, verify


class Lab7Tests(unittest.TestCase):
    @patch("lab7.run.time.sleep")
    def test_partition_ready(self, sleep):
        admin = Mock()
        def metadata(parts):
            topic = SimpleNamespace(error=None, partitions=parts)
            return SimpleNamespace(topics={"vacancies": topic})

        admin.list_topics.side_effect = [
            SimpleNamespace(topics={}), metadata({}),
            metadata({0: SimpleNamespace(error=None, leader=-1)}),
            metadata({0: SimpleNamespace(error=None, leader=1)}),
            metadata({0: None, 1: None}),
        ]
        wait_for_partition(admin, "vacancies")
        self.assertEqual(sleep.call_count, 3)
        with self.assertRaisesRegex(RuntimeError, "получено 2"):
            wait_for_partition(admin, "vacancies")

    def test_rules(self):
        cases = [
            ("Младший разработчик", "работа в офисе", "junior", "офис"),
            ("C++ Middle", "Возможна удалённая работа", "middle", "удалённо"),
            ("Ведущий инженер", "гибридный график, офис", "lead", "гибрид"),
            ("Старший программист", "Удалёнка не предусмотрена", "senior", "не указано"),
            ("C++", "Разработка ПО", "unknown", "не указано"),
        ]
        for title, body, grade, mode in cases:
            with self.subTest(title=title):
                self.assertEqual(classify(title, body), (grade, mode))

    def test_iceberg(self):
        original = Path.cwd()
        with TemporaryDirectory() as tmp:
            os.chdir(tmp)
            db = open_catalog()
            try:
                db.create_namespace("gold")
                create_answers(db, "gold.test")
                table = db.load_table("gold.test")
                self.assertEqual(table.scan().to_arrow().num_rows, 0)
                rows = [dict(vacancy_id=i, grade="unknown", work_format="офис",
                             model=MODEL, answered_at=now()) for i in range(150)]
                for start in range(0, 150, 5):
                    append(table, rows[start:start+5])
                path = Path("test.csv")
                verify(table, set(range(150)), path)
                with path.open(encoding="utf-8-sig") as file:
                    reader = csv.DictReader(file)
                    self.assertEqual(reader.fieldnames, FIELDS)
                    self.assertEqual({int(r["vacancy_id"]) for r in reader}, set(range(150)))
                append(table, rows[:1])
                with self.assertRaises(ValueError):
                    verify(table, set(range(151)), path)
            finally:
                db.engine.dispose()
                os.chdir(original)
