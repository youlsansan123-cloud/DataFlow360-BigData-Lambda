"""
Suite de tests unitaires — DataFlow 360.

Exécutable sans Docker ni services externes :
    python -m unittest discover -s tests -v
    # ou : pytest -v
"""
import importlib.util
import json
import sys
import tempfile
import types
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
HAS_PANDAS = importlib.util.find_spec("pandas") is not None
HAS_PYARROW = importlib.util.find_spec("pyarrow") is not None


def _load_module(name: str, rel_path: str, mock_optional: tuple[str, ...] = ()):
    saved = {}
    try:
        for mod_name in mock_optional:
            if importlib.util.find_spec(mod_name) is None and mod_name not in sys.modules:
                stub = types.ModuleType(mod_name)
                stub.KafkaProducer = object
                stub.KafkaConsumer = object
                sys.modules[mod_name] = stub
                saved[mod_name] = None
        spec = importlib.util.spec_from_file_location(name, REPO_ROOT / rel_path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    finally:
        for mod_name in saved:
            sys.modules.pop(mod_name, None)


class TestProducerEvents(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.producer = _load_module(
            "df360_producer", "ingestion-streaming/producer.py", mock_optional=("kafka",)
        )

    def test_build_event_schema_and_bounds(self):
        for _ in range(30):
            ev = self.producer.build_event()
            self.assertEqual(
                set(ev.keys()), {"vente_id", "produit", "prix", "quantite", "timestamp"}
            )
            self.assertIn(ev["produit"], self.producer.PRIX_CATALOGUE)
            p_min, p_max = self.producer.PRIX_CATALOGUE[ev["produit"]]
            self.assertGreaterEqual(ev["prix"], p_min)
            self.assertLessEqual(ev["prix"], p_max)
            self.assertEqual(ev["prix"] % 1000, 0)
            self.assertTrue(1 <= ev["quantite"] <= 5)
            self.assertIsInstance(ev["timestamp"], float)


class TestConsumerLogic(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.producer = _load_module(
            "df360_producer_c", "ingestion-streaming/producer.py", mock_optional=("kafka",)
        )
        cls.consumer = _load_module(
            "df360_consumer",
            "ingestion-streaming/consumer.py",
            mock_optional=("kafka", "pandas"),
        )

    def test_deserialize_valid_event(self):
        ev = self.producer.build_event()
        raw = json.dumps(ev).encode("utf-8")
        self.assertEqual(self.consumer.deserialize_event(raw), ev)

    def test_deserialize_invalid_payloads_return_none(self):
        self.assertIsNone(self.consumer.deserialize_event(b"not-valid-json"))
        self.assertIsNone(self.consumer.deserialize_event(b"\xff\xfe"))
        self.assertIsNone(
            self.consumer.deserialize_event(json.dumps({"vente_id": 1}).encode("utf-8"))
        )

    @unittest.skipUnless(HAS_PANDAS and HAS_PYARROW, "pandas + pyarrow requis pour le test Parquet")
    def test_append_to_parquet_does_not_overwrite(self):
        batch1 = [self.producer.build_event() for _ in range(4)]
        batch2 = [self.producer.build_event() for _ in range(3)]
        with tempfile.TemporaryDirectory() as tmpdir:
            target = Path(tmpdir) / "nested" / "ventes.parquet"
            n1 = self.consumer.append_to_parquet(batch1, target)
            n2 = self.consumer.append_to_parquet(batch2, target)
            self.assertEqual(n1, 4)
            self.assertEqual(n2, 7)
            self.assertTrue(target.exists())


class TestProjectStructure(unittest.TestCase):
    def test_compose_files_share_hadoop_network_and_avoid_port_conflict(self):
        compose_files = [
            "infrastructure/docker-compose.yml",
            "analytics-engine/docker-compose.spark.yml",
            "ingestion-streaming/docker-compose.yml",
            "etl-governance/docker-compose.yml",
        ]
        for rel in compose_files:
            content = (REPO_ROOT / rel).read_text(encoding="utf-8")
            self.assertIn("hadoop:", content, f"Réseau hadoop manquant dans {rel}")
            self.assertIn("external: true", content, f"Réseau externe manquant dans {rel}")

        etl_compose = (REPO_ROOT / "etl-governance/docker-compose.yml").read_text(encoding="utf-8")
        self.assertIn("ADMINER_PORT:-8082", etl_compose)

    def test_serving_layer_sql_schema_exists(self):
        sql = (REPO_ROOT / "etl-governance/sql/init_serving_layer.sql").read_text(encoding="utf-8")
        self.assertIn("CREATE TABLE IF NOT EXISTS kpi_produits", sql)
        self.assertIn("CREATE TABLE IF NOT EXISTS kpi_horaires", sql)

    def test_spark_batch_job_exists(self):
        job = REPO_ROOT / "analytics-engine/jobs/ventes_batch_analytics.py"
        self.assertTrue(job.exists())


if __name__ == "__main__":
    unittest.main()
