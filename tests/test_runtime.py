import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from inventory.runtime import settings


class RuntimeTests(unittest.TestCase):
    def test_checked_in_config(self):
        config = settings()
        self.assertEqual(config["timezone"], "UTC")
        self.assertIn(config["master"], ("local[1]", "local[2]"))

    def test_unsafe_settings_fail_before_spark_startup(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "settings.json"
            for key, value in (("master", "local[*]"), ("master", "remote"),
                               ("timezone", "IST"), ("shuffle_partitions", 0),
                               ("shuffle_partitions", True), ("shuffle_partitions", 65)):
                with self.subTest(key=key, value=value):
                    path.write_text(json.dumps({**settings(), key: value}))
                    with self.assertRaises(ValueError):
                        settings(path)
