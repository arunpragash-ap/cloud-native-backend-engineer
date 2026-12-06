import unittest
from unittest.mock import patch

from app.health import ProcessHealth


class HealthTest(unittest.TestCase):
    def test_process_dependencies_and_heartbeat(self):
        for role in ("worker", "scheduler", "publisher"):
            with self.subTest(role=role):
                health = ProcessHealth(role)
                broker = None if role == "scheduler" else True
                health.update(False, broker)
                self.assertEqual(health.report()[0], 503)
                if broker:
                    health.update(True, False)
                    self.assertEqual(health.report()[0], 503)
                with patch("app.health.time.monotonic", return_value=100):
                    health.update(True, broker)
                    self.assertEqual(health.report()[0], 200)
                with patch("app.health.time.monotonic", return_value=111):
                    self.assertEqual(health.report()[0], 503)
