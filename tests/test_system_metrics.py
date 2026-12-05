import tempfile
from pathlib import Path
import unittest

import app


class SystemMetricsTests(unittest.TestCase):
    def test_linux_proc_metrics_report_cpu_delta_and_available_memory(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "stat").write_text("cpu  100 0 100 800 0 0 0 0 0 0\n", encoding="utf-8")
            (root / "meminfo").write_text(
                "MemTotal: 1000 kB\nMemAvailable: 400 kB\n", encoding="utf-8",
            )
            first = app._system_metrics(root)
            self.assertEqual(first["cpu_percent"], 0.0)
            self.assertEqual(first["memory_percent"], 60.0)

            (root / "stat").write_text("cpu  140 0 120 840 0 0 0 0 0 0\n", encoding="utf-8")
            second = app._system_metrics(root)
            self.assertEqual(second["cpu_percent"], 60.0)
            self.assertEqual(second["memory_percent"], 60.0)

    def test_missing_proc_files_return_unavailable_values(self):
        with tempfile.TemporaryDirectory() as folder:
            result = app._system_metrics(Path(folder))
        self.assertIsNone(result["cpu_percent"])
        self.assertIsNone(result["memory_percent"])


if __name__ == "__main__":
    unittest.main()
