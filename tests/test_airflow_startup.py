import os
from pathlib import Path
import subprocess
import tempfile
import unittest


class AirflowStartupTest(unittest.TestCase):
    def test_removes_stale_pid_before_starting_airflow(self):
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            pid_file = home / "airflow-webserver.pid"
            pid_file.write_text("27")
            airflow = home / "airflow"
            airflow.write_text('#!/bin/sh\ntest ! -e "$AIRFLOW_HOME/airflow-webserver.pid" && test "$1" = standalone\n')
            airflow.chmod(0o755)
            environment = {**os.environ, "AIRFLOW_HOME": directory, "PATH": f"{directory}:{os.environ['PATH']}"}
            script = Path(__file__).resolve().parents[1] / "airflow-startup.sh"
            result = subprocess.run(["bash", str(script)], env=environment, check=False)
            self.assertEqual(result.returncode, 0)
            self.assertFalse(pid_file.exists())


if __name__ == "__main__":
    unittest.main()
