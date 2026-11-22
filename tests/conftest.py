"""Bootstrap Spark/Delta so the script-style checks run under pytest.

Spark is installed outside the conda environment (spark-submit on PATH), so the
PySpark package has to be added to sys.path and the Delta connector has to be
requested through PYSPARK_SUBMIT_ARGS before the test modules import pyspark.
"""

import os
import shutil
import sys
from pathlib import Path


def _bootstrap_spark():
    try:
        import pyspark  # noqa: F401
    except ModuleNotFoundError:
        spark_submit = shutil.which("spark-submit")
        if spark_submit:
            spark_home = Path(spark_submit).resolve().parent.parent
            python_dir = spark_home / "python"
            if python_dir.is_dir():
                sys.path.insert(0, str(python_dir))
                # pyspark imports py4j from the zip shipped with Spark
                for archive in sorted((python_dir / "lib").glob("py4j-*-src.zip")):
                    sys.path.insert(0, str(archive))

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    os.environ.setdefault(
        "PYSPARK_SUBMIT_ARGS",
        "--packages io.delta:delta-spark_2.12:3.3.2 pyspark-shell",
    )


_bootstrap_spark()
