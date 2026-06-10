#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
export JAVA_HOME=${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}
export SPARK_HOME=${SPARK_HOME:-/opt/spark}
export HADOOP_HOME=${HADOOP_HOME:-/opt/hadoop}
export PYTHONPATH="$PROJECT_ROOT/src:${PYTHONPATH:-}"
export PATH=$PATH:$SPARK_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin
if [[ -x "$PROJECT_ROOT/.venv/bin/python" ]]; then
  export PYSPARK_PYTHON="$PROJECT_ROOT/.venv/bin/python"
  export PYSPARK_DRIVER_PYTHON="$PROJECT_ROOT/.venv/bin/python"
fi

spark-submit \
  --master local[*] \
  --conf spark.sql.sources.partitionOverwriteMode=dynamic \
  "$PROJECT_ROOT/src/quant_pipeline/spark_jobs/build_factor_panel.py" "$@"
