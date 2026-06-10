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

HDFS_ROOT=/quant/v1
args=("$@")
for ((index = 0; index < ${#args[@]}; index++)); do
  if [[ "${args[$index]}" == "--hdfs-root" && $((index + 1)) -lt ${#args[@]} ]]; then
    HDFS_ROOT=${args[$((index + 1))]}
  elif [[ "${args[$index]}" == --hdfs-root=* ]]; then
    HDFS_ROOT=${args[$index]#*=}
  fi
done

spark-submit \
  --master local[*] \
  --conf spark.sql.sources.partitionOverwriteMode=dynamic \
  "$PROJECT_ROOT/src/quant_pipeline/spark_jobs/build_strategy_suggestions.py" "$@"

if [[ "$HDFS_ROOT" != file://* ]]; then
  export HIVE_HOME=${HIVE_HOME:-/opt/hive}
  export PATH=$PATH:$HIVE_HOME/bin
  HIVE_URL=${HIVE_URL:-jdbc:hive2://localhost:10001/default}
  beeline --silent=true -u "$HIVE_URL" -e "MSCK REPAIR TABLE ads.strategy_suggestion;"
fi
