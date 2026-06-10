#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
export JAVA_HOME=${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}
export HADOOP_HOME=${HADOOP_HOME:-/opt/hadoop}
export HIVE_HOME=${HIVE_HOME:-/opt/hive}
export SPARK_HOME=${SPARK_HOME:-/opt/spark}
export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$HIVE_HOME/bin:$SPARK_HOME/bin

status=0

check() {
  local name=$1
  shift
  if "$@" >/tmp/quant_healthcheck.out 2>&1; then
    echo "OK   $name"
  else
    echo "FAIL $name"
    sed 's/^/     /' /tmp/quant_healthcheck.out | tail -20
    status=1
  fi
}

check "python venv dependencies" "$PROJECT_ROOT/.venv/bin/python" - <<'PY'
import akshare, pandas, pyarrow, tushare, yaml
PY
check "spark-submit available" spark-submit --version
check "hdfs root exists" hdfs dfs -test -d /quant/v1
for layer in raw ods dwd dws ads; do
  check "hdfs layer /quant/v1/$layer" hdfs dfs -test -d "/quant/v1/$layer"
done
check "hive databases/tables" beeline -u jdbc:hive2://localhost:10001/default -e 'SHOW TABLES IN raw; SHOW TABLES IN ods; SHOW TABLES IN dwd; SHOW TABLES IN dws; SHOW TABLES IN ads; DESCRIBE ads.strategy_suggestion;'

if [[ -z "${TUSHARE_TOKEN:-}" ]]; then
  echo "WARN TUSHARE_TOKEN is not set; Task B will fail until it is exported"
fi

exit "$status"
