#!/usr/bin/env bash
set -e

export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export HIVE_HOME=/opt/hive
export HADOOP_HOME=/opt/hadoop
export PATH=$PATH:$HIVE_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin

LOG_DIR=/home/jzy/bigdata-quant-course/logs
LOG_FILE=$LOG_DIR/hiveserver2.log
mkdir -p "$LOG_DIR"

if ss -ltn | grep -q ':10001 '; then
  echo "HiveServer2 already appears to be listening on localhost:10001"
else
  setsid -f env -u DEBUG hiveserver2 > "$LOG_FILE" 2>&1 < /dev/null
  for _ in {1..30}; do
    if ss -ltn | grep -q ':10001 '; then
      break
    fi
    sleep 2
  done
  if ! ss -ltn | grep -q ':10001 '; then
    echo "HiveServer2 did not start listening on localhost:10001" >&2
    tail -40 "$LOG_FILE" >&2
    exit 1
  fi
fi

jps
