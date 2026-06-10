#!/usr/bin/env bash
set -euo pipefail

export JAVA_HOME=${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}
export HADOOP_HOME=${HADOOP_HOME:-/opt/hadoop}
export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin

HDFS_ROOT=${HDFS_ROOT:-/quant/v1}
LAYERS=(raw ods dwd dws ads)

for layer in "${LAYERS[@]}"; do
  hdfs dfs -mkdir -p "$HDFS_ROOT/$layer"
done

# Keep permissions simple for a local research environment. Tighten before shared use.
hdfs dfs -chmod -R 755 "$HDFS_ROOT"

hdfs dfs -ls "$HDFS_ROOT"
