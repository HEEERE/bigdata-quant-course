#!/usr/bin/env bash
set -euo pipefail

export JAVA_HOME=${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}
export HIVE_HOME=${HIVE_HOME:-/opt/hive}
export HADOOP_HOME=${HADOOP_HOME:-/opt/hadoop}
export PATH=$PATH:$HIVE_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin

PROJECT_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
HIVE_URL=${HIVE_URL:-jdbc:hive2://localhost:10001/default}

beeline -u "$HIVE_URL" -f "$PROJECT_ROOT/sql/hive/raw_layer.v1.sql"
beeline -u "$HIVE_URL" -f "$PROJECT_ROOT/sql/hive/ods_layer.v1.sql"
beeline -u "$HIVE_URL" -f "$PROJECT_ROOT/sql/hive/canonical_layer.v1.sql"
