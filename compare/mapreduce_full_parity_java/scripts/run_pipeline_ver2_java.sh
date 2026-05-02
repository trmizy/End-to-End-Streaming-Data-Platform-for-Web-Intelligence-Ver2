#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

# Required env
: "${HADOOP_HOME:?HADOOP_HOME is required}"
: "${PGHOST:?PGHOST is required}"
: "${PGPORT:?PGPORT is required}"
: "${PGDATABASE:?PGDATABASE is required}"
: "${PGUSER:?PGUSER is required}"
: "${PGPASSWORD:?PGPASSWORD is required}"

export PATH="$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH"

cd "$ROOT_DIR"
mvn -q -DskipTests package

JAR_PATH="$(ls -1 target/*-shaded.jar 2>/dev/null | head -n 1 || true)"
if [[ -z "$JAR_PATH" ]]; then
  # maven-shade-plugin can replace the original artifact instead of keeping *-shaded.jar
  JAR_PATH="$(ls -1 target/mapreduce-full-parity-java-*.jar 2>/dev/null | grep -v '/original-' | head -n 1 || true)"
fi
if [[ -z "$JAR_PATH" ]]; then
  echo "Cannot find runnable jar in target/."
  exit 1
fi

echo "Running jar: $JAR_PATH"

hadoop jar "$JAR_PATH" com.hk2.crypto.ver2.Ver2PipelineRunner
