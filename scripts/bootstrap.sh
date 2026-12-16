#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p .runtime/kafka
"${PORTFOLIO_PYTHON:-python3.12}" -m venv .venv
.venv/bin/python -m pip install --upgrade 'pip>=25.3'
.venv/bin/python -m pip install --build-constraint scripts/build-constraints.txt -r requirements.txt
base=https://repo.maven.apache.org/maven2/org/apache
fetch() {
  if [[ ! -s "$2" ]]; then
    curl --fail --location --retry 2 --output "$2.part" "$1"
    mv "$2.part" "$2"
  fi
}
fetch "$base/iceberg/iceberg-spark-runtime-3.5_2.12/1.9.2/iceberg-spark-runtime-3.5_2.12-1.9.2.jar" .runtime/iceberg.jar
fetch "$base/flink/flink-sql-connector-kafka/5.0.0-2.2/flink-sql-connector-kafka-5.0.0-2.2.jar" .runtime/flink-kafka.jar
mvn -B -f scripts/kafka-pom.xml -DoutputDirectory="$PWD/.runtime/kafka/lib" dependency:copy-dependencies
