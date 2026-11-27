#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
JAR="$SCRIPT_DIR/target/simple-zenoh-java-router-1.0-SNAPSHOT.jar"
if [[ ! -f "$JAR" ]]; then
    (cd "$SCRIPT_DIR" && mvn -q package -DskipTests)
fi
exec java -jar "$JAR" "$@"
