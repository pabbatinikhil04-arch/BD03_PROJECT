#!/usr/bin/env bash
set -euo pipefail
PACKAGE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ -z "${SPARK_HOME:-}" ]]; then
  if command -v spark-submit >/dev/null 2>&1; then
    SPARK_SUBMIT_PATH="$(command -v spark-submit)"
    SPARK_HOME="$(cd "$(dirname "$SPARK_SUBMIT_PATH")/.." && pwd)"
  elif [[ -x "$HOME/spark-3.5.7-bin-hadoop3/bin/spark-submit" ]]; then
    SPARK_HOME="$HOME/spark-3.5.7-bin-hadoop3"
  else
    echo "SPARK_HOME not found. Set SPARK_HOME to your Spark 3.5.7 directory." >&2; exit 2
  fi
fi
JARS="$SPARK_HOME/jars"
if [[ ! -d "$JARS" ]]; then echo "Spark jars directory not found: $JARS" >&2; exit 2; fi
COMPILER="$(find "$JARS" -maxdepth 1 -name 'scala-compiler-*.jar' -print -quit)"
if [[ -z "$COMPILER" ]]; then
  echo "Scala compiler jar not found in $JARS. Cannot build Catalyst extension." >&2
  exit 2
fi
CLASSPATH="$(find "$JARS" -maxdepth 1 -name '*.jar' -printf '%p:' | sed 's/:$//')"
BUILD="$PACKAGE_DIR/build/catalyst"
CLASSES="$BUILD/classes"
rm -rf "$CLASSES"
mkdir -p "$CLASSES"
echo "SPARK_HOME: $SPARK_HOME"
echo "Scala compiler: $(basename "$COMPILER")"
echo "Compiling read-only BD03 Catalyst audit extension..."
java -cp "$CLASSPATH" scala.tools.nsc.Main -usejavacp -classpath "$CLASSPATH" \
  -d "$CLASSES" "$PACKAGE_DIR/src/main/scala/bd03/catalyst/BD03DiagnosticsExtension.scala"
mkdir -p "$PACKAGE_DIR/build"
rm -f "$PACKAGE_DIR/build/bd03-catalyst-diagnostics.jar"
jar cf "$PACKAGE_DIR/build/bd03-catalyst-diagnostics.jar" -C "$CLASSES" .
jar tf "$PACKAGE_DIR/build/bd03-catalyst-diagnostics.jar" | grep -q 'bd03/catalyst/BD03DiagnosticsExtension.class'
echo "Catalyst extension JAR: $PACKAGE_DIR/build/bd03-catalyst-diagnostics.jar"
