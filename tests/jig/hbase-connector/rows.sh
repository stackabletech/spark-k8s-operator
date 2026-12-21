#!/usr/bin/env bash
# Scans `test-hbase` with HBase's own shell, so the rows are read without the Spark connector that
# wrote them. Runs in an HBase master's container, as a client configured like the master.
set -euo pipefail

# Leaves out the frames of Java and JRuby stack traces, which bury the error above them.
frames='^\s*at |\sat (uri:|org/|classpath:)'

out=$(echo "scan 'test-hbase'" | /stackable/hbase/bin/hbase shell --noninteractive 2>&1) || {
  grep -vE "$frames" <<<"$out" | tail -30 >&2
  echo "the scan of test-hbase failed" >&2
  exit 1
}

grep -E "^ row[0-9]+ " <<<"$out" || true

for row in "row1 .*value=Hello, Stackable!" "row2 .*value=Hello, HBase!" "row3 .*value=Hello, Spark!" "^3 row\(s\)"; do
  if ! grep --quiet --extended-regexp -- "$row" <<<"$out"; then
    grep -vE "$frames" <<<"$out" | tail -30 >&2
    echo "the scan of test-hbase has no line matching '$row'" >&2
    exit 1
  fi
done
