#!/usr/bin/env bash
# Usage: stop_executor.sh NAMESPACE
#
# Deletes one busy executor's pod, as a node drain, an eviction or a downscale would, and passes
# when its JVM runs its shutdown hooks within 20 seconds. If SIGTERM does not reach the JVM, the
# container ignores it and is SIGKILLed when the grace period expires, taking the running task with
# it (stackabletech/docker-images#1564).
set -euo pipefail

namespace=$1
selector="spark-role=executor,app.kubernetes.io/instance=graceful-shutdown"
budget_seconds=20

victim=$(kubectl -n "$namespace" get pods -o name -l "$selector" | head -1 | cut -d/ -f2)
if [ -z "$victim" ]; then
  echo "no executor pod found to stop" >&2
  exit 1
fi

# The log cannot be read once the pod is gone, so it is streamed away first.
log=$(mktemp)
kubectl -n "$namespace" logs -f "$victim" -c spark >"$log" 2>&1 &
logs_pid=$!
trap 'kill "$logs_pid" 2>/dev/null || true; rm -f "$log"' EXIT
sleep 2

if ! grep -q 'Running task' "$log"; then
  tail -5 "$log"
  echo "the log of $victim shows no running task, so its shutdown cannot be observed" >&2
  exit 1
fi

echo "stopping executor $victim"
kubectl -n "$namespace" delete pod "$victim" --wait=false

start=$(date +%s)
while [ $(($(date +%s) - start)) -lt "$budget_seconds" ]; do
  if grep -q 'shutdown-hook' "$log"; then
    grep -m1 'shutdown-hook' "$log"
    echo "$victim ran its shutdown hooks $(($(date +%s) - start))s after its pod was deleted"
    exit 0
  fi
  sleep 1
done

tail -5 "$log"
echo "${budget_seconds}s after its pod was deleted, $victim had run no shutdown hook: SIGTERM did not reach the JVM" >&2
exit 1
