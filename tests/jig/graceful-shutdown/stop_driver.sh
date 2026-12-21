#!/usr/bin/env bash
# Usage: stop_driver.sh NAMESPACE
#
# Deletes the driver's pod, and passes when every live executor has been told by the driver to shut
# down within 20 seconds. Stopping the SparkContext is what asks the executors, and it only happens
# if SIGTERM reaches the driver JVM. Without it the driver is SIGKILLed at the end of its grace
# period, and the executors keep working until its RPC connection dies.
set -euo pipefail

namespace=$1
app=graceful-shutdown
# The stop command reaches registered executors about a second after the driver is signalled.
budget_seconds=20

driver=$(kubectl -n "$namespace" get pods -o name \
  -l "spark-role=driver,app.kubernetes.io/instance=$app" | head -1 | cut -d/ -f2)
executors=$(
  kubectl -n "$namespace" get pods -l "spark-role=executor,app.kubernetes.io/instance=$app" -o json | jq -r '
    .items[]
    | select(.metadata.deletionTimestamp == null and .status.phase == "Running")
    | .metadata.name'
)

# Without these the wait below has nothing to wait for, and would pass having checked nothing.
if [ -z "$driver" ]; then
  echo "no driver pod found for $app" >&2
  exit 1
fi
if [ "$(wc -w <<<"$executors")" -ne 2 ]; then
  kubectl -n "$namespace" get pods -l "spark-role=executor,app.kubernetes.io/instance=$app"
  echo "expected 2 running executor pods for $app, found: $executors" >&2
  exit 1
fi

capture=$(mktemp -d)
log_pids=""
for pod in $driver $executors; do
  kubectl -n "$namespace" logs -f "$pod" -c spark >"$capture/$pod.log" 2>&1 &
  log_pids="$log_pids $!"
done
trap 'kill $log_pids 2>/dev/null || true; rm -rf "$capture"' EXIT
sleep 2

echo "stopping driver $driver, expecting a shutdown at: ${executors//$'\n'/ }"
kubectl -n "$namespace" delete pod "$driver" --wait=false

start=$(date +%s)
while [ $(($(date +%s) - start)) -lt "$budget_seconds" ]; do
  missing=""
  for pod in $executors; do
    grep -q 'Driver commanded a shutdown' "$capture/$pod.log" || missing="$missing $pod"
  done
  if [ -z "$missing" ]; then
    echo "every executor was asked to shut down $(($(date +%s) - start))s after the driver was stopped"
    exit 0
  fi
  sleep 1
done

if grep -q 'Asking each executor to shut down' "$capture/$driver.log"; then
  for pod in $missing; do
    tail -3 "$capture/$pod.log"
  done
  echo "the driver asked its executors to shut down, and${missing} never heard" >&2
else
  tail -5 "$capture/$driver.log"
  echo "${budget_seconds}s after its pod was deleted, the driver had run no shutdown hook: SIGTERM did not reach the JVM" >&2
fi
exit 1
