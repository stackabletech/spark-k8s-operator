#!/usr/bin/env bash
# Usage: busy_executors.sh NAMESPACE
#
# Passes when two live executors have registered with the driver and are running a task. An
# executor still registering is not in the driver's list yet, and would never be asked to shut down.
set -euo pipefail

namespace=$1
selector="spark-role=executor,app.kubernetes.io/instance=graceful-shutdown"

executors=$(
  kubectl -n "$namespace" get pods -l "$selector" -o json | jq -r '
    .items[]
    | select(.metadata.deletionTimestamp == null and .status.phase == "Running")
    | .metadata.name'
)

busy=0
for pod in $executors; do
  # The pod can disappear between the listing and the read, which is not a failure.
  logs=$(kubectl -n "$namespace" logs --tail=-1 "$pod" -c spark 2>/dev/null || true)
  if grep -q 'Successfully registered with driver' <<<"$logs" && grep -q 'Running task' <<<"$logs"; then
    echo "$pod: registered and running a task"
    busy=$((busy + 1))
  else
    echo "$pod: not yet registered and running a task"
  fi
done

test "$busy" -eq 2
