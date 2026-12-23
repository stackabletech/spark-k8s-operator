#!/usr/bin/env bash
# Usage: vector_restarts.sh NAMESPACE MAX_RESTARTS
#
# Passes when the driver pod's container named `vector` was restarted at most MAX_RESTARTS times.
# Reads it from the init container statuses (native sidecar) and from the container statuses
# (regular container), so the same check runs against the base and the head.
set -euo pipefail

namespace=$1
max_restarts=$2
selector="spark-role=driver,app.kubernetes.io/instance=stale-shutdown-file"

counts=$(
  kubectl -n "$namespace" get pods -l "$selector" -o json | jq -r '
    .items[]
    | .metadata.name as $pod
    | ((.status.initContainerStatuses // []) + (.status.containerStatuses // []))[]
    | select(.name == "vector")
    | "\($pod) \(.restartCount)"'
)

if [ -z "$counts" ]; then
  echo "no driver pod with a vector container found" >&2
  exit 1
fi

echo "$counts"
failed=0
while read -r pod restarts; do
  if [ "$restarts" -gt "$max_restarts" ]; then
    echo "$pod: vector was restarted $restarts times, at most $max_restarts expected" >&2
    failed=1
  fi
done <<<"$counts"
exit "$failed"
