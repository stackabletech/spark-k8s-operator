#!/usr/bin/env bash
# Usage: shutdown_file_while_running.sh NAMESPACE
#
# Passes once the driver's Spark container is running and the shutdown file exists, i.e. the
# window in which a restarted agent finds a stale file is open. Without this the claim could pass
# because the post hook override never took effect.
set -euo pipefail

namespace=$1
selector="spark-role=driver,app.kubernetes.io/instance=stale-shutdown-file"

pod=$(kubectl -n "$namespace" get pods -l "$selector" -o name | head -1 | cut -d/ -f2)
if [ -z "$pod" ]; then
  echo "no driver pod yet"
  exit 1
fi

kubectl -n "$namespace" exec "$pod" -c spark -- test -f /stackable/log/_vector/shutdown
echo "$pod: the Spark container runs and /stackable/log/_vector/shutdown exists"
