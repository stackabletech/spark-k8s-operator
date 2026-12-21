#!/usr/bin/env python
# Reads the events the receiver kept and requires the COMPLETE events of one run of the application:
# the application's own, from the Spark version under test, and a COMPLETE event of a SQL job of
# that run reading the job's input file. One attempt per call; the step retries it.
#
# Usage: check_lineage.py <lineage namespace> <Spark version>
#
# The lineage namespace is the run's, set in application.yaml, so nothing another run sent matches.
import json
import sys

import requests
import urllib3

APP = "openlineage-test-app"
# The listener normalises the application name into the job name.
APP_JOB = APP.replace("-", "_")
INPUT = {"namespace": "file", "name": "/stackable/spark/jobs/input.csv"}

namespace, spark_version = sys.argv[1:3]

# The receiver's certificate is not the claim; the driver verifying it is.
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
scheme = "https" if sys.argv[3:] == ["tls"] else "http"
response = requests.get(f"{scheme}://localhost:5000/events", timeout=10, verify=False)
assert response.status_code == 200, f"The receiver answered HTTP {response.status_code}"
events = [json.loads(line) for line in response.text.splitlines() if line.strip()]
received = [
    f"{e['eventType']} {e['job']['namespace']}/{e['job']['name']}" for e in events
]
ours = [e for e in events if e["job"]["namespace"] == namespace]

apps = [e for e in ours if e["eventType"] == "COMPLETE" and e["job"]["name"] == APP_JOB]
assert len(apps) == 1, (
    f"Expected one COMPLETE event of {namespace}/{APP_JOB}, received {received}"
)
app = apps[0]

engine = app["run"]["facets"]["processing_engine"]
assert engine["name"] == "spark" and engine["version"].startswith(
    f"{spark_version}-"
), (
    f"The application's event comes from {engine['name']} {engine['version']}, expected Spark {spark_version}"
)


def child_of_app(event):
    parent = event["run"]["facets"].get("parent", {})
    return parent.get("run", {}).get("runId") == app["run"]["runId"]


def inputs(event):
    return [{"namespace": d["namespace"], "name": d["name"]} for d in event["inputs"]]


jobs = [
    e
    for e in ours
    if e["eventType"] == "COMPLETE"
    and e["job"]["name"].startswith(f"{APP_JOB}.")
    and child_of_app(e)
]
assert jobs, (
    f"No COMPLETE event of a SQL job of run {app['run']['runId']}, received {received}"
)
reading = [e for e in jobs if INPUT in inputs(e)]
assert reading, (
    f"No SQL job of run {app['run']['runId']} reports reading {INPUT}: "
    f"{[(e['job']['name'], inputs(e)) for e in jobs]}"
)
print(
    f"Received the COMPLETE events of {APP_JOB} from Spark {engine['version']} and of "
    f"{', '.join(sorted({e['job']['name'] for e in reading}))}, reading {INPUT['name']}"
)
