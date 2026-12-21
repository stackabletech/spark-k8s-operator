import base64
import contextlib
import json
import os
import sys

from pyspark.sql import SparkSession


# A failure report shows the last lines of the log, and a PySpark error ends in hundreds of JVM
# stack frames, followed by Spark logging its own shutdown. Stop Spark first, then repeat the error,
# so that it is the last line.
def summarize(kind, value, tb):
    sys.__excepthook__(kind, value, tb)
    with contextlib.suppress(Exception):
        spark.stop()
    lines = str(value).splitlines()
    print(
        f"check_overrides failed: {kind.__name__}: {lines[0] if lines else ''}",
        file=sys.stderr,
        flush=True,
    )


sys.excepthook = summarize


# What the process sees, for the role it runs in. Runs on the driver and, shipped as a closure, in
# the executor's Python worker, whose environment is the executor JVM's.
def observed(role):
    with open("/var/run/secrets/kubernetes.io/serviceaccount/token") as file:
        payload = file.read().split(".")[1]
    claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
    return {
        "TEST_SPARK_VAR_0": os.environ.get("TEST_SPARK_VAR_0"),
        "TEST_SPARK_VAR_1": os.environ.get("TEST_SPARK_VAR_1"),
        "spark-env.sh": os.environ.get(f"TEST_{role.upper()}_SPARK_ENV_SH"),
        "serviceaccount": claims["kubernetes.io"]["serviceaccount"]["name"],
    }


# envOverrides replaces TEST_SPARK_VAR_0 from `env` and keeps TEST_SPARK_VAR_1, and the podOverrides
# set the ServiceAccount. Their resources are not here: spark-submit sets the driver's and the
# executor's from its own properties, replacing the pod template's.
EXPECTED = {
    "TEST_SPARK_VAR_0": "REPLACED",
    "TEST_SPARK_VAR_1": "DONOTREPLACE",
    "spark-env.sh": "TEST",
    "serviceaccount": "override-sa",
}


spark = SparkSession.builder.getOrCreate()
sc = spark.sparkContext

driver = observed("driver")
print(f"driver: {driver}", flush=True)
assert driver == EXPECTED, f"the driver sees {driver}, expected {EXPECTED}"

security = sc._jvm.java.security.Security.getProperty("test.driver.securityProperties")
assert security == "test", (
    f"the driver's security property test.driver.securityProperties is {security}"
)

executors = (
    sc.parallelize(range(2), 2)
    .map(lambda _: json.dumps(observed("executor"), sort_keys=True))
    .distinct()
    .collect()
)
executors = [json.loads(e) for e in executors]
print(f"executor: {executors}", flush=True)
assert executors == [EXPECTED], f"the executor sees {executors}, expected {EXPECTED}"

spark.stop()
