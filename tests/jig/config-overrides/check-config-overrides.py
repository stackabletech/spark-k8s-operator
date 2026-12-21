import os

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("check-config-overrides").getOrCreate()
sc = spark.sparkContext

driver_env = os.environ.get("TEST_SPARK_ENV_SH")
assert driver_env == "driver", driver_env

ttl = sc._jvm.java.security.Security.getProperty("networkaddress.cache.ttl")
assert ttl == "42", ttl

executor_env = (
    sc.parallelize(range(4), 4)
    .map(lambda _: os.environ.get("TEST_SPARK_ENV_SH"))
    .distinct()
    .collect()
)
assert executor_env == ["executor"], executor_env


def executor_ttl(_):
    prefix = "networkaddress.cache.ttl="
    with open("/stackable/spark/conf/security.properties") as file:
        return [line.strip() for line in file if line.startswith(prefix)]


executor_ttls = sc.parallelize(range(4), 4).flatMap(executor_ttl).distinct().collect()
assert executor_ttls == ["networkaddress.cache.ttl=43"], executor_ttls

# Last, so that a failed assertion above leaves no marker. The driver's exit code cannot say so on
# every image, and the driver pod is deleted once the application ends.
with open("/stackable/spark/result/passed", "w") as file:
    file.write("passed\n")
