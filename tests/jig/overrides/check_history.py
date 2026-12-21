#!/usr/bin/env python
# Runs in the history server's container and reads what its JVM was started with: the environment,
# the security properties file and Spark properties file on its command line, and the cgroup limits.
# For each override set on the role and the rolegroup, the rolegroup's value has to win.
import os
import sys


def history_server_pid():
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as file:
                cmdline = file.read().split(b"\0")
        except OSError:
            continue
        # spark-daemon.sh carries the class name too, as its argument.
        if (
            cmdline[0].endswith(b"/java")
            and b"org.apache.spark.deploy.history.HistoryServer" in cmdline
        ):
            return pid, [arg.decode() for arg in cmdline if arg]
    sys.exit("No java process runs org.apache.spark.deploy.history.HistoryServer")


def read_properties(path):
    properties = {}
    with open(path) as file:
        for line in file:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                properties[key.strip()] = value.strip()
    return properties


pid, cmdline = history_server_pid()
with open(f"/proc/{pid}/environ", "rb") as file:
    environ = dict(
        entry.decode().split("=", 1)
        for entry in file.read().split(b"\0")
        if b"=" in entry
    )

failures = []


def expect(what, actual, expected):
    if actual != expected:
        failures.append(f"{what} is {actual!r}, expected {expected!r}")


# envOverrides, and spark-env.sh, which the launch script sources before it starts the JVM.
for name, value in {
    "TEST_SPARK_HIST_VAR_ROLE": "ROLE",
    "TEST_SPARK_HIST_VAR_FROM_RG": "ROLEGROUP",
    "TEST_SPARK_HIST_VAR_RG": "ROLEGROUP",
    "TEST_SPARK_ENV_SH_ROLE": "ROLE",
    "TEST_SPARK_ENV_SH_FROM_RG": "ROLEGROUP",
    "TEST_SPARK_ENV_SH_RG": "ROLEGROUP",
}.items():
    expect(f"the JVM's environment variable {name}", environ.get(name), value)

security_files = [
    arg.split("=", 1)[1]
    for arg in cmdline
    if arg.startswith("-Djava.security.properties=")
]
if len(security_files) != 1:
    failures.append(
        f"the JVM was started with {len(security_files)} -Djava.security.properties: {cmdline}"
    )
else:
    security = read_properties(security_files[0])
    for key, value in {
        "test.securityProperties.role": "role",
        "test.securityProperties.fromRg": "rolegroup",
        "test.securityProperties.rg": "rolegroup",
    }.items():
        expect(f"{key} in {security_files[0]}", security.get(key), value)

if "--properties-file" not in cmdline:
    failures.append(f"the JVM was started without --properties-file: {cmdline}")
else:
    properties_file = cmdline[cmdline.index("--properties-file") + 1]
    expect(
        f"test.sparkConf in {properties_file}",
        read_properties(properties_file).get("test.sparkConf"),
        "true",
    )

with open("/sys/fs/cgroup/memory.max") as file:
    expect("the container's memory.max", file.read().strip(), str(1024 * 1024 * 1024))
with open("/sys/fs/cgroup/cpu.max") as file:
    expect("the container's cpu.max", file.read().strip(), "150000 100000")

if failures:
    sys.exit("; ".join(failures))
print(
    f"The history server JVM (pid {pid}) runs with every override, the rolegroup's winning"
)
