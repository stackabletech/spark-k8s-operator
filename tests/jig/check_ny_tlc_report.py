#!/usr/bin/env python
# Reads the report ny_tlc_report.py wrote to the public bucket and compares it with one computed
# here from the same CSV, without Spark: per day of the week, the passengers summed and the trip
# distance and amount averaged. Both are read anonymously, as the application read and wrote them.
#
# Usage: check_ny_tlc_report.py <bucket URL> <input object> <report prefix>
import csv
import datetime
import io
import sys
from xml.etree import ElementTree

import requests

bucket, input_key, prefix = sys.argv[1:4]


def get(path, **params):
    response = requests.get(f"{bucket}/{path}", params=params, timeout=30)
    assert response.status_code == 200, (
        f"GET {bucket}/{path} answered HTTP {response.status_code}"
    )
    return response.text


listing = ElementTree.fromstring(get("", **{"list-type": "2", "prefix": f"{prefix}/"}))
namespace = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
keys = [e.text for e in listing.findall("s3:Contents/s3:Key", namespace)]
parts = [
    k for k in keys if k.rsplit("/", 1)[-1].startswith("part-") and k.endswith(".csv")
]
assert f"{prefix}/_SUCCESS" in keys, (
    f"No {prefix}/_SUCCESS in the bucket, which holds {keys}"
)
assert len(parts) == 1, f"Expected one CSV part under {prefix}/, found {keys}"
rows = csv.DictReader(io.StringIO(get(parts[0])))
columns = ["day_of_week", "total_passengers", "avg_trip_distance", "avg_amount"]
assert sorted(rows.fieldnames or []) == sorted(columns), (
    f"The report has the columns {rows.fieldnames}, expected {columns}"
)
report_rows = list(rows)
report = {int(row["day_of_week"]): row for row in report_rows}
assert len(report) == len(report_rows), f"The report repeats a day: {report_rows}"

days = {}
for row in csv.DictReader(io.StringIO(get(input_key))):
    pickup = datetime.datetime.strptime(
        row["tpep_pickup_datetime"], "%Y-%m-%d %H:%M:%S"
    )
    # Spark's dayofweek: 1 is Sunday.
    day = days.setdefault(
        pickup.isoweekday() % 7 + 1, {"passengers": 0, "distance": [], "amount": []}
    )
    if row["passenger_count"]:
        day["passengers"] += int(row["passenger_count"])
    day["distance"].append(float(row["trip_distance"]))
    day["amount"].append(float(row["total_amount"]))

assert sorted(report) == sorted(days), (
    f"The report has days {sorted(report)}, the data {sorted(days)}"
)
failures = []
for number, day in sorted(days.items()):
    row = report[number]
    expected = {
        "total_passengers": day["passengers"],
        "avg_trip_distance": sum(day["distance"]) / len(day["distance"]),
        "avg_amount": sum(day["amount"]) / len(day["amount"]),
    }
    for column, value in expected.items():
        if abs(float(row[column]) - value) > 1e-6:
            failures.append(
                f"day {number}: {column} is {row[column]}, expected {value}"
            )
assert not failures, "; ".join(failures)
print(
    f"{parts[0]} matches the data for days {sorted(days)}: {[report[d] for d in sorted(report)]}"
)
