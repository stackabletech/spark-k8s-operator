#!/usr/bin/env python3
# Every `filtered*` transform in the aggregator must have passed at least one event, and
# `filteredInvalidEvents` none. All empty filters are named at once: several init containers can
# lose their output in the same run, and stopping at the first hides which others did.
import json
import subprocess


def check_sent_events():
    response = subprocess.run(
        [
            "grpcurl",
            "-plaintext",
            "-d",
            '{"limit": 100}',
            "spark-vector-aggregator:8686",
            "vector.observability.v1.ObservabilityService/GetComponents",
        ],
        capture_output=True,
        text=True,
        check=True,  # Raise a CalledProcessError if non-zero return
        timeout=20,  # seconds
    )
    result = json.loads(response.stdout)
    components = result.get("components", [])
    transforms = [
        c for c in components if c.get("componentType") == "COMPONENT_TYPE_TRANSFORM"
    ]

    assert len(transforms) > 0, "No transform components found"

    # `validEvents` and `filteredInvalidEvents` exist whatever the template rendered, so without
    # this a config with no per-container filter would pass.
    filters = [
        t["componentId"]
        for t in transforms
        if t["componentId"].startswith("filtered")
        and t["componentId"] != "filteredInvalidEvents"
    ]
    assert filters, "No per-container filter found"

    empty = []
    for transform in transforms:
        sentEvents = transform.get("metrics", {}).get("sentEventsTotal")
        componentId = transform["componentId"]

        if componentId == "filteredInvalidEvents":
            assert sentEvents is None or int(sentEvents) == 0, (
                "Invalid log events were sent."
            )
        elif sentEvents is None or int(sentEvents) == 0:
            empty.append(componentId)

    assert not empty, f"No events were sent in {', '.join(sorted(empty))}."


if __name__ == "__main__":
    check_sent_events()
    print("Test successful!")
