"""Structured JSON logs. Metrics use CloudWatch Embedded Metric Format, so they need no extra IAM."""
from __future__ import annotations

import json
import time

NAMESPACE = "ChronosLedger"


def log(event: str, *, level: str = "INFO", metrics: dict | None = None, dimensions: dict | None = None, **fields):
    record = {"level": level, "event": event, **fields}
    if metrics:
        dimensions = dimensions or {}
        record.update(metrics)
        record.update(dimensions)
        record["_aws"] = {
            "Timestamp": int(time.time() * 1000),
            "CloudWatchMetrics": [
                {
                    "Namespace": NAMESPACE,
                    "Dimensions": [list(dimensions)],
                    "Metrics": [
                        {"Name": m, "Unit": "Milliseconds" if m.endswith("Ms") else "Count"} for m in metrics
                    ],
                }
            ],
        }
    print(json.dumps(record, default=str), flush=True)
