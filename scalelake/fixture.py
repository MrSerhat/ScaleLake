"""Generate deterministic order facts and independent daily control totals."""

import hashlib
import json
from datetime import date, timedelta

DAYS = tuple((date(2025, 1, 1) + timedelta(days=day)).isoformat() for day in range(14))
QUERY_DATE = DAYS[6]
DATASET_VERSION = "1.0.0"


def write_orders(path, rows):
    totals = {day: {"orders": 0, "amount_minor": 0} for day in DAYS}
    digest = hashlib.sha256()
    with path.open("wb") as output:
        for order_id in range(rows):
            day = DAYS[order_id % len(DAYS)]
            amount = 100 + order_id % 9000
            record = {"order_id": order_id, "event_date": day, "amount_minor": amount}
            line = (json.dumps(record, separators=(",", ":")) + "\n").encode("ascii")
            output.write(line)
            digest.update(line)
            totals[day]["orders"] += 1
            totals[day]["amount_minor"] += amount
    return totals, {
        "id": "scalelake-orders",
        "version": DATASET_VERSION,
        "source": "scalelake/fixture.py",
        "classification": "synthetic-no-personal-data",
        "format": "jsonl",
        "rows": rows,
        "sha256": digest.hexdigest(),
    }
