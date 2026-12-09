"""Independently recompute peak metrics using Python's standard library."""
import argparse
from collections import Counter, defaultdict
import csv
from datetime import datetime, timedelta
from pathlib import Path
import re

from scenario import END, INTERVAL_MINUTES, SLOTS, START, peak_name

GATEWAY = re.compile(r"gw-[0-9]{2}\Z")


def read_csv(path):
    with path.open(newline="", encoding="utf-8") as file:
        return list(csv.DictReader(file))


def parse_time(value):
    try:
        instant = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
    except (TypeError, ValueError):
        return None
    return instant if instant.strftime("%Y-%m-%dT%H:%M:%SZ") == value else None


def reconstruct(raw):
    sites = {row["beacon_id"]: row["sector"] for row in read_csv(raw / "sites.csv")}
    candidates = defaultdict(list)
    for beacon, slot, test, receipt, gateway in {
        tuple(row.values()) for row in read_csv(raw / "events.csv")
    }:
        instant, received = parse_time(slot), parse_time(receipt)
        if beacon not in sites or test not in {"ok", "mute"} or not GATEWAY.fullmatch(gateway or ""):
            continue
        if instant is None or not START <= instant < END or instant.minute not in (0, 30) or instant.second:
            continue
        if received is None or not instant <= received < instant + timedelta(minutes=INTERVAL_MINUTES):
            continue
        candidates[beacon, instant].append(test)

    expected = defaultdict(Counter)
    for beacon, sector in sites.items():
        for offset in range(SLOTS):
            instant = START + timedelta(minutes=INTERVAL_MINUTES * offset)
            peak = peak_name(instant.hour)
            if peak:
                observations = candidates.get((beacon, instant), ())
                status = observations[0] if len(observations) == 1 else "missing"
                expected[beacon, sector, peak][status] += 1
    return expected


def require(condition, message):
    if not condition:
        raise ValueError(message)


def verify(raw, gold_path):
    expected = reconstruct(raw)
    actual = read_csv(gold_path)
    require(len(actual) == len(expected), f"Gold contains {len(actual)} rows, expected {len(expected)}")
    seen = set()
    for row in actual:
        key = row["beacon_id"], row["sector"], row["peak"]
        require(key in expected and key not in seen, f"Unexpected or duplicate gold key {key}")
        seen.add(key)
        counts = expected[key]
        observed = counts["ok"] + counts["mute"]
        total = observed + counts["missing"]
        coverage = 100 * observed / total
        mute_rate = 100 * counts["mute"] / observed if observed else None
        expected_fields = {
            "expected_slots": total, "observed_slots": observed,
            "missing_slots": counts["missing"], "mute_slots": counts["mute"],
        }
        for field, value in expected_fields.items():
            require(int(row[field]) == value, f"{key} {field} should be {value}")
        require(abs(float(row["coverage_pct"]) - coverage) <= 0.005001, f"Bad coverage for {key}")
        if mute_rate is None:
            require(not row["mute_pct"], f"Expected undefined mute rate for {key}")
        else:
            require(abs(float(row["mute_pct"]) - mute_rate) <= 0.005001, f"Bad mute rate for {key}")
        if coverage < 95:
            priority = "telemetry_gap"
        elif mute_rate >= 15:
            priority = "inspect_beacon"
        else:
            priority = "routine"
        require(row["priority"] == priority, f"{key} should be {priority}")
    return len(actual)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path)
    parser.add_argument("gold_csv", type=Path)
    args = parser.parse_args()
    size = verify(args.raw, args.gold_csv)
    print(f"PASS: independent Python implementation matched all {size} gold rows.")


if __name__ == "__main__":
    main()

