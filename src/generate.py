"""Create the two versioned source CSV files without network or personal data."""
import argparse
import csv
from hashlib import sha256
from pathlib import Path
from datetime import timedelta

from scenario import EVENT_COLUMNS, INTERVAL_MINUTES, SITE_COLUMNS, SLOTS, START

SECTORS = ("canal", "garden", "library", "market", "station", "workshops")


def timestamp(value):
    return value.strftime("%Y-%m-%dT%H:%M:%SZ")


def generate(output: Path):
    output.mkdir(parents=True, exist_ok=True)
    sites = [(f"B{site:03}", SECTORS[(site - 1) // 6]) for site in range(1, 37)]
    with (output / "sites.csv").open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(SITE_COLUMNS)
        writer.writerows(sites)

    with (output / "events.csv").open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(EVENT_COLUMNS)
        for site, (beacon, _) in enumerate(sites, 1):
            for slot in range(SLOTS):
                instant = START + timedelta(minutes=INTERVAL_MINUTES * slot)
                serial = (site - 1) * SLOTS + slot + 1
                morning = 6 <= instant.hour < 10
                evening = 17 <= instant.hour < 21
                # One device loses its uplink during the evening peak.
                if (site == 24 and evening and slot % 4 == 2) or serial % 211 == 0:
                    continue
                acoustic = "ok"
                if (site == 7 and morning and (slot // 2 + slot // 48) % 4 == 0
                    or site == 19 and evening and (slot + slot // 48) % 5 <= 1
                    or site == 24 and evening and (slot + slot // 48) % 4 == 0
                    or site == 33 and morning and (slot + slot // 48) % 5 == 0
                    or serial % 139 == 0):
                    acoustic = "mute"
                row = [beacon, timestamp(instant), acoustic,
                       timestamp(instant + timedelta(seconds=8 + serial % 43)),
                       f"gw-{(site - 1) // 6 + 1:02}"]
                if serial % 263 == 0:
                    row[0] = "B999"
                elif serial % 277 == 0:
                    row[1] = "bad-clock"
                elif serial % 281 == 0:
                    row[2] = "sensor_error"
                writer.writerow(row)
                if serial % 227 == 0:
                    writer.writerow(row)
                elif serial % 487 == 0 and row[0] == beacon and row[1] != "bad-clock" and row[2] in {"ok", "mute"}:
                    writer.writerow([*row[:2], "ok" if acoustic == "mute" else "mute", *row[3:]])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    generate(args.output)
    total = 0
    for name in ("events.csv", "sites.csv"):
        content = (args.output / name).read_bytes()
        total += len(content)
        print(f"generated {name}: {len(content):,} bytes sha256={sha256(content).hexdigest()}")
    if not 1_000_000 <= total <= 5_000_000:
        raise SystemExit(f"Raw dataset outside 1–5 MB: {total:,} bytes")
    print(f"total_raw_bytes={total}")


if __name__ == "__main__":
    main()

