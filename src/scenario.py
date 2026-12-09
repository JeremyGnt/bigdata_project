"""Frozen scenario for a synthetic network of audible pedestrian signals."""
from datetime import datetime, timedelta

START = datetime(2026, 11, 2)
DAYS = 14
INTERVAL_MINUTES = 30
SLOTS = DAYS * 24 * 60 // INTERVAL_MINUTES
END = START + timedelta(days=DAYS)
PEAK_HOURS = {"morning": range(6, 10), "evening": range(17, 21)}
EVENT_COLUMNS = ("beacon_id", "slot_utc", "acoustic_test", "received_utc", "gateway")
SITE_COLUMNS = ("beacon_id", "sector")


def peak_name(hour):
    return next((name for name, hours in PEAK_HOURS.items() if hour in hours), None)

