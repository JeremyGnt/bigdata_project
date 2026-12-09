"""Execute the full pipeline locally or against the course's S3 service."""
import argparse
from datetime import datetime
import json
from pathlib import Path
import socket
import tempfile
from time import perf_counter
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import duckdb

from scenario import END, EVENT_COLUMNS, SITE_COLUMNS, SLOTS, START
import storage
from verify import verify

SRC = Path(__file__).resolve().parent
try:
    TZ = ZoneInfo("Europe/Paris")
except ZoneInfoNotFoundError:
    TZ = datetime.now().astimezone().tzinfo

OUTPUTS = (
    "silver/observations.parquet",
    "silver/quarantine.csv",
    "gold/peak-priority.parquet",
    "gold/peak-priority.csv",
    "quality.json",
)


def stamp(component, message):
    when = datetime.now(TZ).isoformat(timespec="seconds")
    identity = storage.namespace() or "local"
    print(f"[{when}] [{identity}] [{component}] {message}", flush=True)


def sql_string(value):
    return "'" + str(value).replace("'", "''") + "'"


def export(conn, query, path, format_options):
    conn.execute(f"COPY ({query}) TO {sql_string(path.as_posix())} ({format_options})")


def rows_as_dicts(cursor):
    names = [entry[0] for entry in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def read_inputs(conn, raw):
    for table, filename, expected in (
        ("raw_events", "events.csv", EVENT_COLUMNS), ("sites", "sites.csv", SITE_COLUMNS)
    ):
        conn.execute(
            f"CREATE TABLE {table} AS SELECT * FROM read_csv(?, header=true, all_varchar=true, delim=',')",
            [str(raw / filename)],
        )
        actual = tuple(col[0] for col in conn.execute(f"DESCRIBE {table}").fetchall())
        if actual != expected:
            raise ValueError(f"Unexpected columns in {filename}: {actual}")
    sites, ids, bad = conn.execute(
        """SELECT count(*), count(DISTINCT beacon_id),
                  count_if(beacon_id IS NULL OR sector IS NULL)
           FROM sites"""
    ).fetchone()
    if not sites or sites != ids or bad:
        raise ValueError("The site registry requires unique, nonempty beacon IDs and sectors.")
    return sites


def compile_outputs(raw, output):
    output.mkdir(parents=True, exist_ok=True)
    for folder in ("silver", "gold"):
        (output / folder).mkdir(exist_ok=True)
    start = perf_counter()
    with duckdb.connect() as conn:
        conn.execute("SET threads=2")
        sites = read_inputs(conn, raw)
        raw_count = conn.execute("SELECT count(*) FROM raw_events").fetchone()[0]
        stamp("bronze", f"DuckDB {duckdb.__version__}, rows={raw_count}, sites={sites}; host={socket.gethostname()}")
        conn.execute("SET VARIABLE start_time = ?", [START])
        conn.execute("SET VARIABLE end_time = ?", [END])
        conn.execute((SRC / "silver.sql").read_text(encoding="utf-8"))
        issues = rows_as_dicts(conn.execute(
            """SELECT issue, count(*) AS affected_rows,
                      min(concat_ws(' | ', beacon_id, slot_utc, acoustic_test)) AS example
               FROM quarantine GROUP BY issue ORDER BY issue"""
        ))
        distinct_count = conn.execute("SELECT count(*) FROM distinct_events").fetchone()[0]
        duplicate = conn.execute(
            """SELECT concat_ws(' | ', beacon_id, slot_utc, acoustic_test) AS example
               FROM raw_events GROUP BY ALL HAVING count(*) > 1 ORDER BY example LIMIT 1"""
        ).fetchone()
        silver = rows_as_dicts(conn.execute(
            "SELECT acoustic_test, count(*) AS slots FROM silver GROUP BY acoustic_test ORDER BY acoustic_test"
        ))
        slots = {row["acoustic_test"]: row["slots"] for row in silver}
        observed = slots.get("ok", 0) + slots.get("mute", 0)
        if sum(slots.values()) != sites * SLOTS or observed + sum(row["affected_rows"] for row in issues) != distinct_count:
            raise ValueError("Silver integrity checks failed for planned or distinct observations.")
        stamp("silver", f"scheduled={sites * SLOTS}, observed={observed}, missing={slots.get('missing', 0)}, "
              f"retransmissions={raw_count - distinct_count}, quarantine={distinct_count - observed}")
        stamp("silver", "quarantine=" + json.dumps({row["issue"]: row["affected_rows"] for row in issues}))
        conn.execute((SRC / "gold.sql").read_text(encoding="utf-8"))
        priorities = dict(conn.execute(
            "SELECT priority, count(*) FROM gold GROUP BY priority ORDER BY priority"
        ).fetchall())
        top = rows_as_dicts(conn.execute(
            """SELECT * FROM gold WHERE priority <> 'routine'
               ORDER BY priority, mute_pct DESC, beacon_id, peak"""
        ))
        stamp("gold", f"priorities={priorities}")
        for row in top:
            stamp("gold", f"{row['beacon_id']} {row['peak']} {row['priority']}: "
                  f"{row['mute_slots']}/{row['observed_slots']} mute, "
                  f"{row['observed_slots']}/{row['expected_slots']} observed")
        export(conn, "SELECT * FROM silver ORDER BY slot_utc, beacon_id",
               output / OUTPUTS[0], "FORMAT PARQUET, COMPRESSION ZSTD")
        export(conn, "SELECT * FROM quarantine ORDER BY issue, beacon_id, slot_utc, acoustic_test",
               output / OUTPUTS[1], "FORMAT CSV, HEADER")
        gold_query = "SELECT * FROM gold ORDER BY beacon_id, peak"
        export(conn, gold_query, output / OUTPUTS[2], "FORMAT PARQUET, COMPRESSION ZSTD")
        export(conn, gold_query, output / OUTPUTS[3], "FORMAT CSV, HEADER")

    verified = verify(raw, output / OUTPUTS[3])
    stamp("verify", f"PASS: independent Python implementation matched all {verified} gold rows.")
    quality = {
        "raw_bytes": sum((raw / name).stat().st_size for name in storage.RAW_NAMES),
        "raw_event_rows": raw_count,
        "site_rows": sites,
        "duplicate_rows_removed": raw_count - distinct_count,
        "duplicate_example": duplicate[0] if duplicate else None,
        "quarantine": issues,
        "silver_slots": slots,
        "gold_priorities": priorities,
        "gold_alerts": top,
        "verified_gold_rows": verified,
        "elapsed_seconds": round(perf_counter() - start, 3),
    }
    (output / OUTPUTS[4]).write_text(json.dumps(quality, indent=2) + "\n", encoding="utf-8")


def publish(s3, bucket, prefix, folder):
    for name in OUTPUTS:
        path = folder / name
        key = f"{prefix}/{name}"
        checksum = storage.digest(path)
        s3.upload_file(str(path), bucket, key, ExtraArgs={"Metadata": {"sha256": checksum}})
        head = s3.head_object(Bucket=bucket, Key=key)
        if head["ContentLength"] != path.stat().st_size or head["Metadata"].get("sha256") != checksum:
            raise ValueError(f"Published object failed size or checksum metadata verification: {key}")
        stamp("s3 publish", f"s3://{bucket}/{key} {head['ContentLength']} bytes")
    manifest = json.dumps({
        "verified": True,
        "objects": {name: storage.digest(folder / name) for name in OUTPUTS},
    })
    s3.put_object(Bucket=bucket, Key=f"{prefix}/_SUCCESS.json", Body=manifest.encode(), IfNoneMatch="*")
    stamp("s3 publish", f"complete marker s3://{bucket}/{prefix}/_SUCCESS.json")


def run_s3(args):
    bucket = storage.resolve_bucket(args.bucket)
    s3 = storage.client()
    prefix = storage.run_prefix(args.run)
    with tempfile.TemporaryDirectory(prefix="audible-crossings-") as directory:
        if next(storage.list_objects(s3, bucket, prefix), None) is not None:
            raise ValueError(f"Run prefix already in use: {prefix}. Choose a fresh run ID.")
        # Reserve a run ID before writing, so concurrent jobs cannot mix their objects.
        s3.put_object(Bucket=bucket, Key=f"{prefix}/_STARTED", Body=b"", IfNoneMatch="*")
        working = Path(directory)
        raw = working / "raw"
        for key, size, checksum in storage.get_raw(s3, bucket, raw):
            stamp("s3 read", f"s3://{bucket}/{key} {size} bytes sha256={checksum}")
        output = working / "output"
        compile_outputs(raw, output)
        publish(s3, bucket, prefix, output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    local = commands.add_parser("local")
    local.add_argument("raw", type=Path)
    local.add_argument("output", type=Path)
    for name in ("upload", "run", "list"):
        command = commands.add_parser(name)
        command.add_argument("--bucket")
        if name == "upload":
            command.add_argument("raw", type=Path)
        else:
            command.add_argument("--run", required=True)
    args = parser.parse_args()
    if args.command == "local":
        compile_outputs(args.raw, args.output)
    elif args.command == "run":
        run_s3(args)
    else:
        bucket = storage.resolve_bucket(args.bucket)
        s3 = storage.client()
        if args.command == "upload":
            for key, size, checksum in storage.put_raw(s3, bucket, args.raw):
                stamp("s3 raw", f"s3://{bucket}/{key} {size} bytes sha256={checksum}")
        else:
            prefix = storage.run_prefix(args.run)
            for layer in (storage.RAW_PREFIX, prefix):
                for obj in storage.list_objects(s3, bucket, layer):
                    stamp("s3 list", f"{obj['LastModified'].astimezone(TZ).isoformat(timespec='seconds')} "
                          f"{obj['Size']:>8} s3://{bucket}/{obj['Key']}")
            if storage.head(s3, bucket, f"{prefix}/_SUCCESS.json") is None:
                raise ValueError("Run has no successful completion marker.")


if __name__ == "__main__":
    main()

