"""Measure equivalent DuckDB scans over CSV and Parquet at 1× and 100×."""
import argparse
from datetime import timedelta
import json
from pathlib import Path
from statistics import median
import tempfile
from time import perf_counter

import duckdb

from pipeline import export, sql_string, stamp
from scenario import DAYS, START
import storage


def benchmark(silver, output, repeats):
    summary = {}
    with duckdb.connect() as conn, tempfile.TemporaryDirectory(prefix="audible-benchmark-") as directory:
        conn.execute("SET threads=2")
        base_rows = conn.execute("SELECT count(*) FROM read_parquet(?)", [str(silver)]).fetchone()[0]
        for factor in (1, 100):
            paths = {kind: Path(directory) / f"silver-{factor}.{kind}" for kind in ("csv", "parquet")}
            materialize = (
                f"SELECT p.* REPLACE (p.slot_utc + i * INTERVAL '{DAYS} days' AS slot_utc) "
                f"FROM read_parquet({sql_string(silver.as_posix())}) p CROSS JOIN range({factor}) AS copies(i) "
                "ORDER BY slot_utc, beacon_id"
            )
            for kind, path in paths.items():
                options = "FORMAT CSV, HEADER" if kind == "csv" else "FORMAT PARQUET, COMPRESSION ZSTD"
                export(conn, materialize, path, options)
            queries = {
                "csv": (
                    "read_csv(?, auto_detect=false, header=true, delim=',', "
                    "columns={'beacon_id':'VARCHAR', 'sector':'VARCHAR', "
                    "'slot_utc':'TIMESTAMP', 'peak':'VARCHAR', 'acoustic_test':'VARCHAR'})"
                ),
                "parquet": "read_parquet(?)",
            }
            cutoff = START + timedelta(days=DAYS * factor // 2)

            def scan(kind):
                return conn.execute(
                    f"""SELECT sector, count(*) FROM {queries[kind]}
                        WHERE slot_utc >= ? AND acoustic_test = 'mute'
                        GROUP BY sector ORDER BY sector""",
                    [str(paths[kind]), cutoff],
                ).fetchall()

            expected = scan("csv")
            if scan("parquet") != expected:
                raise ValueError(f"CSV/Parquet query result differs at scale {factor}.")
            elapsed = {kind: [] for kind in paths}
            for repeat in range(repeats):
                order = ("csv", "parquet") if repeat % 2 == 0 else ("parquet", "csv")
                for kind in order:
                    start = perf_counter()
                    result = scan(kind)
                    elapsed[kind].append(1000 * (perf_counter() - start))
                    if result != expected:
                        raise ValueError(f"Inconsistent benchmark result for {kind}.")
            summary[str(factor)] = {
                "rows": base_rows * factor,
                "same_query_result": True,
                "mute_observations_in_second_half": sum(count for _, count in expected),
                "formats": {
                    kind: {"bytes": path.stat().st_size, "median_ms": round(median(elapsed[kind]), 2)}
                    for kind, path in paths.items()
                },
            }
            stamp("benchmark", f"{factor}x {json.dumps(summary[str(factor)], ensure_ascii=False)}")
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps({"repeats": repeats, "threads": 2, "scales": summary}, indent=2) + "\n",
                      encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--silver", type=Path)
    source.add_argument("--run", help="Download Silver Parquet from a completed S3 run.")
    parser.add_argument("--bucket")
    parser.add_argument("--out", type=Path, default=Path("local/benchmark.json"))
    parser.add_argument("--repeats", type=int, default=7)
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("--repeats must be at least one")
    if args.silver:
        benchmark(args.silver, args.out, args.repeats)
    else:
        s3, bucket = storage.client(), storage.resolve_bucket(args.bucket)
        prefix = storage.run_prefix(args.run)
        if storage.head(s3, bucket, f"{prefix}/_SUCCESS.json") is None:
            raise ValueError("S3 run has no completion marker.")
        key = f"{prefix}/silver/observations.parquet"
        with tempfile.TemporaryDirectory(prefix="audible-silver-") as directory:
            silver = Path(directory) / "observations.parquet"
            s3.download_file(bucket, key, str(silver))
            if storage.digest(silver) != s3.head_object(Bucket=bucket, Key=key)["Metadata"].get("sha256"):
                raise ValueError("Silver Parquet failed checksum verification.")
            benchmark(silver, args.out, args.repeats)


if __name__ == "__main__":
    main()

