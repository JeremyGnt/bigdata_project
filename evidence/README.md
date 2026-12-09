# Execution evidence

Use genuine PNG captures of the course Onyxia service. Every capture must include
the namespace and timestamp printed by the command. Do not capture environment
variables containing credentials or browser authentication screens.

- `01_s3_bucket.png` — `python src/pipeline.py list --run "$RUN"` showing raw and processed keys.
- `02_silver.png` — upload, S3 read and Silver data-quality lines from the run.
- `03_gold_verification.png` — Gold priorities, independent Python check and S3 completion.
- `04_benchmark.png` — matching CSV and Parquet results and durations at both scales.

