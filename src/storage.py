"""Versioned S3 object paths and integrity checks for the two raw inputs."""
from hashlib import sha256
import os
from pathlib import Path
import re

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

RAW_NAMES = ("events.csv", "sites.csv")
RAW_PREFIX = "audible-crossings/bronze/v1"
RUN_PREFIX = "audible-crossings/processed"


def namespace():
    mount = Path("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
    if mount.is_file():
        value = mount.read_text(encoding="utf-8").strip()
        declared = os.getenv("KUBERNETES_NAMESPACE", value)
        if value != declared:
            raise ValueError("KUBERNETES_NAMESPACE differs from the mounted service account namespace.")
        return value
    return os.getenv("KUBERNETES_NAMESPACE")


def resolve_bucket(bucket):
    result = bucket or namespace()
    if not result or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", result):
        raise ValueError("Provide --bucket or use the namespace of an Onyxia service.")
    return result


def client():
    endpoint = os.getenv("AWS_ENDPOINT_URL_S3") or os.getenv("AWS_S3_ENDPOINT") or os.getenv("AWS_ENDPOINT_URL")
    if not endpoint:
        raise ValueError("Onyxia did not provide AWS_S3_ENDPOINT; set the course S3 endpoint.")
    if "://" not in endpoint:
        endpoint = "https://" + endpoint
    session = boto3.Session(profile_name=os.getenv("S3_PROFILE"))
    return session.client(
        "s3", endpoint_url=endpoint,
        config=Config(
            s3={"addressing_style": "path"},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )


def digest(path):
    with path.open("rb") as file:
        descriptor = sha256()
        for block in iter(lambda: file.read(1024 * 1024), b""):
            descriptor.update(block)
    return descriptor.hexdigest()


def run_prefix(run_id):
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,62}", run_id):
        raise ValueError("Run IDs must contain 1–63 letters, digits, hyphens or underscores.")
    return f"{RUN_PREFIX}/{run_id}"


def head(s3, bucket, key):
    try:
        return s3.head_object(Bucket=bucket, Key=key)
    except ClientError as error:
        if error.response["Error"]["Code"] in {"404", "NoSuchKey", "NotFound"}:
            return None
        raise


def put_raw(s3, bucket, folder):
    sizes = {name: (folder / name).stat().st_size for name in RAW_NAMES}
    if not 1_000_000 <= sum(sizes.values()) <= 5_000_000:
        raise ValueError("Raw files must total between 1 and 5 decimal MB.")
    for name in RAW_NAMES:
        path = folder / name
        key = f"{RAW_PREFIX}/{name}"
        checksum = digest(path)
        existing = head(s3, bucket, key)
        if existing is None:
            with path.open("rb") as file:
                try:
                    s3.put_object(
                        Bucket=bucket, Key=key, Body=file, IfNoneMatch="*",
                        Metadata={"sha256": checksum}, ContentType="text/csv",
                    )
                except ClientError as error:
                    if error.response["Error"]["Code"] not in {"412", "PreconditionFailed"}:
                        raise
            existing = head(s3, bucket, key)
        if not existing or existing["ContentLength"] != sizes[name] or existing["Metadata"].get("sha256") != checksum:
            raise ValueError(f"Object integrity mismatch at s3://{bucket}/{key}; use the unchanged v1 inputs.")
        yield key, sizes[name], checksum


def get_raw(s3, bucket, dest):
    dest.mkdir(parents=True, exist_ok=True)
    total = 0
    for name in RAW_NAMES:
        key = f"{RAW_PREFIX}/{name}"
        info = s3.head_object(Bucket=bucket, Key=key)
        path = dest / name
        s3.download_file(bucket, key, str(path))
        size = path.stat().st_size
        checksum = digest(path)
        if size != info["ContentLength"] or checksum != info["Metadata"].get("sha256"):
            raise ValueError(f"Corrupted or unversioned raw object: {key}")
        total += size
        yield key, size, checksum
    if not 1_000_000 <= total <= 5_000_000:
        raise ValueError("Downloaded raw data falls outside the required size range.")


def list_objects(s3, bucket, prefix):
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=f"{prefix}/"):
        yield from page.get("Contents", [])

