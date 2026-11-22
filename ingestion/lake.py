"""Data-lake (MinIO / S3) helpers shared by ingestion tasks."""
import os
import time

import boto3
from botocore.exceptions import ClientError, EndpointConnectionError

BUCKET = os.environ.get("LAKE_BUCKET", "heat-lake")


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.environ["MINIO_ROOT_USER"],
        aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
    )


def ensure_bucket(retries: int = 10, wait_s: float = 3.0) -> str:
    """Create the lake bucket if it does not exist. Idempotent; waits for MinIO to come up."""
    s3 = s3_client()
    for attempt in range(retries):
        try:
            s3.head_bucket(Bucket=BUCKET)
            return BUCKET
        except ClientError as e:
            if e.response["Error"]["Code"] in ("404", "NoSuchBucket", "NotFound"):
                s3.create_bucket(Bucket=BUCKET)
                return BUCKET
            raise
        except EndpointConnectionError:
            time.sleep(wait_s)
    raise RuntimeError("MinIO not reachable at " + os.environ.get("MINIO_ENDPOINT", "http://minio:9000"))
