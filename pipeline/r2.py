"""Small helpers for talking to Cloudflare R2 through its S3 compatible API.

Needs these in the environment or in pipeline/.env:
  R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, and optionally R2_BUCKET (default gridmix)
"""
import hashlib
import json
import os
import sys

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from backfill import load_env


def client():
    load_env()
    need = ["R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY"]
    missing = [k for k in need if not os.environ.get(k)]
    if missing:
        sys.exit("Missing " + ", ".join(missing) + ". Add them to pipeline/.env")
    return boto3.client(
        "s3",
        endpoint_url=f"https://{os.environ['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com",
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
        region_name="auto",
        config=Config(request_checksum_calculation="when_required",
                      response_checksum_validation="when_required"),
    )


def bucket():
    return os.environ.get("R2_BUCKET", "gridmix")


def remote_etag(s3, key):
    try:
        return s3.head_object(Bucket=bucket(), Key=key)["ETag"].strip('"')
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


def md5(data):
    return hashlib.md5(data).hexdigest()


def put(s3, key, data, content_type, cache_control, encoding=None):
    extra = {"ContentEncoding": encoding} if encoding else {}
    s3.put_object(Bucket=bucket(), Key=key, Body=data, ContentType=content_type,
                  CacheControl=cache_control, **extra)


def get_json(s3, key):
    return json.loads(s3.get_object(Bucket=bucket(), Key=key)["Body"].read())
